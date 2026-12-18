use std::io::{Read, Write};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::thread;

use tracing::{debug, warn};
use whatsapp_rust::voip::{AudioSink, AudioSource};

const SAMPLE_RATE: &str = "16000";
/// 60 ms @ 16 kHz mono = 960 i16 samples = 1920 bytes.
const FRAME_SAMPLES: usize = 960;
const FRAME_BYTES: usize = FRAME_SAMPLES * 2;

/// Shared controls for a live PipeWire VoIP audio session (mic + speaker).
#[derive(Debug, Clone)]
pub struct CallAudioControl {
    pub stop: Arc<AtomicBool>,
    pub muted: Arc<AtomicBool>,
    pub mic_level: Arc<AtomicU32>,
    pub peer_level: Arc<AtomicU32>,
}

impl CallAudioControl {
    pub fn new() -> Self {
        Self {
            stop: Arc::new(AtomicBool::new(false)),
            muted: Arc::new(AtomicBool::new(false)),
            mic_level: Arc::new(AtomicU32::new(0)),
            peer_level: Arc::new(AtomicU32::new(0)),
        }
    }

    pub fn set_muted(&self, m: bool) {
        self.muted.store(m, Ordering::Relaxed);
    }

    pub fn is_muted(&self) -> bool {
        self.muted.load(Ordering::Relaxed)
    }

    pub fn stop_all(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }

    pub fn mic_level_f32(&self) -> f32 {
        f32::from_bits(self.mic_level.load(Ordering::Relaxed))
    }

    pub fn peer_level_f32(&self) -> f32 {
        f32::from_bits(self.peer_level.load(Ordering::Relaxed))
    }
}

/// Real-time 16 kHz mono microphone source backed by `pw-record --raw` (fallback `arecord`).
pub struct PipeWireAudioSource {
    rx: async_channel::Receiver<Vec<i16>>,
}

impl PipeWireAudioSource {
    pub fn spawn(ctrl: CallAudioControl) -> Self {
        let (tx, rx) = async_channel::bounded::<Vec<i16>>(8);

        thread::Builder::new()
            .name("wa-voip-mic".into())
            .spawn(move || {
                let mut child = match Command::new("pw-record")
                    .args([
                        "--raw",
                        "--format=s16",
                        "--rate",
                        SAMPLE_RATE,
                        "--channels=1",
                        "--latency=40ms",
                        "--media-role=Communication",
                        "-",
                    ])
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null())
                    .spawn()
                    .or_else(|_| {
                        Command::new("arecord")
                            .args(["-q", "-t", "raw", "-f", "S16_LE", "-r", SAMPLE_RATE, "-c", "1", "-"])
                            .stdin(Stdio::null())
                            .stdout(Stdio::piped())
                            .stderr(Stdio::null())
                            .spawn()
                    }) {
                    Ok(c) => c,
                    Err(e) => {
                        warn!("VoIP mic capture failed to start: {e}");
                        return;
                    }
                };

                let Some(mut stdout) = child.stdout.take() else {
                    let _ = child.kill();
                    let _ = child.wait();
                    return;
                };

                let mut buf = vec![0u8; FRAME_BYTES];
                while !ctrl.stop.load(Ordering::Relaxed) {
                    if let Err(e) = stdout.read_exact(&mut buf) {
                        debug!("VoIP mic read ended: {e}");
                        break;
                    }

                    let muted = ctrl.muted.load(Ordering::Relaxed);
                    let mut samples = Vec::with_capacity(FRAME_SAMPLES);
                    let mut sum_sq = 0.0f64;

                    if muted {
                        samples.resize(FRAME_SAMPLES, 0);
                        ctrl.mic_level.store(0f32.to_bits(), Ordering::Relaxed);
                    } else {
                        for pair in buf.chunks_exact(2) {
                            let s = i16::from_le_bytes([pair[0], pair[1]]);
                            let norm = s as f64 / 32768.0;
                            sum_sq += norm * norm;
                            samples.push(s);
                        }
                        let rms = ((sum_sq / FRAME_SAMPLES as f64).sqrt() as f32 * 4.5).clamp(0.0, 1.0);
                        ctrl.mic_level.store(rms.to_bits(), Ordering::Relaxed);
                    }

                    // Drop oldest if channel is full to keep latency ultra-low
                    if tx.is_closed() {
                        break;
                    }
                    let _ = tx.try_send(samples);
                }

                ctrl.mic_level.store(0f32.to_bits(), Ordering::Relaxed);
                let _ = child.kill();
                let _ = child.wait();
            })
            .ok();

        Self { rx }
    }
}

impl AudioSource for PipeWireAudioSource {
    fn frames(&self) -> async_channel::Receiver<Vec<i16>> {
        self.rx.clone()
    }
}

/// Real-time 16 kHz mono speaker playout sink backed by `pw-play --raw` (fallback `aplay`).
pub struct PipeWireAudioSink {
    tx: async_channel::Sender<Vec<i16>>,
}

impl PipeWireAudioSink {
    pub fn spawn(ctrl: CallAudioControl) -> Self {
        let (tx, rx) = async_channel::bounded::<Vec<i16>>(16);

        thread::Builder::new()
            .name("wa-voip-speaker".into())
            .spawn(move || {
                let mut child = match Command::new("pw-play")
                    .args([
                        "--raw",
                        "--format=s16",
                        "--rate",
                        SAMPLE_RATE,
                        "--channels=1",
                        "--latency=40ms",
                        "--media-role=Communication",
                        "-",
                    ])
                    .stdin(Stdio::piped())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                    .or_else(|_| {
                        Command::new("aplay")
                            .args(["-q", "-t", "raw", "-f", "S16_LE", "-r", SAMPLE_RATE, "-c", "1", "-"])
                            .stdin(Stdio::piped())
                            .stdout(Stdio::null())
                            .stderr(Stdio::null())
                            .spawn()
                    }) {
                    Ok(c) => c,
                    Err(e) => {
                        warn!("VoIP speaker playout failed to start: {e}");
                        return;
                    }
                };

                let Some(mut stdin) = child.stdin.take() else {
                    let _ = child.kill();
                    let _ = child.wait();
                    return;
                };

                let mut raw = Vec::with_capacity(FRAME_BYTES * 2);
                while !ctrl.stop.load(Ordering::Relaxed) {
                    match rx.recv_blocking() {
                        Ok(samples) => {
                            if samples.is_empty() {
                                continue;
                            }
                            raw.clear();
                            let mut sum_sq = 0.0f64;
                            for s in &samples {
                                let norm = *s as f64 / 32768.0;
                                sum_sq += norm * norm;
                                raw.extend_from_slice(&s.to_le_bytes());
                            }
                            let rms = ((sum_sq / samples.len() as f64).sqrt() as f32 * 4.5)
                                .clamp(0.0, 1.0);
                            ctrl.peer_level.store(rms.to_bits(), Ordering::Relaxed);

                            if stdin.write_all(&raw).is_err() {
                                break;
                            }
                            let _ = stdin.flush();
                        }
                        Err(_) => break,
                    }
                }

                ctrl.peer_level.store(0f32.to_bits(), Ordering::Relaxed);
                drop(stdin);
                let _ = child.kill();
                let _ = child.wait();
            })
            .ok();

        Self { tx }
    }
}

impl AudioSink for PipeWireAudioSink {
    fn playout(&self) -> async_channel::Sender<Vec<i16>> {
        self.tx.clone()
    }
}
