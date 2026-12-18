use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crate::media_store::audio_dir;

/// Plays voice notes and audio messages cleanly via PipeWire / GStreamer.
pub struct AudioPlayer {
    playing_id: Option<String>,
    started_at: Option<Instant>,
    duration_secs: f32,
    child: Option<Child>,
}

impl Default for AudioPlayer {
    fn default() -> Self {
        Self {
            playing_id: None,
            started_at: None,
            duration_secs: 0.0,
            child: None,
        }
    }
}

impl AudioPlayer {
    pub fn poll(&mut self) {
        if let Some(child) = &mut self.child {
            match child.try_wait() {
                Ok(Some(_)) | Err(_) => {
                    self.child = None;
                    self.playing_id = None;
                    self.started_at = None;
                }
                Ok(None) => {}
            }
        }
    }

    pub fn is_playing(&mut self, msg_id: &str) -> bool {
        self.poll();
        self.playing_id.as_deref() == Some(msg_id)
    }

    /// Returns `(elapsed_secs, total_secs)` if `msg_id` is currently playing.
    pub fn progress(&mut self, msg_id: &str) -> Option<(f32, f32)> {
        self.poll();
        if self.playing_id.as_deref() == Some(msg_id) {
            let elapsed = self
                .started_at
                .map(|t| t.elapsed().as_secs_f32())
                .unwrap_or(0.0);
            let total = self.duration_secs.max(1.0);
            Some((elapsed.min(total), total))
        } else {
            None
        }
    }

    pub fn toggle(&mut self, msg_id: &str, path: &Path, duration_secs: u32) -> Result<(), String> {
        if self.is_playing(msg_id) {
            self.stop();
            return Ok(());
        }
        self.play(msg_id, path, duration_secs)
    }

    pub fn play(&mut self, msg_id: &str, path: &Path, duration_secs: u32) -> Result<(), String> {
        self.stop();
        if !path.exists() {
            return Err("Audio file not downloaded yet.".into());
        }

        // Prefer gst-play-1.0 (handles ogg/opus, mp3, m4a, aac, wav via PipeWire),
        // falling back to pw-play.
        let child = Command::new("gst-play-1.0")
            .arg("--quiet")
            .arg("--no-interactive")
            .arg(path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .or_else(|_| {
                Command::new("pw-play")
                    .arg(path)
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
            })
            .map_err(|e| format!("Failed to launch audio player: {e}"))?;

        self.child = Some(child);
        self.playing_id = Some(msg_id.to_string());
        self.started_at = Some(Instant::now());
        self.duration_secs = duration_secs.max(1) as f32;
        Ok(())
    }

    pub fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        self.playing_id = None;
        self.started_at = None;
    }
}

impl Drop for AudioPlayer {
    fn drop(&mut self) {
        self.stop();
    }
}

pub struct RecordedVoiceNote {
    pub ogg_path: PathBuf,
    pub ogg_bytes: Vec<u8>,
    pub duration_secs: u32,
    pub waveform: Vec<u8>,
}

/// Captures live microphone audio into a WAV buffer and encodes it to WhatsApp-native
/// `audio/ogg; codecs=opus` with a real 64-bar amplitude waveform.
pub struct VoiceRecorder {
    child: Child,
    wav_path: PathBuf,
    started_at: Instant,
    live_bars: Vec<f32>,
    last_sample_at: Instant,
}

impl VoiceRecorder {
    pub fn start() -> Result<Self, String> {
        let stamp = chrono::Utc::now().timestamp_millis();
        let wav_path = audio_dir().join(format!("rec_{stamp}.wav"));

        let child = Command::new("pw-record")
            .args([
                "--format=s16",
                "--rate=16000",
                "--channels=1",
                wav_path.to_str().unwrap_or("rec.wav"),
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .or_else(|_| {
                Command::new("arecord")
                    .args([
                        "-f",
                        "S16_LE",
                        "-r",
                        "16000",
                        "-c",
                        "1",
                        wav_path.to_str().unwrap_or("rec.wav"),
                    ])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
            })
            .map_err(|e| format!("Could not start microphone recording: {e}"))?;

        Ok(Self {
            child,
            wav_path,
            started_at: Instant::now(),
            live_bars: vec![0.12; 28],
            last_sample_at: Instant::now(),
        })
    }

    pub fn elapsed(&self) -> Duration {
        self.started_at.elapsed()
    }

    /// Samples the latest PCM tail of the growing WAV file to animate the live recording waveform.
    pub fn live_waveform(&mut self) -> &[f32] {
        if self.last_sample_at.elapsed() >= Duration::from_millis(70) {
            self.last_sample_at = Instant::now();
            let level = read_tail_rms(&self.wav_path).unwrap_or(0.15);
            self.live_bars.remove(0);
            self.live_bars.push(level.clamp(0.10, 1.0));
        }
        &self.live_bars
    }

    pub fn cancel(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.wav_path);
    }

    pub fn finish_and_encode(mut self) -> Result<RecordedVoiceNote, String> {
        // Send SIGINT so pw-record/arecord flushes and finalizes the WAV header cleanly
        let pid = self.child.id();
        let _ = Command::new("kill")
            .args(["-INT", &pid.to_string()])
            .status();

        // Wait up to 1.5s for graceful stop, else kill
        let wait_deadline = Instant::now() + Duration::from_millis(1500);
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) => break,
                Ok(None) if Instant::now() < wait_deadline => {
                    std::thread::sleep(Duration::from_millis(30));
                }
                _ => {
                    let _ = self.child.kill();
                    let _ = self.child.wait();
                    break;
                }
            }
        }

        let elapsed_secs = self.started_at.elapsed().as_secs().max(1) as u32;
        let (pcm_secs, waveform) = analyze_wav(&self.wav_path).unwrap_or_else(|| {
            let fallback = self
                .live_bars
                .iter()
                .map(|v| (v * 90.0).clamp(10.0, 100.0) as u8)
                .collect();
            (elapsed_secs, fallback)
        });
        let duration_secs = pcm_secs.max(1);

        let ogg_path = self.wav_path.with_extension("ogg");
        encode_wav_to_opus_ogg(&self.wav_path, &ogg_path)?;
        let _ = std::fs::remove_file(&self.wav_path);

        let ogg_bytes = std::fs::read(&ogg_path)
            .map_err(|e| format!("Failed to read encoded voice note: {e}"))?;

        Ok(RecordedVoiceNote {
            ogg_path,
            ogg_bytes,
            duration_secs,
            waveform,
        })
    }
}

fn encode_wav_to_opus_ogg(wav: &Path, ogg: &Path) -> Result<(), String> {
    let status = Command::new("gst-launch-1.0")
        .args([
            "-q",
            "filesrc",
            &format!("location={}", wav.display()),
            "!",
            "wavparse",
            "!",
            "audioconvert",
            "!",
            "audioresample",
            "!",
            "opusenc",
            "audio-type=voice",
            "bitrate=24000",
            "!",
            "oggmux",
            "!",
            "filesink",
            &format!("location={}", ogg.display()),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .map_err(|e| format!("Failed to run gst-launch-1.0: {e}"))?;

    if !status.status.success() {
        let stderr = String::from_utf8_lossy(&status.stderr);
        return Err(format!("Opus encoding failed: {stderr}"));
    }
    Ok(())
}

/// Transcodes any arbitrary audio file (mp3, wav, m4a, flac, ogg) into WhatsApp-friendly
/// OGG/Opus + computes its duration & waveform.
pub fn prepare_audio_file_for_send(src: &Path) -> Result<RecordedVoiceNote, String> {
    let stamp = chrono::Utc::now().timestamp_millis();
    let wav_tmp = audio_dir().join(format!("import_{stamp}.wav"));
    let ogg_path = audio_dir().join(format!("import_{stamp}.ogg"));

    // Decode any input format -> mono 16kHz WAV for waveform analysis
    let dec = Command::new("gst-launch-1.0")
        .args([
            "-q",
            "filesrc",
            &format!("location={}", src.display()),
            "!",
            "decodebin",
            "!",
            "audioconvert",
            "!",
            "audioresample",
            "!",
            "audio/x-raw,rate=16000,channels=1,format=S16LE",
            "!",
            "wavenc",
            "!",
            "filesink",
            &format!("location={}", wav_tmp.display()),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .map_err(|e| format!("Failed to decode audio file: {e}"))?;

    if !dec.status.success() {
        let _ = std::fs::remove_file(&wav_tmp);
        let stderr = String::from_utf8_lossy(&dec.stderr);
        return Err(format!("Could not decode audio file: {stderr}"));
    }

    let (duration_secs, waveform) = analyze_wav(&wav_tmp).unwrap_or((1, vec![35; 64]));
    encode_wav_to_opus_ogg(&wav_tmp, &ogg_path)?;
    let _ = std::fs::remove_file(&wav_tmp);

    let ogg_bytes = std::fs::read(&ogg_path)
        .map_err(|e| format!("Failed to read encoded audio file: {e}"))?;

    Ok(RecordedVoiceNote {
        ogg_path,
        ogg_bytes,
        duration_secs: duration_secs.max(1),
        waveform,
    })
}

fn read_tail_rms(path: &Path) -> Option<f32> {
    let mut f = File::open(path).ok()?;
    let len = f.metadata().ok()?.len();
    if len <= 64 {
        return None;
    }
    let read_len = 2400u64.min(len.saturating_sub(44));
    f.seek(SeekFrom::End(-(read_len as i64))).ok()?;
    let mut buf = vec![0u8; read_len as usize];
    f.read_exact(&mut buf).ok()?;

    let mut sum_sq = 0.0f64;
    let mut count = 0usize;
    for chunk in buf.chunks_exact(2) {
        let sample = i16::from_le_bytes([chunk[0], chunk[1]]) as f64 / 32768.0;
        sum_sq += sample * sample;
        count += 1;
    }
    if count == 0 {
        return None;
    }
    let rms = (sum_sq / count as f64).sqrt() as f32;
    // Boost voice levels for visually responsive bars
    Some((rms * 5.2).clamp(0.10, 1.0))
}

fn analyze_wav(path: &Path) -> Option<(u32, Vec<u8>)> {
    let bytes = std::fs::read(path).ok()?;
    if bytes.len() <= 44 {
        return None;
    }
    let pcm = &bytes[44..];
    let total_samples = pcm.len() / 2;
    let duration_secs = ((total_samples as f64) / 16000.0).round() as u32;

    const BARS: usize = 64;
    let chunk_samples = (total_samples / BARS).max(1);
    let mut raw_peaks = Vec::with_capacity(BARS);
    let mut max_peak = 0.01f32;

    for i in 0..BARS {
        let start = i * chunk_samples * 2;
        let end = ((i + 1) * chunk_samples * 2).min(pcm.len());
        if start >= pcm.len() {
            raw_peaks.push(0.05);
            continue;
        }
        let mut sum_sq = 0.0f64;
        let mut cnt = 0usize;
        for pair in pcm[start..end].chunks_exact(2) {
            let s = i16::from_le_bytes([pair[0], pair[1]]) as f64 / 32768.0;
            sum_sq += s * s;
            cnt += 1;
        }
        let rms = if cnt > 0 {
            (sum_sq / cnt as f64).sqrt() as f32
        } else {
            0.0
        };
        if rms > max_peak {
            max_peak = rms;
        }
        raw_peaks.push(rms);
    }

    let waveform: Vec<u8> = raw_peaks
        .into_iter()
        .map(|v| ((v / max_peak) * 95.0).clamp(5.0, 100.0) as u8)
        .collect();

    Some((duration_secs.max(1), waveform))
}

pub enum PickKind {
    StickerImage,
    AudioFile,
    PhotoImage,
}

/// Opens a native Linux file chooser dialog (`zenity`) synchronously — call from a worker thread!
pub fn pick_file_dialog(kind: PickKind) -> Option<PathBuf> {
    let (title, filter) = match kind {
        PickKind::StickerImage => (
            "Choose Image to Send as Sticker",
            "Images | *.webp *.png *.jpg *.jpeg *.gif",
        ),
        PickKind::AudioFile => (
            "Choose Audio File to Send",
            "Audio | *.ogg *.opus *.mp3 *.wav *.m4a *.flac *.aac",
        ),
        PickKind::PhotoImage => (
            "Choose Photo to Send",
            "Photos | *.jpg *.jpeg *.png *.webp *.gif",
        ),
    };

    let output = Command::new("zenity")
        .args([
            "--file-selection",
            &format!("--title={title}"),
            &format!("--file-filter={filter}"),
        ])
        .output()
        .ok()?;

    if !output.status.success() {
        return None;
    }
    let path_str = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if path_str.is_empty() {
        None
    } else {
        Some(PathBuf::from(path_str))
    }
}

pub fn format_duration(secs: u32) -> String {
    let m = secs / 60;
    let s = secs % 60;
    format!("{m}:{s:02}")
}
