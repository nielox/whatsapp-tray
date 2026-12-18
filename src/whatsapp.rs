use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{Mutex as AsyncMutex, Notify, Semaphore, mpsc};
use tracing::{debug, error, info, warn};
use whatsapp_rust::download::{DownloadLimits, DownloadParams};
use whatsapp_rust::media::{self, AudioOptions, ImageOptions};
use whatsapp_rust::pair_code::PairCodeOptions;
use whatsapp_rust::prelude::*;
use whatsapp_rust::voip::{CallEvent, CallHandle};
use whatsapp_rust::wacore::download::MediaType;
use whatsapp_rust::wacore::net::HttpRequest;
use whatsapp_rust::wacore::types::call::{CallAction, IncomingCall};
use whatsapp_rust::wacore::types::message::MessageSource;
use whatsapp_rust::wacore::types::presence::{ChatActivity, ReceiptType};
use whatsapp_rust::wacore_binary::JidExt;
use whatsapp_rust::{
    ProfilePictureRequest, ProfilePictureTarget, ProfilePictureType, UploadOptions,
};

use crate::audio;
use crate::media_store;
use crate::model::{
    ActiveCallInfo, AppState, BackendCommand, CallUiPhase, ChatFilter, ChatMessage,
    ConnectionState, MediaDownloadMeta, MessageMedia, MessageStatus, PairingState, SharedState,
    db_path, looks_like_legacy_media_placeholder,
};
use crate::voip_audio::{CallAudioControl, PipeWireAudioSink, PipeWireAudioSource};

pub type WakeUiFn = Arc<dyn Fn() + Send + Sync + 'static>;
pub type UpdateTrayFn = Arc<dyn Fn() + Send + Sync + 'static>;

const MAX_MEDIA_DOWNLOAD_BYTES: u64 = 25 * 1024 * 1024;

#[derive(Clone)]
struct MediaCoordinators {
    avatar_attempted: Arc<Mutex<HashSet<String>>>,
    pdo_attempted: Arc<Mutex<HashSet<String>>>,
    avatar_sem: Arc<Semaphore>,
    download_sem: Arc<Semaphore>,
    save_notify: Arc<Notify>,
}

impl MediaCoordinators {
    fn new() -> Self {
        Self {
            avatar_attempted: Arc::new(Mutex::new(HashSet::new())),
            pdo_attempted: Arc::new(Mutex::new(HashSet::new())),
            avatar_sem: Arc::new(Semaphore::new(6)),
            download_sem: Arc::new(Semaphore::new(6)),
            save_notify: Arc::new(Notify::new()),
        }
    }

    fn request_save(&self) {
        self.save_notify.notify_one();
    }
}

#[derive(Clone)]
struct CallManager {
    active_handle: Arc<AsyncMutex<Option<Arc<CallHandle>>>>,
    active_audio: Arc<Mutex<Option<CallAudioControl>>>,
    pending_incoming: Arc<Mutex<Option<IncomingCall>>>,
}

impl CallManager {
    fn new() -> Self {
        Self {
            active_handle: Arc::new(AsyncMutex::new(None)),
            active_audio: Arc::new(Mutex::new(None)),
            pending_incoming: Arc::new(Mutex::new(None)),
        }
    }

    fn stop_audio(&self) {
        if let Some(ctrl) = self.active_audio.lock().unwrap().take() {
            ctrl.stop_all();
        }
    }
}

enum PendingDownload {
    Audio {
        chat_jid: String,
        msg_id: String,
        mimetype: String,
        proto: wa::message::AudioMessage,
    },
    Sticker {
        chat_jid: String,
        msg_id: String,
        proto: wa::message::StickerMessage,
    },
    Image {
        chat_jid: String,
        msg_id: String,
        mimetype: String,
        proto: wa::message::ImageMessage,
    },
    PhoneSticker {
        slug: String,
        meta: MediaDownloadMeta,
        is_favorite: bool,
    },
}

pub fn spawn_whatsapp_backend(
    rt: &tokio::runtime::Handle,
    state: SharedState,
    cmd_rx: mpsc::UnboundedReceiver<BackendCommand>,
    wake_ui: WakeUiFn,
    update_tray: UpdateTrayFn,
) {
    rt.spawn(async move {
        run_supervisor(state, cmd_rx, wake_ui, update_tray).await;
    });
}

async fn run_supervisor(
    state: SharedState,
    mut cmd_rx: mpsc::UnboundedReceiver<BackendCommand>,
    wake_ui: WakeUiFn,
    update_tray: UpdateTrayFn,
) {
    let mut should_exit = false;
    let coords = MediaCoordinators::new();
    let calls = CallManager::new();

    // Debounced cache saver: coalesces bursts of downloads/messages into 1 write every 1.5s
    {
        let save_state = Arc::clone(&state);
        let notify = Arc::clone(&coords.save_notify);
        tokio::spawn(async move {
            loop {
                notify.notified().await;
                tokio::time::sleep(Duration::from_millis(1500)).await;
                let snapshot = save_state.lock().unwrap().clone();
                let _ = tokio::task::spawn_blocking(move || snapshot.save_cache()).await;
            }
        });
    }

    while !should_exit {
        {
            let mut guard = state.lock().unwrap();
            if !matches!(guard.connection, ConnectionState::LoggedOut { .. }) {
                guard.connection = ConnectionState::Starting;
                guard.bump();
            }
        }
        (wake_ui)();
        (update_tray)();

        let path = db_path();
        let path_str = path.to_string_lossy().to_string();
        info!("Opening WhatsApp SQLite store at {path_str}");

        let store = match SqliteStore::open(&path_str).await {
            Ok(s) => s,
            Err(e) => {
                error!("Failed to open SqliteStore: {e}");
                {
                    let mut guard = state.lock().unwrap();
                    guard.connection = ConnectionState::Error(format!("Storage error: {e}"));
                    guard.bump();
                }
                (wake_ui)();
                (update_tray)();
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
        };

        let ev_state = Arc::clone(&state);
        let ev_wake = Arc::clone(&wake_ui);
        let ev_tray = Arc::clone(&update_tray);
        let ev_coords = coords.clone();
        let ev_calls = calls.clone();

        let bot = match Bot::builder()
            .with_backend(store)
            .on_event(move |event, client| {
                let st = Arc::clone(&ev_state);
                let wake = Arc::clone(&ev_wake);
                let tray = Arc::clone(&ev_tray);
                let co = ev_coords.clone();
                let cm = ev_calls.clone();
                async move {
                    handle_event(event, client, st, wake, tray, co, cm).await;
                }
            })
            .build()
            .await
        {
            Ok(b) => b,
            Err(e) => {
                error!("Failed to build WhatsApp bot: {e}");
                {
                    let mut guard = state.lock().unwrap();
                    guard.connection = ConnectionState::Error(format!("Init error: {e}"));
                    guard.bump();
                }
                (wake_ui)();
                (update_tray)();
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
        };

        let mut handle = bot.spawn();
        let client = handle.client();
        let mut restart_requested = false;

        loop {
            tokio::select! {
                cmd = cmd_rx.recv() => {
                    match cmd {
                        None | Some(BackendCommand::Shutdown) => {
                            info!("Shutting down WhatsApp backend");
                            hangup_current_call(&client, &calls, &state, &wake_ui).await;
                            let _ = handle.shutdown().await;
                            should_exit = true;
                            break;
                        }
                        Some(BackendCommand::LogoutAndReset) => {
                            info!("Logging out and resetting WhatsApp session");
                            hangup_current_call(&client, &calls, &state, &wake_ui).await;
                            {
                                let mut guard = state.lock().unwrap();
                                guard.connection = ConnectionState::Starting;
                                guard.last_error_banner = None;
                                guard.sync_status = None;
                                guard.bump();
                            }
                            (wake_ui)();
                            (update_tray)();

                            if client.is_logged_in() {
                                let _ = tokio::time::timeout(
                                    Duration::from_secs(5),
                                    client.logout(),
                                ).await;
                            }
                            let _ = handle.shutdown().await;
                            wipe_sqlite_files();
                            coords.avatar_attempted.lock().unwrap().clear();
                            coords.pdo_attempted.lock().unwrap().clear();
                            {
                                let mut guard = state.lock().unwrap();
                                guard.clear_all_data();
                                guard.connection = ConnectionState::Pairing(PairingState {
                                    status_note: Some("Generating new QR code...".into()),
                                    ..Default::default()
                                });
                                guard.bump();
                            }
                            (wake_ui)();
                            (update_tray)();
                            restart_requested = true;
                            break;
                        }
                        Some(BackendCommand::Reconnect) => {
                            info!("Reconnect requested by user");
                            {
                                let mut guard = state.lock().unwrap();
                                guard.last_error_banner = None;
                                guard.connection = ConnectionState::Reconnecting {
                                    reason: "Reconnecting...".into(),
                                };
                                guard.bump();
                            }
                            (wake_ui)();
                            (update_tray)();
                            client.reconnect_immediately().await;
                        }
                        Some(BackendCommand::SendMessage { chat_jid, text, mentions }) => {
                            let c = Arc::clone(&client);
                            let st = Arc::clone(&state);
                            let co = coords.clone();
                            let wake = Arc::clone(&wake_ui);
                            let tray = Arc::clone(&update_tray);
                            tokio::spawn(async move {
                                send_text_message(c, st, co, chat_jid, text, mentions, wake, tray).await;
                            });
                        }
                        Some(BackendCommand::SendVoiceNote {
                            chat_jid,
                            ogg_path,
                            ogg_bytes,
                            duration_secs,
                            waveform,
                        }) => {
                            let c = Arc::clone(&client);
                            let st = Arc::clone(&state);
                            let co = coords.clone();
                            let wake = Arc::clone(&wake_ui);
                            let tray = Arc::clone(&update_tray);
                            tokio::spawn(async move {
                                send_voice_note(
                                    c,
                                    st,
                                    co,
                                    chat_jid,
                                    ogg_path,
                                    ogg_bytes,
                                    duration_secs,
                                    waveform,
                                    true,
                                    wake,
                                    tray,
                                )
                                .await;
                            });
                        }
                        Some(BackendCommand::SendAudioFile { chat_jid, file_path }) => {
                            let c = Arc::clone(&client);
                            let st = Arc::clone(&state);
                            let co = coords.clone();
                            let wake = Arc::clone(&wake_ui);
                            let tray = Arc::clone(&update_tray);
                            tokio::spawn(async move {
                                send_audio_file(c, st, co, chat_jid, file_path, wake, tray).await;
                            });
                        }
                        Some(BackendCommand::SendSticker { chat_jid, file_path }) => {
                            let c = Arc::clone(&client);
                            let st = Arc::clone(&state);
                            let co = coords.clone();
                            let wake = Arc::clone(&wake_ui);
                            let tray = Arc::clone(&update_tray);
                            tokio::spawn(async move {
                                send_sticker(c, st, co, chat_jid, file_path, wake, tray).await;
                            });
                        }
                        Some(BackendCommand::SendImageFile { chat_jid, file_path }) => {
                            let c = Arc::clone(&client);
                            let st = Arc::clone(&state);
                            let co = coords.clone();
                            let wake = Arc::clone(&wake_ui);
                            let tray = Arc::clone(&update_tray);
                            tokio::spawn(async move {
                                send_image_file(c, st, co, chat_jid, file_path, wake, tray).await;
                            });
                        }
                        Some(BackendCommand::FetchProfilePicture { jid, force }) => {
                            spawn_fetch_avatar(
                                Arc::clone(&client),
                                Arc::clone(&state),
                                jid,
                                force,
                                false,
                                coords.clone(),
                                Arc::clone(&wake_ui),
                            );
                        }
                        Some(BackendCommand::EnsureChatMedia { chat_jid, force_retry }) => {
                            let c = Arc::clone(&client);
                            let st = Arc::clone(&state);
                            let co = coords.clone();
                            let wake = Arc::clone(&wake_ui);
                            tokio::spawn(async move {
                                ensure_chat_media(c, st, chat_jid, force_retry, 30, co, wake).await;
                            });
                        }
                        Some(BackendCommand::StartVoiceCall { peer_jid }) => {
                            let c = Arc::clone(&client);
                            let st = Arc::clone(&state);
                            let cm = calls.clone();
                            let wake = Arc::clone(&wake_ui);
                            tokio::spawn(async move {
                                start_outgoing_call(c, st, cm, peer_jid, wake).await;
                            });
                        }
                        Some(BackendCommand::AcceptIncomingCall) => {
                            let c = Arc::clone(&client);
                            let st = Arc::clone(&state);
                            let cm = calls.clone();
                            let wake = Arc::clone(&wake_ui);
                            tokio::spawn(async move {
                                accept_incoming_call(c, st, cm, wake).await;
                            });
                        }
                        Some(BackendCommand::DeclineIncomingCall) => {
                            let c = Arc::clone(&client);
                            let st = Arc::clone(&state);
                            let cm = calls.clone();
                            let wake = Arc::clone(&wake_ui);
                            tokio::spawn(async move {
                                decline_incoming_call(c, st, cm, wake).await;
                            });
                        }
                        Some(BackendCommand::HangupCall) => {
                            let c = Arc::clone(&client);
                            let st = Arc::clone(&state);
                            let cm = calls.clone();
                            let wake = Arc::clone(&wake_ui);
                            tokio::spawn(async move {
                                hangup_current_call(&c, &cm, &st, &wake).await;
                            });
                        }
                        Some(BackendCommand::ToggleCallMute) => {
                            let st = Arc::clone(&state);
                            let cm = calls.clone();
                            let wake = Arc::clone(&wake_ui);
                            tokio::spawn(async move {
                                toggle_call_mute(st, cm, wake).await;
                            });
                        }
                        Some(BackendCommand::RequestPairCode { phone_number }) => {
                            let c = Arc::clone(&client);
                            let st = Arc::clone(&state);
                            let wake = Arc::clone(&wake_ui);
                            tokio::spawn(async move {
                                request_pair_code(c, st, phone_number, wake).await;
                            });
                        }
                        Some(BackendCommand::CancelPairCode) => {
                            let c = Arc::clone(&client);
                            let st = Arc::clone(&state);
                            let wake = Arc::clone(&wake_ui);
                            tokio::spawn(async move {
                                c.cancel_pair_code().await;
                                {
                                    let mut guard = st.lock().unwrap();
                                    if let ConnectionState::Pairing(p) = &mut guard.connection {
                                        p.pair_code = None;
                                        p.pair_code_error = None;
                                        p.pair_code_loading = false;
                                        guard.bump();
                                    }
                                }
                                (wake)();
                            });
                        }
                        Some(BackendCommand::MarkChatRead { chat_jid, messages }) => {
                            let c = Arc::clone(&client);
                            tokio::spawn(async move {
                                mark_read_remote(c, chat_jid, messages).await;
                            });
                        }
                    }
                }
                reason = &mut handle => {
                    info!("WhatsApp bot task exited: {reason:?}");
                    calls.stop_audio();
                    let logged_out = {
                        let guard = state.lock().unwrap();
                        matches!(guard.connection, ConnectionState::LoggedOut { .. })
                    };
                    if !logged_out {
                        let mut guard = state.lock().unwrap();
                        guard.connection = ConnectionState::Reconnecting {
                            reason: format!("Session ended ({reason:?}), restarting..."),
                        };
                        guard.active_call = None;
                        guard.bump();
                    }
                    (wake_ui)();
                    (update_tray)();
                    break;
                }
            }
        }

        if should_exit {
            break;
        }

        if !restart_requested {
            let is_logged_out = {
                let guard = state.lock().unwrap();
                matches!(guard.connection, ConnectionState::LoggedOut { .. })
            };
            if is_logged_out {
                while let Some(cmd) = cmd_rx.recv().await {
                    match cmd {
                        BackendCommand::Shutdown => {
                            should_exit = true;
                            break;
                        }
                        BackendCommand::LogoutAndReset | BackendCommand::Reconnect => {
                            wipe_sqlite_files();
                            coords.avatar_attempted.lock().unwrap().clear();
                            coords.pdo_attempted.lock().unwrap().clear();
                            {
                                let mut guard = state.lock().unwrap();
                                guard.clear_all_data();
                                guard.connection = ConnectionState::Starting;
                                guard.bump();
                            }
                            (wake_ui)();
                            (update_tray)();
                            break;
                        }
                        _ => {}
                    }
                }
            } else {
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    }
}

fn wipe_sqlite_files() {
    let db = db_path();
    let _ = std::fs::remove_file(&db);
    let _ = std::fs::remove_file(format!("{}-wal", db.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db.display()));
}

// ── VoIP Calling ────────────────────────────────────────────────────────────

async fn start_outgoing_call(
    client: Arc<Client>,
    state: SharedState,
    calls: CallManager,
    peer_jid_str: String,
    wake_ui: WakeUiFn,
) {
    if !client.is_logged_in() {
        return;
    }
    let Some(peer_jid) = parse_target_jid(&peer_jid_str) else {
        return;
    };
    if peer_jid.is_group() {
        let mut guard = state.lock().unwrap();
        guard.last_error_banner = Some("Direct calling is currently supported for 1:1 chats.".into());
        guard.bump();
        (wake_ui)();
        return;
    }

    // End any existing call first
    hangup_current_call(&client, &calls, &state, &wake_ui).await;

    let peer_name = {
        let guard = state.lock().unwrap();
        let canon = AppState::canonical_jid(&peer_jid_str);
        guard
            .chats
            .get(&canon)
            .map(|c| c.name.clone())
            .filter(|n| !n.is_empty())
            .unwrap_or_else(|| guard.resolve_name(&canon))
    };

    let ctrl = CallAudioControl::new();
    let source = PipeWireAudioSource::spawn(ctrl.clone());
    let sink = PipeWireAudioSink::spawn(ctrl.clone());
    *calls.active_audio.lock().unwrap() = Some(ctrl.clone());

    {
        let mut guard = state.lock().unwrap();
        guard.last_error_banner = None;
        guard.active_call = Some(ActiveCallInfo {
            call_id: String::new(),
            peer_jid: AppState::canonical_jid(&peer_jid_str),
            peer_name: peer_name.clone(),
            phase: CallUiPhase::OutgoingRinging,
            started_at: Instant::now(),
            connected_at: None,
            muted: false,
            status_note: Some("Calling...".into()),
            audio_ctrl: Some(ctrl.clone()),
        });
        guard.bump();
    }
    (wake_ui)();

    info!("Starting outgoing WhatsApp voice call to {peer_name} ({peer_jid})");
    match client.voip().call(&peer_jid).audio(source, sink).start().await {
        Ok(call_handle) => {
            let call_id = call_handle.call_id().to_string();
            let call_arc = Arc::new(call_handle);
            *calls.active_handle.lock().await = Some(Arc::clone(&call_arc));
            {
                let mut guard = state.lock().unwrap();
                if let Some(ac) = &mut guard.active_call {
                    ac.call_id = call_id.clone();
                    ac.status_note = Some("Ringing...".into());
                    guard.bump();
                }
            }
            (wake_ui)();
            spawn_call_watcher(call_arc, call_id, state, calls, wake_ui);
        }
        Err(e) => {
            warn!("Outgoing call failed: {e}");
            calls.stop_audio();
            let mut guard = state.lock().unwrap();
            guard.active_call = None;
            guard.last_error_banner = Some(format!("Call failed: {e}"));
            guard.bump();
            (wake_ui)();
        }
    }
}

async fn accept_incoming_call(
    client: Arc<Client>,
    state: SharedState,
    calls: CallManager,
    wake_ui: WakeUiFn,
) {
    let incoming = calls.pending_incoming.lock().unwrap().take();
    let Some(incoming) = incoming else {
        return;
    };

    let ctrl = CallAudioControl::new();
    let source = PipeWireAudioSource::spawn(ctrl.clone());
    let sink = PipeWireAudioSink::spawn(ctrl.clone());
    *calls.active_audio.lock().unwrap() = Some(ctrl.clone());

    {
        let mut guard = state.lock().unwrap();
        if let Some(ac) = &mut guard.active_call {
            ac.phase = CallUiPhase::Connecting;
            ac.status_note = Some("Connecting audio...".into());
            ac.audio_ctrl = Some(ctrl.clone());
            guard.bump();
        }
    }
    (wake_ui)();

    info!("Accepting incoming WhatsApp call from {}", incoming.from);
    match client
        .voip()
        .accept(&incoming)
        .audio(source, sink)
        .start()
        .await
    {
        Ok(call_handle) => {
            let call_id = call_handle.call_id().to_string();
            let call_arc = Arc::new(call_handle);
            *calls.active_handle.lock().await = Some(Arc::clone(&call_arc));
            {
                let mut guard = state.lock().unwrap();
                if let Some(ac) = &mut guard.active_call {
                    ac.call_id = call_id.clone();
                    ac.phase = CallUiPhase::InCall;
                    ac.connected_at = Some(Instant::now());
                    ac.status_note = Some("Connected".into());
                    guard.bump();
                }
            }
            (wake_ui)();
            spawn_call_watcher(call_arc, call_id, state, calls, wake_ui);
        }
        Err(e) => {
            warn!("Accepting call failed: {e}");
            calls.stop_audio();
            let mut guard = state.lock().unwrap();
            guard.active_call = None;
            guard.last_error_banner = Some(format!("Could not answer call: {e}"));
            guard.bump();
            (wake_ui)();
        }
    }
}

async fn decline_incoming_call(
    client: Arc<Client>,
    state: SharedState,
    calls: CallManager,
    wake_ui: WakeUiFn,
) {
    let incoming = calls.pending_incoming.lock().unwrap().take();
    if let Some(incoming) = incoming {
        let _ = client.voip().reject(&incoming).await;
    }
    calls.stop_audio();
    {
        let mut guard = state.lock().unwrap();
        guard.active_call = None;
        guard.bump();
    }
    (wake_ui)();
}

async fn hangup_current_call(
    client: &Arc<Client>,
    calls: &CallManager,
    state: &SharedState,
    wake_ui: &WakeUiFn,
) {
    let incoming = calls.pending_incoming.lock().unwrap().take();
    if let Some(incoming) = incoming {
        let _ = client.voip().reject(&incoming).await;
    }
    let handle = calls.active_handle.lock().await.take();
    if let Some(h) = handle {
        let _ = tokio::time::timeout(Duration::from_secs(3), h.terminate()).await;
    }
    calls.stop_audio();
    {
        let mut guard = state.lock().unwrap();
        if guard.active_call.is_some() {
            guard.active_call = None;
            guard.bump();
        }
    }
    (wake_ui)();
}

async fn toggle_call_mute(state: SharedState, calls: CallManager, wake_ui: WakeUiFn) {
    let next_muted = {
        let guard = calls.active_audio.lock().unwrap();
        if let Some(ctrl) = guard.as_ref() {
            let next = !ctrl.is_muted();
            ctrl.set_muted(next);
            next
        } else {
            return;
        }
    };

    if let Some(h) = calls.active_handle.lock().await.clone() {
        let _ = h.set_muted(next_muted).await;
    }
    {
        let mut guard = state.lock().unwrap();
        if let Some(ac) = &mut guard.active_call {
            ac.muted = next_muted;
            guard.bump();
        }
    }
    (wake_ui)();
}

fn spawn_call_watcher(
    call: Arc<CallHandle>,
    call_id: String,
    state: SharedState,
    calls: CallManager,
    wake_ui: WakeUiFn,
) {
    // Event stream monitor
    if let Some(mut events) = call.take_events() {
        let st = Arc::clone(&state);
        let wake = Arc::clone(&wake_ui);
        let cid = call_id.clone();
        tokio::spawn(async move {
            while let Ok(ev) = events.recv().await {
                match ev {
                    CallEvent::RelayAllocated => {
                        let mut guard = st.lock().unwrap();
                        if let Some(ac) = &mut guard.active_call {
                            if ac.call_id == cid && ac.phase == CallUiPhase::OutgoingRinging {
                                ac.status_note = Some("Ringing...".into());
                                guard.bump();
                            }
                        }
                        (wake)();
                    }
                    CallEvent::MediaConnected => {
                        info!("VoIP call {cid} media connected!");
                        let mut guard = st.lock().unwrap();
                        if let Some(ac) = &mut guard.active_call {
                            if ac.call_id == cid {
                                ac.phase = CallUiPhase::InCall;
                                if ac.connected_at.is_none() {
                                    ac.connected_at = Some(Instant::now());
                                }
                                ac.status_note = Some("Connected".into());
                                guard.bump();
                            }
                        }
                        (wake)();
                    }
                    CallEvent::MediaSetupFailed(reason) => {
                        warn!("Call {cid} media setup failed: {reason}");
                        let mut guard = st.lock().unwrap();
                        guard.last_error_banner = Some(format!("Call audio error: {reason}"));
                        guard.bump();
                        (wake)();
                    }
                    CallEvent::RelayAllocateFailed(code) => {
                        warn!("Call {cid} relay allocate failed: {code}");
                        let mut guard = st.lock().unwrap();
                        guard.last_error_banner = Some(format!("Call relay failed (code {code})"));
                        guard.bump();
                        (wake)();
                    }
                    CallEvent::RelayAllocateTimedOut => {
                        let mut guard = st.lock().unwrap();
                        guard.last_error_banner = Some("Call connection timed out.".into());
                        guard.bump();
                        (wake)();
                    }
                    _ => {}
                }
            }
        });
    }

    // Call end monitor
    tokio::spawn(async move {
        call.wait_ended().await;
        info!("VoIP call {call_id} ended");
        {
            let mut h = calls.active_handle.lock().await;
            if h.as_ref().map(|c| c.call_id() == call_id).unwrap_or(false) {
                *h = None;
            }
        }
        calls.stop_audio();
        {
            let mut guard = state.lock().unwrap();
            if guard
                .active_call
                .as_ref()
                .map(|ac| ac.call_id == call_id)
                .unwrap_or(false)
            {
                guard.active_call = None;
                guard.bump();
            }
        }
        (wake_ui)();
    });
}

// ── Background Auto-Sync & Avatars ──────────────────────────────────────────

async fn auto_sync_recent_chats(
    client: Arc<Client>,
    state: SharedState,
    coords: MediaCoordinators,
    wake_ui: WakeUiFn,
) {
    // Wait briefly so initial stream / active chat settle
    tokio::time::sleep(Duration::from_millis(600)).await;
    if !client.is_logged_in() {
        return;
    }

    let (all_chats, top_chats) = {
        let guard = state.lock().unwrap();
        let all = guard.sorted_chat_jids("", ChatFilter::All);
        let top: Vec<String> = all.iter().take(24).cloned().collect();
        (all, top)
    };

    // Fetch missing avatars for all chats in background
    for jid in all_chats {
        spawn_fetch_avatar(
            Arc::clone(&client),
            Arc::clone(&state),
            jid,
            false,
            false,
            coords.clone(),
            Arc::clone(&wake_ui),
        );
    }

    if top_chats.is_empty() {
        return;
    }

    {
        let mut guard = state.lock().unwrap();
        guard.sync_status = Some("Syncing media...".into());
        guard.bump();
    }
    (wake_ui)();

    for jid in top_chats {
        if !client.is_logged_in() {
            break;
        }
        ensure_chat_media(
            Arc::clone(&client),
            Arc::clone(&state),
            jid,
            false,
            15,
            coords.clone(),
            Arc::clone(&wake_ui),
        )
        .await;
    }

    {
        let mut guard = state.lock().unwrap();
        guard.sync_status = None;
        guard.bump();
    }
    (wake_ui)();
}

fn spawn_fetch_avatar(
    client: Arc<Client>,
    state: SharedState,
    jid_str: String,
    force: bool,
    is_own: bool,
    coords: MediaCoordinators,
    wake_ui: WakeUiFn,
) {
    let canon = AppState::canonical_jid(&jid_str);
    if AppState::is_ignored_chat(&canon) {
        return;
    }

    if !force {
        let already_have = {
            let guard = state.lock().unwrap();
            if is_own {
                guard.own_avatar_path.is_some()
            } else {
                guard.resolve_avatar(&canon).is_some()
            }
        };
        if already_have {
            return;
        }
        let mut attempted = coords.avatar_attempted.lock().unwrap();
        if !attempted.insert(canon.clone()) {
            return;
        }
    }

    tokio::spawn(async move {
        let Ok(_permit) = coords.avatar_sem.acquire().await else {
            return;
        };
        if !client.is_logged_in() {
            return;
        }

        let Some(jid) = parse_target_jid(&canon) else {
            return;
        };
        let target = if jid.is_group() {
            ProfilePictureTarget::Group(&jid)
        } else {
            ProfilePictureTarget::Contact(&jid)
        };

        let req = ProfilePictureRequest::new(target, ProfilePictureType::Preview);
        let lookup = match client.pictures().lookup(req).await {
            Ok(outcome) => outcome,
            Err(e) => {
                debug!("Profile picture lookup error for {canon}: {e}");
                return;
            }
        };

        let Some(pic) = lookup.into_found() else {
            return;
        };
        if pic.url.is_empty() {
            return;
        }

        match client.http_client().execute(HttpRequest::get(pic.url)).await {
            Ok(resp) if (200..300).contains(&resp.status_code) && !resp.body.is_empty() => {
                let dst = media_store::avatar_path_for_jid(&canon);
                if std::fs::write(&dst, &resp.body).is_ok() {
                    let path_str = dst.to_string_lossy().to_string();
                    {
                        let mut guard = state.lock().unwrap();
                        if is_own {
                            guard.own_avatar_path = Some(path_str.clone());
                        }
                        guard.set_avatar(&canon, path_str);
                    }
                    coords.request_save();
                    (wake_ui)();
                }
            }
            Ok(resp) => {
                debug!("Avatar HTTP {} for {canon}", resp.status_code);
            }
            Err(e) => {
                debug!("Avatar HTTP download error for {canon}: {e}");
            }
        }
    });
}

fn spawn_media_download(
    client: Arc<Client>,
    state: SharedState,
    item: PendingDownload,
    coords: MediaCoordinators,
    wake_ui: WakeUiFn,
) {
    tokio::spawn(async move {
        let Ok(_permit) = coords.download_sem.acquire().await else {
            return;
        };
        let limits = DownloadLimits::new(MAX_MEDIA_DOWNLOAD_BYTES, MAX_MEDIA_DOWNLOAD_BYTES);

        match item {
            PendingDownload::Audio {
                chat_jid,
                msg_id,
                mimetype,
                proto,
            } => {
                let dst = media_store::audio_path_for_msg(&msg_id, &mimetype);
                if dst.exists() {
                    let p = dst.to_string_lossy().to_string();
                    state
                        .lock()
                        .unwrap()
                        .update_message_media_path(&chat_jid, &msg_id, Some(p));
                    (wake_ui)();
                    return;
                }
                match client.download(&proto, limits).await {
                    Ok(bytes) if !bytes.is_empty() && std::fs::write(&dst, &bytes).is_ok() => {
                        let p = dst.to_string_lossy().to_string();
                        state
                            .lock()
                            .unwrap()
                            .update_message_media_path(&chat_jid, &msg_id, Some(p));
                        coords.request_save();
                    }
                    _ => {
                        state
                            .lock()
                            .unwrap()
                            .update_message_media_path(&chat_jid, &msg_id, None);
                    }
                }
                (wake_ui)();
            }
            PendingDownload::Sticker {
                chat_jid,
                msg_id,
                proto,
            } => {
                let dst = media_store::sticker_path_for_msg(&msg_id);
                if dst.exists() {
                    let p = dst.to_string_lossy().to_string();
                    {
                        let mut guard = state.lock().unwrap();
                        guard.update_message_media_path(&chat_jid, &msg_id, Some(p.clone()));
                        guard.record_recent_sticker(p);
                    }
                    (wake_ui)();
                    return;
                }
                match client.download(&proto, limits).await {
                    Ok(bytes) if !bytes.is_empty() && std::fs::write(&dst, &bytes).is_ok() => {
                        let p = dst.to_string_lossy().to_string();
                        {
                            let mut guard = state.lock().unwrap();
                            guard.update_message_media_path(&chat_jid, &msg_id, Some(p.clone()));
                            guard.record_recent_sticker(p);
                        }
                        coords.request_save();
                    }
                    _ => {
                        state
                            .lock()
                            .unwrap()
                            .update_message_media_path(&chat_jid, &msg_id, None);
                    }
                }
                (wake_ui)();
            }
            PendingDownload::Image {
                chat_jid,
                msg_id,
                mimetype,
                proto,
            } => {
                let dst = media_store::image_path_for_msg(&msg_id, &mimetype);
                if dst.exists() {
                    let p = dst.to_string_lossy().to_string();
                    state
                        .lock()
                        .unwrap()
                        .update_message_media_path(&chat_jid, &msg_id, Some(p));
                    (wake_ui)();
                    return;
                }
                match client.download(&proto, limits).await {
                    Ok(bytes) if !bytes.is_empty() && std::fs::write(&dst, &bytes).is_ok() => {
                        let p = dst.to_string_lossy().to_string();
                        state
                            .lock()
                            .unwrap()
                            .update_message_media_path(&chat_jid, &msg_id, Some(p));
                        coords.request_save();
                    }
                    _ => {
                        state
                            .lock()
                            .unwrap()
                            .update_message_media_path(&chat_jid, &msg_id, None);
                    }
                }
                (wake_ui)();
            }
            PendingDownload::PhoneSticker {
                slug,
                meta,
                is_favorite,
            } => {
                let dst = media_store::sticker_path_for_msg(&slug);
                if dst.exists() {
                    let p = dst.to_string_lossy().to_string();
                    {
                        let mut guard = state.lock().unwrap();
                        guard.record_recent_sticker(p.clone());
                        if is_favorite {
                            guard.add_favorite_sticker(p);
                        }
                    }
                    (wake_ui)();
                    return;
                }
                let Ok(params) = DownloadParams::encrypted(
                    meta.direct_path,
                    &meta.media_key,
                    &meta.file_sha256,
                    &meta.file_enc_sha256,
                    meta.file_length,
                    MediaType::Sticker,
                ) else {
                    return;
                };
                if let Ok(bytes) = client.download(&params, limits).await {
                    if !bytes.is_empty() && std::fs::write(&dst, &bytes).is_ok() {
                        let p = dst.to_string_lossy().to_string();
                        {
                            let mut guard = state.lock().unwrap();
                            guard.record_recent_sticker(p.clone());
                            if is_favorite {
                                guard.add_favorite_sticker(p);
                            }
                        }
                        coords.request_save();
                        (wake_ui)();
                    }
                }
            }
        }
    });
}

async fn request_pair_code(
    client: Arc<Client>,
    state: SharedState,
    phone_number: String,
    wake_ui: WakeUiFn,
) {
    let digits: String = phone_number
        .chars()
        .filter(|c| c.is_ascii_digit())
        .collect();

    if digits.len() < 7 {
        let mut guard = state.lock().unwrap();
        if let ConnectionState::Pairing(p) = &mut guard.connection {
            p.pair_code_loading = false;
            p.pair_code_error = Some(
                "Enter a full international phone number with country code (e.g. 31612345678)."
                    .into(),
            );
            guard.bump();
        }
        (wake_ui)();
        return;
    }

    {
        let mut guard = state.lock().unwrap();
        let pairing = match &mut guard.connection {
            ConnectionState::Pairing(p) => p,
            _ => {
                guard.connection = ConnectionState::Pairing(PairingState::default());
                match &mut guard.connection {
                    ConnectionState::Pairing(p) => p,
                    _ => unreachable!(),
                }
            }
        };
        pairing.pair_code_loading = true;
        pairing.pair_code_error = None;
        pairing.pair_code_phone = Some(digits.clone());
        guard.bump();
    }
    (wake_ui)();

    client.cancel_pair_code().await;

    let options = PairCodeOptions {
        phone_number: digits.clone(),
        show_push_notification: true,
        ..Default::default()
    };

    match client.pair_with_code(options).await {
        Ok(code) => {
            info!("Generated pair code for +{digits}");
            let mut guard = state.lock().unwrap();
            if let ConnectionState::Pairing(p) = &mut guard.connection {
                p.pair_code = Some(code);
                p.pair_code_loading = false;
                p.pair_code_error = None;
                p.status_note = Some("Enter this code on your phone to link.".into());
                guard.bump();
            }
        }
        Err(e) => {
            warn!("Pair code request failed: {e}");
            let mut guard = state.lock().unwrap();
            if let ConnectionState::Pairing(p) = &mut guard.connection {
                p.pair_code_loading = false;
                p.pair_code_error = Some(format!("Pairing code failed: {e}"));
                guard.bump();
            }
        }
    }
    (wake_ui)();
}

#[allow(clippy::too_many_arguments)]
async fn send_text_message(
    client: Arc<Client>,
    state: SharedState,
    coords: MediaCoordinators,
    chat_jid_str: String,
    text: String,
    mentions: Vec<(String, String)>,
    wake_ui: WakeUiFn,
    update_tray: UpdateTrayFn,
) {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return;
    }

    let Some(jid) = parse_target_jid(&chat_jid_str) else {
        let mut guard = state.lock().unwrap();
        guard.last_error_banner = Some(format!("Invalid recipient JID: {chat_jid_str}"));
        guard.bump();
        (wake_ui)();
        return;
    };

    // Convert any `@DisplayName` mentions into WhatsApp wire `@<user_digits>` + ContextInfo.mentioned_jid
    let mut wire_text = trimmed.to_string();
    let mut mentioned_jids: Vec<String> = Vec::new();
    for (display_name, target_jid) in &mentions {
        let needle = format!("@{display_name}");
        if wire_text.contains(&needle) {
            let user_part = target_jid.split('@').next().unwrap_or(target_jid);
            wire_text = wire_text.replace(&needle, &format!("@{user_part}"));
            if !mentioned_jids.contains(target_jid) {
                mentioned_jids.push(target_jid.clone());
            }
        }
    }

    let canon = AppState::canonical_jid(&jid.to_string());
    let now_ts = chrono::Utc::now().timestamp();
    let temp_id = format!(
        "local-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(now_ts)
    );

    {
        let mut guard = state.lock().unwrap();
        guard.last_error_banner = None;
        guard.upsert_message(
            ChatMessage {
                id: temp_id.clone(),
                chat_jid: canon.clone(),
                sender_jid: "me".into(),
                sender_name: "You".into(),
                from_me: true,
                text: wire_text.clone(),
                timestamp: now_ts,
                status: MessageStatus::Sending,
                media: MessageMedia::None,
            },
            false,
        );
    }
    (wake_ui)();

    let send_res = if mentioned_jids.is_empty() {
        client.send_text(jid, wire_text).await
    } else {
        let mut ctx_info = wa::ContextInfo::default();
        ctx_info.mentioned_jid = mentioned_jids;
        let wa_msg = wa::Message::text_with_context(wire_text, ctx_info);
        client.send_message(jid, wa_msg).await
    };

    match send_res {
        Ok(res) => {
            let real_id = res.message_id.as_str().to_string();
            state.lock().unwrap().replace_optimistic_message(
                &canon,
                &temp_id,
                Some(real_id),
                MessageStatus::Sent,
            );
            coords.request_save();
        }
        Err(e) => {
            error!("Failed to send message to {canon}: {e}");
            let mut guard = state.lock().unwrap();
            guard.replace_optimistic_message(&canon, &temp_id, None, MessageStatus::Failed);
            guard.last_error_banner = Some(format!("Failed to send message: {e}"));
            guard.bump();
        }
    }
    (wake_ui)();
    (update_tray)();
}

#[allow(clippy::too_many_arguments)]
async fn send_voice_note(
    client: Arc<Client>,
    state: SharedState,
    coords: MediaCoordinators,
    chat_jid_str: String,
    ogg_path: String,
    ogg_bytes: Vec<u8>,
    duration_secs: u32,
    waveform: Vec<u8>,
    ptt: bool,
    wake_ui: WakeUiFn,
    update_tray: UpdateTrayFn,
) {
    let Some(jid) = parse_target_jid(&chat_jid_str) else {
        return;
    };
    let canon = AppState::canonical_jid(&jid.to_string());
    let now_ts = chrono::Utc::now().timestamp();
    let temp_id = format!(
        "local-aud-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(now_ts)
    );
    let preview = if ptt {
        format!("Voice message ({})", audio::format_duration(duration_secs))
    } else {
        format!("Audio ({})", audio::format_duration(duration_secs))
    };

    {
        let mut guard = state.lock().unwrap();
        guard.last_error_banner = None;
        guard.upsert_message(
            ChatMessage {
                id: temp_id.clone(),
                chat_jid: canon.clone(),
                sender_jid: "me".into(),
                sender_name: "You".into(),
                from_me: true,
                text: preview,
                timestamp: now_ts,
                status: MessageStatus::Sending,
                media: MessageMedia::Audio {
                    ptt,
                    duration_secs,
                    waveform: waveform.clone(),
                    local_path: Some(ogg_path),
                    mimetype: "audio/ogg; codecs=opus".into(),
                    download: None,
                    downloading: false,
                },
            },
            false,
        );
    }
    (wake_ui)();

    let upload = match client
        .upload(ogg_bytes, MediaType::Audio, UploadOptions::new())
        .await
    {
        Ok(u) => u,
        Err(e) => {
            error!("Failed to upload audio: {e}");
            let mut guard = state.lock().unwrap();
            guard.replace_optimistic_message(&canon, &temp_id, None, MessageStatus::Failed);
            guard.last_error_banner = Some(format!("Audio upload failed: {e}"));
            guard.bump();
            (wake_ui)();
            return;
        }
    };

    let wa_msg = media::audio_message(
        upload,
        AudioOptions::default()
            .with_mimetype("audio/ogg; codecs=opus")
            .with_duration_seconds(duration_secs)
            .with_ptt(ptt)
            .with_waveform(waveform),
    );

    match client.send_message(jid, wa_msg).await {
        Ok(res) => {
            let real_id = res.message_id.as_str().to_string();
            state.lock().unwrap().replace_optimistic_message(
                &canon,
                &temp_id,
                Some(real_id),
                MessageStatus::Sent,
            );
            coords.request_save();
        }
        Err(e) => {
            error!("Failed to send audio message: {e}");
            let mut guard = state.lock().unwrap();
            guard.replace_optimistic_message(&canon, &temp_id, None, MessageStatus::Failed);
            guard.last_error_banner = Some(format!("Failed to send voice note: {e}"));
            guard.bump();
        }
    }
    (wake_ui)();
    (update_tray)();
}

async fn send_audio_file(
    client: Arc<Client>,
    state: SharedState,
    coords: MediaCoordinators,
    chat_jid: String,
    file_path: String,
    wake_ui: WakeUiFn,
    update_tray: UpdateTrayFn,
) {
    let src = PathBuf::from(&file_path);
    let prepared = tokio::task::spawn_blocking(move || audio::prepare_audio_file_for_send(&src))
        .await
        .ok()
        .and_then(|r| match r {
            Ok(v) => Some(v),
            Err(e) => {
                warn!("Audio transcode failed: {e}");
                None
            }
        });

    let Some(note) = prepared else {
        let mut guard = state.lock().unwrap();
        guard.last_error_banner = Some("Could not encode selected audio file.".into());
        guard.bump();
        (wake_ui)();
        return;
    };

    send_voice_note(
        client,
        state,
        coords,
        chat_jid,
        note.ogg_path.to_string_lossy().to_string(),
        note.ogg_bytes,
        note.duration_secs,
        note.waveform,
        false,
        wake_ui,
        update_tray,
    )
    .await;
}

async fn send_sticker(
    client: Arc<Client>,
    state: SharedState,
    coords: MediaCoordinators,
    chat_jid_str: String,
    file_path: String,
    wake_ui: WakeUiFn,
    update_tray: UpdateTrayFn,
) {
    let Some(jid) = parse_target_jid(&chat_jid_str) else {
        return;
    };
    let canon = AppState::canonical_jid(&jid.to_string());
    let src = PathBuf::from(&file_path);

    let prepared = tokio::task::spawn_blocking(move || media_store::prepare_sticker_webp(&src))
        .await
        .ok();

    let (webp_bytes, width, height) = match prepared {
        Some(Ok(v)) => v,
        Some(Err(e)) => {
            let mut guard = state.lock().unwrap();
            guard.last_error_banner = Some(e);
            guard.bump();
            (wake_ui)();
            return;
        }
        None => return,
    };

    let now_ts = chrono::Utc::now().timestamp();
    let temp_id = format!(
        "local-stk-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(now_ts)
    );
    let saved_path = media_store::sticker_path_for_msg(&temp_id);
    let _ = std::fs::write(&saved_path, &webp_bytes);
    let saved_path_str = saved_path.to_string_lossy().to_string();

    {
        let mut guard = state.lock().unwrap();
        guard.last_error_banner = None;
        guard.record_recent_sticker(saved_path_str.clone());
        guard.upsert_message(
            ChatMessage {
                id: temp_id.clone(),
                chat_jid: canon.clone(),
                sender_jid: "me".into(),
                sender_name: "You".into(),
                from_me: true,
                text: "Sticker".into(),
                timestamp: now_ts,
                status: MessageStatus::Sending,
                media: MessageMedia::Sticker {
                    local_path: Some(saved_path_str),
                    is_animated: false,
                    width,
                    height,
                    download: None,
                    downloading: false,
                },
            },
            false,
        );
    }
    (wake_ui)();

    let upload = match client
        .upload(webp_bytes, MediaType::Sticker, UploadOptions::new())
        .await
    {
        Ok(u) => u,
        Err(e) => {
            error!("Failed to upload sticker: {e}");
            let mut guard = state.lock().unwrap();
            guard.replace_optimistic_message(&canon, &temp_id, None, MessageStatus::Failed);
            guard.last_error_banner = Some(format!("Sticker upload failed: {e}"));
            guard.bump();
            (wake_ui)();
            return;
        }
    };

    let mut wa_msg = wa::Message::default();
    let mut stk = wa::message::StickerMessage::default();
    stk.url = Some(upload.url);
    stk.direct_path = Some(upload.direct_path);
    stk.media_key = Some(upload.media_key.to_vec());
    stk.file_sha256 = Some(upload.file_sha256.to_vec());
    stk.file_enc_sha256 = Some(upload.file_enc_sha256.to_vec());
    stk.file_length = Some(upload.file_length);
    stk.media_key_timestamp = Some(upload.media_key_timestamp);
    stk.mimetype = Some("image/webp".to_string());
    stk.width = Some(width);
    stk.height = Some(height);
    stk.is_animated = Some(false);
    wa_msg.sticker_message = whatsapp_rust::waproto::protobuf::MessageField::some(stk);

    match client.send_message(jid, wa_msg).await {
        Ok(res) => {
            let real_id = res.message_id.as_str().to_string();
            state.lock().unwrap().replace_optimistic_message(
                &canon,
                &temp_id,
                Some(real_id),
                MessageStatus::Sent,
            );
            coords.request_save();
        }
        Err(e) => {
            error!("Failed to send sticker: {e}");
            let mut guard = state.lock().unwrap();
            guard.replace_optimistic_message(&canon, &temp_id, None, MessageStatus::Failed);
            guard.last_error_banner = Some(format!("Failed to send sticker: {e}"));
            guard.bump();
        }
    }
    (wake_ui)();
    (update_tray)();
}

async fn send_image_file(
    client: Arc<Client>,
    state: SharedState,
    coords: MediaCoordinators,
    chat_jid_str: String,
    file_path: String,
    wake_ui: WakeUiFn,
    update_tray: UpdateTrayFn,
) {
    let Some(jid) = parse_target_jid(&chat_jid_str) else {
        return;
    };
    let canon = AppState::canonical_jid(&jid.to_string());
    let src = PathBuf::from(&file_path);

    let bytes = match std::fs::read(&src) {
        Ok(b) => b,
        Err(e) => {
            let mut guard = state.lock().unwrap();
            guard.last_error_banner = Some(format!("Could not read photo: {e}"));
            guard.bump();
            (wake_ui)();
            return;
        }
    };

    let ext = src
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("jpg")
        .to_ascii_lowercase();
    let mimetype = match ext.as_str() {
        "png" => "image/png",
        "webp" => "image/webp",
        "gif" => "image/gif",
        _ => "image/jpeg",
    };

    let now_ts = chrono::Utc::now().timestamp();
    let temp_id = format!(
        "local-img-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(now_ts)
    );
    let dst = media_store::image_path_for_msg(&temp_id, mimetype);
    let _ = std::fs::write(&dst, &bytes);
    let dst_str = dst.to_string_lossy().to_string();

    {
        let mut guard = state.lock().unwrap();
        guard.last_error_banner = None;
        guard.upsert_message(
            ChatMessage {
                id: temp_id.clone(),
                chat_jid: canon.clone(),
                sender_jid: "me".into(),
                sender_name: "You".into(),
                from_me: true,
                text: "Photo".into(),
                timestamp: now_ts,
                status: MessageStatus::Sending,
                media: MessageMedia::Image {
                    local_path: Some(dst_str),
                    download: None,
                    downloading: false,
                },
            },
            false,
        );
    }
    (wake_ui)();

    let upload = match client
        .upload(bytes, MediaType::Image, UploadOptions::new())
        .await
    {
        Ok(u) => u,
        Err(e) => {
            error!("Failed to upload image: {e}");
            let mut guard = state.lock().unwrap();
            guard.replace_optimistic_message(&canon, &temp_id, None, MessageStatus::Failed);
            guard.last_error_banner = Some(format!("Photo upload failed: {e}"));
            guard.bump();
            (wake_ui)();
            return;
        }
    };

    let wa_msg = media::image_message(upload, ImageOptions::default().with_mimetype(mimetype));

    match client.send_message(jid, wa_msg).await {
        Ok(res) => {
            let real_id = res.message_id.as_str().to_string();
            state.lock().unwrap().replace_optimistic_message(
                &canon,
                &temp_id,
                Some(real_id),
                MessageStatus::Sent,
            );
            coords.request_save();
        }
        Err(e) => {
            error!("Failed to send photo: {e}");
            let mut guard = state.lock().unwrap();
            guard.replace_optimistic_message(&canon, &temp_id, None, MessageStatus::Failed);
            guard.last_error_banner = Some(format!("Failed to send photo: {e}"));
            guard.bump();
        }
    }
    (wake_ui)();
    (update_tray)();
}

async fn mark_read_remote(
    client: Arc<Client>,
    chat_jid_str: String,
    messages: Vec<(String, String)>,
) {
    if messages.is_empty() || !client.is_logged_in() {
        return;
    }
    let Some(chat_jid) = parse_target_jid(&chat_jid_str) else {
        return;
    };

    if chat_jid.is_group() {
        let mut by_sender: std::collections::HashMap<String, Vec<String>> =
            std::collections::HashMap::new();
        for (id, sender) in messages {
            by_sender.entry(sender).or_default().push(id);
        }
        for (sender_str, ids) in by_sender {
            let sender_jid = parse_target_jid(&sender_str);
            let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
            let _ = client
                .mark_as_read(&chat_jid, sender_jid.as_ref(), &refs)
                .await;
        }
    } else {
        let refs: Vec<&str> = messages.iter().map(|(id, _)| id.as_str()).collect();
        let _ = client.mark_as_read(&chat_jid, None, &refs).await;
    }
}

pub fn parse_target_jid(input: &str) -> Option<Jid> {
    let trimmed = input.trim();
    if trimmed.contains('@') {
        trimmed.parse::<Jid>().ok()
    } else {
        let digits: String = trimmed.chars().filter(|c| c.is_ascii_digit()).collect();
        if digits.len() >= 6 {
            Some(Jid::pn(digits))
        } else {
            None
        }
    }
}

async fn handle_event(
    event: Arc<Event>,
    client: Arc<Client>,
    state: SharedState,
    wake_ui: WakeUiFn,
    update_tray: UpdateTrayFn,
    coords: MediaCoordinators,
    calls: CallManager,
) {
    match &*event {
        Event::PairingQrCode(qr) => {
            info!("Received new pairing QR code (timeout {:?})", qr.timeout);
            {
                let mut guard = state.lock().unwrap();
                let mut pairing = match &guard.connection {
                    ConnectionState::Pairing(existing) => existing.clone(),
                    _ => PairingState::default(),
                };
                pairing.qr_code = Some(qr.code.clone());
                pairing.qr_received_at = Some(Instant::now());
                pairing.qr_timeout = qr.timeout;
                pairing.status_note = Some("Scan this QR code with WhatsApp on your phone.".into());
                guard.connection = ConnectionState::Pairing(pairing);
                guard.bump();
            }
            (wake_ui)();
            (update_tray)();
        }
        Event::PairingCode(pc) => {
            info!("Received pairing code event");
            {
                let mut guard = state.lock().unwrap();
                let mut pairing = match &guard.connection {
                    ConnectionState::Pairing(existing) => existing.clone(),
                    _ => PairingState::default(),
                };
                pairing.pair_code = Some(pc.code.clone());
                pairing.pair_code_loading = false;
                pairing.pair_code_error = None;
                guard.connection = ConnectionState::Pairing(pairing);
                guard.bump();
            }
            (wake_ui)();
        }
        Event::PairingCodeError(err) => {
            warn!("Pairing code error: {err:?}");
            {
                let mut guard = state.lock().unwrap();
                if let ConnectionState::Pairing(p) = &mut guard.connection {
                    p.pair_code_loading = false;
                    p.pair_code_error = Some(format!("Pairing code error: {err:?}"));
                    guard.bump();
                }
            }
            (wake_ui)();
        }
        Event::PairingQrCodesExhausted(_) => {
            info!("Pairing QR codes exhausted");
            {
                let mut guard = state.lock().unwrap();
                if let ConnectionState::Pairing(p) = &mut guard.connection {
                    p.status_note = Some("QR timed out. Click 'Refresh QR' to try again.".into());
                    guard.bump();
                }
            }
            (wake_ui)();
        }
        Event::PairSuccess(info_ev) => {
            info!("Pairing succeeded! id={}", info_ev.id);
            {
                let mut guard = state.lock().unwrap();
                let phone = Some(info_ev.id.user.to_string());
                guard.connection = ConnectionState::Connected {
                    push_name: client.push_name(),
                    phone,
                };
                guard.last_error_banner = None;
                guard.bump();
            }
            (wake_ui)();
            (update_tray)();
        }
        Event::PairError(err) => {
            error!("Pairing error: {}", err.error);
            {
                let mut guard = state.lock().unwrap();
                if let ConnectionState::Pairing(p) = &mut guard.connection {
                    p.status_note = Some(format!("Pairing failed: {}", err.error));
                }
                guard.last_error_banner = Some(format!("Pairing failed: {}", err.error));
                guard.bump();
            }
            (wake_ui)();
        }
        Event::Connected(_) => {
            let push_name = client.push_name();
            let own_pn = client.pn();
            let own_lid = client.lid();
            let phone = own_pn.as_ref().map(|j| j.user.to_string());
            let lid_user = own_lid.as_ref().map(|j| j.user.to_string());
            info!("Connected to WhatsApp as '{push_name}'");
            let active_chat = {
                let mut guard = state.lock().unwrap();
                guard.own_phone = phone.clone();
                guard.own_lid = lid_user;
                guard.connection = ConnectionState::Connected { push_name, phone };
                guard.last_error_banner = None;
                guard.bump();
                guard.active_chat.clone()
            };
            (wake_ui)();
            (update_tray)();

            if let Some(pn_jid) = own_pn {
                spawn_fetch_avatar(
                    Arc::clone(&client),
                    Arc::clone(&state),
                    pn_jid.to_string(),
                    false,
                    true,
                    coords.clone(),
                    Arc::clone(&wake_ui),
                );
            }

            if let Some(chat_jid) = active_chat {
                let c = Arc::clone(&client);
                let st = Arc::clone(&state);
                let co = coords.clone();
                let wake = Arc::clone(&wake_ui);
                tokio::spawn(async move {
                    ensure_chat_media(c, st, chat_jid, false, 30, co, wake).await;
                });
            }

            // Automatically sync avatars, stickers, photos & voice notes across recent chats
            {
                let c = Arc::clone(&client);
                let st = Arc::clone(&state);
                let co = coords.clone();
                let wake = Arc::clone(&wake_ui);
                tokio::spawn(async move {
                    auto_sync_recent_chats(c, st, co, wake).await;
                });
            }
        }
        Event::Disconnected(_) => {
            info!("Disconnected from WhatsApp");
            {
                let mut guard = state.lock().unwrap();
                if matches!(guard.connection, ConnectionState::Connected { .. }) {
                    guard.connection = ConnectionState::Reconnecting {
                        reason: "Connection lost, reconnecting...".into(),
                    };
                    guard.bump();
                }
            }
            (wake_ui)();
            (update_tray)();
        }
        Event::LoggedOut(info_ev) => {
            warn!("Logged out from WhatsApp: {:?}", info_ev.reason);
            calls.stop_audio();
            {
                let mut guard = state.lock().unwrap();
                guard.connection = ConnectionState::LoggedOut {
                    reason: format!("{:?}", info_ev.reason),
                };
                guard.active_call = None;
                guard.bump();
            }
            (wake_ui)();
            (update_tray)();
        }
        Event::IncomingCall(inc) => {
            if inc.call_ended || inc.offline {
                return;
            }
            match &inc.action {
                CallAction::Offer {
                    call_id,
                    is_video,
                    call_creator,
                    ..
                } => {
                    let caller_jid = AppState::canonical_jid(&call_creator.to_string());
                    let caller_name = {
                        let guard = state.lock().unwrap();
                        guard
                            .chats
                            .get(&caller_jid)
                            .map(|c| c.name.clone())
                            .filter(|n| !n.is_empty())
                            .or_else(|| inc.notify.clone().filter(|s| !s.is_empty()))
                            .unwrap_or_else(|| guard.resolve_name(&caller_jid))
                    };
                    info!("Incoming WhatsApp call {call_id} from {caller_name}");
                    *calls.pending_incoming.lock().unwrap() = Some((**inc).clone());
                    {
                        let mut guard = state.lock().unwrap();
                        guard.active_call = Some(ActiveCallInfo {
                            call_id: call_id.clone(),
                            peer_jid: caller_jid,
                            peer_name: caller_name.clone(),
                            phase: CallUiPhase::IncomingRinging,
                            started_at: Instant::now(),
                            connected_at: None,
                            muted: false,
                            status_note: Some(if *is_video {
                                "Incoming video call (audio answer)".into()
                            } else {
                                "Incoming WhatsApp voice call".into()
                            }),
                            audio_ctrl: None,
                        });
                        guard.bump();
                    }
                    (wake_ui)();
                    spawn_desktop_notification(
                        format!("Incoming call: {caller_name}"),
                        "Open WhatsApp to answer or decline.".into(),
                    );
                }
                CallAction::Terminate { call_id, .. } => {
                    let matches_pending = calls
                        .pending_incoming
                        .lock()
                        .unwrap()
                        .as_ref()
                        .map(|p| matches!(&p.action, CallAction::Offer { call_id: id, .. } if id == call_id))
                        .unwrap_or(false);
                    if matches_pending {
                        *calls.pending_incoming.lock().unwrap() = None;
                        let mut guard = state.lock().unwrap();
                        if guard
                            .active_call
                            .as_ref()
                            .map(|ac| &ac.call_id == call_id)
                            .unwrap_or(false)
                        {
                            guard.active_call = None;
                            guard.bump();
                        }
                        (wake_ui)();
                    }
                }
                _ => {}
            }
        }
        Event::MissedCall(_) | Event::CallEndedElsewhere(_) => {
            *calls.pending_incoming.lock().unwrap() = None;
            let mut guard = state.lock().unwrap();
            if guard
                .active_call
                .as_ref()
                .map(|ac| ac.phase == CallUiPhase::IncomingRinging)
                .unwrap_or(false)
            {
                guard.active_call = None;
                guard.bump();
                (wake_ui)();
            }
        }
        Event::PictureUpdate(pu) => {
            spawn_fetch_avatar(
                Arc::clone(&client),
                Arc::clone(&state),
                pu.jid.to_string(),
                true,
                false,
                coords.clone(),
                Arc::clone(&wake_ui),
            );
        }
        Event::Messages(batch) => {
            let mut notifications: Vec<(String, String)> = Vec::new();
            let mut pending_downloads: Vec<PendingDownload> = Vec::new();
            let mut avatar_jids: Vec<String> = Vec::new();
            let mut any_added = false;

            {
                let mut guard = state.lock().unwrap();
                for inbound in batch.messages.iter() {
                    let chat_jid = AppState::canonical_jid(&inbound.info.source.chat.to_string());
                    if AppState::is_ignored_chat(&chat_jid) {
                        continue;
                    }
                    let id = inbound.info.id.as_str().to_string();
                    let Some((text, media, dl)) =
                        extract_message_content(&inbound.message, &chat_jid, &id)
                    else {
                        continue;
                    };

                    if let Some(d) = dl {
                        pending_downloads.push(d);
                    }
                    if guard.resolve_avatar(&chat_jid).is_none() {
                        avatar_jids.push(chat_jid.clone());
                    }

                    let sender_jid =
                        AppState::canonical_jid(&inbound.info.source.sender.to_string());
                    if chat_jid.ends_with("@g.us") && guard.resolve_avatar(&sender_jid).is_none() {
                        avatar_jids.push(sender_jid.clone());
                    }

                    let push_name = inbound.info.push_name.to_string();
                    let from_me = inbound.info.source.is_from_me;
                    let ts = inbound.info.timestamp.as_secs();

                    let is_live = batch.origin == BatchOrigin::Live;
                    let already_exists = guard
                        .chats
                        .get(&chat_jid)
                        .map(|c| c.messages.iter().any(|m| m.id == id))
                        .unwrap_or(false);
                    let should_notify = is_live
                        && !already_exists
                        && !from_me
                        && guard.notifications_enabled
                        && (!guard.window_visible
                            || guard.active_chat.as_deref() != Some(chat_jid.as_str()));

                    let msg = ChatMessage {
                        id,
                        chat_jid: chat_jid.clone(),
                        sender_jid: sender_jid.clone(),
                        sender_name: push_name.clone(),
                        from_me,
                        text: text.clone(),
                        timestamp: ts,
                        status: if from_me {
                            MessageStatus::Sent
                        } else {
                            MessageStatus::Delivered
                        },
                        media,
                    };

                    guard.upsert_message(msg, is_live);
                    any_added = true;

                    if should_notify {
                        let chat_title = guard
                            .chats
                            .get(&chat_jid)
                            .map(|c| c.name.clone())
                            .unwrap_or_else(|| guard.resolve_name(&chat_jid));
                        let body = if chat_jid.ends_with("@g.us") && !push_name.is_empty() {
                            format!("{push_name}: {text}")
                        } else {
                            text
                        };
                        notifications.push((chat_title, body));
                    }
                }
            }

            for dl in pending_downloads {
                spawn_media_download(
                    Arc::clone(&client),
                    Arc::clone(&state),
                    dl,
                    coords.clone(),
                    Arc::clone(&wake_ui),
                );
            }

            for jid in avatar_jids {
                spawn_fetch_avatar(
                    Arc::clone(&client),
                    Arc::clone(&state),
                    jid,
                    false,
                    false,
                    coords.clone(),
                    Arc::clone(&wake_ui),
                );
            }

            if any_added {
                coords.request_save();
                (wake_ui)();
                (update_tray)();
            }

            for (title, body) in notifications {
                spawn_desktop_notification(title, body);
            }
        }
        Event::HistorySync(lazy) => {
            let lazy_owned = (**lazy).clone();
            let st = Arc::clone(&state);
            let wake = Arc::clone(&wake_ui);
            let tray = Arc::clone(&update_tray);
            let cl = Arc::clone(&client);
            let co = coords.clone();

            let res = tokio::task::spawn_blocking(move || {
                let Some(sync) = lazy_owned.get() else {
                    return (Vec::new(), Vec::new());
                };
                info!(
                    "Processing HistorySync: {} conversations, {} pushnames, {} recent + {} fav stickers",
                    sync.conversations.len(),
                    sync.pushnames.len(),
                    sync.recent_stickers.len(),
                    sync.favorite_stickers.len()
                );

                let mut downloads: Vec<PendingDownload> = Vec::new();
                let mut chat_jids: Vec<String> = Vec::new();

                // Harvest phone's Favorite & Recent stickers!
                for (i, (is_fav, stk)) in sync
                    .favorite_stickers
                    .iter()
                    .map(|s| (true, s))
                    .chain(sync.recent_stickers.iter().map(|s| (false, s)))
                    .take(60)
                    .enumerate()
                {
                    if let Some(meta) = extract_download_meta(
                        stk.direct_path.as_deref(),
                        stk.media_key.as_deref(),
                        stk.file_sha256.as_deref(),
                        stk.file_enc_sha256.as_deref(),
                        stk.file_length,
                    ) {
                        let slug = stk
                            .image_hash
                            .as_deref()
                            .filter(|s| !s.is_empty())
                            .map(|h| format!("phone_{h}"))
                            .unwrap_or_else(|| format!("phone_stk_{i}"));
                        downloads.push(PendingDownload::PhoneSticker {
                            slug,
                            meta,
                            is_favorite: is_fav,
                        });
                    }
                }

                {
                    let mut guard = st.lock().unwrap();

                    for mapping in &sync.phone_number_to_lid_mappings {
                        if let (Some(lid), Some(pn)) = (&mapping.lid_jid, &mapping.pn_jid) {
                            let lid_user = lid.split('@').next().unwrap_or(lid);
                            let pn_user = pn.split('@').next().unwrap_or(pn);
                            if !lid_user.is_empty() && !pn_user.is_empty() {
                                guard
                                    .lid_to_pn
                                    .insert(lid_user.to_string(), pn_user.to_string());
                            }
                        }
                    }

                    for pn in &sync.pushnames {
                        if let (Some(id), Some(name)) = (&pn.id, &pn.pushname) {
                            guard.set_contact_name(id, name);
                        }
                    }

                    for conv in &sync.conversations {
                        let canon = AppState::canonical_jid(&conv.id);
                        if AppState::is_ignored_chat(&canon) {
                            continue;
                        }
                        chat_jids.push(canon.clone());
                        let conv_name = conv.name.as_deref();
                        let chat = guard.ensure_chat(&canon, conv_name);
                        if let Some(archived) = conv.archived {
                            chat.archived = archived;
                        }
                        if let Some(pinned) = conv.pinned {
                            chat.pinned = pinned > 0;
                        }
                        if let Some(unread) = conv.unread_count {
                            if chat.unread_count == 0 {
                                chat.unread_count = unread;
                            }
                        }
                        let conv_ts = conv
                            .conversation_timestamp
                            .or(conv.last_msg_timestamp)
                            .unwrap_or(0) as i64;
                        if conv_ts > chat.last_timestamp {
                            chat.last_timestamp = conv_ts;
                        }

                        let total_msgs = conv.messages.len();
                        for (idx, hmsg) in conv.messages.iter().enumerate() {
                            let Some(wmi) = hmsg.message.as_option() else {
                                continue;
                            };
                            let Some(wa_msg) = wmi.message.as_option() else {
                                continue;
                            };
                            let msg_id = wmi.key.id.clone().unwrap_or_default();
                            if msg_id.is_empty() {
                                continue;
                            }
                            let Some((text, mut media, dl)) =
                                extract_message_content(wa_msg, &canon, &msg_id)
                            else {
                                continue;
                            };

                            let is_recent_msg = total_msgs.saturating_sub(idx) <= 12;
                            if is_recent_msg && downloads.len() < 120 {
                                if let Some(d) = dl {
                                    downloads.push(d);
                                }
                            } else {
                                match &mut media {
                                    MessageMedia::Audio { downloading, .. }
                                    | MessageMedia::Sticker { downloading, .. }
                                    | MessageMedia::Image { downloading, .. } => {
                                        *downloading = false;
                                    }
                                    MessageMedia::None => {}
                                }
                            }

                            let from_me = wmi.key.from_me.unwrap_or(false);
                            let sender_jid = wmi
                                .participant
                                .clone()
                                .or_else(|| wmi.key.participant.clone())
                                .unwrap_or_else(|| {
                                    if from_me {
                                        "me".into()
                                    } else {
                                        canon.clone()
                                    }
                                });
                            let sender_name = wmi.push_name.clone().unwrap_or_default();
                            let ts = wmi.message_timestamp.unwrap_or(0) as i64;

                            guard.upsert_message(
                                ChatMessage {
                                    id: msg_id,
                                    chat_jid: canon.clone(),
                                    sender_jid,
                                    sender_name,
                                    from_me,
                                    text,
                                    timestamp: ts,
                                    status: MessageStatus::Read,
                                    media,
                                },
                                false,
                            );
                        }
                    }

                    guard.bump();
                }

                co.request_save();
                (wake)();
                (tray)();
                (chat_jids, downloads)
            })
            .await;

            if let Ok((jids, downloads)) = res {
                for jid in jids {
                    spawn_fetch_avatar(
                        Arc::clone(&cl),
                        Arc::clone(&state),
                        jid,
                        false,
                        false,
                        coords.clone(),
                        Arc::clone(&wake_ui),
                    );
                }
                for dl in downloads {
                    spawn_media_download(
                        Arc::clone(&cl),
                        Arc::clone(&state),
                        dl,
                        coords.clone(),
                        Arc::clone(&wake_ui),
                    );
                }
            }
        }
        Event::ContactUpdate(cu) => {
            let best_name = cu
                .action
                .full_name
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    cu.action
                        .first_name
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                });
            if let Some(name) = best_name {
                let mut guard = state.lock().unwrap();
                guard.set_contact_name(&cu.jid.to_string(), name);
                if let Some(lid) = &cu.action.lid_jid {
                    guard.set_contact_name(lid, name);
                }
                if let Some(pn) = &cu.action.pn_jid {
                    guard.set_contact_name(pn, name);
                }
                coords.request_save();
            }
            (wake_ui)();
        }
        Event::ChatPresence(cp) => {
            let chat_jid = AppState::canonical_jid(&cp.source.chat.to_string());
            let mut guard = state.lock().unwrap();
            if let Some(chat) = guard.chats.get_mut(&chat_jid) {
                match cp.state {
                    ChatActivity::Typing => {
                        chat.typing_until = Some(Instant::now() + Duration::from_secs(10));
                        chat.typing_label = Some("typing...".into());
                    }
                    ChatActivity::RecordingAudio => {
                        chat.typing_until = Some(Instant::now() + Duration::from_secs(10));
                        chat.typing_label = Some("recording audio...".into());
                    }
                    ChatActivity::Idle | _ => {
                        chat.typing_until = None;
                        chat.typing_label = None;
                    }
                }
                guard.bump();
            }
            (wake_ui)();
        }
        Event::Receipt(receipt) => {
            let new_status = match receipt.r#type {
                ReceiptType::Read => Some(MessageStatus::Read),
                ReceiptType::Delivered => Some(MessageStatus::Delivered),
                ReceiptType::Sent => Some(MessageStatus::Sent),
                _ => None,
            };
            if let Some(status) = new_status {
                let chat_jid = AppState::canonical_jid(&receipt.source.chat.to_string());
                let ids: Vec<String> = receipt
                    .message_ids
                    .iter()
                    .map(|id| id.as_str().to_string())
                    .collect();
                let mut guard = state.lock().unwrap();
                guard.update_receipt(&chat_jid, &ids, status);
            }
            (wake_ui)();
        }
        Event::PinUpdate(pin) => {
            let chat_jid = AppState::canonical_jid(&pin.jid.to_string());
            let mut guard = state.lock().unwrap();
            if let Some(chat) = guard.chats.get_mut(&chat_jid) {
                chat.pinned = pin.action.pinned.unwrap_or(false);
                guard.bump();
            }
            (wake_ui)();
        }
        Event::ArchiveUpdate(arch) => {
            let chat_jid = AppState::canonical_jid(&arch.jid.to_string());
            let mut guard = state.lock().unwrap();
            if let Some(chat) = guard.chats.get_mut(&chat_jid) {
                chat.archived = arch.action.archived.unwrap_or(false);
                guard.bump();
            }
            (wake_ui)();
            (update_tray)();
        }
        Event::ConnectFailure(cf) => {
            warn!("Connect failure: {cf:?}");
            let mut guard = state.lock().unwrap();
            guard.last_error_banner = Some(format!("Connection issue: {cf:?}"));
            guard.bump();
            (wake_ui)();
        }
        _ => {}
    }
}

fn extract_message_content(
    msg: &wa::Message,
    chat_jid: &str,
    msg_id: &str,
) -> Option<(String, MessageMedia, Option<PendingDownload>)> {
    if let Some(text) = msg.text_content() {
        let trimmed = text.trim();
        if !trimmed.is_empty() {
            return Some((trimmed.to_string(), MessageMedia::None, None));
        }
    }

    let base = msg.get_base_message();

    if let Some(aud) = base.audio_message.as_option() {
        let ptt = aud.ptt.unwrap_or(false);
        let duration_secs = aud.seconds.unwrap_or(0);
        let waveform = aud.waveform.clone().unwrap_or_default();
        let mimetype = aud
            .mimetype
            .clone()
            .unwrap_or_else(|| "audio/ogg; codecs=opus".into());
        let label = if ptt { "Voice message" } else { "Audio" };
        let preview = if duration_secs > 0 {
            format!("{label} ({})", audio::format_duration(duration_secs))
        } else {
            label.into()
        };
        let meta = extract_download_meta(
            aud.direct_path.as_deref(),
            aud.media_key.as_deref(),
            aud.file_sha256.as_deref(),
            aud.file_enc_sha256.as_deref(),
            aud.file_length,
        );
        let dst = media_store::audio_path_for_msg(msg_id, &mimetype);
        let (local_path, downloading, dl) = if dst.exists() {
            (Some(dst.to_string_lossy().to_string()), false, None)
        } else if aud.media_key.is_some() && (aud.direct_path.is_some() || aud.url.is_some()) {
            (
                None,
                true,
                Some(PendingDownload::Audio {
                    chat_jid: chat_jid.to_string(),
                    msg_id: msg_id.to_string(),
                    mimetype: mimetype.clone(),
                    proto: aud.clone(),
                }),
            )
        } else {
            (None, false, None)
        };
        return Some((
            preview,
            MessageMedia::Audio {
                ptt,
                duration_secs,
                waveform,
                local_path,
                mimetype,
                download: meta,
                downloading,
            },
            dl,
        ));
    }

    if let Some(stk) = base.sticker_message.as_option() {
        let is_animated = stk.is_animated.unwrap_or(false);
        let width = stk.width.unwrap_or(512);
        let height = stk.height.unwrap_or(512);
        let meta = extract_download_meta(
            stk.direct_path.as_deref(),
            stk.media_key.as_deref(),
            stk.file_sha256.as_deref(),
            stk.file_enc_sha256.as_deref(),
            stk.file_length,
        );
        let dst = media_store::sticker_path_for_msg(msg_id);
        let (local_path, downloading, dl) = if dst.exists() {
            (Some(dst.to_string_lossy().to_string()), false, None)
        } else if stk.media_key.is_some() && (stk.direct_path.is_some() || stk.url.is_some()) {
            (
                None,
                true,
                Some(PendingDownload::Sticker {
                    chat_jid: chat_jid.to_string(),
                    msg_id: msg_id.to_string(),
                    proto: stk.clone(),
                }),
            )
        } else {
            (None, false, None)
        };
        return Some((
            "Sticker".into(),
            MessageMedia::Sticker {
                local_path,
                is_animated,
                width,
                height,
                download: meta,
                downloading,
            },
            dl,
        ));
    }

    if let Some(img) = base.image_message.as_option() {
        let caption = img
            .caption
            .as_deref()
            .filter(|c| !c.trim().is_empty())
            .map(str::to_string);
        let preview = match &caption {
            Some(cap) => cap.clone(),
            None => "Photo".into(),
        };
        let mimetype = img
            .mimetype
            .clone()
            .unwrap_or_else(|| "image/jpeg".into());
        let meta = extract_download_meta(
            img.direct_path.as_deref(),
            img.media_key.as_deref(),
            img.file_sha256.as_deref(),
            img.file_enc_sha256.as_deref(),
            img.file_length,
        );
        let dst = media_store::image_path_for_msg(msg_id, &mimetype);
        let (local_path, downloading, dl) = if dst.exists() {
            (Some(dst.to_string_lossy().to_string()), false, None)
        } else if img.media_key.is_some() && (img.direct_path.is_some() || img.url.is_some()) {
            (
                None,
                true,
                Some(PendingDownload::Image {
                    chat_jid: chat_jid.to_string(),
                    msg_id: msg_id.to_string(),
                    mimetype,
                    proto: img.clone(),
                }),
            )
        } else {
            (None, false, None)
        };
        return Some((
            preview,
            MessageMedia::Image {
                local_path,
                download: meta,
                downloading,
            },
            dl,
        ));
    }

    if let Some(vid) = base.video_message.as_option() {
        let preview = match vid.caption.as_deref().filter(|c| !c.trim().is_empty()) {
            Some(cap) => format!("[Video] {cap}"),
            None => "[Video]".into(),
        };
        return Some((preview, MessageMedia::None, None));
    }
    if let Some(doc) = base.document_message.as_option() {
        let name = doc
            .file_name
            .as_deref()
            .or(doc.title.as_deref())
            .unwrap_or("Document");
        let preview = match doc.caption.as_deref().filter(|c| !c.trim().is_empty()) {
            Some(cap) => format!("[File: {name}] {cap}"),
            None => format!("[File: {name}]"),
        };
        return Some((preview, MessageMedia::None, None));
    }
    if let Some(loc) = base.location_message.as_option() {
        let name = loc.name.as_deref().unwrap_or("Location");
        return Some((format!("[Location: {name}]"), MessageMedia::None, None));
    }
    if let Some(contact) = base.contact_message.as_option() {
        let name = contact.display_name.as_deref().unwrap_or("Contact");
        return Some((format!("[Contact: {name}]"), MessageMedia::None, None));
    }
    if let Some(poll) = base.poll_creation_message.as_option() {
        let q = poll.name.as_deref().unwrap_or("Poll");
        return Some((format!("[Poll] {q}"), MessageMedia::None, None));
    }
    if let Some(react) = base.reaction_message.as_option() {
        if let Some(emoji) = react.text.as_deref().filter(|s| !s.is_empty()) {
            return Some((format!("Reacted {emoji}"), MessageMedia::None, None));
        }
    }

    None
}

fn extract_download_meta(
    direct_path: Option<&str>,
    media_key: Option<&[u8]>,
    file_sha256: Option<&[u8]>,
    file_enc_sha256: Option<&[u8]>,
    file_length: Option<u64>,
) -> Option<MediaDownloadMeta> {
    Some(MediaDownloadMeta {
        direct_path: direct_path?.to_string(),
        media_key: media_key?.to_vec(),
        file_sha256: file_sha256?.to_vec(),
        file_enc_sha256: file_enc_sha256?.to_vec(),
        file_length: file_length.unwrap_or(0),
    })
}

async fn ensure_chat_media(
    client: Arc<Client>,
    state: SharedState,
    chat_jid_str: String,
    force_retry: bool,
    max_pdo: usize,
    coords: MediaCoordinators,
    wake_ui: WakeUiFn,
) {
    if !client.is_logged_in() {
        return;
    }

    let canon = AppState::canonical_jid(&chat_jid_str);
    let Some(chat_jid) = parse_target_jid(&canon) else {
        return;
    };

    enum Work {
        DownloadFromMeta {
            msg_id: String,
            media_type: MediaType,
            dst: PathBuf,
            is_sticker: bool,
            meta: MediaDownloadMeta,
        },
        PdoResend {
            msg_id: String,
            sender_jid: String,
            from_me: bool,
        },
    }

    let mut tasks: Vec<Work> = Vec::new();
    let mut oldest_anchor: Option<(String, bool, i64)> = None;

    {
        let mut guard = state.lock().unwrap();
        if let Some(chat) = guard.chats.get_mut(&canon) {
            if let Some(newest) = chat.messages.last() {
                if !newest.id.starts_with("local-") && newest.timestamp > 0 {
                    oldest_anchor = Some((
                        newest.id.clone(),
                        newest.from_me,
                        newest.timestamp * 1000,
                    ));
                }
            }

            let mut pdo_count = 0usize;
            for msg in chat.messages.iter_mut().rev() {
                if msg.id.starts_with("local-") {
                    continue;
                }
                match &mut msg.media {
                    MessageMedia::Audio {
                        local_path,
                        mimetype,
                        download,
                        downloading,
                        ..
                    } => {
                        let exists = local_path
                            .as_deref()
                            .map(|p| std::path::Path::new(p).exists())
                            .unwrap_or(false);
                        if !exists && !*downloading {
                            if let Some(meta) = download.clone() {
                                *downloading = true;
                                tasks.push(Work::DownloadFromMeta {
                                    msg_id: msg.id.clone(),
                                    media_type: MediaType::Audio,
                                    dst: media_store::audio_path_for_msg(&msg.id, mimetype),
                                    is_sticker: false,
                                    meta,
                                });
                            }
                        }
                    }
                    MessageMedia::Sticker {
                        local_path,
                        download,
                        downloading,
                        ..
                    } => {
                        let exists = local_path
                            .as_deref()
                            .map(|p| std::path::Path::new(p).exists())
                            .unwrap_or(false);
                        if !exists && !*downloading {
                            if let Some(meta) = download.clone() {
                                *downloading = true;
                                tasks.push(Work::DownloadFromMeta {
                                    msg_id: msg.id.clone(),
                                    media_type: MediaType::Sticker,
                                    dst: media_store::sticker_path_for_msg(&msg.id),
                                    is_sticker: true,
                                    meta,
                                });
                            }
                        }
                    }
                    MessageMedia::Image {
                        local_path,
                        download,
                        downloading,
                    } => {
                        let exists = local_path
                            .as_deref()
                            .map(|p| std::path::Path::new(p).exists())
                            .unwrap_or(false);
                        if !exists && !*downloading {
                            if let Some(meta) = download.clone() {
                                *downloading = true;
                                tasks.push(Work::DownloadFromMeta {
                                    msg_id: msg.id.clone(),
                                    media_type: MediaType::Image,
                                    dst: media_store::image_path_for_msg(&msg.id, "image/jpeg"),
                                    is_sticker: false,
                                    meta,
                                });
                            }
                        }
                    }
                    MessageMedia::None => {
                        if pdo_count < max_pdo && looks_like_legacy_media_placeholder(&msg.text) {
                            let key = format!("{canon}:{}", msg.id);
                            let should_ask = {
                                let mut attempted = coords.pdo_attempted.lock().unwrap();
                                force_retry || attempted.insert(key)
                            };
                            if should_ask {
                                pdo_count += 1;
                                tasks.push(Work::PdoResend {
                                    msg_id: msg.id.clone(),
                                    sender_jid: msg.sender_jid.clone(),
                                    from_me: msg.from_me,
                                });
                            }
                        }
                    }
                }
            }
            if !tasks.is_empty() {
                guard.bump();
            }
        }
    }

    if !tasks.is_empty() {
        (wake_ui)();
    }

    let own_jid = client.pn().or_else(|| client.lid());

    for task in tasks {
        match task {
            Work::DownloadFromMeta {
                msg_id,
                media_type,
                dst,
                is_sticker,
                meta,
            } => {
                let c = Arc::clone(&client);
                let st = Arc::clone(&state);
                let co = coords.clone();
                let wake = Arc::clone(&wake_ui);
                let cj = canon.clone();
                tokio::spawn(async move {
                    let Ok(_permit) = co.download_sem.acquire().await else {
                        return;
                    };
                    if dst.exists() {
                        let p = dst.to_string_lossy().to_string();
                        {
                            let mut guard = st.lock().unwrap();
                            guard.update_message_media_path(&cj, &msg_id, Some(p.clone()));
                            if is_sticker {
                                guard.record_recent_sticker(p);
                            }
                        }
                        (wake)();
                        return;
                    }
                    let Ok(params) = DownloadParams::encrypted(
                        meta.direct_path,
                        &meta.media_key,
                        &meta.file_sha256,
                        &meta.file_enc_sha256,
                        meta.file_length,
                        media_type,
                    ) else {
                        st.lock()
                            .unwrap()
                            .update_message_media_path(&cj, &msg_id, None);
                        (wake)();
                        return;
                    };
                    let limits =
                        DownloadLimits::new(MAX_MEDIA_DOWNLOAD_BYTES, MAX_MEDIA_DOWNLOAD_BYTES);
                    match c.download(&params, limits).await {
                        Ok(bytes) if !bytes.is_empty() && std::fs::write(&dst, &bytes).is_ok() => {
                            let p = dst.to_string_lossy().to_string();
                            {
                                let mut guard = st.lock().unwrap();
                                guard.update_message_media_path(&cj, &msg_id, Some(p.clone()));
                                if is_sticker {
                                    guard.record_recent_sticker(p);
                                }
                            }
                            co.request_save();
                        }
                        _ => {
                            st.lock()
                                .unwrap()
                                .update_message_media_path(&cj, &msg_id, None);
                        }
                    }
                    (wake)();
                });
            }
            Work::PdoResend {
                msg_id,
                sender_jid,
                from_me,
            } => {
                let sender = if from_me {
                    own_jid.clone().unwrap_or_else(|| chat_jid.clone())
                } else {
                    parse_target_jid(&sender_jid).unwrap_or_else(|| chat_jid.clone())
                };
                let mut info = MessageInfo::default();
                info.id = msg_id.clone().into();
                info.source = MessageSource {
                    chat: chat_jid.clone(),
                    sender,
                    is_from_me: from_me,
                    is_group: chat_jid.is_group(),
                    ..Default::default()
                };
                let info_arc = Arc::new(info);
                let _ = if force_retry {
                    client
                        .retry_pdo_placeholder_resend_request(&info_arc)
                        .await
                        .map(|_| ())
                } else {
                    client.send_pdo_placeholder_resend_request(&info_arc).await
                };
                tokio::time::sleep(Duration::from_millis(55)).await;
            }
        }
    }

    if force_retry {
        if let Some((anchor_id, anchor_from_me, anchor_ts_ms)) = oldest_anchor {
            let _ = client
                .fetch_message_history(&chat_jid, &anchor_id, anchor_from_me, anchor_ts_ms, 50)
                .await;
        }
    }
}

fn spawn_desktop_notification(title: String, body: String) {
    tokio::task::spawn_blocking(move || {
        let _ = notify_rust::Notification::new()
            .appname("WhatsApp")
            .summary(&title)
            .body(&body)
            .timeout(notify_rust::Timeout::Milliseconds(5000))
            .show();
    });
}
