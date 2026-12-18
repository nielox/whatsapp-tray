use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::Duration;

use eframe::egui::{
    self, Align, Align2, CentralPanel, Color32, ColorImage, CornerRadius, FontId, Frame, Key,
    Layout, Margin, Panel, Pos2, Rect, RichText, ScrollArea, Sense, Shadow, Shape, Stroke,
    TextEdit, TextureHandle, TextureOptions, TextureWrapMode, Ui, Vec2, ViewportCommand,
    text::LayoutJob,
};
use qrcode::{Color as QrColor, QrCode};
use tokio::sync::mpsc::UnboundedSender;

use crate::audio::{AudioPlayer, PickKind, VoiceRecorder, format_duration, pick_file_dialog};
use crate::media_store::{
    AsyncImageLoader, ImageDecodeKind, build_wallpaper_tile, ensure_starter_stickers,
};
use crate::model::{
    ActiveCallInfo, BackendCommand, CallUiPhase, Chat, ChatFilter, ChatMessage, ConnectionState,
    MessageMedia, MessageStatus, SharedState, TrayAction, format_chat_time, format_day_divider,
    format_message_time, looks_like_legacy_media_placeholder,
};
use crate::whatsapp::{UpdateTrayFn, WakeUiFn};

// Refined WhatsApp Desktop Dark Palette
const BG_DEEP: Color32 = Color32::from_rgb(11, 20, 26);
const BG_PANEL: Color32 = Color32::from_rgb(17, 27, 33);
const BG_HEADER: Color32 = Color32::from_rgb(31, 44, 51);
const BG_INPUT: Color32 = Color32::from_rgb(42, 57, 66);
const BG_HOVER: Color32 = Color32::from_rgb(28, 40, 47);
const BG_SELECTED: Color32 = Color32::from_rgb(38, 53, 62);
const BUBBLE_OUT: Color32 = Color32::from_rgb(0, 92, 75);
const BUBBLE_OUT_STROKE: Color32 = Color32::from_rgb(8, 120, 98);
const BUBBLE_IN: Color32 = Color32::from_rgb(32, 44, 51);
const BUBBLE_IN_STROKE: Color32 = Color32::from_rgb(46, 61, 70);
const ACCENT_GREEN: Color32 = Color32::from_rgb(0, 168, 132);
const ACCENT_BRIGHT: Color32 = Color32::from_rgb(37, 211, 102);
const ACCENT_SOFT: Color32 = Color32::from_rgb(12, 56, 47);
const TEXT_PRIMARY: Color32 = Color32::from_rgb(233, 237, 239);
const TEXT_SECONDARY: Color32 = Color32::from_rgb(184, 198, 206);
const TEXT_MUTED: Color32 = Color32::from_rgb(134, 150, 160);
const BORDER_SUBTLE: Color32 = Color32::from_rgb(36, 49, 57);
const STATUS_BLUE: Color32 = Color32::from_rgb(83, 189, 235);
const AMBER: Color32 = Color32::from_rgb(245, 158, 11);
const CORAL_RED: Color32 = Color32::from_rgb(239, 68, 68);
const CALL_BANNER_BG: Color32 = Color32::from_rgb(13, 46, 40);
const CALL_BANNER_RING: Color32 = Color32::from_rgb(20, 68, 57);

const BIG_MENU_SIZE: Vec2 = Vec2::new(1080.0, 720.0);
const COMPACT_MENU_SIZE: Vec2 = Vec2::new(440.0, 660.0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PairingTab {
    QrCode,
    PhoneNumber,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StickerTab {
    Favorites,
    Recent,
    Starter,
}

#[derive(Debug, Clone, Copy)]
enum FilePickIntent {
    Sticker,
    Audio,
    Photo,
}

struct PickedFileEvent {
    chat_jid: String,
    intent: FilePickIntent,
    path: PathBuf,
}

struct ActiveChatSnapshot {
    chat: Chat,
    display_name: String,
    chat_avatar: Option<String>,
    sender_avatars: HashMap<String, String>,
    resolved_texts: Vec<String>,
}

pub struct WhatsAppGui {
    state: SharedState,
    cmd_tx: UnboundedSender<BackendCommand>,
    tray_rx: Receiver<TrayAction>,
    update_tray: UpdateTrayFn,

    // Window & mode state
    window_visible: bool,
    allow_exit: bool,
    compact_mode: bool,
    force_pairing_view: bool,
    pairing_tab: PairingTab,
    phone_input: String,
    search_query: String,
    chat_filter: ChatFilter,
    composer_text: String,
    composer_mentions: Vec<(String, String)>,
    show_new_chat_modal: bool,
    new_chat_phone: String,
    new_chat_error: Option<String>,
    confirm_unpair: bool,
    copied_pair_code: bool,

    // Sticker & Attach drawers
    show_sticker_picker: bool,
    sticker_tab: StickerTab,
    show_attach_bar: bool,
    starter_stickers: Vec<(String, PathBuf)>,

    // Audio playback & live voice note recording
    audio_player: AudioPlayer,
    voice_recorder: Option<VoiceRecorder>,
    recording_encoding: bool,
    voice_ready_tx: Sender<(String, Result<crate::audio::RecordedVoiceNote, String>)>,
    voice_ready_rx: Receiver<(String, Result<crate::audio::RecordedVoiceNote, String>)>,

    // Non-blocking native file picker channel
    pick_tx: Sender<PickedFileEvent>,
    pick_rx: Receiver<PickedFileEvent>,

    // Async background image decoder + GPU texture cache (ZERO disk I/O on GUI thread!)
    image_loader: AsyncImageLoader,
    textures: HashMap<String, Option<TextureHandle>>,
    wallpaper_texture: TextureHandle,
    cached_qr_payload: Option<String>,
    qr_texture: Option<TextureHandle>,

    // Revision-cached view snapshots (eliminates per-frame cloning & sorting!)
    cached_list_rev: u64,
    cached_list_query: String,
    cached_list_filter: ChatFilter,
    cached_chat_rows: Vec<ChatRowView>,
    cached_active_rev: u64,
    cached_active_jid: Option<String>,
    cached_active_snapshot: Option<ActiveChatSnapshot>,
    visible_msg_limit: usize,

    applied_initial_hidden: bool,
    start_hidden: bool,
    can_hide_to_tray: bool,
}

impl WhatsAppGui {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        cc: &eframe::CreationContext<'_>,
        state: SharedState,
        cmd_tx: UnboundedSender<BackendCommand>,
        tray_rx: Receiver<TrayAction>,
        update_tray: UpdateTrayFn,
        wake_ui: WakeUiFn,
        start_hidden: bool,
        can_hide_to_tray: bool,
    ) -> Self {
        apply_whatsapp_theme(&cc.egui_ctx);

        let (has_fav_stickers, has_recent_stickers) = {
            let mut guard = state.lock().unwrap();
            guard.window_visible = !start_hidden;
            (!guard.favorite_stickers.is_empty(), !guard.recent_stickers.is_empty())
        };

        let starter_stickers = ensure_starter_stickers();
        let (pick_tx, pick_rx) = mpsc::channel();
        let (voice_ready_tx, voice_ready_rx) = mpsc::channel();
        let image_loader = AsyncImageLoader::new(wake_ui);

        let wallpaper_texture = cc.egui_ctx.load_texture(
            "wa-wallpaper-tile",
            build_wallpaper_tile(),
            TextureOptions {
                wrap_mode: TextureWrapMode::Repeat,
                ..TextureOptions::NEAREST
            },
        );

        Self {
            state,
            cmd_tx,
            tray_rx,
            update_tray,
            window_visible: !start_hidden,
            allow_exit: false,
            compact_mode: false,
            force_pairing_view: false,
            pairing_tab: PairingTab::QrCode,
            phone_input: String::new(),
            search_query: String::new(),
            chat_filter: ChatFilter::All,
            composer_text: String::new(),
            composer_mentions: Vec::new(),
            show_new_chat_modal: false,
            new_chat_phone: String::new(),
            new_chat_error: None,
            confirm_unpair: false,
            copied_pair_code: false,
            show_sticker_picker: false,
            sticker_tab: if has_fav_stickers {
                StickerTab::Favorites
            } else if has_recent_stickers {
                StickerTab::Recent
            } else {
                StickerTab::Starter
            },
            show_attach_bar: false,
            starter_stickers,
            audio_player: AudioPlayer::default(),
            voice_recorder: None,
            recording_encoding: false,
            voice_ready_tx,
            voice_ready_rx,
            pick_tx,
            pick_rx,
            image_loader,
            textures: HashMap::new(),
            wallpaper_texture,
            cached_qr_payload: None,
            qr_texture: None,
            cached_list_rev: u64::MAX,
            cached_list_query: String::new(),
            cached_list_filter: ChatFilter::All,
            cached_chat_rows: Vec::new(),
            cached_active_rev: u64::MAX,
            cached_active_jid: None,
            cached_active_snapshot: None,
            visible_msg_limit: 100,
            applied_initial_hidden: false,
            start_hidden,
            can_hide_to_tray,
        }
    }

    fn request_quit(&mut self, ctx: &egui::Context) {
        self.allow_exit = true;
        self.audio_player.stop();
        if let Some(rec) = self.voice_recorder.take() {
            rec.cancel();
        }
        let _ = self.cmd_tx.send(BackendCommand::Shutdown);
        ctx.send_viewport_cmd(ViewportCommand::Close);
    }

    fn set_visible(&mut self, ctx: &egui::Context, visible: bool) {
        self.window_visible = visible;
        {
            let mut guard = self.state.lock().unwrap();
            guard.window_visible = visible;
        }
        if visible {
            ctx.send_viewport_cmd(ViewportCommand::Visible(true));
            ctx.send_viewport_cmd(ViewportCommand::Minimized(false));
            ctx.send_viewport_cmd(ViewportCommand::Focus);
            ctx.request_repaint();
        } else {
            ctx.send_viewport_cmd(ViewportCommand::Visible(false));
        }
        (self.update_tray)();
    }

    fn select_chat(&mut self, jid: String) {
        self.show_sticker_picker = false;
        self.show_attach_bar = false;
        self.composer_mentions.clear();
        if self.cached_active_jid.as_deref() != Some(jid.as_str()) {
            self.visible_msg_limit = 100;
        }
        let (unread_to_ack, needs_avatar) = {
            let mut guard = self.state.lock().unwrap();
            guard.active_chat = Some(jid.clone());
            let need = guard.resolve_avatar(&jid).is_none();
            let ack = guard.mark_chat_read_local(&jid);
            guard.bump();
            (ack, need)
        };
        if needs_avatar {
            let _ = self.cmd_tx.send(BackendCommand::FetchProfilePicture {
                jid: jid.clone(),
                force: false,
            });
        }
        let _ = self.cmd_tx.send(BackendCommand::EnsureChatMedia {
            chat_jid: jid.clone(),
            force_retry: false,
        });
        if !unread_to_ack.is_empty() {
            let _ = self.cmd_tx.send(BackendCommand::MarkChatRead {
                chat_jid: jid,
                messages: unread_to_ack,
            });
            (self.update_tray)();
        }
    }

    fn launch_file_picker(&self, ctx: &egui::Context, chat_jid: String, intent: FilePickIntent) {
        let tx = self.pick_tx.clone();
        let ctx_clone = ctx.clone();
        std::thread::spawn(move || {
            let kind = match intent {
                FilePickIntent::Sticker => PickKind::StickerImage,
                FilePickIntent::Audio => PickKind::AudioFile,
                FilePickIntent::Photo => PickKind::PhotoImage,
            };
            if let Some(path) = pick_file_dialog(kind) {
                let _ = tx.send(PickedFileEvent {
                    chat_jid,
                    intent,
                    path,
                });
                ctx_clone.request_repaint();
            }
        });
    }

    fn drain_decoded_images(&mut self, ctx: &egui::Context) {
        for res in self.image_loader.drain_ready() {
            let handle = res
                .image
                .map(|img| ctx.load_texture(format!("img:{}", res.key), img, TextureOptions::LINEAR));
            self.textures.insert(res.key, handle);
        }
    }

    fn process_async_ui_events(&mut self) {
        while let Ok(ev) = self.pick_rx.try_recv() {
            let path_str = ev.path.to_string_lossy().to_string();
            match ev.intent {
                FilePickIntent::Sticker => {
                    self.show_sticker_picker = false;
                    let _ = self.cmd_tx.send(BackendCommand::SendSticker {
                        chat_jid: ev.chat_jid,
                        file_path: path_str,
                    });
                }
                FilePickIntent::Audio => {
                    self.show_attach_bar = false;
                    let _ = self.cmd_tx.send(BackendCommand::SendAudioFile {
                        chat_jid: ev.chat_jid,
                        file_path: path_str,
                    });
                }
                FilePickIntent::Photo => {
                    self.show_attach_bar = false;
                    let _ = self.cmd_tx.send(BackendCommand::SendImageFile {
                        chat_jid: ev.chat_jid,
                        file_path: path_str,
                    });
                }
            }
        }

        while let Ok((chat_jid, res)) = self.voice_ready_rx.try_recv() {
            self.recording_encoding = false;
            match res {
                Ok(note) => {
                    let _ = self.cmd_tx.send(BackendCommand::SendVoiceNote {
                        chat_jid,
                        ogg_path: note.ogg_path.to_string_lossy().to_string(),
                        ogg_bytes: note.ogg_bytes,
                        duration_secs: note.duration_secs,
                        waveform: note.waveform,
                    });
                }
                Err(e) => {
                    let mut guard = self.state.lock().unwrap();
                    guard.last_error_banner = Some(e);
                    guard.bump();
                }
            }
        }
    }

    fn process_tray_actions(&mut self, ctx: &egui::Context) {
        while let Ok(action) = self.tray_rx.try_recv() {
            match action {
                TrayAction::ToggleWindow => {
                    let next = !self.window_visible;
                    self.set_visible(ctx, next);
                }
                TrayAction::ShowChat(jid) => {
                    self.force_pairing_view = false;
                    self.select_chat(jid);
                    self.set_visible(ctx, true);
                }
                TrayAction::OpenPairing => {
                    self.force_pairing_view = true;
                    let is_logged_out = matches!(
                        self.state.lock().unwrap().connection,
                        ConnectionState::LoggedOut { .. }
                    );
                    if is_logged_out {
                        let _ = self.cmd_tx.send(BackendCommand::LogoutAndReset);
                    }
                    self.set_visible(ctx, true);
                }
                TrayAction::ToggleNotifications => {
                    let snapshot = {
                        let mut guard = self.state.lock().unwrap();
                        guard.notifications_enabled = !guard.notifications_enabled;
                        guard.bump();
                        guard.clone()
                    };
                    std::thread::spawn(move || snapshot.save_cache());
                    (self.update_tray)();
                }
                TrayAction::Quit => {
                    self.request_quit(ctx);
                }
            }
        }
    }

    fn ensure_qr_texture(&mut self, ctx: &egui::Context, payload: &str) -> Option<&TextureHandle> {
        if self.cached_qr_payload.as_deref() != Some(payload) {
            match build_qr_image(payload) {
                Some(img) => {
                    let tex = ctx.load_texture("wa-pairing-qr", img, TextureOptions::NEAREST);
                    self.qr_texture = Some(tex);
                    self.cached_qr_payload = Some(payload.to_string());
                }
                None => {
                    self.qr_texture = None;
                    self.cached_qr_payload = None;
                }
            }
        }
        self.qr_texture.as_ref()
    }

    fn get_avatar_texture_async(&mut self, path: &str, avatar_ver: u64) -> Option<egui::TextureId> {
        let key = format!("av:{avatar_ver}:{path}");
        if let Some(opt) = self.textures.get(&key) {
            return opt.as_ref().map(|t| t.id());
        }
        self.image_loader.request(
            key,
            PathBuf::from(path),
            ImageDecodeKind::CircularAvatar(96),
        );
        None
    }

    fn get_media_texture_async(&mut self, path: &str, max_dim: u32) -> Option<(egui::TextureId, Vec2)> {
        let key = format!("md:{max_dim}:{path}");
        if let Some(opt) = self.textures.get(&key) {
            return opt.as_ref().map(|t| (t.id(), t.resolution_vec2()));
        }
        self.image_loader
            .request(key, PathBuf::from(path), ImageDecodeKind::Media(max_dim));
        None
    }

    fn draw_avatar_or_initials(
        &mut self,
        ui: &mut Ui,
        name: &str,
        seed: &str,
        avatar_path: Option<&str>,
        avatar_ver: u64,
        diameter: f32,
        ring_color: Option<Color32>,
    ) {
        let (rect, _) = ui.allocate_exact_size(Vec2::splat(diameter), Sense::hover());

        if let Some(rc) = ring_color {
            ui.painter().circle_stroke(
                rect.center(),
                diameter * 0.5 + 2.0,
                Stroke::new(2.2, rc),
            );
        }

        if let Some(path) = avatar_path {
            if let Some(tex_id) = self.get_avatar_texture_async(path, avatar_ver) {
                ui.painter().image(
                    tex_id,
                    rect,
                    Rect::from_min_max(Pos2::ZERO, Pos2::new(1.0, 1.0)),
                    Color32::WHITE,
                );
                return;
            }
        }

        let bg = deterministic_color(seed);
        ui.painter()
            .circle_filled(rect.center(), diameter * 0.5, bg);
        ui.painter().circle_stroke(
            rect.center(),
            diameter * 0.5 - 0.5,
            Stroke::new(1.0, Color32::from_rgba_unmultiplied(255, 255, 255, 32)),
        );
        let initials = extract_initials(name);
        ui.painter().text(
            rect.center(),
            Align2::CENTER_CENTER,
            initials,
            FontId::proportional(diameter * 0.37),
            Color32::WHITE,
        );
    }

    fn paint_tiled_wallpaper(&self, ui: &Ui) {
        let rect = ui.max_rect();
        let tile = 160.0;
        let uv = Rect::from_min_max(
            Pos2::ZERO,
            Pos2::new(rect.width() / tile, rect.height() / tile),
        );
        ui.painter()
            .image(self.wallpaper_texture.id(), rect, uv, Color32::WHITE);
    }

    fn render_top_bar(&mut self, ui: &mut Ui) {
        let (
            conn_label,
            status_color,
            is_connected,
            is_pairing,
            total_unread,
            notif_on,
            own_avatar,
            own_name,
            sync_status,
            avatar_ver,
        ) = {
            let guard = self.state.lock().unwrap();
            let (color, own_name) = match &guard.connection {
                ConnectionState::Connected { push_name, .. } => (ACCENT_BRIGHT, push_name.clone()),
                ConnectionState::Pairing(_) | ConnectionState::Starting => (AMBER, String::new()),
                ConnectionState::Reconnecting { .. } => (AMBER, String::new()),
                ConnectionState::LoggedOut { .. } | ConnectionState::Error(_) => {
                    (CORAL_RED, String::new())
                }
            };
            (
                guard.connection.short_label(),
                color,
                guard.connection.is_connected(),
                guard.connection.is_pairing(),
                guard.total_unread(),
                guard.notifications_enabled,
                guard.own_avatar_path.clone(),
                own_name,
                guard.sync_status.clone(),
                guard.avatar_version,
            )
        };

        Panel::top("top_bar")
            .frame(
                Frame::new()
                    .fill(BG_HEADER)
                    .inner_margin(Margin::symmetric(14, 8))
                    .stroke(Stroke::new(1.0, BORDER_SUBTLE)),
            )
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    if is_connected && own_avatar.is_some() {
                        let fallback_name = if own_name.is_empty() {
                            "Me"
                        } else {
                            own_name.as_str()
                        };
                        self.draw_avatar_or_initials(
                            ui,
                            fallback_name,
                            "me",
                            own_avatar.as_deref(),
                            avatar_ver,
                            28.0,
                            None,
                        );
                    } else {
                        let (r, _) = ui.allocate_exact_size(Vec2::splat(26.0), Sense::hover());
                        ui.painter().circle_filled(r.center(), 12.0, ACCENT_GREEN);
                        ui.painter().text(
                            r.center(),
                            Align2::CENTER_CENTER,
                            "W",
                            FontId::proportional(14.0),
                            BG_DEEP,
                        );
                    }

                    ui.add_space(4.0);
                    ui.label(
                        RichText::new("WhatsApp")
                            .strong()
                            .size(16.0)
                            .color(TEXT_PRIMARY),
                    );

                    // Subtle status dot + text
                    Frame::new()
                        .fill(BG_PANEL)
                        .corner_radius(CornerRadius::same(12))
                        .stroke(Stroke::new(1.0, BORDER_SUBTLE))
                        .inner_margin(Margin::symmetric(8, 3))
                        .show(ui, |ui| {
                            ui.horizontal(|ui| {
                                let (dot, _) =
                                    ui.allocate_exact_size(Vec2::splat(8.0), Sense::hover());
                                ui.painter().circle_filled(dot.center(), 3.8, status_color);
                                ui.label(
                                    RichText::new(truncate_chars(&conn_label, 22))
                                        .size(11.5)
                                        .color(TEXT_SECONDARY),
                                );
                            });
                        });

                    if let Some(sync_msg) = sync_status {
                        Frame::new()
                            .fill(ACCENT_SOFT)
                            .corner_radius(CornerRadius::same(12))
                            .inner_margin(Margin::symmetric(8, 3))
                            .show(ui, |ui| {
                                ui.horizontal(|ui| {
                                    ui.spinner();
                                    ui.label(
                                        RichText::new(sync_msg)
                                            .size(11.0)
                                            .color(ACCENT_BRIGHT),
                                    );
                                });
                            });
                    } else if total_unread > 0 {
                        Frame::new()
                            .fill(ACCENT_BRIGHT)
                            .corner_radius(CornerRadius::same(10))
                            .inner_margin(Margin::symmetric(7, 2))
                            .show(ui, |ui| {
                                ui.label(
                                    RichText::new(format!("{total_unread} unread"))
                                        .strong()
                                        .size(11.0)
                                        .color(BG_DEEP),
                                );
                            });
                    }

                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if pill_button(
                            ui,
                            "Quit",
                            Color32::from_rgb(66, 26, 30),
                            Color32::from_rgb(252, 165, 165),
                            "Quit WhatsApp completely (Ctrl+Q)",
                        ) {
                            let ctx = ui.ctx().clone();
                            self.request_quit(&ctx);
                        }

                        if self.can_hide_to_tray
                            && pill_button(
                                ui,
                                "To Tray",
                                BG_INPUT,
                                TEXT_PRIMARY,
                                "Hide window into system tray",
                            )
                        {
                            let ctx = ui.ctx().clone();
                            self.set_visible(&ctx, false);
                        }

                        let mode_label = if self.compact_mode {
                            "Big Menu"
                        } else {
                            "Compact"
                        };
                        if pill_button(
                            ui,
                            mode_label,
                            BG_PANEL,
                            TEXT_SECONDARY,
                            "Switch between Big Menu and Compact popover",
                        ) {
                            self.compact_mode = !self.compact_mode;
                            let target = if self.compact_mode {
                                COMPACT_MENU_SIZE
                            } else {
                                BIG_MENU_SIZE
                            };
                            ui.ctx()
                                .send_viewport_cmd(ViewportCommand::InnerSize(target));
                        }

                        let (lbl, col) = if notif_on {
                            ("Alerts On", ACCENT_BRIGHT)
                        } else {
                            ("Muted", TEXT_MUTED)
                        };
                        if pill_button(ui, lbl, BG_PANEL, col, "Toggle desktop notifications") {
                            let snapshot = {
                                let mut guard = self.state.lock().unwrap();
                                guard.notifications_enabled = !guard.notifications_enabled;
                                guard.bump();
                                guard.clone()
                            };
                            std::thread::spawn(move || snapshot.save_cache());
                            (self.update_tray)();
                        }

                        if is_connected {
                            let btn_lbl = if self.force_pairing_view {
                                "Chats"
                            } else {
                                "Device"
                            };
                            if pill_button(
                                ui,
                                btn_lbl,
                                BG_PANEL,
                                TEXT_SECONDARY,
                                "Device & account settings",
                            ) {
                                self.force_pairing_view = !self.force_pairing_view;
                                self.confirm_unpair = false;
                            }
                        } else if !is_pairing {
                            if pill_button(
                                ui,
                                "Reconnect",
                                BG_PANEL,
                                AMBER,
                                "Reconnect to WhatsApp",
                            ) {
                                let _ = self.cmd_tx.send(BackendCommand::Reconnect);
                            }
                        }
                    });
                });
            });
    }

    fn render_active_call_banner(&mut self, ui: &mut Ui) {
        let (call_opt, peer_avatar, avatar_ver) = {
            let guard = self.state.lock().unwrap();
            let av = guard
                .active_call
                .as_ref()
                .and_then(|c| guard.resolve_avatar(&c.peer_jid))
                .map(str::to_string);
            (guard.active_call.clone(), av, guard.avatar_version)
        };

        let Some(call): Option<ActiveCallInfo> = call_opt else {
            return;
        };

        // Smooth animation for call timer & speaking ring
        ui.ctx().request_repaint_after(Duration::from_millis(80));

        let is_incoming = call.phase == CallUiPhase::IncomingRinging;
        let bg = if is_incoming {
            CALL_BANNER_RING
        } else {
            CALL_BANNER_BG
        };

        Panel::top("active_call_banner")
            .frame(
                Frame::new()
                    .fill(bg)
                    .inner_margin(Margin::symmetric(16, 10))
                    .stroke(Stroke::new(1.0, ACCENT_GREEN)),
            )
            .show(ui, |ui| {
                ui.horizontal_centered(|ui| {
                    // Animated speaking/ringing ring around caller avatar
                    let peer_level = call
                        .audio_ctrl
                        .as_ref()
                        .map(|c| c.peer_level_f32())
                        .unwrap_or(0.0);
                    let pulse = if call.phase == CallUiPhase::InCall {
                        peer_level > 0.08
                    } else {
                        (call.started_at.elapsed().as_secs_f32() * 4.0).sin() > 0.0
                    };
                    self.draw_avatar_or_initials(
                        ui,
                        &call.peer_name,
                        &call.peer_jid,
                        peer_avatar.as_deref(),
                        avatar_ver,
                        42.0,
                        if pulse { Some(ACCENT_BRIGHT) } else { None },
                    );
                    ui.add_space(10.0);

                    ui.vertical(|ui| {
                        ui.label(
                            RichText::new(&call.peer_name)
                                .strong()
                                .size(15.5)
                                .color(TEXT_PRIMARY),
                        );
                        let sub = match call.phase {
                            CallUiPhase::IncomingRinging => call
                                .status_note
                                .clone()
                                .unwrap_or_else(|| "Incoming WhatsApp voice call...".into()),
                            CallUiPhase::OutgoingRinging => format!(
                                "{}  •  {}",
                                call.status_note.as_deref().unwrap_or("Ringing..."),
                                format_duration(call.started_at.elapsed().as_secs() as u32)
                            ),
                            CallUiPhase::Connecting => "Connecting encrypted audio...".into(),
                            CallUiPhase::InCall => {
                                let secs = call
                                    .connected_at
                                    .unwrap_or(call.started_at)
                                    .elapsed()
                                    .as_secs() as u32;
                                let mic_tag = if call.muted { "Muted" } else { "Voice Call" };
                                format!("● {mic_tag}  •  {}", format_duration(secs))
                            }
                        };
                        ui.label(RichText::new(sub).size(12.5).color(ACCENT_BRIGHT));
                    });

                    // Live audio activity bars during active call
                    if call.phase == CallUiPhase::InCall {
                        if let Some(ctrl) = &call.audio_ctrl {
                            let mic = ctrl.mic_level_f32();
                            let peer = ctrl.peer_level_f32();
                            ui.add_space(14.0);
                            let (r, _) =
                                ui.allocate_exact_size(Vec2::new(64.0, 24.0), Sense::hover());
                            for i in 0..8 {
                                let lvl = if i < 4 { peer } else { mic };
                                let wave = ((i as f32 * 1.1 + call.started_at.elapsed().as_secs_f32() * 6.0)
                                    .sin()
                                    .abs()
                                    * 0.4
                                    + 0.6)
                                    * lvl;
                                let h = (r.height() * wave).clamp(3.0, r.height());
                                let x = r.left() + i as f32 * 8.0 + 1.5;
                                let y = r.center().y - h * 0.5;
                                let col = if i < 4 {
                                    ACCENT_BRIGHT
                                } else if call.muted {
                                    TEXT_MUTED
                                } else {
                                    STATUS_BLUE
                                };
                                ui.painter().rect_filled(
                                    Rect::from_min_size(Pos2::new(x, y), Vec2::new(4.0, h)),
                                    CornerRadius::same(2),
                                    col,
                                );
                            }
                        }
                    }

                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if is_incoming {
                            if ui
                                .add(
                                    egui::Button::new(
                                        RichText::new("Decline")
                                            .strong()
                                            .size(13.0)
                                            .color(Color32::WHITE),
                                    )
                                    .fill(CORAL_RED)
                                    .min_size(Vec2::new(88.0, 34.0))
                                    .corner_radius(CornerRadius::same(17)),
                                )
                                .clicked()
                            {
                                let _ = self.cmd_tx.send(BackendCommand::DeclineIncomingCall);
                            }
                            ui.add_space(6.0);
                            if ui
                                .add(
                                    egui::Button::new(
                                        RichText::new("Answer")
                                            .strong()
                                            .size(13.0)
                                            .color(BG_DEEP),
                                    )
                                    .fill(ACCENT_BRIGHT)
                                    .min_size(Vec2::new(88.0, 34.0))
                                    .corner_radius(CornerRadius::same(17)),
                                )
                                .clicked()
                            {
                                let _ = self.cmd_tx.send(BackendCommand::AcceptIncomingCall);
                            }
                        } else {
                            if ui
                                .add(
                                    egui::Button::new(
                                        RichText::new("Hang Up")
                                            .strong()
                                            .size(13.0)
                                            .color(Color32::WHITE),
                                    )
                                    .fill(CORAL_RED)
                                    .min_size(Vec2::new(92.0, 34.0))
                                    .corner_radius(CornerRadius::same(17)),
                                )
                                .clicked()
                            {
                                let _ = self.cmd_tx.send(BackendCommand::HangupCall);
                            }
                            ui.add_space(6.0);
                            let mute_lbl = if call.muted { "Unmute" } else { "Mute" };
                            let mute_bg = if call.muted { AMBER } else { BG_HEADER };
                            let mute_fg = if call.muted { BG_DEEP } else { TEXT_PRIMARY };
                            if ui
                                .add(
                                    egui::Button::new(
                                        RichText::new(mute_lbl).strong().size(13.0).color(mute_fg),
                                    )
                                    .fill(mute_bg)
                                    .min_size(Vec2::new(82.0, 34.0))
                                    .corner_radius(CornerRadius::same(17)),
                                )
                                .clicked()
                            {
                                let _ = self.cmd_tx.send(BackendCommand::ToggleCallMute);
                            }
                        }
                    });
                });
            });
    }

    fn render_error_banner(&mut self, ui: &mut Ui) {
        let banner = self.state.lock().unwrap().last_error_banner.clone();
        if let Some(msg) = banner {
            Panel::top("error_banner")
                .frame(
                    Frame::new()
                        .fill(Color32::from_rgb(76, 24, 29))
                        .inner_margin(Margin::symmetric(14, 7)),
                )
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.label(
                            RichText::new(&msg)
                                .size(12.5)
                                .color(Color32::from_rgb(254, 205, 211)),
                        );
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            if ui.small_button("Dismiss").clicked() {
                                self.state.lock().unwrap().last_error_banner = None;
                            }
                        });
                    });
                });
        }
    }

    fn render_pairing_view(&mut self, ui: &mut Ui) {
        let (conn, own_avatar, avatar_ver) = {
            let guard = self.state.lock().unwrap();
            (
                guard.connection.clone(),
                guard.own_avatar_path.clone(),
                guard.avatar_version,
            )
        };

        CentralPanel::default()
            .frame(Frame::new().fill(BG_DEEP).inner_margin(Margin::same(24)))
            .show(ui, |ui| {
                self.paint_tiled_wallpaper(ui);
                ScrollArea::vertical().show(ui, |ui| {
                    ui.vertical_centered(|ui| {
                        ui.add_space(12.0);
                        Frame::new()
                            .fill(BG_PANEL)
                            .corner_radius(CornerRadius::same(18))
                            .stroke(Stroke::new(1.0, BORDER_SUBTLE))
                            .shadow(Shadow {
                                offset: [0, 6],
                                blur: 20,
                                spread: 0,
                                color: Color32::from_rgba_unmultiplied(0, 0, 0, 120),
                            })
                            .inner_margin(Margin::same(30))
                            .show(ui, |ui| {
                                ui.set_max_width(520.0);
                                ui.vertical_centered(|ui| {
                                    ui.label(
                                        RichText::new("Link WhatsApp to Your System Tray")
                                            .strong()
                                            .size(22.0)
                                            .color(TEXT_PRIMARY),
                                    );
                                    ui.add_space(6.0);
                                    ui.label(
                                        RichText::new(
                                            "Native Rust client • End-to-end encrypted messaging & voice calls",
                                        )
                                        .size(13.0)
                                        .color(TEXT_MUTED),
                                    );
                                    ui.add_space(20.0);

                                    match conn {
                                        ConnectionState::Connected { push_name, phone } => {
                                            let display = if push_name.is_empty() {
                                                "WhatsApp".to_string()
                                            } else {
                                                push_name.clone()
                                            };
                                            self.draw_avatar_or_initials(
                                                ui,
                                                &display,
                                                "me",
                                                own_avatar.as_deref(),
                                                avatar_ver,
                                                76.0,
                                                Some(ACCENT_BRIGHT),
                                            );
                                            ui.add_space(10.0);
                                            ui.label(
                                                RichText::new("Device Linked & Connected")
                                                    .strong()
                                                    .size(17.0)
                                                    .color(ACCENT_BRIGHT),
                                            );
                                            ui.add_space(4.0);
                                            let identity = match phone {
                                                Some(p) if !push_name.is_empty() => {
                                                    format!("{push_name} (+{p})")
                                                }
                                                Some(p) => format!("+{p}"),
                                                None => push_name,
                                            };
                                            if !identity.is_empty() {
                                                ui.label(
                                                    RichText::new(identity)
                                                        .size(14.5)
                                                        .color(TEXT_SECONDARY),
                                                );
                                            }
                                            ui.add_space(22.0);
                                            ui.horizontal(|ui| {
                                                if ui
                                                    .add(
                                                        egui::Button::new(
                                                            RichText::new("Open Chats")
                                                                .strong()
                                                                .color(BG_DEEP),
                                                        )
                                                        .fill(ACCENT_GREEN)
                                                        .min_size(Vec2::new(135.0, 38.0))
                                                        .corner_radius(CornerRadius::same(10)),
                                                    )
                                                    .clicked()
                                                {
                                                    self.force_pairing_view = false;
                                                    self.confirm_unpair = false;
                                                }

                                                ui.add_space(10.0);

                                                if !self.confirm_unpair {
                                                    if ui
                                                        .add(
                                                            egui::Button::new(
                                                                RichText::new(
                                                                    "Unpair / Switch Account",
                                                                )
                                                                .color(CORAL_RED),
                                                            )
                                                            .fill(BG_HEADER)
                                                            .min_size(Vec2::new(175.0, 38.0))
                                                            .corner_radius(CornerRadius::same(10)),
                                                        )
                                                        .clicked()
                                                    {
                                                        self.confirm_unpair = true;
                                                    }
                                                } else if ui
                                                    .add(
                                                        egui::Button::new(
                                                            RichText::new("Confirm Unpair & New QR")
                                                                .strong()
                                                                .color(Color32::WHITE),
                                                        )
                                                        .fill(CORAL_RED)
                                                        .min_size(Vec2::new(185.0, 38.0))
                                                        .corner_radius(CornerRadius::same(10)),
                                                    )
                                                    .clicked()
                                                {
                                                    self.confirm_unpair = false;
                                                    self.cached_qr_payload = None;
                                                    self.qr_texture = None;
                                                    self.textures.clear();
                                                    let _ = self
                                                        .cmd_tx
                                                        .send(BackendCommand::LogoutAndReset);
                                                }
                                            });
                                        }
                                        ConnectionState::LoggedOut { reason } => {
                                            ui.label(
                                                RichText::new("Session Logged Out")
                                                    .strong()
                                                    .size(16.0)
                                                    .color(CORAL_RED),
                                            );
                                            ui.add_space(6.0);
                                            ui.label(
                                                RichText::new(format!("Reason: {reason}"))
                                                    .size(13.0)
                                                    .color(TEXT_MUTED),
                                            );
                                            ui.add_space(16.0);
                                            if ui
                                                .add(
                                                    egui::Button::new(
                                                        RichText::new("Start Fresh Pairing")
                                                            .strong()
                                                            .color(BG_DEEP),
                                                    )
                                                    .fill(ACCENT_GREEN)
                                                    .min_size(Vec2::new(180.0, 38.0))
                                                    .corner_radius(CornerRadius::same(10)),
                                                )
                                                .clicked()
                                            {
                                                self.cached_qr_payload = None;
                                                self.qr_texture = None;
                                                let _ =
                                                    self.cmd_tx.send(BackendCommand::LogoutAndReset);
                                            }
                                        }
                                        ConnectionState::Error(err) => {
                                            ui.label(
                                                RichText::new("Connection Error")
                                                    .strong()
                                                    .size(16.0)
                                                    .color(CORAL_RED),
                                            );
                                            ui.add_space(6.0);
                                            ui.label(RichText::new(err).color(TEXT_MUTED));
                                            ui.add_space(16.0);
                                            if ui
                                                .add(
                                                    egui::Button::new(
                                                        RichText::new("Reset & Pair Again")
                                                            .strong()
                                                            .color(BG_DEEP),
                                                    )
                                                    .fill(ACCENT_GREEN)
                                                    .min_size(Vec2::new(180.0, 38.0))
                                                    .corner_radius(CornerRadius::same(10)),
                                                )
                                                .clicked()
                                            {
                                                let _ =
                                                    self.cmd_tx.send(BackendCommand::LogoutAndReset);
                                            }
                                        }
                                        ConnectionState::Starting
                                        | ConnectionState::Reconnecting { .. } => {
                                            ui.add_space(18.0);
                                            ui.spinner();
                                            ui.add_space(12.0);
                                            ui.label(
                                                RichText::new(
                                                    "Connecting to WhatsApp servers & preparing session...",
                                                )
                                                .size(14.0)
                                                .color(TEXT_PRIMARY),
                                            );
                                            ui.add_space(6.0);
                                            ui.label(
                                                RichText::new(
                                                    "A QR code will appear automatically if this device isn't paired yet.",
                                                )
                                                .size(12.5)
                                                .color(TEXT_MUTED),
                                            );
                                            ui.add_space(16.0);
                                            if pill_button(
                                                ui,
                                                "Force New QR Code",
                                                BG_HEADER,
                                                TEXT_SECONDARY,
                                                "Clear local session and generate a fresh QR code",
                                            ) {
                                                let _ =
                                                    self.cmd_tx.send(BackendCommand::LogoutAndReset);
                                            }
                                        }
                                        ConnectionState::Pairing(pairing) => {
                                            ui.ctx()
                                                .request_repaint_after(Duration::from_millis(500));

                                            ui.horizontal(|ui| {
                                                let qr_active =
                                                    self.pairing_tab == PairingTab::QrCode;
                                                let ph_active =
                                                    self.pairing_tab == PairingTab::PhoneNumber;

                                                if ui
                                                    .add(
                                                        egui::Button::new(
                                                            RichText::new("Scan QR Code")
                                                                .strong()
                                                                .color(if qr_active {
                                                                    BG_DEEP
                                                                } else {
                                                                    TEXT_PRIMARY
                                                                }),
                                                        )
                                                        .fill(if qr_active {
                                                            ACCENT_GREEN
                                                        } else {
                                                            BG_HEADER
                                                        })
                                                        .min_size(Vec2::new(150.0, 36.0))
                                                        .corner_radius(CornerRadius::same(10)),
                                                    )
                                                    .clicked()
                                                {
                                                    self.pairing_tab = PairingTab::QrCode;
                                                }

                                                if ui
                                                    .add(
                                                        egui::Button::new(
                                                            RichText::new("Link with Phone Number")
                                                                .strong()
                                                                .color(if ph_active {
                                                                    BG_DEEP
                                                                } else {
                                                                    TEXT_PRIMARY
                                                                }),
                                                        )
                                                        .fill(if ph_active {
                                                            ACCENT_GREEN
                                                        } else {
                                                            BG_HEADER
                                                        })
                                                        .min_size(Vec2::new(190.0, 36.0))
                                                        .corner_radius(CornerRadius::same(10)),
                                                    )
                                                    .clicked()
                                                {
                                                    self.pairing_tab = PairingTab::PhoneNumber;
                                                }
                                            });

                                            ui.add_space(18.0);

                                            match self.pairing_tab {
                                                PairingTab::QrCode => {
                                                    if let Some(qr_str) = &pairing.qr_code {
                                                        let ctx = ui.ctx().clone();
                                                        if let Some(tex) =
                                                            self.ensure_qr_texture(&ctx, qr_str)
                                                        {
                                                            let tex_id = tex.id();
                                                            Frame::new()
                                                                .fill(Color32::WHITE)
                                                                .corner_radius(CornerRadius::same(
                                                                    16,
                                                                ))
                                                                .inner_margin(Margin::same(14))
                                                                .show(ui, |ui| {
                                                                    ui.image((
                                                                        tex_id,
                                                                        Vec2::splat(250.0),
                                                                    ));
                                                                });
                                                        }
                                                        ui.add_space(10.0);

                                                        if let Some(received_at) =
                                                            pairing.qr_received_at
                                                        {
                                                            let total = pairing
                                                                .qr_timeout
                                                                .as_secs_f32()
                                                                .max(1.0);
                                                            let elapsed =
                                                                received_at.elapsed().as_secs_f32();
                                                            let rem = (total - elapsed).max(0.0);
                                                            let frac = (rem / total).clamp(0.0, 1.0);
                                                            ui.add(
                                                                egui::ProgressBar::new(frac)
                                                                    .desired_width(278.0)
                                                                    .fill(ACCENT_GREEN)
                                                                    .text(format!(
                                                                        "QR refreshes in {:.0}s",
                                                                        rem.ceil()
                                                                    )),
                                                            );
                                                        }
                                                    } else {
                                                        ui.add_space(16.0);
                                                        ui.spinner();
                                                        ui.add_space(8.0);
                                                        ui.label(
                                                            RichText::new("Generating QR code...")
                                                                .color(TEXT_MUTED),
                                                        );
                                                    }

                                                    if let Some(note) = &pairing.status_note {
                                                        ui.add_space(8.0);
                                                        ui.label(
                                                            RichText::new(note)
                                                                .size(12.5)
                                                                .color(TEXT_MUTED),
                                                        );
                                                    }

                                                    ui.add_space(14.0);
                                                    Frame::new()
                                                        .fill(BG_DEEP)
                                                        .corner_radius(CornerRadius::same(12))
                                                        .inner_margin(Margin::same(14))
                                                        .show(ui, |ui| {
                                                            ui.with_layout(
                                                                Layout::top_down(Align::LEFT),
                                                                |ui| {
                                                                    ui.label(
                                                                        RichText::new("How to pair:")
                                                                            .strong()
                                                                            .size(13.0)
                                                                            .color(TEXT_PRIMARY),
                                                                    );
                                                                    ui.add_space(4.0);
                                                                    ui.label(
                                                                        RichText::new("1. Open WhatsApp on your phone")
                                                                            .size(12.5)
                                                                            .color(TEXT_MUTED),
                                                                    );
                                                                    ui.label(
                                                                        RichText::new("2. Go to Menu (⋮) or Settings → Linked Devices")
                                                                            .size(12.5)
                                                                            .color(TEXT_MUTED),
                                                                    );
                                                                    ui.label(
                                                                        RichText::new("3. Tap 'Link a Device' and scan the QR code")
                                                                            .size(12.5)
                                                                            .color(TEXT_MUTED),
                                                                    );
                                                                },
                                                            );
                                                        });

                                                    ui.add_space(10.0);
                                                    if pill_button(
                                                        ui,
                                                        "Refresh QR",
                                                        BG_HEADER,
                                                        TEXT_SECONDARY,
                                                        "Generate a fresh QR code",
                                                    ) {
                                                        self.cached_qr_payload = None;
                                                        self.qr_texture = None;
                                                        let _ = self
                                                            .cmd_tx
                                                            .send(BackendCommand::LogoutAndReset);
                                                    }
                                                }
                                                PairingTab::PhoneNumber => {
                                                    ui.label(
                                                        RichText::new(
                                                            "Enter your WhatsApp phone number with country code (e.g. +31612345678):",
                                                        )
                                                        .size(13.0)
                                                        .color(TEXT_MUTED),
                                                    );
                                                    ui.add_space(10.0);
                                                    ui.horizontal(|ui| {
                                                        let resp = ui.add_sized(
                                                            Vec2::new(240.0, 38.0),
                                                            TextEdit::singleline(&mut self.phone_input)
                                                                .hint_text("+31612345678")
                                                                .font(FontId::proportional(15.0)),
                                                        );
                                                        let enter_pressed = resp.lost_focus()
                                                            && ui.input(|i| i.key_pressed(Key::Enter));

                                                        let clicked = ui
                                                            .add_enabled(
                                                                !pairing.pair_code_loading,
                                                                egui::Button::new(
                                                                    RichText::new("Get Code")
                                                                        .strong()
                                                                        .color(BG_DEEP),
                                                                )
                                                                .fill(ACCENT_GREEN)
                                                                .min_size(Vec2::new(100.0, 38.0))
                                                                .corner_radius(CornerRadius::same(10)),
                                                            )
                                                            .clicked();

                                                        if (clicked || enter_pressed)
                                                            && !self.phone_input.trim().is_empty()
                                                        {
                                                            self.copied_pair_code = false;
                                                            let _ = self.cmd_tx.send(
                                                                BackendCommand::RequestPairCode {
                                                                    phone_number: self
                                                                        .phone_input
                                                                        .clone(),
                                                                },
                                                            );
                                                        }
                                                    });

                                                    if pairing.pair_code_loading {
                                                        ui.add_space(14.0);
                                                        ui.spinner();
                                                        ui.label(
                                                            RichText::new("Requesting pairing code...")
                                                                .color(TEXT_MUTED),
                                                        );
                                                    }

                                                    if let Some(err) = &pairing.pair_code_error {
                                                        ui.add_space(10.0);
                                                        ui.label(
                                                            RichText::new(err)
                                                                .size(12.5)
                                                                .color(CORAL_RED),
                                                        );
                                                    }

                                                    if let Some(code) = &pairing.pair_code {
                                                        ui.add_space(16.0);
                                                        let formatted = format_pair_code(code);
                                                        Frame::new()
                                                            .fill(BG_DEEP)
                                                            .corner_radius(CornerRadius::same(12))
                                                            .stroke(Stroke::new(1.5, ACCENT_GREEN))
                                                            .inner_margin(Margin::symmetric(24, 16))
                                                            .show(ui, |ui| {
                                                                ui.label(
                                                                    RichText::new(&formatted)
                                                                        .monospace()
                                                                        .strong()
                                                                        .size(30.0)
                                                                        .color(ACCENT_BRIGHT),
                                                                );
                                                            });
                                                        ui.add_space(8.0);
                                                        ui.horizontal(|ui| {
                                                            let copy_lbl = if self.copied_pair_code {
                                                                "Copied!"
                                                            } else {
                                                                "Copy Code"
                                                            };
                                                            if pill_button(
                                                                ui,
                                                                copy_lbl,
                                                                BG_HEADER,
                                                                TEXT_PRIMARY,
                                                                "Copy 8-character code",
                                                            ) {
                                                                ui.ctx().copy_text(code.clone());
                                                                self.copied_pair_code = true;
                                                            }
                                                            if pill_button(
                                                                ui,
                                                                "Cancel Code",
                                                                BG_HEADER,
                                                                TEXT_MUTED,
                                                                "Cancel pairing code",
                                                            ) {
                                                                let _ = self.cmd_tx.send(
                                                                    BackendCommand::CancelPairCode,
                                                                );
                                                            }
                                                        });
                                                    }
                                                }
                                            }
                                        }
                                    }
                                });
                            });
                    });
                });
            });
    }

    fn refresh_chat_list_cache(&mut self) -> (Option<String>, u32, u64) {
        let guard = self.state.lock().unwrap();
        let rev = guard.revision;
        let total_unread = guard.total_unread();
        let active_chat = guard.active_chat.clone();
        let avatar_ver = guard.avatar_version;

        if self.cached_list_rev != rev
            || self.cached_list_query != self.search_query
            || self.cached_list_filter != self.chat_filter
        {
            let jids = guard.sorted_chat_jids(&self.search_query, self.chat_filter);
            self.cached_chat_rows = jids
                .into_iter()
                .filter_map(|jid| {
                    let chat = guard.chats.get(&jid)?;
                    let display_name = if chat.name.is_empty() {
                        guard.resolve_name(&chat.jid)
                    } else {
                        chat.name.clone()
                    };
                    let avatar_path = guard.resolve_avatar(&chat.jid).map(str::to_string);
                    Some(ChatRowView {
                        jid: chat.jid.clone(),
                        name: display_name,
                        avatar_path,
                        is_group: chat.is_group,
                        unread: chat.unread_count,
                        pinned: chat.pinned,
                        preview: guard.resolve_mentions(&chat.last_message_preview),
                        typing: chat.is_typing_now().map(str::to_string),
                        time_str: format_chat_time(chat.last_timestamp),
                    })
                })
                .collect();
            self.cached_list_rev = rev;
            self.cached_list_query = self.search_query.clone();
            self.cached_list_filter = self.chat_filter;
        }
        (active_chat, total_unread, avatar_ver)
    }

    fn refresh_active_chat_cache(&mut self, chat_jid: &str) -> u64 {
        let guard = self.state.lock().unwrap();
        let rev = guard.revision;
        let avatar_ver = guard.avatar_version;

        if self.cached_active_rev != rev || self.cached_active_jid.as_deref() != Some(chat_jid) {
            self.cached_active_snapshot = guard.chats.get(chat_jid).map(|c| {
                let display_name = if c.name.is_empty() {
                    guard.resolve_name(&c.jid)
                } else {
                    c.name.clone()
                };
                let chat_avatar = guard.resolve_avatar(&c.jid).map(str::to_string);
                let mut sender_avatars = HashMap::new();
                if c.is_group {
                    for m in &c.messages {
                        if !m.from_me && !sender_avatars.contains_key(&m.sender_jid) {
                            if let Some(p) = guard.resolve_avatar(&m.sender_jid) {
                                sender_avatars.insert(m.sender_jid.clone(), p.to_string());
                            }
                        }
                    }
                }
                let resolved_texts: Vec<String> = c
                    .messages
                    .iter()
                    .map(|m| guard.resolve_mentions(&m.text))
                    .collect();
                ActiveChatSnapshot {
                    chat: c.clone(),
                    display_name,
                    chat_avatar,
                    sender_avatars,
                    resolved_texts,
                }
            });
            self.cached_active_rev = rev;
            self.cached_active_jid = Some(chat_jid.to_string());
        }
        avatar_ver
    }

    fn render_chat_workspace(&mut self, ui: &mut Ui) {
        let active_chat = self.state.lock().unwrap().active_chat.clone();

        if self.compact_mode {
            if let Some(jid) = active_chat {
                self.render_conversation_panel(ui, &jid, true);
            } else {
                CentralPanel::default()
                    .frame(Frame::new().fill(BG_PANEL).inner_margin(Margin::ZERO))
                    .show(ui, |ui| {
                        self.render_chat_list_contents(ui);
                    });
            }
            return;
        }

        Panel::left("chat_sidebar")
            .resizable(true)
            .default_size(330.0)
            .min_size(260.0)
            .max_size(440.0)
            .frame(
                Frame::new()
                    .fill(BG_PANEL)
                    .inner_margin(Margin::ZERO)
                    .stroke(Stroke::new(1.0, BORDER_SUBTLE)),
            )
            .show(ui, |ui| {
                self.render_chat_list_contents(ui);
            });

        if let Some(jid) = active_chat {
            self.render_conversation_panel(ui, &jid, false);
        } else {
            CentralPanel::default()
                .frame(Frame::new().fill(BG_DEEP).inner_margin(Margin::same(24)))
                .show(ui, |ui| {
                    self.paint_tiled_wallpaper(ui);
                    ui.vertical_centered(|ui| {
                        ui.add_space(ui.available_height() * 0.34);
                        Frame::new()
                            .fill(Color32::from_rgba_unmultiplied(17, 27, 33, 235))
                            .corner_radius(CornerRadius::same(18))
                            .stroke(Stroke::new(1.0, BORDER_SUBTLE))
                            .shadow(Shadow {
                                offset: [0, 4],
                                blur: 16,
                                spread: 0,
                                color: Color32::from_rgba_unmultiplied(0, 0, 0, 100),
                            })
                            .inner_margin(Margin::symmetric(34, 26))
                            .show(ui, |ui| {
                                ui.vertical_centered(|ui| {
                                    ui.label(
                                        RichText::new("WhatsApp")
                                            .strong()
                                            .size(22.0)
                                            .color(TEXT_PRIMARY),
                                    );
                                    ui.add_space(6.0);
                                    ui.label(
                                        RichText::new(
                                            "Select a chat on the left or click '+ New' to start a conversation.",
                                        )
                                        .size(13.5)
                                        .color(TEXT_MUTED),
                                    );
                                });
                            });
                    });
                });
        }
    }

    fn render_chat_list_contents(&mut self, ui: &mut Ui) {
        let (active_chat, total_unread, avatar_ver) = self.refresh_chat_list_cache();

        Frame::new()
            .fill(BG_PANEL)
            .inner_margin(Margin::symmetric(12, 10))
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    let search_w = (ui.available_width() - 68.0).max(100.0);
                    Frame::new()
                        .fill(BG_HEADER)
                        .corner_radius(CornerRadius::same(18))
                        .inner_margin(Margin::symmetric(12, 5))
                        .show(ui, |ui| {
                            ui.set_width(search_w - 24.0);
                            ui.horizontal(|ui| {
                                ui.add_sized(
                                    Vec2::new(
                                        (ui.available_width()
                                            - if self.search_query.is_empty() {
                                                0.0
                                            } else {
                                                22.0
                                            })
                                        .max(60.0),
                                        22.0,
                                    ),
                                    TextEdit::singleline(&mut self.search_query)
                                        .frame(Frame::NONE)
                                        .hint_text("Search chats..."),
                                );
                                if !self.search_query.is_empty()
                                    && ui
                                        .add(
                                            egui::Button::new(
                                                RichText::new("×").size(14.0).color(TEXT_MUTED),
                                            )
                                            .frame(false),
                                        )
                                        .clicked()
                                {
                                    self.search_query.clear();
                                }
                            });
                        });

                    if ui
                        .add(
                            egui::Button::new(
                                RichText::new("+ New").strong().size(12.5).color(BG_DEEP),
                            )
                            .fill(ACCENT_GREEN)
                            .min_size(Vec2::new(58.0, 32.0))
                            .corner_radius(CornerRadius::same(16)),
                        )
                        .on_hover_text("Start a new chat by phone number")
                        .clicked()
                    {
                        self.show_new_chat_modal = !self.show_new_chat_modal;
                        self.new_chat_error = None;
                    }
                });

                ui.add_space(8.0);
                ui.horizontal(|ui| {
                    filter_chip(ui, "All", self.chat_filter == ChatFilter::All, || {
                        self.chat_filter = ChatFilter::All;
                    });
                    let unread_label = if total_unread > 0 {
                        format!("Unread ({total_unread})")
                    } else {
                        "Unread".into()
                    };
                    filter_chip(
                        ui,
                        &unread_label,
                        self.chat_filter == ChatFilter::Unread,
                        || {
                            self.chat_filter = ChatFilter::Unread;
                        },
                    );
                    filter_chip(
                        ui,
                        "Groups",
                        self.chat_filter == ChatFilter::Groups,
                        || {
                            self.chat_filter = ChatFilter::Groups;
                        },
                    );
                });

                if self.show_new_chat_modal {
                    ui.add_space(8.0);
                    Frame::new()
                        .fill(BG_HEADER)
                        .corner_radius(CornerRadius::same(12))
                        .stroke(Stroke::new(1.0, BORDER_SUBTLE))
                        .inner_margin(Margin::same(10))
                        .show(ui, |ui| {
                            ui.label(
                                RichText::new("New Chat by Phone Number")
                                    .strong()
                                    .size(12.5)
                                    .color(TEXT_PRIMARY),
                            );
                            ui.add_space(5.0);
                            ui.horizontal(|ui| {
                                let w = (ui.available_width() - 62.0).max(90.0);
                                let resp = ui.add_sized(
                                    Vec2::new(w, 30.0),
                                    TextEdit::singleline(&mut self.new_chat_phone)
                                        .hint_text("+31612345678"),
                                );
                                let enter =
                                    resp.lost_focus() && ui.input(|i| i.key_pressed(Key::Enter));
                                if ui
                                    .add(
                                        egui::Button::new(
                                            RichText::new("Open").strong().color(BG_DEEP),
                                        )
                                        .fill(ACCENT_GREEN)
                                        .corner_radius(CornerRadius::same(8)),
                                    )
                                    .clicked()
                                    || enter
                                {
                                    let digits: String = self
                                        .new_chat_phone
                                        .chars()
                                        .filter(|c| c.is_ascii_digit())
                                        .collect();
                                    if digits.len() >= 6 {
                                        let jid = format!("{digits}@s.whatsapp.net");
                                        {
                                            let mut guard = self.state.lock().unwrap();
                                            guard.ensure_chat(&jid, None);
                                            guard.bump();
                                        }
                                        self.select_chat(jid);
                                        self.new_chat_phone.clear();
                                        self.new_chat_error = None;
                                        self.show_new_chat_modal = false;
                                    } else {
                                        self.new_chat_error = Some(
                                            "Enter a valid phone number with country code.".into(),
                                        );
                                    }
                                }
                            });
                            if let Some(err) = &self.new_chat_error {
                                ui.add_space(4.0);
                                ui.label(RichText::new(err).size(11.5).color(CORAL_RED));
                            }
                        });
                }
            });

        ui.separator();

        if self.cached_chat_rows.is_empty() {
            ui.add_space(40.0);
            ui.vertical_centered(|ui| {
                ui.label(
                    RichText::new(match self.chat_filter {
                        ChatFilter::Unread => "All caught up — no unread chats",
                        ChatFilter::Groups => "No group chats yet",
                        ChatFilter::All if !self.search_query.is_empty() => "No matching chats",
                        ChatFilter::All => "No chats yet",
                    })
                    .size(13.5)
                    .color(TEXT_MUTED),
                );
            });
            return;
        }

        let row_count = self.cached_chat_rows.len();
        let mut clicked_jid: Option<String> = None;

        ScrollArea::vertical()
            .id_salt("chat_list_scroll")
            .auto_shrink([false, false])
            .show_rows(ui, 70.0, row_count, |ui, row_range| {
                for idx in row_range {
                    let row = self.cached_chat_rows[idx].clone();
                    let selected = active_chat.as_deref() == Some(row.jid.as_str());
                    if self.render_chat_row(ui, &row, selected, avatar_ver) {
                        clicked_jid = Some(row.jid);
                    }
                }
            });

        if let Some(jid) = clicked_jid {
            self.select_chat(jid);
        }
    }

    fn render_chat_row(
        &mut self,
        ui: &mut Ui,
        row: &ChatRowView,
        selected: bool,
        avatar_ver: u64,
    ) -> bool {
        let outer = Vec2::new(ui.available_width(), 68.0);
        let (outer_rect, response) = ui.allocate_exact_size(outer, Sense::click());
        let card_rect = outer_rect.shrink2(Vec2::new(7.0, 2.0));

        let bg = if selected {
            BG_SELECTED
        } else if response.hovered() {
            BG_HOVER
        } else {
            BG_PANEL
        };

        ui.painter()
            .rect_filled(card_rect, CornerRadius::same(12), bg);

        if selected {
            let accent_bar = Rect::from_min_size(
                Pos2::new(card_rect.left() + 1.5, card_rect.top() + 14.0),
                Vec2::new(3.0, card_rect.height() - 28.0),
            );
            ui.painter()
                .rect_filled(accent_bar, CornerRadius::same(2), ACCENT_BRIGHT);
        }

        let inner_rect = card_rect.shrink2(Vec2::new(10.0, 8.0));
        let mut child = ui.new_child(egui::UiBuilder::new().max_rect(inner_rect));
        child.horizontal_centered(|ui| {
            self.draw_avatar_or_initials(
                ui,
                &row.name,
                &row.jid,
                row.avatar_path.as_deref(),
                avatar_ver,
                44.0,
                if row.unread > 0 {
                    Some(ACCENT_BRIGHT)
                } else {
                    None
                },
            );
            ui.add_space(9.0);

            ui.vertical(|ui| {
                ui.horizontal(|ui| {
                    let mut title = String::new();
                    if row.pinned {
                        title.push_str("★ ");
                    }
                    title.push_str(&row.name);

                    let name_rt = if row.unread > 0 {
                        RichText::new(truncate_chars(&title, 25))
                            .strong()
                            .size(14.0)
                            .color(TEXT_PRIMARY)
                    } else {
                        RichText::new(truncate_chars(&title, 25))
                            .size(14.0)
                            .color(TEXT_PRIMARY)
                    };
                    ui.label(name_rt);

                    if row.is_group {
                        Frame::new()
                            .fill(BG_HEADER)
                            .corner_radius(CornerRadius::same(4))
                            .inner_margin(Margin::symmetric(4, 0))
                            .show(ui, |ui| {
                                ui.label(RichText::new("GRP").size(9.0).color(TEXT_MUTED));
                            });
                    }

                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.label(
                            RichText::new(&row.time_str)
                                .size(11.0)
                                .color(if row.unread > 0 {
                                    ACCENT_BRIGHT
                                } else {
                                    TEXT_MUTED
                                }),
                        );
                    });
                });

                ui.add_space(3.0);

                ui.horizontal(|ui| {
                    if let Some(typing) = &row.typing {
                        ui.label(RichText::new(typing).size(12.0).color(ACCENT_BRIGHT));
                    } else {
                        let preview = if row.preview.is_empty() {
                            "No messages yet".to_string()
                        } else {
                            truncate_chars(&row.preview, 31)
                        };
                        ui.label(
                            RichText::new(preview)
                                .size(12.0)
                                .color(if row.unread > 0 {
                                    TEXT_SECONDARY
                                } else {
                                    TEXT_MUTED
                                }),
                        );
                    }

                    if row.unread > 0 {
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            Frame::new()
                                .fill(ACCENT_BRIGHT)
                                .corner_radius(CornerRadius::same(10))
                                .inner_margin(Margin::symmetric(6, 1))
                                .show(ui, |ui| {
                                    ui.label(
                                        RichText::new(row.unread.to_string())
                                            .strong()
                                            .size(10.5)
                                            .color(BG_DEEP),
                                    );
                                });
                        });
                    }
                });
            });
        });

        response.clicked()
    }

    fn render_conversation_panel(&mut self, ui: &mut Ui, chat_jid: &str, show_back_button: bool) {
        let avatar_ver = self.refresh_active_chat_cache(chat_jid);
        let Some(snap) = self.cached_active_snapshot.take() else {
            self.state.lock().unwrap().active_chat = None;
            return;
        };

        let is_connected = self.state.lock().unwrap().connection.is_connected();
        let has_active_call = self.state.lock().unwrap().active_call.is_some();

        // Chat header with profile photo + Voice Call button
        Panel::top("chat_header")
            .frame(
                Frame::new()
                    .fill(BG_HEADER)
                    .inner_margin(Margin::symmetric(14, 9))
                    .stroke(Stroke::new(1.0, BORDER_SUBTLE)),
            )
            .show(ui, |ui| {
                ui.horizontal_centered(|ui| {
                    if show_back_button {
                        if ui
                            .add(
                                egui::Button::new(RichText::new("←").strong().size(16.0))
                                    .fill(BG_PANEL)
                                    .corner_radius(CornerRadius::same(10)),
                            )
                            .clicked()
                        {
                            self.state.lock().unwrap().active_chat = None;
                        }
                        ui.add_space(4.0);
                    }

                    self.draw_avatar_or_initials(
                        ui,
                        &snap.display_name,
                        &snap.chat.jid,
                        snap.chat_avatar.as_deref(),
                        avatar_ver,
                        40.0,
                        None,
                    );
                    ui.add_space(9.0);

                    ui.vertical(|ui| {
                        ui.label(
                            RichText::new(&snap.display_name)
                                .strong()
                                .size(15.5)
                                .color(TEXT_PRIMARY),
                        );
                        if let Some(typing) = snap.chat.is_typing_now() {
                            ui.label(RichText::new(typing).size(12.0).color(ACCENT_BRIGHT));
                        } else {
                            let subtitle = if snap.chat.is_group {
                                "Group conversation".to_string()
                            } else {
                                snap.chat
                                    .jid
                                    .split('@')
                                    .next()
                                    .map(|u| format!("+{u}"))
                                    .unwrap_or_else(|| snap.chat.jid.clone())
                            };
                            ui.label(RichText::new(subtitle).size(11.5).color(TEXT_MUTED));
                        }
                    });

                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        // Voice Call circular button (for 1:1 chats)
                        if !snap.chat.is_group {
                            let can_call = is_connected && !has_active_call;
                            let call_resp = draw_circle_icon_button(
                                ui,
                                36.0,
                                if can_call { ACCENT_SOFT } else { BG_PANEL },
                                |p, c| {
                                    draw_phone_glyph(
                                        p,
                                        c,
                                        if can_call { ACCENT_BRIGHT } else { TEXT_MUTED },
                                    );
                                },
                            )
                            .on_hover_text(if can_call {
                                "Start WhatsApp voice call"
                            } else if has_active_call {
                                "Already in a call"
                            } else {
                                "Waiting for connection"
                            });
                            if call_resp.clicked() && can_call {
                                let _ = self.cmd_tx.send(BackendCommand::StartVoiceCall {
                                    peer_jid: snap.chat.jid.clone(),
                                });
                            }
                        }
                    });
                });
            });

        // Composer + Sticker Picker + Attach drawers
        self.render_composer_panel(ui, &snap.chat.jid);

        // Message Feed
        CentralPanel::default()
            .frame(Frame::new().fill(BG_DEEP).inner_margin(Margin::symmetric(18, 6)))
            .show(ui, |ui| {
                self.paint_tiled_wallpaper(ui);

                ScrollArea::vertical()
                    .id_salt(("messages_scroll", &snap.chat.jid))
                    .stick_to_bottom(true)
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        let total = snap.chat.messages.len();
                        if total == 0 {
                            ui.add_space(48.0);
                            ui.vertical_centered(|ui| {
                                Frame::new()
                                    .fill(Color32::from_rgba_unmultiplied(17, 27, 33, 220))
                                    .corner_radius(CornerRadius::same(12))
                                    .inner_margin(Margin::symmetric(18, 12))
                                    .show(ui, |ui| {
                                        ui.label(
                                            RichText::new("No messages yet — say hi below!")
                                                .size(13.0)
                                                .color(TEXT_MUTED),
                                        );
                                    });
                            });
                            return;
                        }

                        let start_idx = total.saturating_sub(self.visible_msg_limit);
                        if start_idx > 0 {
                            ui.add_space(8.0);
                            ui.vertical_centered(|ui| {
                                if pill_button(
                                    ui,
                                    &format!("Load older messages ({start_idx} more)"),
                                    BG_PANEL,
                                    TEXT_SECONDARY,
                                    "Show earlier messages in this chat",
                                ) {
                                    self.visible_msg_limit += 120;
                                }
                            });
                        }

                        let max_bubble_w = (ui.available_width() * 0.68).clamp(220.0, 540.0);
                        let mut last_day = String::new();
                        let mut prev_sender: Option<(bool, String)> = None;

                        for (offset, msg) in snap.chat.messages[start_idx..].iter().enumerate() {
                            let resolved_text = snap
                                .resolved_texts
                                .get(start_idx + offset)
                                .map(String::as_str)
                                .unwrap_or(msg.text.as_str());
                            let day = format_day_divider(msg.timestamp);
                            if !day.is_empty() && day != last_day {
                                last_day = day.clone();
                                prev_sender = None;
                                ui.add_space(12.0);
                                ui.vertical_centered(|ui| {
                                    Frame::new()
                                        .fill(Color32::from_rgba_unmultiplied(21, 32, 39, 240))
                                        .corner_radius(CornerRadius::same(10))
                                        .stroke(Stroke::new(0.6, BORDER_SUBTLE))
                                        .shadow(Shadow {
                                            offset: [0, 1],
                                            blur: 4,
                                            spread: 0,
                                            color: Color32::from_rgba_unmultiplied(0, 0, 0, 70),
                                        })
                                        .inner_margin(Margin::symmetric(12, 4))
                                        .show(ui, |ui| {
                                            ui.label(
                                                RichText::new(&day)
                                                    .size(11.5)
                                                    .color(TEXT_SECONDARY),
                                            );
                                        });
                                });
                                ui.add_space(6.0);
                            }

                            let same_as_prev = prev_sender
                                .as_ref()
                                .map(|(fm, sj)| *fm == msg.from_me && sj == &msg.sender_jid)
                                .unwrap_or(false);

                            ui.add_space(if same_as_prev { 2.5 } else { 8.0 });

                            let sender_avatar =
                                snap.sender_avatars.get(&msg.sender_jid).map(String::as_str);
                            self.render_message_item(
                                ui,
                                msg,
                                resolved_text,
                                snap.chat.is_group,
                                !same_as_prev,
                                sender_avatar,
                                avatar_ver,
                                max_bubble_w,
                            );

                            prev_sender = Some((msg.from_me, msg.sender_jid.clone()));
                        }
                        ui.add_space(12.0);
                    });
            });

        // Put snapshot back into cache for next frame (zero-clone reuse!)
        self.cached_active_snapshot = Some(snap);
    }

    fn render_composer_panel(&mut self, ui: &mut Ui, chat_jid: &str) {
        let is_connected = self.state.lock().unwrap().connection.is_connected();

        // Group @mention autocomplete strip when typing `@...`
        if let Some((at_idx, query)) = active_mention_query(&self.composer_text) {
            let candidates = self
                .state
                .lock()
                .unwrap()
                .group_mention_candidates(chat_jid, query);
            if !candidates.is_empty() {
                let mut picked: Option<(String, String)> = None;
                Panel::bottom("mention_autocomplete_bar")
                    .frame(
                        Frame::new()
                            .fill(BG_PANEL)
                            .inner_margin(Margin::symmetric(12, 6))
                            .stroke(Stroke::new(1.0, BORDER_SUBTLE)),
                    )
                    .show(ui, |ui| {
                        ui.horizontal_wrapped(|ui| {
                            ui.label(RichText::new("Mention:").size(11.5).color(TEXT_MUTED));
                            for (jid, name) in &candidates {
                                if pill_button(
                                    ui,
                                    &format!("@{name}"),
                                    BG_HEADER,
                                    STATUS_BLUE,
                                    "Insert @mention",
                                ) {
                                    picked = Some((jid.clone(), name.clone()));
                                }
                            }
                        });
                    });
                if let Some((jid, name)) = picked {
                    let prefix = &self.composer_text[..at_idx];
                    self.composer_text = format!("{prefix}@{name} ");
                    self.composer_mentions.retain(|(n, _)| n != &name);
                    self.composer_mentions.push((name, jid));
                }
            }
        }

        // Spacious Sticker Picker Drawer with Favorites, Recent, and Starter Pack
        if self.show_sticker_picker {
            let (favorite_stickers, recent_stickers) = {
                let guard = self.state.lock().unwrap();
                (guard.favorite_stickers.clone(), guard.recent_stickers.clone())
            };
            Panel::bottom("sticker_picker_drawer")
                .frame(
                    Frame::new()
                        .fill(BG_PANEL)
                        .inner_margin(Margin::symmetric(14, 10))
                        .stroke(Stroke::new(1.0, BORDER_SUBTLE)),
                )
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.label(
                            RichText::new("Stickers")
                                .strong()
                                .size(14.0)
                                .color(TEXT_PRIMARY),
                        );
                        ui.add_space(8.0);

                        let fav_lbl = if favorite_stickers.is_empty() {
                            "★ Favorites".to_string()
                        } else {
                            format!("★ Favorites ({})", favorite_stickers.len())
                        };
                        filter_chip(
                            ui,
                            &fav_lbl,
                            self.sticker_tab == StickerTab::Favorites,
                            || self.sticker_tab = StickerTab::Favorites,
                        );

                        let recent_lbl = if recent_stickers.is_empty() {
                            "Recent".to_string()
                        } else {
                            format!("Recent ({})", recent_stickers.len())
                        };
                        filter_chip(
                            ui,
                            &recent_lbl,
                            self.sticker_tab == StickerTab::Recent,
                            || self.sticker_tab = StickerTab::Recent,
                        );
                        filter_chip(
                            ui,
                            "Starter Pack",
                            self.sticker_tab == StickerTab::Starter,
                            || self.sticker_tab = StickerTab::Starter,
                        );

                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            if ui
                                .add(
                                    egui::Button::new(
                                        RichText::new("×").size(16.0).color(TEXT_MUTED),
                                    )
                                    .frame(false),
                                )
                                .clicked()
                            {
                                self.show_sticker_picker = false;
                            }

                            if pill_button(
                                ui,
                                "+ Image as Sticker",
                                ACCENT_SOFT,
                                ACCENT_BRIGHT,
                                "Pick any PNG, JPG, GIF, or WebP to send as a WhatsApp sticker",
                            ) {
                                let ctx = ui.ctx().clone();
                                self.launch_file_picker(
                                    &ctx,
                                    chat_jid.to_string(),
                                    FilePickIntent::Sticker,
                                );
                            }
                        });
                    });

                    ui.add_space(10.0);

                    let items: Vec<(String, PathBuf)> = match self.sticker_tab {
                        StickerTab::Favorites => favorite_stickers
                            .iter()
                            .map(|p| ("Favorite Sticker".to_string(), PathBuf::from(p)))
                            .collect(),
                        StickerTab::Recent => recent_stickers
                            .iter()
                            .map(|p| ("Sticker".to_string(), PathBuf::from(p)))
                            .collect(),
                        StickerTab::Starter => self.starter_stickers.clone(),
                    };

                    if items.is_empty() {
                        ui.vertical_centered(|ui| {
                            ui.add_space(36.0);
                            ui.label(
                                RichText::new(match self.sticker_tab {
                                    StickerTab::Favorites => {
                                        "No favorite stickers yet — click the ★ on any sticker in chat or in Recent to favorite it!"
                                    }
                                    StickerTab::Recent => {
                                        "Your received & synced stickers show up here automatically — or use Starter Pack / + Image as Sticker."
                                    }
                                    StickerTab::Starter => "No starter stickers found.",
                                })
                                .size(13.0)
                                .color(TEXT_MUTED),
                            );
                            ui.add_space(36.0);
                        });
                    } else {
                        let mut send_path: Option<PathBuf> = None;
                        let mut toggle_fav_path: Option<String> = None;

                        ScrollArea::vertical()
                            .id_salt("sticker_grid_scroll")
                            .max_height(310.0)
                            .show(ui, |ui| {
                                ui.horizontal_wrapped(|ui| {
                                    ui.spacing_mut().item_spacing = Vec2::splat(10.0);
                                    for (label, path) in &items {
                                        let path_str = path.to_string_lossy().to_string();
                                        let is_fav = favorite_stickers.iter().any(|f| f == &path_str);

                                        let (rect, resp) = ui.allocate_exact_size(
                                            Vec2::splat(98.0),
                                            Sense::click(),
                                        );
                                        let tile_bg = if resp.hovered() {
                                            BG_SELECTED
                                        } else {
                                            BG_HEADER
                                        };
                                        ui.painter().rect_filled(
                                            rect,
                                            CornerRadius::same(14),
                                            tile_bg,
                                        );
                                        if let Some((tex_id, _)) =
                                            self.get_media_texture_async(&path_str, 192)
                                        {
                                            let img_rect =
                                                rect.shrink(if resp.hovered() { 5.0 } else { 8.0 });
                                            ui.painter().image(
                                                tex_id,
                                                img_rect,
                                                Rect::from_min_max(Pos2::ZERO, Pos2::new(1.0, 1.0)),
                                                Color32::WHITE,
                                            );
                                        }

                                        // Corner favorite star button
                                        let star_rect = Rect::from_min_size(
                                            Pos2::new(rect.right() - 24.0, rect.top() + 3.0),
                                            Vec2::splat(21.0),
                                        );
                                        let star_id = ui.make_persistent_id(("stk_fav", &path_str));
                                        let star_resp =
                                            ui.interact(star_rect, star_id, Sense::click());
                                        if is_fav || resp.hovered() || star_resp.hovered() {
                                            ui.painter().circle_filled(
                                                star_rect.center(),
                                                10.0,
                                                Color32::from_rgba_unmultiplied(11, 20, 26, 190),
                                            );
                                            ui.painter().text(
                                                star_rect.center(),
                                                Align2::CENTER_CENTER,
                                                if is_fav { "★" } else { "☆" },
                                                FontId::proportional(13.0),
                                                if is_fav { AMBER } else { TEXT_SECONDARY },
                                            );
                                        }
                                        if star_resp
                                            .on_hover_text(if is_fav {
                                                "Remove from Favorites"
                                            } else {
                                                "Add to Favorites"
                                            })
                                            .clicked()
                                        {
                                            toggle_fav_path = Some(path_str);
                                        } else if resp
                                            .on_hover_text(format!("Click to send {label}"))
                                            .clicked()
                                        {
                                            send_path = Some(path.clone());
                                        }
                                    }
                                });
                            });

                        if let Some(fav_p) = toggle_fav_path {
                            let snapshot = {
                                let mut guard = self.state.lock().unwrap();
                                guard.toggle_favorite_sticker(&fav_p);
                                guard.clone()
                            };
                            std::thread::spawn(move || snapshot.save_cache());
                        } else if let Some(p) = send_path {
                            self.show_sticker_picker = false;
                            let _ = self.cmd_tx.send(BackendCommand::SendSticker {
                                chat_jid: chat_jid.to_string(),
                                file_path: p.to_string_lossy().to_string(),
                            });
                        }
                    }
                });
        }

        // Compact Attach Drawer
        if self.show_attach_bar {
            Panel::bottom("attach_bar_drawer")
                .frame(
                    Frame::new()
                        .fill(BG_PANEL)
                        .inner_margin(Margin::symmetric(14, 8))
                        .stroke(Stroke::new(1.0, BORDER_SUBTLE)),
                )
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.label(RichText::new("Attach:").size(12.5).color(TEXT_MUTED));
                        if pill_button(
                            ui,
                            "Photo",
                            BG_HEADER,
                            TEXT_PRIMARY,
                            "Send a photo from your computer",
                        ) {
                            let ctx = ui.ctx().clone();
                            self.launch_file_picker(
                                &ctx,
                                chat_jid.to_string(),
                                FilePickIntent::Photo,
                            );
                        }
                        if pill_button(
                            ui,
                            "Audio File",
                            BG_HEADER,
                            TEXT_PRIMARY,
                            "Send an MP3, OGG, WAV, or M4A audio file",
                        ) {
                            let ctx = ui.ctx().clone();
                            self.launch_file_picker(
                                &ctx,
                                chat_jid.to_string(),
                                FilePickIntent::Audio,
                            );
                        }
                        if pill_button(
                            ui,
                            "Image as Sticker",
                            BG_HEADER,
                            ACCENT_BRIGHT,
                            "Convert any image to a 512×512 WhatsApp sticker",
                        ) {
                            let ctx = ui.ctx().clone();
                            self.launch_file_picker(
                                &ctx,
                                chat_jid.to_string(),
                                FilePickIntent::Sticker,
                            );
                        }
                    });
                });
        }

        // Composer Bar
        Panel::bottom("chat_composer")
            .frame(
                Frame::new()
                    .fill(BG_HEADER)
                    .inner_margin(Margin::symmetric(12, 9))
                    .stroke(Stroke::new(1.0, BORDER_SUBTLE)),
            )
            .show(ui, |ui| {
                if self.voice_recorder.is_some() || self.recording_encoding {
                    ui.ctx().request_repaint_after(Duration::from_millis(60));
                    self.render_recording_bar(ui, chat_jid);
                    return;
                }

                let send_on_enter = ui.input(|i| i.key_pressed(Key::Enter) && !i.modifiers.shift);
                let mut should_send = false;

                ui.horizontal_centered(|ui| {
                    // Sticker button
                    let stk_resp = draw_circle_icon_button(
                        ui,
                        36.0,
                        if self.show_sticker_picker {
                            ACCENT_SOFT
                        } else {
                            BG_PANEL
                        },
                        |painter, center| {
                            draw_sticker_glyph(
                                painter,
                                center,
                                if self.show_sticker_picker {
                                    ACCENT_BRIGHT
                                } else {
                                    TEXT_SECONDARY
                                },
                            );
                        },
                    )
                    .on_hover_text("Stickers");
                    if stk_resp.clicked() && is_connected {
                        self.show_sticker_picker = !self.show_sticker_picker;
                        if self.show_sticker_picker {
                            self.show_attach_bar = false;
                            let (has_fav, has_rec) = {
                                let guard = self.state.lock().unwrap();
                                (!guard.favorite_stickers.is_empty(), !guard.recent_stickers.is_empty())
                            };
                            if has_fav {
                                self.sticker_tab = StickerTab::Favorites;
                            } else if has_rec {
                                self.sticker_tab = StickerTab::Recent;
                            }
                        }
                    }

                    // Attach (+) button
                    let att_resp = draw_circle_icon_button(
                        ui,
                        36.0,
                        if self.show_attach_bar {
                            ACCENT_SOFT
                        } else {
                            BG_PANEL
                        },
                        |painter, center| {
                            draw_plus_glyph(
                                painter,
                                center,
                                if self.show_attach_bar {
                                    ACCENT_BRIGHT
                                } else {
                                    TEXT_SECONDARY
                                },
                            );
                        },
                    )
                    .on_hover_text("Attach photo, audio file, or sticker");
                    if att_resp.clicked() && is_connected {
                        self.show_attach_bar = !self.show_attach_bar;
                        if self.show_attach_bar {
                            self.show_sticker_picker = false;
                        }
                    }

                    // Rounded pill composer input
                    let input_w = (ui.available_width() - 48.0).max(110.0);
                    Frame::new()
                        .fill(BG_INPUT)
                        .corner_radius(CornerRadius::same(19))
                        .inner_margin(Margin::symmetric(14, 7))
                        .show(ui, |ui| {
                            ui.set_width((input_w - 28.0).max(80.0));
                            let resp = ui.add_sized(
                                Vec2::new((input_w - 28.0).max(80.0), 22.0),
                                TextEdit::multiline(&mut self.composer_text)
                                    .frame(Frame::NONE)
                                    .desired_rows(1)
                                    .hint_text(if is_connected {
                                        "Type a message..."
                                    } else {
                                        "Waiting for connection..."
                                    })
                                    .interactive(is_connected),
                            );
                            if resp.has_focus() && send_on_enter {
                                if self.composer_text.ends_with('\n') {
                                    self.composer_text.pop();
                                }
                                if !self.composer_text.trim().is_empty() {
                                    should_send = true;
                                }
                            }
                        });

                    let has_text = !self.composer_text.trim().is_empty();
                    if has_text {
                        let send_btn = draw_circle_icon_button(
                            ui,
                            38.0,
                            if is_connected { ACCENT_GREEN } else { BG_INPUT },
                            |painter, center| draw_send_glyph(painter, center, BG_DEEP),
                        )
                        .on_hover_text("Send message (Enter)");
                        if send_btn.clicked() && is_connected {
                            should_send = true;
                        }
                    } else {
                        let mic_btn = draw_circle_icon_button(
                            ui,
                            38.0,
                            if is_connected { ACCENT_GREEN } else { BG_INPUT },
                            |painter, center| draw_mic_glyph(painter, center, BG_DEEP),
                        )
                        .on_hover_text("Record a Voice Note");
                        if mic_btn.clicked() && is_connected {
                            self.audio_player.stop();
                            self.show_sticker_picker = false;
                            self.show_attach_bar = false;
                            match VoiceRecorder::start() {
                                Ok(rec) => self.voice_recorder = Some(rec),
                                Err(e) => {
                                    let mut guard = self.state.lock().unwrap();
                                    guard.last_error_banner = Some(e);
                                    guard.bump();
                                }
                            }
                        }
                    }
                });

                if should_send && is_connected {
                    let text = std::mem::take(&mut self.composer_text);
                    let mentions = std::mem::take(&mut self.composer_mentions);
                    let _ = self.cmd_tx.send(BackendCommand::SendMessage {
                        chat_jid: chat_jid.to_string(),
                        text,
                        mentions,
                    });
                }
            });
    }

    fn render_recording_bar(&mut self, ui: &mut Ui, chat_jid: &str) {
        if self.recording_encoding {
            ui.horizontal_centered(|ui| {
                ui.spinner();
                ui.label(
                    RichText::new("Encoding & sending voice note...")
                        .size(13.0)
                        .color(TEXT_SECONDARY),
                );
            });
            return;
        }

        let mut action_cancel = false;
        let mut action_send = false;

        ui.horizontal_centered(|ui| {
            if draw_circle_icon_button(ui, 36.0, Color32::from_rgb(76, 26, 30), |p, c| {
                draw_close_glyph(p, c, CORAL_RED);
            })
            .on_hover_text("Discard voice note")
            .clicked()
            {
                action_cancel = true;
            }

            if let Some(rec) = &mut self.voice_recorder {
                let elapsed = rec.elapsed();
                let pulse = ((elapsed.as_secs_f32() * 3.5).sin() * 0.5 + 0.5).clamp(0.25, 1.0);
                let (dot_rect, _) = ui.allocate_exact_size(Vec2::splat(14.0), Sense::hover());
                ui.painter().circle_filled(
                    dot_rect.center(),
                    5.0,
                    Color32::from_rgba_unmultiplied(239, 68, 68, (pulse * 255.0) as u8),
                );

                ui.label(
                    RichText::new(format_duration(elapsed.as_secs() as u32))
                        .monospace()
                        .strong()
                        .size(14.0)
                        .color(TEXT_PRIMARY),
                );

                let bars = rec.live_waveform().to_vec();
                let wave_w = (ui.available_width() - 52.0).max(80.0);
                let (wave_rect, _) =
                    ui.allocate_exact_size(Vec2::new(wave_w, 30.0), Sense::hover());
                ui.painter()
                    .rect_filled(wave_rect, CornerRadius::same(14), BG_PANEL);

                let bar_count = bars.len().max(1);
                let inner = wave_rect.shrink2(Vec2::new(10.0, 4.0));
                let step = inner.width() / bar_count as f32;
                let bar_w = (step * 0.55).clamp(2.0, 5.0);
                for (i, amp) in bars.iter().enumerate() {
                    let h = (inner.height() * *amp).max(3.5);
                    let x = inner.left() + i as f32 * step + (step - bar_w) * 0.5;
                    let y = inner.center().y - h * 0.5;
                    ui.painter().rect_filled(
                        Rect::from_min_size(Pos2::new(x, y), Vec2::new(bar_w, h)),
                        CornerRadius::same(2),
                        ACCENT_BRIGHT,
                    );
                }
            }

            if draw_circle_icon_button(ui, 38.0, ACCENT_GREEN, |p, c| {
                draw_send_glyph(p, c, BG_DEEP);
            })
            .on_hover_text("Stop & send voice note")
            .clicked()
            {
                action_send = true;
            }
        });

        if action_cancel {
            if let Some(rec) = self.voice_recorder.take() {
                rec.cancel();
            }
        } else if action_send {
            if let Some(rec) = self.voice_recorder.take() {
                self.recording_encoding = true;
                let tx = self.voice_ready_tx.clone();
                let target = chat_jid.to_string();
                let ctx = ui.ctx().clone();
                std::thread::spawn(move || {
                    let res = rec.finish_and_encode();
                    let _ = tx.send((target, res));
                    ctx.request_repaint();
                });
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn render_message_item(
        &mut self,
        ui: &mut Ui,
        msg: &ChatMessage,
        resolved_text: &str,
        is_group: bool,
        is_first_in_group: bool,
        sender_avatar: Option<&str>,
        avatar_ver: u64,
        max_width: f32,
    ) {
        let layout = if msg.from_me {
            Layout::right_to_left(Align::Min)
        } else {
            Layout::left_to_right(Align::Min)
        };

        ui.with_layout(layout, |ui| {
            // Mini avatar for incoming group messages
            if is_group && !msg.from_me {
                if is_first_in_group {
                    self.draw_avatar_or_initials(
                        ui,
                        &msg.sender_name,
                        &msg.sender_jid,
                        sender_avatar,
                        avatar_ver,
                        28.0,
                        None,
                    );
                    ui.add_space(5.0);
                } else {
                    ui.add_space(33.0);
                }
            }

            // Frameless transparent Sticker with 1-click Favorite star!
            if let MessageMedia::Sticker {
                local_path,
                downloading,
                ..
            } = &msg.media
            {
                let mut toggle_fav: Option<String> = None;
                ui.vertical(|ui| {
                    if is_group && !msg.from_me && is_first_in_group && !msg.sender_name.is_empty()
                    {
                        ui.label(
                            RichText::new(&msg.sender_name)
                                .strong()
                                .size(11.5)
                                .color(deterministic_color(&msg.sender_jid)),
                        );
                    }

                    if let Some(path) = local_path {
                        if let Some((tex_id, sz)) = self.get_media_texture_async(path, 256) {
                            let scale = (172.0 / sz.x.max(sz.y).max(1.0)).min(1.0);
                            let display_sz = Vec2::new(
                                (sz.x * scale).max(108.0),
                                (sz.y * scale).max(108.0),
                            );
                            let (r, resp) = ui.allocate_exact_size(display_sz, Sense::hover());
                            ui.painter().image(
                                tex_id,
                                r,
                                Rect::from_min_max(Pos2::ZERO, Pos2::new(1.0, 1.0)),
                                Color32::WHITE,
                            );

                            let is_fav = self.state.lock().unwrap().is_favorite_sticker(path);
                            let star_rect = Rect::from_min_size(
                                Pos2::new(r.right() - 24.0, r.top() + 2.0),
                                Vec2::splat(22.0),
                            );
                            let star_id = ui.make_persistent_id(("chat_stk_fav", &msg.id));
                            let star_resp = ui.interact(star_rect, star_id, Sense::click());
                            if is_fav || resp.hovered() || star_resp.hovered() {
                                ui.painter().circle_filled(
                                    star_rect.center(),
                                    11.0,
                                    Color32::from_rgba_unmultiplied(11, 20, 26, 205),
                                );
                                ui.painter().text(
                                    star_rect.center(),
                                    Align2::CENTER_CENTER,
                                    if is_fav { "★" } else { "☆" },
                                    FontId::proportional(13.5),
                                    if is_fav { AMBER } else { TEXT_SECONDARY },
                                );
                            }
                            if star_resp
                                .on_hover_text(if is_fav {
                                    "Remove from Favorite Stickers"
                                } else {
                                    "Save to Favorite Stickers"
                                })
                                .clicked()
                            {
                                toggle_fav = Some(path.clone());
                            }
                        } else {
                            sticker_placeholder_box(ui, true);
                        }
                    } else {
                        sticker_placeholder_box(ui, *downloading);
                    }

                    ui.add_space(2.0);
                    Frame::new()
                        .fill(Color32::from_rgba_unmultiplied(17, 27, 33, 220))
                        .corner_radius(CornerRadius::same(8))
                        .inner_margin(Margin::symmetric(7, 2))
                        .show(ui, |ui| {
                            render_timestamp_inline(ui, msg);
                        });
                });

                if let Some(fav_path) = toggle_fav {
                    let snapshot = {
                        let mut guard = self.state.lock().unwrap();
                        guard.toggle_favorite_sticker(&fav_path);
                        guard.clone()
                    };
                    std::thread::spawn(move || snapshot.save_cache());
                }
                return;
            }

            // Rich WhatsApp bubble with directional tail ear & exact tight content sizing
            let (fill, stroke, corners) = if msg.from_me {
                (
                    BUBBLE_OUT,
                    BUBBLE_OUT_STROKE,
                    CornerRadius {
                        nw: 15,
                        ne: if is_first_in_group { 3 } else { 15 },
                        sw: 15,
                        se: 15,
                    },
                )
            } else {
                (
                    BUBBLE_IN,
                    BUBBLE_IN_STROKE,
                    CornerRadius {
                        nw: if is_first_in_group { 3 } else { 15 },
                        ne: 15,
                        sw: 15,
                        se: 15,
                    },
                )
            };

            let show_sender_header =
                is_group && !msg.from_me && is_first_in_group && !msg.sender_name.is_empty();

            let is_plain_short_text = matches!(msg.media, MessageMedia::None)
                && !looks_like_legacy_media_placeholder(resolved_text)
                && !resolved_text.contains('\n')
                && resolved_text.chars().count() <= 38
                && !show_sender_header;

            // Pre-measure exact tight content width for plain/group text bubbles so
            // right-aligned timestamps never blow bubbles up to max_width!
            let measured_text_width: Option<f32> = if !is_plain_short_text
                && matches!(msg.media, MessageMedia::None)
                && !looks_like_legacy_media_placeholder(resolved_text)
            {
                let job = build_mention_layout_job(resolved_text, max_width);
                let text_w = ui.painter().layout_job(job).size().x;
                let sender_w = if show_sender_header {
                    ui.painter()
                        .layout_no_wrap(
                            msg.sender_name.clone(),
                            FontId::proportional(12.5),
                            TEXT_PRIMARY,
                        )
                        .size()
                        .x
                        + 6.0
                } else {
                    0.0
                };
                let min_ts_w = if msg.from_me { 54.0 } else { 38.0 };
                Some(text_w.max(sender_w).max(min_ts_w).min(max_width) + 4.0)
            } else {
                None
            };

            let resp = Frame::new()
                .fill(fill)
                .stroke(Stroke::new(0.6, stroke))
                .corner_radius(corners)
                .shadow(Shadow {
                    offset: [0, 1],
                    blur: 5,
                    spread: 0,
                    color: Color32::from_rgba_unmultiplied(0, 0, 0, 75),
                })
                .inner_margin(Margin::symmetric(13, 8))
                .show(ui, |ui| {
                    ui.set_max_width(max_width);

                    // Short single-line text: inline timestamp tucked cleanly on the same line!
                    if is_plain_short_text {
                        ui.horizontal(|ui| {
                            let job = build_mention_layout_job(resolved_text, f32::INFINITY);
                            ui.label(job);
                            ui.add_space(6.0);
                            ui.with_layout(Layout::bottom_up(Align::RIGHT), |ui| {
                                render_timestamp_inline(ui, msg);
                            });
                        });
                        return;
                    }

                    if let Some(exact_w) = measured_text_width {
                        ui.set_width(exact_w);
                    }

                    ui.with_layout(Layout::top_down(Align::LEFT), |ui| {
                        if show_sender_header {
                            ui.label(
                                RichText::new(&msg.sender_name)
                                    .strong()
                                    .size(12.0)
                                    .color(deterministic_color(&msg.sender_jid)),
                            );
                            ui.add_space(2.0);
                        }

                        match &msg.media {
                            MessageMedia::Audio {
                                ptt,
                                duration_secs,
                                waveform,
                                local_path,
                                downloading,
                                ..
                            } => {
                                ui.set_width(256.0);
                                self.render_audio_bubble_body(
                                    ui,
                                    &msg.id,
                                    *ptt,
                                    *duration_secs,
                                    waveform,
                                    local_path.as_deref(),
                                    *downloading,
                                    msg.from_me,
                                );
                            }
                            MessageMedia::Image {
                                local_path,
                                downloading,
                                ..
                            } => {
                                if let Some(path) = local_path {
                                    if let Some((tex_id, sz)) =
                                        self.get_media_texture_async(path, 512)
                                    {
                                        let max_w = max_width.min(280.0);
                                        let scale = (max_w / sz.x.max(1.0))
                                            .min(270.0 / sz.y.max(1.0))
                                            .min(1.0);
                                        let disp = Vec2::new(sz.x * scale, sz.y * scale);
                                        ui.set_width(disp.x.max(140.0));
                                        let (img_rect, img_resp) =
                                            ui.allocate_exact_size(disp, Sense::click());
                                        ui.painter().image(
                                            tex_id,
                                            img_rect,
                                            Rect::from_min_max(Pos2::ZERO, Pos2::new(1.0, 1.0)),
                                            Color32::WHITE,
                                        );
                                        if img_resp.on_hover_text("Click to open full photo").clicked()
                                        {
                                            open_file_externally(path);
                                        }
                                    } else {
                                        ui.set_width(170.0);
                                        ui.horizontal(|ui| {
                                            ui.spinner();
                                            ui.label(
                                                RichText::new("Rendering photo...")
                                                    .size(12.0)
                                                    .color(TEXT_MUTED),
                                            );
                                        });
                                    }
                                } else if *downloading {
                                    ui.set_width(175.0);
                                    ui.horizontal(|ui| {
                                        ui.spinner();
                                        ui.label(
                                            RichText::new("Downloading photo...")
                                                .size(12.0)
                                                .color(TEXT_MUTED),
                                        );
                                    });
                                }
                                if !resolved_text.is_empty() && resolved_text != "Photo" {
                                    ui.add_space(5.0);
                                    let job = build_mention_layout_job(resolved_text, 280.0);
                                    ui.label(job);
                                }
                            }
                            MessageMedia::None | MessageMedia::Sticker { .. } => {
                                if looks_like_legacy_media_placeholder(resolved_text) {
                                    ui.horizontal(|ui| {
                                        ui.label(
                                            RichText::new(resolved_text)
                                                .italics()
                                                .size(13.0)
                                                .color(TEXT_SECONDARY),
                                        );
                                        if pill_button(
                                            ui,
                                            "Load",
                                            BG_PANEL,
                                            ACCENT_BRIGHT,
                                            "Request this media from your phone",
                                        ) {
                                            let _ = self.cmd_tx.send(
                                                BackendCommand::EnsureChatMedia {
                                                    chat_jid: msg.chat_jid.clone(),
                                                    force_retry: true,
                                                },
                                            );
                                        }
                                    });
                                } else {
                                    let job = build_mention_layout_job(
                                        resolved_text,
                                        measured_text_width.unwrap_or(max_width),
                                    );
                                    ui.label(job);
                                }
                            }
                        }

                        ui.add_space(2.0);
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            render_timestamp_and_ticks(ui, msg);
                        });
                    });
                })
                .response;

            // Paint subtle WhatsApp speech-bubble pointer ear on first message in a group
            if is_first_in_group {
                let r = resp.rect;
                let pts = if msg.from_me {
                    vec![
                        Pos2::new(r.right() - 2.0, r.top()),
                        Pos2::new(r.right() + 7.5, r.top()),
                        Pos2::new(r.right() - 1.0, r.top() + 9.5),
                    ]
                } else {
                    vec![
                        Pos2::new(r.left() + 2.0, r.top()),
                        Pos2::new(r.left() - 7.5, r.top()),
                        Pos2::new(r.left() + 1.0, r.top() + 9.5),
                    ]
                };
                ui.painter().add(Shape::convex_polygon(pts, fill, Stroke::NONE));
            }
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn render_audio_bubble_body(
        &mut self,
        ui: &mut Ui,
        msg_id: &str,
        ptt: bool,
        duration_secs: u32,
        waveform: &[u8],
        local_path: Option<&str>,
        downloading: bool,
        from_me: bool,
    ) {
        let playing_progress = self.audio_player.progress(msg_id);
        let is_playing = playing_progress.is_some();
        if is_playing {
            ui.ctx().request_repaint_after(Duration::from_millis(60));
        }

        ui.set_min_width(256.0);
        ui.horizontal_centered(|ui| {
            if downloading {
                let (r, _) = ui.allocate_exact_size(Vec2::splat(40.0), Sense::hover());
                ui.painter().circle_filled(r.center(), 20.0, BG_PANEL);
                let mut child = ui.new_child(egui::UiBuilder::new().max_rect(r.shrink(10.0)));
                child.spinner();
            } else {
                let can_play = local_path.is_some();
                let btn_bg = if is_playing {
                    ACCENT_BRIGHT
                } else if can_play {
                    ACCENT_GREEN
                } else {
                    BG_PANEL
                };
                let resp = draw_circle_icon_button(ui, 40.0, btn_bg, |painter, center| {
                    if is_playing {
                        draw_pause_glyph(painter, center, BG_DEEP);
                    } else {
                        draw_play_glyph(
                            painter,
                            center,
                            if can_play { BG_DEEP } else { TEXT_MUTED },
                        );
                    }
                })
                .on_hover_text(if is_playing {
                    "Pause"
                } else if can_play {
                    "Play voice note"
                } else {
                    "Audio unavailable"
                });

                if resp.clicked() {
                    if let Some(path) = local_path {
                        if let Err(e) =
                            self.audio_player
                                .toggle(msg_id, Path::new(path), duration_secs)
                        {
                            let mut guard = self.state.lock().unwrap();
                            guard.last_error_banner = Some(e);
                            guard.bump();
                        }
                    }
                }
            }

            ui.add_space(7.0);

            ui.vertical(|ui| {
                let frac = playing_progress
                    .map(|(el, tot)| (el / tot.max(1.0)).clamp(0.0, 1.0))
                    .unwrap_or(0.0);

                let bars = normalize_waveform_bars(waveform, msg_id, 32);
                let (wave_rect, _) = ui.allocate_exact_size(Vec2::new(196.0, 28.0), Sense::hover());
                let step = wave_rect.width() / bars.len() as f32;
                let bar_w = (step * 0.56).clamp(2.0, 4.0);

                let active_color = if from_me {
                    Color32::from_rgb(167, 243, 208)
                } else {
                    ACCENT_BRIGHT
                };
                let idle_color = if from_me {
                    Color32::from_rgb(77, 150, 134)
                } else {
                    Color32::from_rgb(90, 110, 122)
                };

                for (i, amp) in bars.iter().enumerate() {
                    let bar_frac = (i as f32 + 0.5) / bars.len() as f32;
                    let color = if is_playing && bar_frac <= frac {
                        active_color
                    } else {
                        idle_color
                    };
                    let h = (wave_rect.height() * *amp).max(3.5);
                    let x = wave_rect.left() + i as f32 * step + (step - bar_w) * 0.5;
                    let y = wave_rect.center().y - h * 0.5;
                    ui.painter().rect_filled(
                        Rect::from_min_size(Pos2::new(x, y), Vec2::new(bar_w, h)),
                        CornerRadius::same(2),
                        color,
                    );
                }

                // Glowing playhead dot when actively playing
                if is_playing {
                    let px = wave_rect.left() + wave_rect.width() * frac;
                    ui.painter()
                        .circle_filled(Pos2::new(px, wave_rect.center().y), 4.5, Color32::WHITE);
                }

                ui.horizontal(|ui| {
                    let timer_text = if let Some((el, _)) = playing_progress {
                        format!(
                            "{} / {}",
                            format_duration(el as u32),
                            format_duration(duration_secs)
                        )
                    } else if duration_secs > 0 {
                        format_duration(duration_secs)
                    } else {
                        "0:00".into()
                    };
                    ui.label(
                        RichText::new(timer_text)
                            .monospace()
                            .size(11.0)
                            .color(TEXT_SECONDARY),
                    );
                    ui.add_space(6.0);
                    let kind_label = if ptt { "Voice note" } else { "Audio" };
                    ui.label(RichText::new(kind_label).size(10.5).color(TEXT_MUTED));
                });
            });
        });
    }
}

impl eframe::App for WhatsAppGui {
    fn logic(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if self.start_hidden && !self.applied_initial_hidden {
            self.applied_initial_hidden = true;
            self.set_visible(ctx, false);
        }

        self.drain_decoded_images(ctx);
        self.audio_player.poll();
        self.process_async_ui_events();
        self.process_tray_actions(ctx);

        if ctx.input(|i| i.modifiers.ctrl && i.key_pressed(Key::Q)) {
            self.request_quit(ctx);
            return;
        }

        if ctx.input(|i| i.viewport().close_requested()) && !self.allow_exit {
            if self.can_hide_to_tray {
                ctx.send_viewport_cmd(ViewportCommand::CancelClose);
                self.set_visible(ctx, false);
            } else {
                self.request_quit(ctx);
            }
        }

        let is_connected = self.state.lock().unwrap().connection.is_connected();
        if is_connected && self.cached_qr_payload.is_some() {
            self.cached_qr_payload = None;
            self.qr_texture = None;
            self.force_pairing_view = false;
        }
    }

    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.render_top_bar(ui);
        self.render_active_call_banner(ui);
        self.render_error_banner(ui);

        let show_pairing = {
            let guard = self.state.lock().unwrap();
            self.force_pairing_view
                || matches!(
                    guard.connection,
                    ConnectionState::Pairing(_) | ConnectionState::LoggedOut { .. }
                )
                || (!guard.connection.is_connected() && guard.chats.is_empty())
        };

        if show_pairing {
            self.render_pairing_view(ui);
        } else {
            self.render_chat_workspace(ui);
        }
    }

    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        self.audio_player.stop();
        if let Some(rec) = self.voice_recorder.take() {
            rec.cancel();
        }
        let _ = self.cmd_tx.send(BackendCommand::Shutdown);
        let snapshot = self.state.lock().unwrap().clone();
        snapshot.save_cache();
    }
}

#[derive(Clone)]
struct ChatRowView {
    jid: String,
    name: String,
    avatar_path: Option<String>,
    is_group: bool,
    unread: u32,
    pinned: bool,
    preview: String,
    typing: Option<String>,
    time_str: String,
}

/// Builds a styled `LayoutJob` that highlights `@mentions` in WhatsApp sky-blue.
fn build_mention_layout_job(text: &str, wrap_width: f32) -> LayoutJob {
    let mut job = LayoutJob::default();
    job.wrap.max_width = wrap_width;
    let normal_fmt = egui::TextFormat {
        font_id: FontId::proportional(14.0),
        color: TEXT_PRIMARY,
        ..Default::default()
    };
    let mention_fmt = egui::TextFormat {
        font_id: FontId::proportional(14.0),
        color: STATUS_BLUE,
        ..Default::default()
    };

    if !text.contains('@') {
        job.append(text, 0.0, normal_fmt);
        return job;
    }

    let mut cursor = 0usize;
    let bytes = text.as_bytes();
    while cursor < bytes.len() {
        if let Some(rel_at) = text[cursor..].find('@') {
            let at_pos = cursor + rel_at;
            let prev_ok = at_pos == 0 || bytes[at_pos - 1].is_ascii_whitespace();
            if prev_ok && at_pos + 1 < bytes.len() && !bytes[at_pos + 1].is_ascii_whitespace() {
                if at_pos > cursor {
                    job.append(&text[cursor..at_pos], 0.0, normal_fmt.clone());
                }
                let mut end = at_pos + 1;
                while end < bytes.len() {
                    let ch = text[end..].chars().next().unwrap();
                    if ch.is_whitespace() || matches!(ch, ',' | '.' | '!' | '?' | ':' | ';') {
                        break;
                    }
                    end += ch.len_utf8();
                }
                job.append(&text[at_pos..end], 0.0, mention_fmt.clone());
                cursor = end;
            } else {
                let next = at_pos + 1;
                job.append(&text[cursor..next], 0.0, normal_fmt.clone());
                cursor = next;
            }
        } else {
            job.append(&text[cursor..], 0.0, normal_fmt.clone());
            break;
        }
    }
    job
}

/// Detects if the user is currently typing an `@mention` at the end of the composer text.
fn active_mention_query(text: &str) -> Option<(usize, &str)> {
    let at_pos = text.rfind('@')?;
    if at_pos > 0 && !text.as_bytes()[at_pos - 1].is_ascii_whitespace() {
        return None;
    }
    let after = &text[at_pos + 1..];
    if after.contains('\n') || after.chars().count() > 24 {
        return None;
    }
    Some((at_pos, after))
}

fn open_file_externally(path: &str) {
    let p = path.to_string();
    std::thread::spawn(move || {
        let _ = Command::new("xdg-open")
            .arg(&p)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn();
    });
}

fn render_timestamp_inline(ui: &mut Ui, msg: &ChatMessage) {
    ui.horizontal(|ui| {
        ui.spacing_mut().item_spacing.x = 3.0;
        let ts = format_message_time(msg.timestamp);
        if !ts.is_empty() {
            ui.label(
                RichText::new(ts)
                    .size(10.5)
                    .color(Color32::from_rgb(168, 188, 196)),
            );
        }
        if msg.from_me {
            let (tick, tick_color) = message_tick(msg.status);
            ui.label(RichText::new(tick).size(10.5).color(tick_color));
        }
    });
}

fn render_timestamp_and_ticks(ui: &mut Ui, msg: &ChatMessage) {
    if msg.from_me {
        let (tick, tick_color) = message_tick(msg.status);
        ui.label(RichText::new(tick).size(10.5).color(tick_color));
    }
    let ts = format_message_time(msg.timestamp);
    if !ts.is_empty() {
        ui.label(
            RichText::new(ts)
                .size(10.5)
                .color(Color32::from_rgb(168, 188, 196)),
        );
    }
}

fn message_tick(status: MessageStatus) -> (&'static str, Color32) {
    match status {
        MessageStatus::Sending => ("…", TEXT_MUTED),
        MessageStatus::Sent => ("✓", TEXT_MUTED),
        MessageStatus::Delivered => ("✓✓", TEXT_MUTED),
        MessageStatus::Read => ("✓✓", STATUS_BLUE),
        MessageStatus::Failed => ("! Failed", CORAL_RED),
    }
}

fn sticker_placeholder_box(ui: &mut Ui, downloading: bool) {
    Frame::new()
        .fill(BG_HEADER)
        .corner_radius(CornerRadius::same(14))
        .inner_margin(Margin::same(18))
        .show(ui, |ui| {
            ui.horizontal(|ui| {
                if downloading {
                    ui.spinner();
                    ui.label(RichText::new("Loading sticker...").size(12.0).color(TEXT_MUTED));
                } else {
                    ui.label(RichText::new("Sticker").size(12.5).color(TEXT_MUTED));
                }
            });
        });
}

fn pill_button(ui: &mut Ui, label: &str, fill: Color32, fg: Color32, tooltip: &str) -> bool {
    ui.add(
        egui::Button::new(RichText::new(label).size(12.0).color(fg))
            .fill(fill)
            .corner_radius(CornerRadius::same(14))
            .min_size(Vec2::new(0.0, 26.0)),
    )
    .on_hover_text(tooltip)
    .clicked()
}

fn filter_chip(ui: &mut Ui, label: &str, active: bool, on_click: impl FnOnce()) {
    let (bg, fg) = if active {
        (ACCENT_SOFT, ACCENT_BRIGHT)
    } else {
        (BG_HEADER, TEXT_MUTED)
    };
    if ui
        .add(
            egui::Button::new(RichText::new(label).size(12.0).color(fg))
                .fill(bg)
                .stroke(Stroke::new(
                    1.0,
                    if active { ACCENT_GREEN } else { BORDER_SUBTLE },
                ))
                .corner_radius(CornerRadius::same(14))
                .min_size(Vec2::new(0.0, 24.0)),
        )
        .clicked()
    {
        on_click();
    }
}

fn draw_circle_icon_button(
    ui: &mut Ui,
    size: f32,
    fill: Color32,
    draw_icon: impl FnOnce(&egui::Painter, Pos2),
) -> egui::Response {
    let (rect, resp) = ui.allocate_exact_size(Vec2::splat(size), Sense::click());
    let bg = if resp.hovered() {
        brighten(fill, 16)
    } else {
        fill
    };
    ui.painter().circle_filled(rect.center(), size * 0.5, bg);
    draw_icon(ui.painter(), rect.center());
    resp
}

fn brighten(c: Color32, delta: u8) -> Color32 {
    Color32::from_rgba_unmultiplied(
        c.r().saturating_add(delta),
        c.g().saturating_add(delta),
        c.b().saturating_add(delta),
        c.a(),
    )
}

fn draw_phone_glyph(p: &egui::Painter, c: Pos2, col: Color32) {
    let stroke = Stroke::new(2.2, col);
    // Clean stylized handset curve
    p.line_segment(
        [Pos2::new(c.x - 5.5, c.y - 5.5), Pos2::new(c.x - 3.5, c.y - 1.0)],
        stroke,
    );
    p.line_segment(
        [Pos2::new(c.x - 3.5, c.y - 1.0), Pos2::new(c.x + 1.0, c.y + 3.5)],
        stroke,
    );
    p.line_segment(
        [Pos2::new(c.x + 1.0, c.y + 3.5), Pos2::new(c.x + 5.5, c.y + 5.5)],
        stroke,
    );
    p.circle_filled(Pos2::new(c.x - 5.0, c.y - 5.0), 2.5, col);
    p.circle_filled(Pos2::new(c.x + 5.0, c.y + 5.0), 2.5, col);
}

fn draw_play_glyph(p: &egui::Painter, c: Pos2, col: Color32) {
    let pts = vec![
        Pos2::new(c.x - 4.5, c.y - 7.0),
        Pos2::new(c.x - 4.5, c.y + 7.0),
        Pos2::new(c.x + 7.5, c.y),
    ];
    p.add(Shape::convex_polygon(pts, col, Stroke::NONE));
}

fn draw_pause_glyph(p: &egui::Painter, c: Pos2, col: Color32) {
    p.rect_filled(
        Rect::from_center_size(Pos2::new(c.x - 4.0, c.y), Vec2::new(3.5, 13.0)),
        CornerRadius::same(1),
        col,
    );
    p.rect_filled(
        Rect::from_center_size(Pos2::new(c.x + 4.0, c.y), Vec2::new(3.5, 13.0)),
        CornerRadius::same(1),
        col,
    );
}

fn draw_send_glyph(p: &egui::Painter, c: Pos2, col: Color32) {
    let pts = vec![
        Pos2::new(c.x - 6.5, c.y - 6.5),
        Pos2::new(c.x + 8.0, c.y),
        Pos2::new(c.x - 6.5, c.y + 6.5),
        Pos2::new(c.x - 3.0, c.y),
    ];
    p.add(Shape::convex_polygon(pts, col, Stroke::NONE));
}

fn draw_mic_glyph(p: &egui::Painter, c: Pos2, col: Color32) {
    p.rect_filled(
        Rect::from_center_size(Pos2::new(c.x, c.y - 3.0), Vec2::new(6.5, 11.0)),
        CornerRadius::same(3),
        col,
    );
    let stroke = Stroke::new(1.8, col);
    p.line_segment(
        [Pos2::new(c.x - 5.5, c.y - 1.0), Pos2::new(c.x - 5.5, c.y + 2.5)],
        stroke,
    );
    p.line_segment(
        [Pos2::new(c.x + 5.5, c.y - 1.0), Pos2::new(c.x + 5.5, c.y + 2.5)],
        stroke,
    );
    p.line_segment(
        [Pos2::new(c.x - 5.5, c.y + 2.5), Pos2::new(c.x + 5.5, c.y + 2.5)],
        stroke,
    );
    p.line_segment(
        [Pos2::new(c.x, c.y + 2.5), Pos2::new(c.x, c.y + 7.5)],
        stroke,
    );
    p.line_segment(
        [Pos2::new(c.x - 4.0, c.y + 7.5), Pos2::new(c.x + 4.0, c.y + 7.5)],
        stroke,
    );
}

fn draw_sticker_glyph(p: &egui::Painter, c: Pos2, col: Color32) {
    let stroke = Stroke::new(1.6, col);
    p.circle_stroke(c, 8.0, stroke);
    p.circle_filled(Pos2::new(c.x - 2.8, c.y - 2.0), 1.3, col);
    p.circle_filled(Pos2::new(c.x + 2.8, c.y - 2.0), 1.3, col);
    p.line_segment(
        [Pos2::new(c.x - 3.5, c.y + 2.2), Pos2::new(c.x, c.y + 4.0)],
        stroke,
    );
    p.line_segment(
        [Pos2::new(c.x, c.y + 4.0), Pos2::new(c.x + 3.5, c.y + 2.2)],
        stroke,
    );
}

fn draw_plus_glyph(p: &egui::Painter, c: Pos2, col: Color32) {
    let stroke = Stroke::new(2.0, col);
    p.line_segment(
        [Pos2::new(c.x - 6.5, c.y), Pos2::new(c.x + 6.5, c.y)],
        stroke,
    );
    p.line_segment(
        [Pos2::new(c.x, c.y - 6.5), Pos2::new(c.x, c.y + 6.5)],
        stroke,
    );
}

fn draw_close_glyph(p: &egui::Painter, c: Pos2, col: Color32) {
    let stroke = Stroke::new(2.0, col);
    p.line_segment(
        [Pos2::new(c.x - 5.5, c.y - 5.5), Pos2::new(c.x + 5.5, c.y + 5.5)],
        stroke,
    );
    p.line_segment(
        [Pos2::new(c.x + 5.5, c.y - 5.5), Pos2::new(c.x - 5.5, c.y + 5.5)],
        stroke,
    );
}

fn normalize_waveform_bars(waveform: &[u8], seed: &str, target_bars: usize) -> Vec<f32> {
    if !waveform.is_empty() {
        let mut out = Vec::with_capacity(target_bars);
        for i in 0..target_bars {
            let start = i * waveform.len() / target_bars;
            let end = (((i + 1) * waveform.len()) / target_bars)
                .max(start + 1)
                .min(waveform.len());
            let avg = waveform[start..end].iter().map(|&v| v as f32).sum::<f32>()
                / (end - start) as f32;
            out.push((avg / 100.0).clamp(0.16, 1.0));
        }
        return out;
    }

    let mut h: u64 = 1469598103934665603;
    for b in seed.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(1099511628211);
    }
    (0..target_bars)
        .map(|i| {
            let x = ((h.wrapping_add((i as u64).wrapping_mul(2654435761)) >> 16) & 0xFF) as f32;
            let wave = (i as f32 * 0.45).sin().abs();
            ((x / 255.0) * 0.55 + wave * 0.35 + 0.15).clamp(0.18, 0.95)
        })
        .collect()
}

fn extract_initials(name: &str) -> String {
    let words: Vec<&str> = name.split_whitespace().filter(|w| !w.is_empty()).collect();
    match words.len() {
        0 => "?".into(),
        1 => words[0]
            .chars()
            .filter(|c| c.is_alphanumeric())
            .take(2)
            .collect::<String>()
            .to_uppercase(),
        _ => {
            let mut s = String::new();
            if let Some(c) = words[0].chars().find(|c| c.is_alphanumeric()) {
                s.push(c);
            }
            if let Some(c) = words[1].chars().find(|c| c.is_alphanumeric()) {
                s.push(c);
            }
            if s.is_empty() {
                "?".into()
            } else {
                s.to_uppercase()
            }
        }
    }
}

fn deterministic_color(seed: &str) -> Color32 {
    const PALETTE: [Color32; 8] = [
        Color32::from_rgb(0, 150, 136),
        Color32::from_rgb(3, 155, 229),
        Color32::from_rgb(124, 77, 255),
        Color32::from_rgb(236, 64, 122),
        Color32::from_rgb(251, 140, 0),
        Color32::from_rgb(67, 160, 71),
        Color32::from_rgb(0, 172, 193),
        Color32::from_rgb(171, 71, 188),
    ];
    let mut hash: usize = 5381;
    for b in seed.bytes() {
        hash = hash.wrapping_mul(33).wrapping_add(b as usize);
    }
    PALETTE[hash % PALETTE.len()]
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        let t: String = s.chars().take(max_chars.saturating_sub(1)).collect();
        format!("{t}…")
    }
}

fn format_pair_code(code: &str) -> String {
    let clean: String = code.chars().filter(|c| c.is_ascii_alphanumeric()).collect();
    if clean.len() == 8 {
        format!("{} - {}", &clean[0..4], &clean[4..8])
    } else {
        code.to_string()
    }
}

fn build_qr_image(payload: &str) -> Option<ColorImage> {
    let code = QrCode::new(payload.as_bytes()).ok()?;
    let width = code.width();
    let quiet = 4usize;
    let total = width + quiet * 2;
    let mut pixels = vec![Color32::WHITE; total * total];

    for y in 0..width {
        for x in 0..width {
            if code[(x, y)] == QrColor::Dark {
                pixels[(y + quiet) * total + (x + quiet)] = Color32::BLACK;
            }
        }
    }

    Some(ColorImage::new([total, total], pixels))
}

fn apply_whatsapp_theme(ctx: &egui::Context) {
    let mut visuals = egui::Visuals::dark();
    visuals.window_fill = BG_DEEP;
    visuals.panel_fill = BG_PANEL;
    visuals.extreme_bg_color = BG_DEEP;
    visuals.faint_bg_color = BG_HEADER;
    visuals.widgets.noninteractive.bg_fill = BG_PANEL;
    visuals.widgets.noninteractive.fg_stroke = Stroke::new(1.0, TEXT_PRIMARY);
    visuals.widgets.inactive.bg_fill = BG_HEADER;
    visuals.widgets.inactive.fg_stroke = Stroke::new(1.0, TEXT_PRIMARY);
    visuals.widgets.hovered.bg_fill = BG_SELECTED;
    visuals.widgets.active.bg_fill = ACCENT_GREEN;
    visuals.selection.bg_fill = Color32::from_rgba_unmultiplied(0, 168, 132, 95);
    ctx.set_visuals(visuals);
}
