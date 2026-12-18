use std::sync::mpsc::Sender;

use ksni::menu::{CheckmarkItem, MenuItem, StandardItem};
use ksni::{Category, Handle, Icon, Status, ToolTip, Tray, TrayMethods};
use tracing::{info, warn};

use crate::icons::{TrayIconKind, render_tray_icon};
use crate::model::{ConnectionState, SharedState, TrayAction};
use crate::whatsapp::WakeUiFn;

pub struct WhatsAppTray {
    state: SharedState,
    action_tx: Sender<TrayAction>,
    wake_ui: WakeUiFn,
    icon_connected: Vec<Icon>,
    icon_unread: Vec<Icon>,
    icon_pairing: Vec<Icon>,
    icon_disconnected: Vec<Icon>,
}

impl WhatsAppTray {
    pub fn new(state: SharedState, action_tx: Sender<TrayAction>, wake_ui: WakeUiFn) -> Self {
        Self {
            state,
            action_tx,
            wake_ui,
            icon_connected: vec![render_tray_icon(32, TrayIconKind::Connected)],
            icon_unread: vec![render_tray_icon(32, TrayIconKind::Unread)],
            icon_pairing: vec![render_tray_icon(32, TrayIconKind::Pairing)],
            icon_disconnected: vec![render_tray_icon(32, TrayIconKind::Disconnected)],
        }
    }

    fn emit(&self, action: TrayAction) {
        let _ = self.action_tx.send(action);
        (self.wake_ui)();
    }

    fn current_icon_kind(&self) -> (TrayIconKind, u32) {
        let guard = self.state.lock().unwrap();
        let unread = guard.total_unread();
        let kind = match &guard.connection {
            ConnectionState::Connected { .. } => {
                if unread > 0 {
                    TrayIconKind::Unread
                } else {
                    TrayIconKind::Connected
                }
            }
            ConnectionState::Pairing(_) | ConnectionState::Starting => TrayIconKind::Pairing,
            ConnectionState::Reconnecting { .. }
            | ConnectionState::LoggedOut { .. }
            | ConnectionState::Error(_) => TrayIconKind::Disconnected,
        };
        (kind, unread)
    }
}

impl Tray for WhatsAppTray {
    fn id(&self) -> String {
        "whatsapp-tray".into()
    }

    fn category(&self) -> Category {
        Category::Communications
    }

    fn title(&self) -> String {
        let guard = self.state.lock().unwrap();
        let unread = guard.total_unread();
        if unread > 0 {
            format!("WhatsApp ({unread} unread)")
        } else {
            "WhatsApp".into()
        }
    }

    fn status(&self) -> Status {
        let unread = self.state.lock().unwrap().total_unread();
        if unread > 0 {
            Status::NeedsAttention
        } else {
            Status::Active
        }
    }

    fn icon_pixmap(&self) -> Vec<Icon> {
        let (kind, _) = self.current_icon_kind();
        match kind {
            TrayIconKind::Connected => self.icon_connected.clone(),
            TrayIconKind::Unread => self.icon_unread.clone(),
            TrayIconKind::Pairing => self.icon_pairing.clone(),
            TrayIconKind::Disconnected => self.icon_disconnected.clone(),
        }
    }

    fn tool_tip(&self) -> ToolTip {
        let guard = self.state.lock().unwrap();
        let unread = guard.total_unread();
        let status = guard.connection.short_label();
        let description = if unread > 0 {
            format!("{status} • {unread} unread message(s)")
        } else {
            status
        };
        ToolTip {
            title: "WhatsApp".into(),
            description,
            ..Default::default()
        }
    }

    fn x_ayatana_label(&self) -> String {
        let unread = self.state.lock().unwrap().total_unread();
        if unread > 0 {
            unread.to_string()
        } else {
            String::new()
        }
    }

    fn activate(&mut self, _x: i32, _y: i32) {
        self.emit(TrayAction::ToggleWindow);
    }

    fn secondary_activate(&mut self, _x: i32, _y: i32) {
        self.emit(TrayAction::ToggleWindow);
    }

    fn menu(&self) -> Vec<MenuItem<Self>> {
        let (status_label, visible, unread, notifications_enabled, recent_chats, is_connected) = {
            let guard = self.state.lock().unwrap();
            (
                guard.connection.short_label(),
                guard.window_visible,
                guard.total_unread(),
                guard.notifications_enabled,
                guard.recent_tray_chats(6),
                guard.connection.is_connected(),
            )
        };

        let mut items: Vec<MenuItem<Self>> = Vec::new();

        // Primary action: open/hide the big menu window
        let toggle_label = if visible {
            "Hide WhatsApp Menu".to_string()
        } else if unread > 0 {
            format!("Open WhatsApp Menu ({unread} unread)")
        } else {
            "Open WhatsApp Menu".to_string()
        };

        items.push(
            StandardItem {
                label: toggle_label,
                activate: Box::new(|this: &mut Self| {
                    this.emit(TrayAction::ToggleWindow);
                }),
                ..Default::default()
            }
            .into(),
        );

        let status_dot = if is_connected { "●" } else { "○" };
        items.push(
            StandardItem {
                label: format!("{status_dot} {status_label}"),
                enabled: false,
                ..Default::default()
            }
            .into(),
        );

        // Quick-jump recent / unread chats directly from tray
        if !recent_chats.is_empty() {
            items.push(MenuItem::Separator);
            items.push(
                StandardItem {
                    label: "Recent Chats".into(),
                    enabled: false,
                    ..Default::default()
                }
                .into(),
            );
            for (jid, name, chat_unread, preview) in recent_chats {
                let short_preview: String = preview.chars().take(34).collect();
                let label = if chat_unread > 0 {
                    if short_preview.is_empty() {
                        format!("● {name} ({chat_unread})")
                    } else {
                        format!("● {name} ({chat_unread}) — {short_preview}")
                    }
                } else if short_preview.is_empty() {
                    name
                } else {
                    format!("{name} — {short_preview}")
                };
                // Escape underscores so DBusMenu doesn't eat them as mnemonics
                let escaped = label.replace('_', "__");
                items.push(
                    StandardItem {
                        label: escaped,
                        activate: Box::new(move |this: &mut Self| {
                            this.emit(TrayAction::ShowChat(jid.clone()));
                        }),
                        ..Default::default()
                    }
                    .into(),
                );
            }
        }

        items.push(MenuItem::Separator);

        items.push(
            CheckmarkItem {
                label: "Desktop Notifications".into(),
                checked: notifications_enabled,
                activate: Box::new(|this: &mut Self| {
                    this.emit(TrayAction::ToggleNotifications);
                }),
                ..Default::default()
            }
            .into(),
        );

        items.push(
            StandardItem {
                label: if is_connected {
                    "Pair / Switch Device...".into()
                } else {
                    "Pair Device (QR / Phone)...".into()
                },
                activate: Box::new(|this: &mut Self| {
                    this.emit(TrayAction::OpenPairing);
                }),
                ..Default::default()
            }
            .into(),
        );

        items.push(MenuItem::Separator);

        items.push(
            StandardItem {
                label: "Quit WhatsApp".into(),
                activate: Box::new(|this: &mut Self| {
                    this.emit(TrayAction::Quit);
                }),
                ..Default::default()
            }
            .into(),
        );

        items
    }
}

pub async fn spawn_tray(
    state: SharedState,
    action_tx: Sender<TrayAction>,
    wake_ui: WakeUiFn,
) -> Option<Handle<WhatsAppTray>> {
    let tray = WhatsAppTray::new(state, action_tx, wake_ui);
    match tray.assume_sni_available(true).spawn().await {
        Ok(handle) => {
            info!("System tray icon registered via StatusNotifierItem");
            Some(handle)
        }
        Err(e) => {
            warn!("Could not register system tray icon: {e}");
            None
        }
    }
}
