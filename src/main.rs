mod audio;
mod icons;
mod media_store;
mod model;
mod tray;
mod ui;
mod voip_audio;
mod whatsapp;

use std::sync::{Arc, Mutex};

use eframe::egui::{IconData, ViewportBuilder};
use tokio::sync::mpsc;
use tracing::info;
use tracing_subscriber::EnvFilter;
use winit::platform::x11::EventLoopBuilderExtX11;

use crate::icons::{TrayIconKind, render_app_icon_rgba};
use crate::model::{AppState, BackendCommand, SharedState, TrayAction};
use crate::tray::{WhatsAppTray, spawn_tray};
use crate::ui::WhatsAppGui;
use crate::whatsapp::{UpdateTrayFn, WakeUiFn, spawn_whatsapp_backend};

fn main() -> eframe::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("whatsapp_tray=info")),
        )
        .init();

    let start_hidden = std::env::args().any(|a| a == "--tray" || a == "--minimized");

    let rt = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to build Tokio runtime"),
    );

    let state: SharedState = Arc::new(Mutex::new(AppState::load_cache()));
    let egui_ctx_slot: Arc<Mutex<Option<eframe::egui::Context>>> = Arc::new(Mutex::new(None));
    let tray_handle_slot: Arc<Mutex<Option<ksni::Handle<WhatsAppTray>>>> =
        Arc::new(Mutex::new(None));

    let wake_ui: WakeUiFn = {
        let slot = Arc::clone(&egui_ctx_slot);
        Arc::new(move || {
            if let Some(ctx) = slot.lock().unwrap().as_ref() {
                ctx.request_repaint();
            }
        })
    };

    let update_tray: UpdateTrayFn = {
        let rt_handle = rt.handle().clone();
        let tray_slot = Arc::clone(&tray_handle_slot);
        Arc::new(move || {
            let handle = tray_slot.lock().unwrap().clone();
            if let Some(h) = handle {
                rt_handle.spawn(async move {
                    let _ = h.update(|_| {}).await;
                });
            }
        })
    };

    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<BackendCommand>();
    let (tray_tx, tray_rx) = std::sync::mpsc::channel::<TrayAction>();

    // Spawn Linux system tray icon (StatusNotifierItem over D-Bus)
    {
        let st = Arc::clone(&state);
        let wake = Arc::clone(&wake_ui);
        let slot = Arc::clone(&tray_handle_slot);
        rt.spawn(async move {
            if let Some(handle) = spawn_tray(st, tray_tx, wake).await {
                *slot.lock().unwrap() = Some(handle);
            }
        });
    }

    // Spawn native WhatsApp protocol backend
    spawn_whatsapp_backend(
        rt.handle(),
        Arc::clone(&state),
        cmd_rx,
        Arc::clone(&wake_ui),
        Arc::clone(&update_tray),
    );

    let use_x11 = std::env::var_os("DISPLAY").is_some();
    let icon_rgba = render_app_icon_rgba(64, TrayIconKind::Connected);
    let mut native_options = eframe::NativeOptions {
        viewport: ViewportBuilder::default()
            .with_title("WhatsApp")
            .with_app_id("whatsapp-tray")
            .with_inner_size([1060.0, 710.0])
            .with_min_inner_size([380.0, 480.0])
            .with_icon(Arc::new(IconData {
                rgba: icon_rgba,
                width: 64,
                height: 64,
            })),
        ..Default::default()
    };
    if use_x11 {
        // XWayland/X11 supports true hide-to-tray (XUnmapWindow/XMapWindow),
        // whereas Wayland winit ignores Window::set_visible(false).
        native_options.event_loop_builder = Some(Box::new(|builder| {
            builder.with_x11();
        }));
    }

    info!(
        "Launching WhatsApp System Tray client (start_hidden={start_hidden}, x11_tray_hide={use_x11})"
    );

    let gui_state = Arc::clone(&state);
    let gui_cmd_tx = cmd_tx.clone();
    let gui_update_tray = Arc::clone(&update_tray);
    let gui_wake_ui = Arc::clone(&wake_ui);
    let ctx_slot_for_gui = Arc::clone(&egui_ctx_slot);

    let result = eframe::run_native(
        "WhatsApp",
        native_options,
        Box::new(move |cc| {
            *ctx_slot_for_gui.lock().unwrap() = Some(cc.egui_ctx.clone());
            Ok(Box::new(WhatsAppGui::new(
                cc,
                gui_state,
                gui_cmd_tx,
                tray_rx,
                gui_update_tray,
                gui_wake_ui,
                start_hidden,
                use_x11,
            )))
        }),
    );

    // Clean shutdown
    let _ = cmd_tx.send(BackendCommand::Shutdown);
    if let Some(handle) = tray_handle_slot.lock().unwrap().take() {
        rt.block_on(async move {
            handle.shutdown().await;
        });
    }

    result
}
