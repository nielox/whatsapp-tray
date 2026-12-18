# WhatsApp System Tray Client (Rust)

A native Linux WhatsApp multi-device client written in Rust that lives quietly in your system tray (`StatusNotifierItem` / Ubuntu GNOME AppIndicator) and opens into an expandable **Big Menu** or **Compact** popover window.

## Features

- **Native WhatsApp Multi-Device Pairing** (`whatsapp-rust`):
  - **QR Code pairing** with crisp native QR rendering and live refresh countdown
  - **Phone Number pairing** (8-character link code)
  - Persistent encrypted SQLite session (`~/.local/share/whatsapp-tray/whatsapp.db`)
- **System Tray Integration** (`ksni`):
  - Dynamic status icon (green connected, amber pairing, coral unread badge + top-bar unread count)
  - Tray menu with live status, quick-jump list of recent/unread chats, notification toggle, pairing shortcut, and Quit
  - Close button hides the window cleanly into the system tray (via XWayland/X11) while keeping WhatsApp connected in the background
- **Rich Media Support**:
  - **Voice Notes & Audio**: Record live voice notes from your mic (`pw-record` → `audio/ogg; codecs=opus` with real 64-bar waveforms), play incoming/outgoing voice notes & audio with an interactive 28-bar waveform player (`gst-play-1.0` / `pw-play`), and send arbitrary audio files
  - **Stickers**: Frameless transparent WebP sticker rendering, a **Sticker Picker** with built-in starter stickers, recent stickers, and one-click conversion of any PNG/JPG/GIF/WebP into a 512×512 WhatsApp sticker
  - **Profile Pictures & Photos**: Automatic circular-masked profile picture fetching & caching for contacts, groups, and group senders, plus inline photo previews and on-demand PDO media sync
- **Polished Dark-Mode UI** (`eframe` / `egui`):
  - Switchable **Big Menu** (`1060×710` two-pane) and **Compact** (`440×660` popover) modes
  - Searchable chats with **All / Unread / Groups** filters, typing indicators, delivery/read checkmarks, `+ New` chat by phone number, and Linux desktop notifications

## Prerequisites (Linux)

- Rust toolchain (`rustup`, stable 1.95+)
- PipeWire / GStreamer tools for audio playback & voice-note recording (`pw-play`, `pw-record`, `gst-play-1.0`, `gst-launch-1.0` with `opusenc`/`oggmux`), plus `zenity` for file dialogs

## Build & Run

```bash
cargo build --release

# Launch directly into the Big Menu
./target/release/whatsapp-tray

# Start minimized in the system tray
./target/release/whatsapp-tray --tray
```

## Pairing Your Phone

1. Launch `whatsapp-tray`.
2. Scan the QR code from **WhatsApp on your phone → Linked Devices → Link a Device** (or switch to the **Link with Phone Number** tab).
3. Close the window (`X` or **To Tray**) anytime to keep it running in your system tray; use **Quit** (`Ctrl+Q`) or the tray menu to exit completely.

## Disclaimer

This is an unofficial client built on `whatsapp-rust`, not affiliated with WhatsApp or Meta.
