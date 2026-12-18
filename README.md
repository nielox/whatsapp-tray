# whatsapp-tray

A lightweight, native Linux WhatsApp client written in Rust that lives in your system tray and opens into a desktop window or compact popover.

## Requirements

- Rust (stable 1.95+)
- Linux desktop with system tray support (`StatusNotifierItem` / AppIndicator)
- PipeWire & GStreamer (`pw-play`, `pw-record`, `gst-play-1.0`, `gst-launch-1.0` with `opusenc`/`oggmux`) for voice notes & audio
- `zenity` for file dialogs

## Install (Debian / Ubuntu)

Download `whatsapp-tray_0.1.0_amd64.deb` from [Releases](https://github.com/nielox/whatsapp-tray/releases/latest) and run:

```bash
sudo apt install ./whatsapp-tray_0.1.0_amd64.deb
```

## Build from Source

```bash
cargo build --release

# Open the window and register the system tray icon
./target/release/whatsapp-tray

# Start hidden in the system tray
./target/release/whatsapp-tray --tray
```

On first launch, link your device via QR code or phone number under **WhatsApp → Linked Devices**. Closing the window hides it to the tray; use **Quit** (`Ctrl+Q`) or the tray menu to exit.

## Disclaimer

Unofficial client built on [`whatsapp-rust`](https://github.com/oxidezap/whatsapp-rust), not affiliated with WhatsApp or Meta.
