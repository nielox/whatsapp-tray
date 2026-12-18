/// Procedurally renders crisp anti-aliased WhatsApp-inspired speech bubble icons
/// for both the Linux StatusNotifierItem tray (ARGB32) and window icon (RGBA32).

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrayIconKind {
    Connected,
    Unread,
    Pairing,
    Disconnected,
}

/// Renders an RGBA8 image of `size x size` pixels.
pub fn render_app_icon_rgba(size: u32, kind: TrayIconKind) -> Vec<u8> {
    let mut buf = vec![0u8; (size * size * 4) as usize];
    let s = size as f32;
    let cx = s * 0.50;
    let cy = s * 0.48;
    let outer_r = s * 0.42;
    let inner_r = s * 0.35;

    let (bg_r, bg_g, bg_b) = match kind {
        TrayIconKind::Connected | TrayIconKind::Unread => (0x25u8, 0xD3u8, 0x66u8), // WhatsApp green
        TrayIconKind::Pairing => (0xF5u8, 0x9Eu8, 0x0Bu8),                          // Amber
        TrayIconKind::Disconnected => (0x64u8, 0x74u8, 0x8Bu8),                     // Slate
    };

    for y in 0..size {
        for x in 0..size {
            let px = x as f32 + 0.5;
            let py = y as f32 + 0.5;

            let dx = px - cx;
            let dy = py - cy;
            let dist = (dx * dx + dy * dy).sqrt();

            // Speech bubble tail in bottom-left
            let tail = {
                let tx = (px - s * 0.14) / (s * 0.24);
                let ty = (py - s * 0.66) / (s * 0.26);
                tx >= 0.0 && ty >= 0.0 && tx <= 1.0 && ty <= 1.0 && (tx + (1.0 - ty)) <= 1.15 && ty >= tx * 0.35
            };

            let outer_alpha = if tail {
                1.0
            } else {
                smoothstep(outer_r + 0.8, outer_r - 0.8, dist)
            };

            if outer_alpha <= 0.0 {
                continue;
            }

            // Crisp white ring border around bubble
            let inner_alpha = if tail {
                let tx = (px - s * 0.18) / (s * 0.20);
                let ty = (py - s * 0.65) / (s * 0.21);
                if tx >= 0.0 && ty >= 0.0 && tx <= 1.0 && ty <= 1.0 && (tx + (1.0 - ty)) <= 1.05 {
                    1.0
                } else {
                    0.0
                }
            } else {
                smoothstep(inner_r + 0.8, inner_r - 0.8, dist)
            };

            // Stylized handset / chat glyph inside the bubble
            let glyph = is_handset_glyph((px - cx) / inner_r, (py - cy) / inner_r);

            let (mut r, mut g, mut b) = (255.0f32, 255.0f32, 255.0f32);
            if inner_alpha > 0.0 {
                r = lerp(r, bg_r as f32, inner_alpha);
                g = lerp(g, bg_g as f32, inner_alpha);
                b = lerp(b, bg_b as f32, inner_alpha);
            }
            if glyph > 0.0 {
                r = lerp(r, 255.0, glyph);
                g = lerp(g, 255.0, glyph);
                b = lerp(b, 255.0, glyph);
            }

            let mut a = outer_alpha;

            // Unread notification badge dot in top-right corner
            if kind == TrayIconKind::Unread {
                let bx = s * 0.78;
                let by = s * 0.22;
                let bdist = ((px - bx).powi(2) + (py - by).powi(2)).sqrt();
                let badge_ring = smoothstep(s * 0.21, s * 0.18, bdist);
                let badge_core = smoothstep(s * 0.16, s * 0.13, bdist);
                if badge_ring > 0.0 {
                    // Dark outline then vibrant coral-red badge
                    r = lerp(r, 17.0, badge_ring);
                    g = lerp(g, 27.0, badge_ring);
                    b = lerp(b, 33.0, badge_ring);
                    a = a.max(badge_ring);
                }
                if badge_core > 0.0 {
                    r = lerp(r, 255.0, badge_core);
                    g = lerp(g, 69.0, badge_core);
                    b = lerp(b, 58.0, badge_core);
                    a = a.max(badge_core);
                }
            }

            let idx = ((y * size + x) * 4) as usize;
            buf[idx] = r.clamp(0.0, 255.0) as u8;
            buf[idx + 1] = g.clamp(0.0, 255.0) as u8;
            buf[idx + 2] = b.clamp(0.0, 255.0) as u8;
            buf[idx + 3] = (a * 255.0).clamp(0.0, 255.0) as u8;
        }
    }

    buf
}

/// Converts RGBA8 bytes to a `ksni::Icon` (ARGB32 network byte order).
pub fn render_tray_icon(size: u32, kind: TrayIconKind) -> ksni::Icon {
    let mut data = render_app_icon_rgba(size, kind);
    for px in data.chunks_exact_mut(4) {
        px.rotate_right(1); // RGBA -> ARGB
    }
    ksni::Icon {
        width: size as i32,
        height: size as i32,
        data,
    }
}

fn is_handset_glyph(nx: f32, ny: f32) -> f32 {
    // Diagonal curved phone handset silhouette in normalized bubble coordinates [-1, 1]
    // Rotate 45 degrees so the handset sits horizontally along an arc
    let rx = (nx + ny) * 0.7071;
    let ry = (-nx + ny) * 0.7071;

    // Curve body of handset
    let arc_y = 0.22 - 0.55 * rx * rx;
    let in_body = rx.abs() <= 0.58 && (ry - arc_y).abs() <= 0.14;

    // Left & right earpieces
    let ear_l = ((rx + 0.44).powi(2) + (ry + 0.06).powi(2)).sqrt() <= 0.18;
    let ear_r = ((rx - 0.44).powi(2) + (ry + 0.06).powi(2)).sqrt() <= 0.18;

    if in_body || ear_l || ear_r {
        1.0
    } else {
        0.0
    }
}

fn smoothstep(edge0: f32, edge1: f32, x: f32) -> f32 {
    let t = ((x - edge0) / (edge1 - edge0)).clamp(0.0, 1.0);
    t * t * (3.0 - 2.0 * t)
}

fn lerp(a: f32, b: f32, t: f32) -> f32 {
    a + (b - a) * t
}
