use std::io::Cursor;
use std::path::{Path, PathBuf};

use eframe::egui::{Color32, ColorImage};
use image::imageops::FilterType;
use image::{DynamicImage, GenericImageView, ImageFormat, Rgba, RgbaImage};

use crate::model::data_dir;

pub fn media_root() -> PathBuf {
    let dir = data_dir().join("media");
    let _ = std::fs::create_dir_all(&dir);
    dir
}

pub fn avatars_dir() -> PathBuf {
    let dir = media_root().join("avatars");
    let _ = std::fs::create_dir_all(&dir);
    dir
}

pub fn audio_dir() -> PathBuf {
    let dir = media_root().join("audio");
    let _ = std::fs::create_dir_all(&dir);
    dir
}

pub fn stickers_dir() -> PathBuf {
    let dir = media_root().join("stickers");
    let _ = std::fs::create_dir_all(&dir);
    dir
}

pub fn starter_stickers_dir() -> PathBuf {
    let dir = media_root().join("starter_stickers");
    let _ = std::fs::create_dir_all(&dir);
    dir
}

pub fn images_dir() -> PathBuf {
    let dir = media_root().join("images");
    let _ = std::fs::create_dir_all(&dir);
    dir
}

pub fn sanitize_filename(raw: &str) -> String {
    let out: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if out.is_empty() {
        "item".into()
    } else {
        out
    }
}

pub fn avatar_path_for_jid(canon_jid: &str) -> PathBuf {
    avatars_dir().join(format!("{}.jpg", sanitize_filename(canon_jid)))
}

pub fn audio_path_for_msg(msg_id: &str, mimetype: &str) -> PathBuf {
    let ext = if mimetype.contains("mpeg") || mimetype.contains("mp3") {
        "mp3"
    } else if mimetype.contains("mp4") || mimetype.contains("m4a") || mimetype.contains("aac") {
        "m4a"
    } else if mimetype.contains("wav") {
        "wav"
    } else {
        "ogg"
    };
    audio_dir().join(format!("{}.{ext}", sanitize_filename(msg_id)))
}

pub fn sticker_path_for_msg(msg_id: &str) -> PathBuf {
    stickers_dir().join(format!("{}.webp", sanitize_filename(msg_id)))
}

pub fn image_path_for_msg(msg_id: &str, mimetype: &str) -> PathBuf {
    let ext = if mimetype.contains("png") {
        "png"
    } else if mimetype.contains("webp") {
        "webp"
    } else if mimetype.contains("gif") {
        "gif"
    } else {
        "jpg"
    };
    images_dir().join(format!("{}.{ext}", sanitize_filename(msg_id)))
}

/// Loads any image from disk, center-crops to a square, resizes to `size x size`,
/// and applies an anti-aliased circular alpha mask for crisp avatars.
pub fn load_circular_avatar_image(path: &Path, size: u32) -> Option<ColorImage> {
    let bytes = std::fs::read(path).ok()?;
    let img = image::load_from_memory(&bytes).ok()?;
    let (w, h) = img.dimensions();
    if w == 0 || h == 0 {
        return None;
    }

    let side = w.min(h);
    let x0 = (w - side) / 2;
    let y0 = (h - side) / 2;
    let cropped = img.crop_imm(x0, y0, side, side);
    let resized = cropped
        .resize_exact(size, size, FilterType::Triangle)
        .to_rgba8();

    let s = size as f32;
    let cx = s * 0.5;
    let cy = s * 0.5;
    let r = s * 0.49;

    let mut pixels = Vec::with_capacity((size * size) as usize);
    for (y, row) in resized.rows().enumerate() {
        for (x, px) in row.enumerate() {
            let dx = x as f32 + 0.5 - cx;
            let dy = y as f32 + 0.5 - cy;
            let dist = (dx * dx + dy * dy).sqrt();
            let edge_alpha = smoothstep(r + 0.8, r - 0.8, dist);
            let a = ((px[3] as f32) * edge_alpha).clamp(0.0, 255.0) as u8;
            pixels.push(Color32::from_rgba_unmultiplied(px[0], px[1], px[2], a));
        }
    }

    Some(ColorImage::new([size as usize, size as usize], pixels))
}

/// Loads a sticker or chat photo into an `egui::ColorImage`, resized cleanly within `max_dim`.
pub fn load_media_color_image(path: &Path, max_dim: u32) -> Option<ColorImage> {
    let bytes = std::fs::read(path).ok()?;
    let img = image::load_from_memory(&bytes).ok()?;
    let (w, h) = img.dimensions();
    if w == 0 || h == 0 {
        return None;
    }
    let resized = if w > max_dim || h > max_dim {
        img.resize(max_dim, max_dim, FilterType::Triangle)
    } else {
        img
    };
    let rgba = resized.to_rgba8();
    let (rw, rh) = rgba.dimensions();
    Some(ColorImage::from_rgba_unmultiplied(
        [rw as usize, rh as usize],
        rgba.as_raw(),
    ))
}

/// Converts any supported image file (PNG, JPG, GIF, WebP) into a WhatsApp-compliant
/// 512x512 transparent WebP sticker, returning `(webp_bytes, width, height)`.
pub fn prepare_sticker_webp(path: &Path) -> Result<(Vec<u8>, u32, u32), String> {
    let bytes = std::fs::read(path).map_err(|e| format!("Could not read sticker file: {e}"))?;

    // If it's already a <= 500KB valid WebP of 512x512, send it verbatim (preserves animation too!)
    if path
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.eq_ignore_ascii_case("webp"))
        .unwrap_or(false)
        && bytes.len() <= 500 * 1024
    {
        if let Ok(img) = image::load_from_memory_with_format(&bytes, ImageFormat::WebP) {
            let (w, h) = img.dimensions();
            if w <= 512 && h <= 512 && w > 0 && h > 0 {
                return Ok((bytes, w, h));
            }
        }
    }

    let img = image::load_from_memory(&bytes)
        .map_err(|e| format!("Unsupported image format for sticker: {e}"))?;
    let fitted = img.resize(512, 512, FilterType::Lanczos3).to_rgba8();
    let (fw, fh) = fitted.dimensions();

    let mut canvas = RgbaImage::from_pixel(512, 512, Rgba([0, 0, 0, 0]));
    let ox = (512 - fw) / 2;
    let oy = (512 - fh) / 2;
    image::imageops::overlay(&mut canvas, &fitted, ox as i64, oy as i64);

    let mut out = Cursor::new(Vec::new());
    DynamicImage::ImageRgba8(canvas)
        .write_to(&mut out, ImageFormat::WebP)
        .map_err(|e| format!("Failed to encode WebP sticker: {e}"))?;

    Ok((out.into_inner(), 512, 512))
}

/// Generates a set of crisp built-in 256x256 transparent WebP starter stickers on first launch
/// so the sticker picker works out of the box even before receiving stickers from contacts.
pub fn ensure_starter_stickers() -> Vec<(String, PathBuf)> {
    let dir = starter_stickers_dir();
    let specs: &[(&str, &str, fn(u32) -> RgbaImage)] = &[
        ("smile", "Happy", draw_sticker_smile),
        ("heart", "Love", draw_sticker_heart),
        ("fire", "Fire", draw_sticker_fire),
        ("star", "Star", draw_sticker_star),
        ("check", "Done", draw_sticker_check),
        ("bolt", "Hype", draw_sticker_bolt),
        ("wave", "Hey!", draw_sticker_badge_hey),
        ("gg", "GG", draw_sticker_badge_gg),
    ];

    let mut result = Vec::new();
    for (slug, label, draw_fn) in specs {
        let path = dir.join(format!("starter_{slug}.webp"));
        if !path.exists() {
            let img = draw_fn(256);
            let mut out = Cursor::new(Vec::new());
            if DynamicImage::ImageRgba8(img)
                .write_to(&mut out, ImageFormat::WebP)
                .is_ok()
            {
                let _ = std::fs::write(&path, out.into_inner());
            }
        }
        if path.exists() {
            result.push(((*label).to_string(), path));
        }
    }
    result
}

fn draw_sticker_smile(size: u32) -> RgbaImage {
    let mut img = RgbaImage::from_pixel(size, size, Rgba([0, 0, 0, 0]));
    let s = size as f32;
    let c = s * 0.5;
    for y in 0..size {
        for x in 0..size {
            let nx = (x as f32 + 0.5 - c) / (s * 0.44);
            let ny = (y as f32 + 0.5 - c) / (s * 0.44);
            let d = (nx * nx + ny * ny).sqrt();
            if d > 1.04 {
                continue;
            }
            let outer = smoothstep(1.03, 0.96, d);
            // Warm golden gradient face with crisp white sticker border
            let border = smoothstep(0.95, 0.89, d);
            let mut r = 255.0f32;
            let mut g = 255.0f32;
            let mut b = 255.0f32;
            if border > 0.0 {
                let fy = (ny + 1.0) * 0.5;
                let fr = lerp(255.0, 245.0, fy);
                let fg = lerp(224.0, 175.0, fy);
                let fb = lerp(70.0, 20.0, fy);
                r = lerp(r, fr, border);
                g = lerp(g, fg, border);
                b = lerp(b, fb, border);
            }
            // Rosy cheeks
            let cheek_l = ((nx + 0.48).powi(2) + (ny - 0.14).powi(2)).sqrt();
            let cheek_r = ((nx - 0.48).powi(2) + (ny - 0.14).powi(2)).sqrt();
            let cheek = smoothstep(0.22, 0.05, cheek_l).max(smoothstep(0.22, 0.05, cheek_r)) * 0.45;
            r = lerp(r, 255.0, cheek);
            g = lerp(g, 110.0, cheek);
            b = lerp(b, 120.0, cheek);

            // Eyes
            let eye_l = ((nx + 0.30).powi(2) + (ny + 0.16).powi(2)).sqrt();
            let eye_r = ((nx - 0.30).powi(2) + (ny + 0.16).powi(2)).sqrt();
            let eyes = smoothstep(0.14, 0.10, eye_l).max(smoothstep(0.14, 0.10, eye_r));
            r = lerp(r, 38.0, eyes);
            g = lerp(g, 32.0, eyes);
            b = lerp(b, 28.0, eyes);

            // Big smile arc
            let smile_r = ((nx).powi(2) + (ny - 0.06).powi(2)).sqrt();
            let smile = if ny > 0.12 {
                smoothstep(0.08, 0.03, (smile_r - 0.44).abs())
            } else {
                0.0
            };
            r = lerp(r, 38.0, smile);
            g = lerp(g, 32.0, smile);
            b = lerp(b, 28.0, smile);

            img.put_pixel(
                x,
                y,
                Rgba([r as u8, g as u8, b as u8, (outer * 255.0) as u8]),
            );
        }
    }
    img
}

fn draw_sticker_heart(size: u32) -> RgbaImage {
    let mut img = RgbaImage::from_pixel(size, size, Rgba([0, 0, 0, 0]));
    let s = size as f32;
    let c = s * 0.5;
    for y in 0..size {
        for x in 0..size {
            let nx = (x as f32 + 0.5 - c) / (s * 0.36);
            let ny = -(y as f32 + 0.5 - c * 1.05) / (s * 0.36);
            // Classic implicit heart curve
            let v = (nx * nx + ny * ny - 1.0).powi(3) - nx * nx * ny * ny * ny;
            if v > 0.32 {
                continue;
            }
            let outer = smoothstep(0.30, 0.16, v);
            let inner = smoothstep(0.05, -0.04, v);
            let shine = smoothstep(0.35, 0.05, ((nx + 0.42).powi(2) + (ny - 0.42).powi(2)).sqrt()) * 0.4;
            let r = lerp(255.0, lerp(244.0, 255.0, shine), inner);
            let g = lerp(255.0, lerp(63.0, 155.0, shine), inner);
            let b = lerp(255.0, lerp(94.0, 175.0, shine), inner);
            img.put_pixel(
                x,
                y,
                Rgba([r as u8, g as u8, b as u8, (outer * 255.0) as u8]),
            );
        }
    }
    img
}

fn draw_sticker_fire(size: u32) -> RgbaImage {
    let mut img = RgbaImage::from_pixel(size, size, Rgba([0, 0, 0, 0]));
    let s = size as f32;
    let c = s * 0.5;
    for y in 0..size {
        for x in 0..size {
            let nx = (x as f32 + 0.5 - c) / (s * 0.40);
            let ny = (y as f32 + 0.5 - c) / (s * 0.40);
            // Teardrop flame with gentle sway
            let sway = 0.12 * (ny * 2.5).sin();
            let width = (1.0 - ((ny - 0.25) / 1.15).powi(2)).max(0.0).sqrt() * 0.78;
            let tapered = if ny < 0.1 {
                width * ((ny + 1.05) / 1.15).clamp(0.0, 1.0).powf(0.85)
            } else {
                width
            };
            let dist = ((nx - sway).abs() - tapered).max(ny - 0.92).max(-ny - 0.98);
            if dist > 0.14 {
                continue;
            }
            let outer = smoothstep(0.13, 0.06, dist);
            let inner = smoothstep(0.04, -0.02, dist);
            let core = smoothstep(-0.18, -0.34, dist) * smoothstep(-0.3, 0.5, ny);
            let r = lerp(255.0, lerp(255.0, 255.0, core), inner);
            let g = lerp(255.0, lerp(95.0, 225.0, core), inner);
            let b = lerp(255.0, lerp(25.0, 70.0, core), inner);
            img.put_pixel(
                x,
                y,
                Rgba([r as u8, g as u8, b as u8, (outer * 255.0) as u8]),
            );
        }
    }
    img
}

fn draw_sticker_star(size: u32) -> RgbaImage {
    let mut img = RgbaImage::from_pixel(size, size, Rgba([0, 0, 0, 0]));
    let s = size as f32;
    let c = s * 0.5;
    for y in 0..size {
        for x in 0..size {
            let nx = (x as f32 + 0.5 - c) / (s * 0.44);
            let ny = (y as f32 + 0.5 - c) / (s * 0.44);
            let r_polar = (nx * nx + ny * ny).sqrt();
            let angle = ny.atan2(nx) + std::f32::consts::FRAC_PI_2;
            let star_r = 0.68 + 0.28 * (5.0 * angle).cos();
            let diff = r_polar - star_r;
            if diff > 0.14 {
                continue;
            }
            let outer = smoothstep(0.13, 0.06, diff);
            let inner = smoothstep(0.03, -0.03, diff);
            let r = lerp(255.0, 250.0, inner);
            let g = lerp(255.0, 204.0, inner);
            let b = lerp(255.0, 21.0, inner);
            img.put_pixel(
                x,
                y,
                Rgba([r as u8, g as u8, b as u8, (outer * 255.0) as u8]),
            );
        }
    }
    img
}

fn draw_sticker_check(size: u32) -> RgbaImage {
    let mut img = RgbaImage::from_pixel(size, size, Rgba([0, 0, 0, 0]));
    let s = size as f32;
    let c = s * 0.5;
    for y in 0..size {
        for x in 0..size {
            let nx = (x as f32 + 0.5 - c) / (s * 0.44);
            let ny = (y as f32 + 0.5 - c) / (s * 0.44);
            let d = (nx * nx + ny * ny).sqrt();
            if d > 1.04 {
                continue;
            }
            let outer = smoothstep(1.03, 0.96, d);
            let inner = smoothstep(0.93, 0.87, d);
            let d1 = dist_to_segment(nx, ny, -0.40, 0.02, -0.10, 0.34);
            let d2 = dist_to_segment(nx, ny, -0.10, 0.34, 0.46, -0.32);
            let check = smoothstep(0.14, 0.09, d1.min(d2));
            let mut r = lerp(255.0, 16.0, inner);
            let mut g = lerp(255.0, 185.0, inner);
            let mut b = lerp(255.0, 129.0, inner);
            r = lerp(r, 255.0, check);
            g = lerp(g, 255.0, check);
            b = lerp(b, 255.0, check);
            img.put_pixel(
                x,
                y,
                Rgba([r as u8, g as u8, b as u8, (outer * 255.0) as u8]),
            );
        }
    }
    img
}

fn draw_sticker_bolt(size: u32) -> RgbaImage {
    let mut img = RgbaImage::from_pixel(size, size, Rgba([0, 0, 0, 0]));
    let s = size as f32;
    let c = s * 0.5;
    for y in 0..size {
        for x in 0..size {
            let nx = (x as f32 + 0.5 - c) / (s * 0.44);
            let ny = (y as f32 + 0.5 - c) / (s * 0.44);
            let d = (nx * nx + ny * ny).sqrt();
            if d > 1.04 {
                continue;
            }
            let outer = smoothstep(1.03, 0.96, d);
            let inner = smoothstep(0.93, 0.87, d);
            let d1 = dist_to_segment(nx, ny, 0.14, -0.52, -0.22, 0.04);
            let d2 = dist_to_segment(nx, ny, -0.22, 0.04, 0.18, 0.04);
            let d3 = dist_to_segment(nx, ny, 0.18, 0.04, -0.14, 0.54);
            let bolt = smoothstep(0.13, 0.07, d1.min(d2).min(d3));
            let mut r = lerp(255.0, 124.0, inner);
            let mut g = lerp(255.0, 58.0, inner);
            let mut b = lerp(255.0, 237.0, inner);
            r = lerp(r, 253.0, bolt);
            g = lerp(g, 224.0, bolt);
            b = lerp(b, 71.0, bolt);
            img.put_pixel(
                x,
                y,
                Rgba([r as u8, g as u8, b as u8, (outer * 255.0) as u8]),
            );
        }
    }
    img
}

fn draw_sticker_badge_hey(size: u32) -> RgbaImage {
    draw_pill_sticker(size, (0.0, 168.0, 132.0), |nx, ny| {
        // Stylized speech bubble wave arcs
        let d1 = ((nx + 0.28).powi(2) + (ny).powi(2)).sqrt();
        let d2 = ((nx).powi(2) + (ny).powi(2)).sqrt();
        let d3 = ((nx - 0.28).powi(2) + (ny).powi(2)).sqrt();
        smoothstep(0.13, 0.08, d1)
            .max(smoothstep(0.13, 0.08, d2))
            .max(smoothstep(0.13, 0.08, d3))
    })
}

fn draw_sticker_badge_gg(size: u32) -> RgbaImage {
    draw_pill_sticker(size, (14.0, 165.0, 233.0), |nx, ny| {
        // Crown / trophy icon
        let base: f32 = if ny > 0.24 && ny < 0.42 && nx.abs() < 0.44 {
            1.0
        } else {
            0.0
        };
        let s1 = smoothstep(0.10, 0.05, dist_to_segment(nx, ny, -0.40, 0.22, -0.48, -0.22));
        let s2 = smoothstep(0.10, 0.05, dist_to_segment(nx, ny, -0.48, -0.22, -0.18, 0.02));
        let s3 = smoothstep(0.10, 0.05, dist_to_segment(nx, ny, -0.18, 0.02, 0.0, -0.34));
        let s4 = smoothstep(0.10, 0.05, dist_to_segment(nx, ny, 0.0, -0.34, 0.18, 0.02));
        let s5 = smoothstep(0.10, 0.05, dist_to_segment(nx, ny, 0.18, 0.02, 0.48, -0.22));
        let s6 = smoothstep(0.10, 0.05, dist_to_segment(nx, ny, 0.48, -0.22, 0.40, 0.22));
        base.max(s1).max(s2).max(s3).max(s4).max(s5).max(s6)
    })
}

fn draw_pill_sticker(
    size: u32,
    color: (f32, f32, f32),
    glyph: impl Fn(f32, f32) -> f32,
) -> RgbaImage {
    let mut img = RgbaImage::from_pixel(size, size, Rgba([0, 0, 0, 0]));
    let s = size as f32;
    let c = s * 0.5;
    for y in 0..size {
        for x in 0..size {
            let nx = (x as f32 + 0.5 - c) / (s * 0.44);
            let ny = (y as f32 + 0.5 - c) / (s * 0.44);
            // Rounded square SDF
            let qx = nx.abs() - 0.58;
            let qy = ny.abs() - 0.58;
            let d = (qx.max(0.0).powi(2) + qy.max(0.0).powi(2)).sqrt() + qx.max(qy).min(0.0) - 0.34;
            if d > 0.12 {
                continue;
            }
            let outer = smoothstep(0.11, 0.05, d);
            let inner = smoothstep(0.02, -0.03, d);
            let g = glyph(nx, ny);
            let mut r = lerp(255.0, color.0, inner);
            let mut gr = lerp(255.0, color.1, inner);
            let mut b = lerp(255.0, color.2, inner);
            r = lerp(r, 255.0, g);
            gr = lerp(gr, 255.0, g);
            b = lerp(b, 255.0, g);
            img.put_pixel(
                x,
                y,
                Rgba([r as u8, gr as u8, b as u8, (outer * 255.0) as u8]),
            );
        }
    }
    img
}

fn dist_to_segment(px: f32, py: f32, ax: f32, ay: f32, bx: f32, by: f32) -> f32 {
    let vx = bx - ax;
    let vy = by - ay;
    let wx = px - ax;
    let wy = py - ay;
    let len_sq = vx * vx + vy * vy;
    let t = if len_sq > 1e-6 {
        ((wx * vx + wy * vy) / len_sq).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let dx = px - (ax + t * vx);
    let dy = py - (ay + t * vy);
    (dx * dx + dy * dy).sqrt()
}

fn smoothstep(edge0: f32, edge1: f32, x: f32) -> f32 {
    let t = ((x - edge0) / (edge1 - edge0)).clamp(0.0, 1.0);
    t * t * (3.0 - 2.0 * t)
}

fn lerp(a: f32, b: f32, t: f32) -> f32 {
    a + (b - a) * t
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn starter_stickers_generate_valid_webp_and_decode() {
        let stickers = ensure_starter_stickers();
        assert_eq!(stickers.len(), 8);
        let (_, first_path) = &stickers[0];
        let (bytes, w, h) = prepare_sticker_webp(first_path).expect("valid webp sticker");
        assert!(!bytes.is_empty());
        assert!(w > 0 && h > 0);

        let img = load_media_color_image(first_path, 128).expect("decodes to ColorImage");
        assert!(img.resolution()[0] <= 128 && img.resolution()[1] <= 128);

        let avatar = load_circular_avatar_image(first_path, 64).expect("circular avatar mask");
        assert_eq!(avatar.resolution(), [64, 64]);
        // Corner pixel should be transparent after circular mask
        assert_eq!(avatar.pixels()[0].a(), 0);
    }
}
