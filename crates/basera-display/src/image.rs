//! Screen captures as PNG or JPEG.

use base64::Engine;
use basera_api::display::{Image, ImageFormat, Rect};

pub const DEFAULT_QUALITY: u8 = 75;

/// A capture, 4 bytes per pixel in B, G, R, unused order.
#[derive(Debug, Clone)]
pub struct Frame {
    pub width: u32,
    pub height: u32,
    pub bgrx: Vec<u8>,
}

/// The smallest rectangle holding every pixel that differs between two frames of one size;
/// `None` when none does (or the sizes differ, which a caller treats as all of it).
pub fn changed(a: &Frame, b: &Frame) -> Option<Rect> {
    if (a.width, a.height) != (b.width, b.height) {
        return Some(Rect {
            x: 0,
            y: 0,
            width: b.width,
            height: b.height,
        });
    }
    let row = a.width as usize * 4;
    let (mut x0, mut y0, mut x1, mut y1) = (u32::MAX, u32::MAX, 0u32, 0u32);
    for (y, (ra, rb)) in a.bgrx.chunks(row).zip(b.bgrx.chunks(row)).enumerate() {
        if ra == rb {
            continue;
        }
        let first = ra
            .chunks(4)
            .zip(rb.chunks(4))
            .position(|(p, q)| p[..3] != q[..3]);
        let last = ra
            .chunks(4)
            .zip(rb.chunks(4))
            .rposition(|(p, q)| p[..3] != q[..3]);
        if let (Some(f), Some(l)) = (first, last) {
            let y = y as u32;
            (x0, x1) = (x0.min(f as u32), x1.max(l as u32));
            (y0, y1) = (y0.min(y), y1.max(y));
        }
    }
    (x0 != u32::MAX).then(|| Rect {
        x: x0,
        y: y0,
        width: x1 - x0 + 1,
        height: y1 - y0 + 1,
    })
}

/// The widest and tallest change that is a text caret blinking, which never settles.
const CARET_MAX: (u32, u32) = (4, 64);

/// `changed`, without a change no larger than a blinking caret.
pub fn changed_beyond_caret(a: &Frame, b: &Frame) -> Option<Rect> {
    changed(a, b).filter(|r| r.width > CARET_MAX.0 || r.height > CARET_MAX.1)
}

pub fn bgrx_to_rgb(bgrx: &[u8]) -> Vec<u8> {
    let mut rgb = Vec::with_capacity(bgrx.len() / 4 * 3);
    for [b, g, r, _] in bgrx.as_chunks::<4>().0 {
        rgb.extend_from_slice(&[*r, *g, *b]);
    }
    rgb
}

pub fn encode(frame: &Frame, format: ImageFormat, quality: Option<u8>) -> Result<Image, String> {
    let mut out = Vec::new();
    match format {
        ImageFormat::Png => {
            let mut enc = png::Encoder::new(&mut out, frame.width, frame.height);
            enc.set_color(png::ColorType::Rgb);
            enc.set_depth(png::BitDepth::Eight);
            enc.set_compression(png::Compression::Fast);
            let mut w = enc.write_header().map_err(|e| e.to_string())?;
            w.write_image_data(&bgrx_to_rgb(&frame.bgrx))
                .map_err(|e| e.to_string())?;
            w.finish().map_err(|e| e.to_string())?;
        }
        ImageFormat::Jpeg => {
            let (Ok(w), Ok(h)) = (u16::try_from(frame.width), u16::try_from(frame.height)) else {
                return Err("too large for JPEG".into());
            };
            let q = quality.unwrap_or(DEFAULT_QUALITY).clamp(1, 100);
            jpeg_encoder::Encoder::new(&mut out, q)
                .encode(&frame.bgrx, w, h, jpeg_encoder::ColorType::Bgra)
                .map_err(|e| e.to_string())?;
        }
    }
    Ok(Image {
        format,
        width: frame.width,
        height: frame.height,
        data: base64::engine::general_purpose::STANDARD.encode(out),
        token: None,
        changed: None,
        scale: None,
        region: None,
        marks: None,
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn frame() -> Frame {
        // Text-like: a white screen with dark strokes.
        let (width, height) = (320u32, 200u32);
        let mut bgrx = vec![0xffu8; (width * height * 4) as usize];
        for (i, p) in bgrx.as_chunks_mut::<4>().0.iter_mut().enumerate() {
            if i.is_multiple_of(7) && (i / width as usize).is_multiple_of(3) {
                p[..3].copy_from_slice(&[0x10, 0x20, 0x30]);
            }
        }
        Frame {
            width,
            height,
            bgrx,
        }
    }

    #[test]
    fn bgrx_becomes_rgb() {
        assert_eq!(
            bgrx_to_rgb(&[1, 2, 3, 0, 4, 5, 6, 9]),
            vec![3, 2, 1, 6, 5, 4]
        );
    }

    #[test]
    fn png_and_jpeg_carry_their_magic_and_size() {
        let f = frame();
        let b64 = base64::engine::general_purpose::STANDARD;
        let png = encode(&f, ImageFormat::Png, None).unwrap();
        let bytes = b64.decode(&png.data).unwrap();
        assert!(bytes.starts_with(b"\x89PNG\r\n\x1a\n"));
        assert_eq!((png.width, png.height), (320, 200));
        let jpeg = encode(&f, ImageFormat::Jpeg, Some(50)).unwrap();
        let bytes = b64.decode(&jpeg.data).unwrap();
        assert!(bytes.starts_with(&[0xff, 0xd8]) && bytes.ends_with(&[0xff, 0xd9]));
    }

    #[test]
    fn changed_is_the_box_around_every_differing_pixel() {
        let a = frame();
        let mut b = a.clone();
        assert_eq!(changed(&a, &b), None);
        let px = |x: usize, y: usize| (y * a.width as usize + x) * 4;
        b.bgrx[px(1, 0)] ^= 0xff;
        b.bgrx[px(2, 1) + 2] ^= 0xff;
        assert_eq!(
            changed(&a, &b),
            Some(Rect {
                x: 1,
                y: 0,
                width: 2,
                height: 2
            })
        );
        // The unused fourth byte isn't a change.
        let mut c = a.clone();
        c.bgrx[3] ^= 0xff;
        assert_eq!(changed(&a, &c), None);
    }

    #[test]
    fn a_blinking_caret_is_no_change() {
        let a = frame();
        let px = |x: usize, y: usize| (y * a.width as usize + x) * 4;
        let mut caret = a.clone();
        for y in 10..74 {
            for x in 20..24 {
                caret.bgrx[px(x, y)] ^= 0xff;
            }
        }
        assert!(changed(&a, &caret).is_some());
        assert_eq!(changed_beyond_caret(&a, &caret), None);
        let mut wider = caret.clone();
        wider.bgrx[px(24, 10)] ^= 0xff;
        assert_eq!(changed_beyond_caret(&a, &wider).map(|r| r.width), Some(5));
        let mut taller = caret;
        taller.bgrx[px(20, 74)] ^= 0xff;
        assert_eq!(
            changed_beyond_caret(&a, &taller).map(|r| r.height),
            Some(65)
        );
    }
}
