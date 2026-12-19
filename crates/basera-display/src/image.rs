//! Screen captures as PNG or JPEG.

use base64::Engine;
use basera_api::display::{Image, ImageFormat};

pub const DEFAULT_QUALITY: u8 = 75;

/// A capture, 4 bytes per pixel in B, G, R, unused order.
#[derive(Debug, Clone)]
pub struct Frame {
    pub width: u32,
    pub height: u32,
    pub bgrx: Vec<u8>,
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
}
