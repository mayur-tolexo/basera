//! Screenshots shaped for a model: cut to a region, then scaled to fit a box, then
//! encoded as asked. Done here rather than in the controller, so displays restored with an
//! older controller get it too.

use basera_api::display::{ImageFormat, Rect};

/// 8-bit RGB, row by row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rgb {
    pub width: u32,
    pub height: u32,
    pub px: Vec<u8>,
}

pub fn decode_png(bytes: &[u8]) -> Result<Rgb, String> {
    let mut dec = png::Decoder::new(std::io::Cursor::new(bytes));
    dec.set_transformations(png::Transformations::EXPAND | png::Transformations::STRIP_16);
    let mut r = dec.read_info().map_err(|e| e.to_string())?;
    let mut buf = vec![0; r.output_buffer_size().ok_or("an image too large")?];
    let info = r.next_frame(&mut buf).map_err(|e| e.to_string())?;
    let n = (info.width * info.height) as usize;
    let px = match info.color_type {
        png::ColorType::Rgb => buf[..n * 3].to_vec(),
        png::ColorType::Rgba => buf[..n * 4]
            .chunks(4)
            .flat_map(|p| [p[0], p[1], p[2]])
            .collect(),
        other => return Err(format!("a {other:?} image")),
    };
    Ok(Rgb {
        width: info.width,
        height: info.height,
        px,
    })
}

/// A JPEG the controller wrote, whose header must say the size its reply did: checked before
/// any pixels are decoded, so a crafted one can't make the daemon allocate more.
pub fn decode_jpeg(bytes: &[u8], width: u32, height: u32) -> Result<Rgb, String> {
    let mut dec = jpeg_decoder::Decoder::new(std::io::Cursor::new(bytes));
    dec.read_info().map_err(|e| e.to_string())?;
    let info = dec.info().ok_or("a JPEG without a header")?;
    if (u32::from(info.width), u32::from(info.height)) != (width, height) {
        return Err(format!(
            "a JPEG of {}x{} where {width}x{height} was said",
            info.width, info.height
        ));
    }
    let px = dec.decode().map_err(|e| e.to_string())?;
    let px = match info.pixel_format {
        jpeg_decoder::PixelFormat::RGB24 => px,
        jpeg_decoder::PixelFormat::L8 => px.iter().flat_map(|v| [*v, *v, *v]).collect(),
        other => return Err(format!("a {other:?} JPEG")),
    };
    if px.len() != (width * height * 3) as usize {
        return Err("a JPEG shorter than its size".into());
    }
    Ok(Rgb { width, height, px })
}

/// `r` of `img`; the caller has checked it lies inside.
pub fn crop(img: &Rgb, r: Rect) -> Rgb {
    let mut px = Vec::with_capacity((r.width * r.height * 3) as usize);
    for y in r.y..r.y + r.height {
        let start = ((y * img.width + r.x) * 3) as usize;
        px.extend_from_slice(&img.px[start..start + (r.width * 3) as usize]);
    }
    Rgb {
        width: r.width,
        height: r.height,
        px,
    }
}

/// The size `w`×`h` becomes at `factor` display pixels per image pixel.
pub fn scaled_size(w: u32, h: u32, factor: f64) -> (u32, u32) {
    let s = |n: u32| ((f64::from(n) / factor).round() as u32).max(1);
    (s(w), s(h))
}

/// Shrinks `img` by `factor`, each output pixel the average of the source pixels it covers, so
/// thin text stays legible where sampling would drop it.
pub fn scale(img: &Rgb, factor: f64) -> Rgb {
    if factor <= 1.0 {
        return img.clone();
    }
    let (w, h) = scaled_size(img.width, img.height, factor);
    let span = |i: u32, n: u32, src: u32| {
        let a = (f64::from(i) * f64::from(src) / f64::from(n)) as u32;
        let b = ((f64::from(i + 1) * f64::from(src) / f64::from(n)).ceil() as u32).min(src);
        (a, b.max(a + 1))
    };
    let mut px = Vec::with_capacity((w * h * 3) as usize);
    for oy in 0..h {
        let (y0, y1) = span(oy, h, img.height);
        for ox in 0..w {
            let (x0, x1) = span(ox, w, img.width);
            let mut sum = [0u32; 3];
            for y in y0..y1 {
                let row = (y * img.width * 3) as usize;
                for x in x0..x1 {
                    let p = row + (x * 3) as usize;
                    for c in 0..3 {
                        sum[c] += u32::from(img.px[p + c]);
                    }
                }
            }
            let n = (y1 - y0) * (x1 - x0);
            px.extend(sum.iter().map(|s| (s / n) as u8));
        }
    }
    Rgb {
        width: w,
        height: h,
        px,
    }
}

pub fn encode(img: &Rgb, format: ImageFormat, quality: Option<u8>) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    match format {
        ImageFormat::Png => {
            let mut enc = png::Encoder::new(&mut out, img.width, img.height);
            enc.set_color(png::ColorType::Rgb);
            enc.set_depth(png::BitDepth::Eight);
            enc.set_compression(png::Compression::Fast);
            let mut w = enc.write_header().map_err(|e| e.to_string())?;
            w.write_image_data(&img.px).map_err(|e| e.to_string())?;
            w.finish().map_err(|e| e.to_string())?;
        }
        ImageFormat::Jpeg => {
            let (Ok(w), Ok(h)) = (u16::try_from(img.width), u16::try_from(img.height)) else {
                return Err("too large for JPEG".into());
            };
            jpeg_encoder::Encoder::new(&mut out, quality.unwrap_or(75).clamp(1, 100))
                .encode(&img.px, w, h, jpeg_encoder::ColorType::Rgb)
                .map_err(|e| e.to_string())?;
        }
    }
    Ok(out)
}

/// `r`, in display pixels, as it falls in an image cut to `region` and shrunk by `factor`.
pub fn map_rect(r: Rect, region: Rect, factor: f64, (w, h): (u32, u32)) -> Option<Rect> {
    let x0 = r.x.max(region.x);
    let y0 = r.y.max(region.y);
    let x1 = (r.x + r.width).min(region.x + region.width);
    let y1 = (r.y + r.height).min(region.y + region.height);
    if x0 >= x1 || y0 >= y1 {
        return None;
    }
    let lo = |v: u32, o: u32, max: u32| {
        ((f64::from(v - o) / factor).floor() as u32).min(max.saturating_sub(1))
    };
    let hi = |v: u32, o: u32, max: u32| ((f64::from(v - o) / factor).ceil() as u32).min(max);
    let (ix0, iy0) = (lo(x0, region.x, w), lo(y0, region.y, h));
    let (ix1, iy1) = (hi(x1, region.x, w), hi(y1, region.y, h));
    Some(Rect {
        x: ix0,
        y: iy0,
        width: ix1.saturating_sub(ix0).max(1),
        height: iy1.saturating_sub(iy0).max(1),
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn checker(w: u32, h: u32) -> Rgb {
        let px = (0..w * h)
            .flat_map(|i| {
                let v = if (i % w + i / w).is_multiple_of(2) {
                    255
                } else {
                    0
                };
                [v, v, v]
            })
            .collect();
        Rgb {
            width: w,
            height: h,
            px,
        }
    }

    #[test]
    fn a_png_round_trips_and_crops_to_its_region() {
        let img = checker(8, 6);
        let back = decode_png(&encode(&img, ImageFormat::Png, None).unwrap()).unwrap();
        assert_eq!(back, img);
        let c = crop(
            &img,
            Rect {
                x: 1,
                y: 2,
                width: 3,
                height: 2,
            },
        );
        assert_eq!((c.width, c.height, c.px.len()), (3, 2, 18));
        assert_eq!(&c.px[..3], &img.px[(2 * 8 + 1) * 3..(2 * 8 + 1) * 3 + 3]);
    }

    #[test]
    fn scaling_averages_what_each_pixel_covers() {
        let s = scale(&checker(1280, 720), 1.25);
        assert_eq!((s.width, s.height), (1024, 576));
        let half = scale(&checker(4, 4), 2.0);
        assert!(
            half.px.iter().all(|v| (126..=128).contains(v)),
            "grey, not black or white"
        );
        assert_eq!(scale(&checker(4, 4), 1.0), checker(4, 4));
        let jpeg = encode(&s, ImageFormat::Jpeg, Some(60)).unwrap();
        assert!(jpeg.starts_with(&[0xff, 0xd8, 0xff]));
        let back = decode_jpeg(&jpeg, 1024, 576).unwrap();
        assert_eq!((back.width, back.height), (1024, 576));
        assert!(
            decode_jpeg(&jpeg, 4000, 4000).is_err(),
            "a size its header doesn't say"
        );
    }

    #[test]
    fn a_changed_box_lands_in_the_shaped_image() {
        let full = Rect {
            x: 0,
            y: 0,
            width: 1280,
            height: 720,
        };
        let r = Rect {
            x: 100,
            y: 100,
            width: 10,
            height: 10,
        };
        assert_eq!(
            map_rect(r, full, 1.25, (1024, 576)),
            Some(Rect {
                x: 80,
                y: 80,
                width: 8,
                height: 8
            })
        );
        let region = Rect {
            x: 500,
            y: 500,
            width: 100,
            height: 100,
        };
        assert_eq!(
            map_rect(r, region, 1.0, (100, 100)),
            None,
            "outside the region"
        );
        // The last display row stays inside an image whose height was rounded down.
        let bottom = Rect {
            x: 0,
            y: 719,
            width: 1,
            height: 1,
        };
        let m = map_rect(bottom, full, 1280.0 / 310.0, (310, 174)).unwrap();
        assert!(m.y + m.height <= 174, "{m:?}");
    }
}

/// Digits 0-9, 3 pixels wide and 5 high, a row per byte (low 3 bits, left to right).
const DIGITS: [[u8; 5]; 10] = [
    [7, 5, 5, 5, 7],
    [2, 6, 2, 2, 7],
    [7, 1, 7, 4, 7],
    [7, 1, 7, 1, 7],
    [5, 5, 7, 1, 1],
    [7, 4, 7, 1, 7],
    [7, 4, 7, 5, 7],
    [7, 1, 2, 2, 2],
    [7, 5, 7, 5, 7],
    [7, 5, 7, 1, 7],
];

/// How large a label's digits are drawn: each font pixel is this many.
const LABEL_SCALE: u32 = 2;

fn fill(img: &mut Rgb, x: i64, y: i64, w: i64, h: i64, rgb: [u8; 3]) {
    let (x0, y0) = (x.max(0), y.max(0));
    let (x1, y1) = (
        (x + w).min(img.width as i64),
        (y + h).min(img.height as i64),
    );
    for yy in y0..y1 {
        for xx in x0..x1 {
            let i = ((yy as u32 * img.width + xx as u32) * 3) as usize;
            img.px[i..i + 3].copy_from_slice(&rgb);
        }
    }
}

/// Draws each mark's box and, at its top left, its number in white on the box's colour.
pub fn draw_marks(img: &mut Rgb, marks: &[(i64, i64, u32, u32, u32)]) {
    const COLOURS: [[u8; 3]; 4] = [[230, 25, 75], [0, 130, 200], [60, 160, 60], [245, 130, 48]];
    for (n, &(x, y, w, h, id)) in marks.iter().enumerate() {
        let c = COLOURS[n % COLOURS.len()];
        let (w, h) = (w as i64, h as i64);
        for (fx, fy, fw, fh) in [
            (x, y, w, 2),
            (x, y + h - 2, w, 2),
            (x, y, 2, h),
            (x + w - 2, y, 2, h),
        ] {
            fill(img, fx, fy, fw, fh, c);
        }
        let digits: Vec<usize> = id
            .to_string()
            .bytes()
            .map(|b| (b - b'0') as usize)
            .collect();
        let s = LABEL_SCALE as i64;
        let (lw, lh) = (digits.len() as i64 * 4 * s + s, 7 * s);
        let (lx, ly) = (x, (y - lh).max(0));
        fill(img, lx, ly, lw, lh, c);
        for (k, d) in digits.iter().enumerate() {
            for (row, bits) in DIGITS[*d].iter().enumerate() {
                for col in 0..3 {
                    if bits & (4 >> col) != 0 {
                        let px = lx + s + k as i64 * 4 * s + col * s;
                        let py = ly + s + row as i64 * s;
                        fill(img, px, py, s, s, [255, 255, 255]);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod mark_tests {
    use super::*;

    #[test]
    fn a_mark_draws_its_box_and_number_inside_the_image() {
        let mut img = Rgb {
            width: 40,
            height: 40,
            px: vec![0; 40 * 40 * 3],
        };
        draw_marks(&mut img, &[(10, 20, 15, 10, 7), (35, 35, 20, 20, 12)]);
        let at = |x: u32, y: u32| {
            let i = ((y * 40 + x) * 3) as usize;
            [img.px[i], img.px[i + 1], img.px[i + 2]]
        };
        assert_eq!(at(10, 25), [230, 25, 75], "the box's left edge");
        assert_eq!(at(17, 25), [0, 0, 0], "inside stays");
        assert!(
            (6..20).any(|y| at(12, y) == [255, 255, 255]),
            "a digit above the box"
        );
    }
}
