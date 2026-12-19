//! Set-of-marks: numbered boxes from the accessibility tree and OCR, drawn on a screenshot so a
//! model picks a number instead of guessing coordinates.

use super::display_shape::Rgb;
use basera_api::display::{
    A11yNode, MAX_A11Y_TEXT_CHARS, MAX_MARKS, Mark, MarkSource, OcrText, Rect,
};
use std::collections::BTreeMap;

/// Marks in display pixels: interactive accessibility nodes first, then OCR lines that no node
/// already covers, each at most once, numbered from 1.
pub fn build(nodes: &[A11yNode], words: &[OcrText]) -> Vec<Mark> {
    let mut out: Vec<Mark> = Vec::new();
    for n in nodes {
        let Some(rect) = n.rect.filter(|r| r.width > 0 && r.height > 0) else {
            continue;
        };
        // Containers often share their only child's box: one number for both.
        if out.iter().any(|m| m.rect == rect) {
            continue;
        }
        out.push(Mark {
            id: 0,
            rect,
            source: MarkSource::A11y,
            role: Some(n.role.clone()),
            label: n.name.clone(),
            node: Some(n.id.clone()),
        });
    }
    let a11y = out.len();
    for (rect, label) in lines(words) {
        if out[..a11y].iter().any(|m| covers(m.rect, rect)) {
            continue;
        }
        out.push(Mark {
            id: 0,
            rect,
            source: MarkSource::Ocr,
            role: None,
            label,
            node: None,
        });
    }
    out.truncate(MAX_MARKS);
    for (i, m) in out.iter_mut().enumerate() {
        m.id = i as u32 + 1;
    }
    out
}

/// Words joined into their lines, in reading order.
fn lines(words: &[OcrText]) -> Vec<(Rect, String)> {
    let mut by: BTreeMap<u32, (Rect, String)> = BTreeMap::new();
    let mut order = Vec::new();
    for w in words {
        let key = w.line.unwrap_or(u32::MAX - order.len() as u32);
        match by.get_mut(&key) {
            Some((r, t)) => {
                *r = union(*r, w.rect);
                if t.chars().count() < MAX_A11Y_TEXT_CHARS {
                    t.push(' ');
                    t.push_str(&w.text);
                }
            }
            None => {
                by.insert(key, (w.rect, w.text.clone()));
                order.push(key);
            }
        }
    }
    order.into_iter().filter_map(|k| by.remove(&k)).collect()
}

fn union(a: Rect, b: Rect) -> Rect {
    let (x0, y0) = (a.x.min(b.x), a.y.min(b.y));
    let x1 = (a.x + a.width).max(b.x + b.width);
    let y1 = (a.y + a.height).max(b.y + b.height);
    Rect {
        x: x0,
        y: y0,
        width: x1 - x0,
        height: y1 - y0,
    }
}

/// Whether most of `inner` lies inside `outer`: OCR of a button's own label.
fn covers(outer: Rect, inner: Rect) -> bool {
    let ix =
        (outer.x + outer.width).min(inner.x + inner.width) as i64 - outer.x.max(inner.x) as i64;
    let iy =
        (outer.y + outer.height).min(inner.y + inner.height) as i64 - outer.y.max(inner.y) as i64;
    if ix <= 0 || iy <= 0 {
        return false;
    }
    let area = u64::from(inner.width) * u64::from(inner.height);
    (ix * iy) as u64 * 2 >= area
}

/// Distinct on light and dark pages alike.
const COLOURS: [[u8; 3]; 6] = [
    [230, 25, 75],
    [0, 130, 200],
    [245, 130, 48],
    [145, 30, 180],
    [60, 140, 60],
    [200, 0, 160],
];

/// 3×5 digits, one row per byte, high bit on the left.
const DIGITS: [[u8; 5]; 10] = [
    [0b111, 0b101, 0b101, 0b101, 0b111],
    [0b010, 0b110, 0b010, 0b010, 0b111],
    [0b111, 0b001, 0b111, 0b100, 0b111],
    [0b111, 0b001, 0b111, 0b001, 0b111],
    [0b101, 0b101, 0b111, 0b001, 0b001],
    [0b111, 0b100, 0b111, 0b001, 0b111],
    [0b111, 0b100, 0b111, 0b101, 0b111],
    [0b111, 0b001, 0b010, 0b010, 0b010],
    [0b111, 0b101, 0b111, 0b101, 0b111],
    [0b111, 0b101, 0b111, 0b001, 0b111],
];
const DOT: u32 = 2;

fn fill(img: &mut Rgb, x: u32, y: u32, w: u32, h: u32, c: [u8; 3]) {
    let x1 = (x + w).min(img.width);
    let y1 = (y + h).min(img.height);
    for yy in y.min(img.height)..y1 {
        for xx in x.min(img.width)..x1 {
            let i = (yy * img.width + xx) as usize * 3;
            img.px[i..i + 3].copy_from_slice(&c);
        }
    }
}

/// Draws each mark's outline and its number in a filled tag at its top-left, inside the image.
/// `marks` are in `img`'s pixels.
pub fn draw(img: &mut Rgb, marks: &[Mark]) {
    for m in marks {
        let c = COLOURS[m.id as usize % COLOURS.len()];
        let r = m.rect;
        fill(img, r.x, r.y, r.width, 2, c);
        fill(img, r.x, (r.y + r.height).saturating_sub(2), r.width, 2, c);
        fill(img, r.x, r.y, 2, r.height, c);
        fill(img, (r.x + r.width).saturating_sub(2), r.y, 2, r.height, c);
        let text = m.id.to_string();
        let tw = text.len() as u32 * 4 * DOT + DOT;
        let th = 5 * DOT + 2 * DOT;
        // Above the box when there is room, so the tag hides none of it.
        let tx = r.x.min(img.width.saturating_sub(tw));
        let ty = if r.y >= th { r.y - th } else { r.y };
        fill(img, tx, ty, tw, th, c);
        for (k, d) in text.bytes().enumerate() {
            let glyph = DIGITS[(d - b'0') as usize];
            for (row, bits) in glyph.iter().enumerate() {
                for col in 0..3 {
                    if bits & (0b100 >> col) != 0 {
                        fill(
                            img,
                            tx + DOT + (k as u32 * 4 + col) * DOT,
                            ty + DOT + row as u32 * DOT,
                            DOT,
                            DOT,
                            [255, 255, 255],
                        );
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn rect(x: u32, y: u32, width: u32, height: u32) -> Rect {
        Rect {
            x,
            y,
            width,
            height,
        }
    }

    fn node(id: &str, r: Option<Rect>) -> A11yNode {
        A11yNode {
            id: id.into(),
            depth: 1,
            role: "push button".into(),
            name: id.into(),
            description: String::new(),
            states: vec![],
            rect: r,
            actions: vec!["click".into()],
            app: String::new(),
        }
    }

    fn word(t: &str, r: Rect, line: u32) -> OcrText {
        OcrText {
            text: t.into(),
            rect: r,
            confidence: 90.0,
            line: Some(line),
        }
    }

    #[test]
    fn nodes_come_first_and_ocr_only_adds_what_they_miss() {
        let nodes = [
            node("pay", Some(rect(10, 10, 100, 30))),
            node("same", Some(rect(10, 10, 100, 30))),
            node("hidden", None),
        ];
        let words = [
            word("Pay", rect(20, 15, 30, 20), 1),
            word("now", rect(55, 15, 30, 20), 1),
            word("Terms", rect(10, 100, 50, 20), 2),
            word("apply", rect(65, 100, 50, 20), 2),
        ];
        let m = build(&nodes, &words);
        assert_eq!(m.len(), 2, "{m:?}");
        assert_eq!((m[0].id, m[0].node.as_deref()), (1, Some("pay")));
        assert_eq!(m[1].source, MarkSource::Ocr);
        assert_eq!(
            (m[1].id, m[1].label.as_str(), m[1].rect),
            (2, "Terms apply", rect(10, 100, 105, 20))
        );
    }

    #[test]
    fn marks_stop_at_the_cap() {
        let nodes: Vec<A11yNode> = (0..MAX_MARKS as u32 + 5)
            .map(|i| node(&i.to_string(), Some(rect(i, 0, 1, 1))))
            .collect();
        let m = build(&nodes, &[]);
        assert_eq!(m.len(), MAX_MARKS);
        assert_eq!(m.last().unwrap().id, MAX_MARKS as u32);
    }

    #[test]
    fn a_mark_is_outlined_and_numbered_inside_the_image() {
        let mut img = Rgb {
            width: 40,
            height: 40,
            px: vec![255; 40 * 40 * 3],
        };
        let mut m = build(&[node("a", Some(rect(0, 0, 40, 40)))], &[]);
        m[0].id = 7;
        draw(&mut img, &m);
        let at = |x: u32, y: u32| {
            let i = (y * 40 + x) as usize * 3;
            [img.px[i], img.px[i + 1], img.px[i + 2]]
        };
        let c = COLOURS[7 % COLOURS.len()];
        assert_eq!(at(20, 39), c, "bottom edge");
        assert_eq!(at(39, 20), c, "right edge");
        assert_eq!(at(20, 20), [255, 255, 255], "inside stays clear");
        assert_eq!(at(DOT, DOT), [255, 255, 255], "the 7's top-left dot");
        assert_eq!(at(DOT, DOT * 2), c, "the 7's empty dot");
    }
}
