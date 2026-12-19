//! Reading the words on the screen with the bundle's tesseract, on one thread, so it costs the
//! agent's CPU and no more of it than a core.

use crate::image::{Frame, bgrx_to_rgb};
use crate::serve::fault;
use basera_api::display::{ControllerError, MAX_WORD_CHARS, MAX_WORDS, Rect, Word};
use std::io::{Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Where the bundle keeps the reader and its English data.
pub const PROGRAM: &str = "/usr/bin/tesseract";
const TESSDATA: &str = "/usr/share/tessdata";
/// A read of a whole screen takes a fraction of a second; one past this is stopped.
const TIMEOUT: Duration = Duration::from_secs(15);

/// The words in `region` of `frame` (all of it when `None`), in display pixels.
pub fn words(frame: &Frame, region: Option<Rect>) -> Result<Vec<Word>, ControllerError> {
    if !Path::new(PROGRAM).exists() {
        return Err(fault(
            "not_supported",
            "this display has no text reader: start the agent fresh on a newer bundle",
        ));
    }
    let r = region.unwrap_or(Rect {
        x: 0,
        y: 0,
        width: frame.width,
        height: frame.height,
    });
    if r.width == 0
        || r.height == 0
        || r.x.saturating_add(r.width) > frame.width
        || r.y.saturating_add(r.height) > frame.height
    {
        return Err(fault("invalid_action", "region is outside the display"));
    }
    let tsv = run(&ppm(frame, r))?;
    Ok(parse(&tsv, r.x, r.y))
}

/// `r` of `frame` as a binary PPM, which tesseract reads with no decoder of ours.
fn ppm(frame: &Frame, r: Rect) -> Vec<u8> {
    let stride = frame.width as usize * 4;
    let mut out = format!("P6\n{} {}\n255\n", r.width, r.height).into_bytes();
    for row in r.y..r.y + r.height {
        let start = row as usize * stride + r.x as usize * 4;
        out.extend(bgrx_to_rgb(
            &frame.bgrx[start..start + r.width as usize * 4],
        ));
    }
    out
}

fn run(input: &[u8]) -> Result<String, ControllerError> {
    let mut child = Command::new(PROGRAM)
        .args(["stdin", "-", "tsv"])
        .env_clear()
        .env("OMP_THREAD_LIMIT", "1")
        .env("TESSDATA_PREFIX", TESSDATA)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| fault("internal", format!("the text reader didn't start: {e}")))?;
    let mut stdin = child.stdin.take();
    let data = input.to_vec();
    let writer = std::thread::spawn(move || {
        if let Some(s) = stdin.as_mut() {
            let _ = s.write_all(&data);
        }
    });
    let mut stdout = child.stdout.take();
    let reader = std::thread::spawn(move || {
        let mut out = String::new();
        if let Some(s) = stdout.as_mut() {
            let _ = s.read_to_string(&mut out);
        }
        out
    });
    let started = Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if started.elapsed() > TIMEOUT => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(fault("timeout", "reading the screen took too long"));
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(5)),
            Err(e) => return Err(fault("internal", e.to_string())),
        }
    }
    let _ = writer.join();
    reader
        .join()
        .map_err(|_| fault("internal", "the text reader's output was lost"))
}

/// Tesseract's TSV: level, page, block, paragraph, line, word, left, top, width, height,
/// confidence, text. Words are level 5.
fn parse(tsv: &str, dx: u32, dy: u32) -> Vec<Word> {
    let mut out = Vec::new();
    for l in tsv.lines().skip(1) {
        let f: Vec<&str> = l.splitn(12, '\t').collect();
        if f.len() < 12 || f[0] != "5" {
            continue;
        }
        let text = f[11].trim();
        let conf = f[10].parse::<f32>().unwrap_or(-1.0);
        if text.is_empty() || conf < 0.0 {
            continue;
        }
        let n = |i: usize| f[i].parse::<u32>().unwrap_or(0);
        out.push(Word {
            text: text.chars().take(MAX_WORD_CHARS).collect(),
            x: dx + n(6),
            y: dy + n(7),
            width: n(8),
            height: n(9),
            confidence: conf.round().clamp(0.0, 100.0) as u8,
            line: n(2) * 1_000_000 + n(3) * 1_000 + n(4),
        });
        if out.len() == MAX_WORDS {
            break;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn words_come_from_level_five_rows_offset_to_the_region() {
        let tsv = "level\tpage_num\tblock_num\tpar_num\tline_num\tword_num\tleft\ttop\twidth\theight\tconf\ttext\n\
                   1\t1\t0\t0\t0\t0\t0\t0\t800\t600\t-1\t\n\
                   5\t1\t1\t1\t1\t1\t10\t20\t30\t12\t96.4\tSign\n\
                   5\t1\t1\t1\t1\t2\t44\t20\t18\t12\t91\tin\n\
                   5\t1\t2\t1\t1\t1\t5\t5\t5\t5\t-1\t \n";
        let w = parse(tsv, 100, 200);
        assert_eq!(w.len(), 2);
        assert_eq!(
            (w[0].text.as_str(), w[0].x, w[0].y, w[0].confidence),
            ("Sign", 110, 220, 96)
        );
        assert_eq!(w[0].line, w[1].line, "one line");
    }

    #[test]
    fn a_region_is_cut_to_a_ppm_of_its_pixels() {
        let f = Frame {
            width: 2,
            height: 2,
            bgrx: vec![1, 2, 3, 0, 4, 5, 6, 0, 7, 8, 9, 0, 10, 11, 12, 0],
        };
        let p = ppm(
            &f,
            Rect {
                x: 1,
                y: 1,
                width: 1,
                height: 1,
            },
        );
        assert_eq!(p, b"P6\n1 1\n255\n\x0c\x0b\x0a");
    }
}
