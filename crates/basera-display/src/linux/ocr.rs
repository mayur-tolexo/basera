//! Text on the screen, read by the bundle's tesseract in the agent's own sandbox, so its CPU is
//! the agent's.

use crate::image::Frame;
use crate::serve::{Word, fault};
use basera_api::display::{ControllerError, MAX_A11Y_TEXT_CHARS, Rect};
use std::io::{Read, Write};
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub const TESSERACT: &str = "/usr/bin/tesseract";
pub const TESSDATA: &str = "/tessdata";
/// Screen text is small for tesseract: doubling it reads far more of it right.
const UPSCALE: u32 = 2;
/// Its output for a busy 4K screen is well under this.
const MAX_OUTPUT: u64 = 16 << 20;

pub fn available() -> bool {
    std::path::Path::new(TESSERACT).exists()
        && std::path::Path::new(TESSDATA)
            .join("eng.traineddata")
            .exists()
}

/// The frame as a binary PGM, grey and scaled by [`UPSCALE`]: the cheapest input tesseract reads.
fn pgm(frame: &Frame) -> Vec<u8> {
    let (w, h) = (frame.width * UPSCALE, frame.height * UPSCALE);
    let mut out = format!("P5\n{w} {h}\n255\n").into_bytes();
    out.reserve((w * h) as usize);
    let row = frame.width as usize * 4;
    for y in 0..h as usize {
        let src = &frame.bgrx[(y / UPSCALE as usize) * row..][..row];
        for px in src.as_chunks::<4>().0 {
            let g = ((u32::from(px[0]) * 29 + u32::from(px[1]) * 150 + u32::from(px[2]) * 77) >> 8)
                as u8;
            for _ in 0..UPSCALE {
                out.push(g);
            }
        }
    }
    out
}

/// Words with their line, from tesseract's TSV, in the frame's pixels.
pub fn parse_tsv(tsv: &str) -> Vec<Word> {
    let mut out = Vec::new();
    for l in tsv.lines().skip(1) {
        let c: Vec<&str> = l.splitn(12, '\t').collect();
        if c.len() < 12 || c[0] != "5" {
            continue;
        }
        let n = |i: usize| c[i].parse::<u32>().ok();
        let (Some(block), Some(par), Some(line)) = (n(2), n(3), n(4)) else {
            continue;
        };
        let (Some(x), Some(y), Some(w), Some(h)) = (n(6), n(7), n(8), n(9)) else {
            continue;
        };
        let conf = c[10].parse::<f32>().unwrap_or(-1.0);
        let text: String = c[11]
            .trim()
            .chars()
            .filter(|c| !c.is_control())
            .take(MAX_A11Y_TEXT_CHARS)
            .collect();
        if text.is_empty() || conf < 0.0 || w == 0 || h == 0 {
            continue;
        }
        out.push(Word {
            text,
            rect: Rect {
                x: x / UPSCALE,
                y: y / UPSCALE,
                width: w.div_ceil(UPSCALE),
                height: h.div_ceil(UPSCALE),
            },
            confidence: conf.clamp(0.0, 100.0),
            line: (block << 20) | (par << 10) | line.min(1023),
        });
    }
    out
}

/// Reads `frame`, killing tesseract at `deadline`. Answers the words and the CPU it used.
pub fn read(frame: &Frame, deadline: Instant) -> Result<(Vec<Word>, u64), ControllerError> {
    if !available() {
        return Err(fault("not_available", "this display has no OCR"));
    }
    let mut cmd = Command::new(TESSERACT);
    cmd.args(["stdin", "stdout", "--tessdata-dir", TESSDATA, "-l", "eng"])
        // A -c option rather than the `tsv` config, which the bundle doesn't carry.
        .args(["--psm", "11", "--dpi", "192", "-c", "tessedit_create_tsv=1"])
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        // One thread: the call's CPU is the agent's, and predictable beats fast here.
        .env("OMP_THREAD_LIMIT", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    // SAFETY: prctl only, between fork and exec.
    unsafe {
        cmd.pre_exec(|| {
            libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
            Ok(())
        });
    }
    let mut child = cmd
        .spawn()
        .map_err(|e| fault("internal", format!("start tesseract: {e}")))?;
    let pid = child.id() as libc::pid_t;
    let input = pgm(frame);
    let mut stdin = child.stdin.take();
    let writer = std::thread::spawn(move || {
        if let Some(s) = stdin.as_mut() {
            let _ = s.write_all(&input);
        }
    });
    let mut stdout = child.stdout.take();
    let reader = std::thread::spawn(move || {
        let mut s = String::new();
        if let Some(o) = stdout.as_mut() {
            let _ = o.take(MAX_OUTPUT).read_to_string(&mut s);
        }
        s
    });
    let mut status = 0;
    // SAFETY: an all-zero rusage is valid.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    let mut killed = false;
    loop {
        // SAFETY: pid is our child, not yet reaped; status and usage are valid out pointers.
        let r = unsafe { libc::wait4(pid, &mut status, libc::WNOHANG, &mut usage) };
        if r == pid {
            break;
        }
        if r < 0 {
            return Err(fault("internal", "lost tesseract"));
        }
        if !killed && Instant::now() >= deadline {
            // SAFETY: signalling our own unreaped child.
            unsafe { libc::kill(pid, libc::SIGKILL) };
            killed = true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let _ = writer.join();
    let out = reader.join().unwrap_or_default();
    let ms = |t: libc::timeval| t.tv_sec as u64 * 1000 + t.tv_usec as u64 / 1000;
    let cpu = ms(usage.ru_utime) + ms(usage.ru_stime);
    if killed {
        return Err(fault("timeout", "OCR ran past the call's deadline"));
    }
    if !libc::WIFEXITED(status) || libc::WEXITSTATUS(status) != 0 {
        return Err(fault("internal", "tesseract failed"));
    }
    Ok((parse_tsv(&out), cpu))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn tsv_words_come_back_in_frame_pixels() {
        let tsv = "level\tpage_num\tblock_num\tpar_num\tline_num\tword_num\tleft\ttop\twidth\theight\tconf\ttext\n\
            4\t1\t1\t1\t1\t0\t20\t40\t200\t30\t-1\t\n\
            5\t1\t1\t1\t1\t1\t20\t40\t80\t30\t96.5\tPay\n\
            5\t1\t1\t1\t1\t2\t110\t40\t81\t30\t91\tnow\n\
            5\t1\t1\t1\t1\t3\t200\t40\t10\t30\t-1\t \n";
        let w = parse_tsv(tsv);
        assert_eq!(w.len(), 2);
        assert_eq!(
            w[1].rect,
            Rect {
                x: 55,
                y: 20,
                width: 41,
                height: 15
            }
        );
        assert_eq!(w[0].line, w[1].line);
    }

    #[test]
    fn the_pgm_is_grey_and_doubled() {
        let f = Frame {
            width: 2,
            height: 1,
            bgrx: vec![0, 0, 0, 0, 255, 255, 255, 0],
        };
        let p = pgm(&f);
        assert!(p.starts_with(b"P5\n4 2\n255\n"));
        let px = &p[p.len() - 8..];
        assert_eq!(px, [0, 0, 255, 255, 0, 0, 255, 255]);
    }
}
