//! `basera shell`: a terminal in an agent over its `attach` WebSocket. The local terminal
//! goes raw so keys like ^C reach the remote program; resizes follow the window.

use crate::client::Client;
use anyhow::{Result, bail};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::io::Write;
use tokio::io::AsyncReadExt;
use tokio_tungstenite::tungstenite::Message;

const AGENTS: &str = "/apis/basera.dev/v1alpha1/agents";

/// Puts a terminal in raw mode and restores it when dropped.
struct Raw {
    saved: libc::termios,
}

impl Raw {
    fn enter() -> Option<Self> {
        // SAFETY: isatty/tcgetattr/cfmakeraw/tcsetattr on stdin with stack-allocated termios.
        unsafe {
            if libc::isatty(0) != 1 {
                return None;
            }
            let mut t: libc::termios = std::mem::zeroed();
            if libc::tcgetattr(0, &mut t) != 0 {
                return None;
            }
            let saved = t;
            libc::cfmakeraw(&mut t);
            libc::tcsetattr(0, libc::TCSANOW, &t);
            Some(Self { saved })
        }
    }
}

impl Drop for Raw {
    fn drop(&mut self) {
        // SAFETY: restores the attributes read in `enter`.
        unsafe { libc::tcsetattr(0, libc::TCSANOW, &self.saved) };
    }
}

/// The local window size, if stdout is a terminal.
fn window() -> Option<(u16, u16)> {
    // SAFETY: TIOCGWINSZ into a zeroed winsize.
    unsafe {
        let mut ws: libc::winsize = std::mem::zeroed();
        (libc::ioctl(1, libc::TIOCGWINSZ, &mut ws) == 0 && ws.ws_col > 0)
            .then_some((ws.ws_col, ws.ws_row))
    }
}

fn enc(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// The terminal's query string.
pub fn query(
    command: &[String],
    cwd: Option<&str>,
    env: &[String],
    size: Option<(u16, u16)>,
) -> String {
    let mut q = Vec::new();
    if let Some((program, args)) = command.split_first() {
        q.push(format!("command={}", enc(program)));
        q.extend(args.iter().map(|a| format!("arg={}", enc(a))));
    }
    if let Some(c) = cwd {
        q.push(format!("cwd={}", enc(c)));
    }
    q.extend(env.iter().map(|e| format!("env={}", enc(e))));
    if let Some((cols, rows)) = size {
        q.push(format!("cols={cols}&rows={rows}"));
    }
    q.join("&")
}

/// A terminal running `command` (a shell when empty); `stdin` sends the keyboard to it.
pub async fn run(
    client: &Client,
    agent: &str,
    command: Vec<String>,
    cwd: Option<String>,
    env: Vec<String>,
    stdin: bool,
) -> Result<i32> {
    crate::agent::ensure(client, agent).await?;
    let q = query(&command, cwd.as_deref(), &env, window());
    let mut ws = client
        .websocket(&format!("{AGENTS}/{agent}/attach?{q}"))
        .await?;
    // Without stdin the local terminal stays as it is, so ^C ends basera itself.
    let raw = if stdin { Raw::enter() } else { None };
    let mut input = tokio::io::stdin();
    let mut buf = vec![0u8; 8192];
    let mut stdin_open = stdin;
    let mut winch = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::window_change())?;
    let code = loop {
        tokio::select! {
            n = input.read(&mut buf), if stdin_open => match n {
                // Piped input ended: the program keeps running until it exits.
                Ok(0) | Err(_) => stdin_open = false,
                Ok(n) => ws.send(Message::Binary(buf[..n].to_vec().into())).await?,
            },
            _ = winch.recv() => {
                if let Some((cols, rows)) = window() {
                    ws.send(Message::Text(json!({"type": "resize", "cols": cols, "rows": rows}).to_string().into())).await?;
                }
            }
            m = ws.next() => match m {
                Some(Ok(Message::Binary(b))) => {
                    let mut o = std::io::stdout().lock();
                    o.write_all(&b)?;
                    o.flush()?;
                }
                Some(Ok(Message::Text(t))) => {
                    let v: Value = serde_json::from_str(&t).unwrap_or_default();
                    match v["type"].as_str() {
                        Some("exit") => break v["code"].as_i64().unwrap_or(0) as i32,
                        _ if v["error"].is_object() => {
                            drop(raw);
                            bail!("{} ({})", v["error"]["message"].as_str().unwrap_or("refused"), v["error"]["code"].as_str().unwrap_or("error"));
                        }
                        _ => {}
                    }
                }
                Some(Ok(_)) => {}
                Some(Err(e)) => {
                    drop(raw);
                    bail!("terminal connection lost: {e}");
                }
                None => break 0,
            },
        }
    };
    drop(raw);
    Ok(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queries_carry_the_command_and_size() {
        assert_eq!(query(&[], None, &[], None), "");
        assert_eq!(
            query(
                &["bash".into(), "-lc".into(), "echo hi".into()],
                Some("src"),
                &["A=1 2".into()],
                Some((100, 30))
            ),
            "command=bash&arg=-lc&arg=echo%20hi&cwd=src&env=A%3D1%202&cols=100&rows=30"
        );
    }
}
