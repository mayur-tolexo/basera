mod x;

use crate::Args;
use crate::serve::{self, Screen};
use basera_api::display::{DisplaySpec, DisplayStatus, PROTOCOL, Reply};
use std::io::{BufRead, Read, Write};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// Requests are a few KiB; this leaves room for 16 KiB of text escaped as `\uXXXX`.
const MAX_REQUEST_BYTES: u64 = 1 << 20;

enum Msg {
    Line(String, Instant),
    TooLong,
    Eof,
}

fn read_lines(tx: mpsc::Sender<Msg>) {
    let mut input = std::io::stdin().lock();
    loop {
        let mut buf = Vec::new();
        let n = (&mut input)
            .take(MAX_REQUEST_BYTES)
            .read_until(b'\n', &mut buf)
            .unwrap_or_default();
        let at = Instant::now();
        let msg = if n == 0 {
            Msg::Eof
        } else if buf.last() != Some(&b'\n') && n as u64 == MAX_REQUEST_BYTES {
            let mut rest = Vec::new();
            let _ = input.read_until(b'\n', &mut rest);
            Msg::TooLong
        } else {
            Msg::Line(String::from_utf8_lossy(&buf).into_owned(), at)
        };
        let eof = matches!(msg, Msg::Eof);
        if tx.send(msg).is_err() || eof {
            return;
        }
    }
}

fn write(reply: &Reply) -> bool {
    let mut out = std::io::stdout().lock();
    out.write_all(serve::line(reply).as_bytes()).is_ok() && out.flush().is_ok()
}

fn status(server: &x::Server, (width, height): (u32, u32)) -> DisplayStatus {
    DisplayStatus {
        enabled: true,
        ready: server.ready(),
        width,
        height,
        restarts: server.restarts,
        error: server.error.clone(),
        protocol: PROTOCOL,
    }
}

/// `/tmp/.X11-unix`, world-writable and sticky as X expects, in the private `/tmp`.
fn x11_dir() -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    let dir = std::path::Path::new("/tmp/.X11-unix");
    std::fs::create_dir_all(dir).map_err(|e| format!("mkdir {}: {e}", dir.display()))?;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o1777))
        .map_err(|e| format!("chmod {}: {e}", dir.display()))
}

fn hello(status: DisplayStatus) -> bool {
    write(&Reply {
        id: 0,
        status: Some(status),
        ..Reply::default()
    })
}

pub fn run(args: Args) -> i32 {
    let size = (args.width, args.height);
    let refused = |error: String| {
        hello(DisplayStatus {
            enabled: true,
            width: size.0,
            height: size.1,
            error: Some(error),
            protocol: PROTOCOL,
            ..DisplayStatus::default()
        });
        1
    };
    let spec = DisplaySpec {
        width: size.0,
        height: size.1,
    };
    if let Some(e) = spec.error() {
        return refused(e);
    }
    if let Err(e) = x11_dir() {
        return refused(e);
    }
    let mut server = x::Server::new(args.x_server, size.0, size.1);
    server.start();
    if !hello(status(&server, size)) {
        return 1;
    }
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || read_lines(tx));
    let mut shots = serve::Shots::default();
    loop {
        let reply = match rx.recv_timeout(server.wait().max(Duration::from_millis(10))) {
            Ok(Msg::Line(line, at)) => {
                server.tick();
                let st = status(&server, size);
                serve::handle(
                    &line,
                    at,
                    &st,
                    server.screen().map(|s| s as &mut dyn Screen),
                    &mut shots,
                )
            }
            Ok(Msg::TooLong) => Reply {
                id: 0,
                error: Some(serve::fault(
                    "invalid_request",
                    format!("a request line is over {MAX_REQUEST_BYTES} bytes"),
                )),
                ..Reply::default()
            },
            // As an interpreter kernel does: the daemon closing our input means stop.
            Ok(Msg::Eof) | Err(mpsc::RecvTimeoutError::Disconnected) => return 0,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                server.tick();
                continue;
            }
        };
        if !write(&reply) {
            return 1;
        }
        server.tick();
    }
}
