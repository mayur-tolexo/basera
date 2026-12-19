mod a11y;
mod dbus;
mod ocr;
mod x;

use crate::Args;
use crate::image::Frame;
use crate::serve::{self, Screen, Senses, Word};
use basera_api::display::{
    A11yQuery, A11yTree, ControllerError, DisplaySpec, DisplayStatus, FEATURE_A11Y, FEATURE_OCR,
    PROTOCOL, Reply,
};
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

/// The bundle's accessibility bus and OCR, when it carries them.
#[derive(Debug, Default)]
struct Bundle {
    a11y: a11y::A11y,
    /// The X start the bus was last announced to, by restart count.
    announced: Option<u32>,
}

impl Bundle {
    fn features(&self) -> Vec<String> {
        let mut f = Vec::new();
        if self.a11y.running() {
            f.push(FEATURE_A11Y.to_owned());
        }
        if ocr::available() {
            f.push(FEATURE_OCR.to_owned());
        }
        f
    }

    /// Keeps the bus up and named on X's root window, where the agent's programs look for it.
    fn tick(&mut self, server: &mut x::Server) {
        if self.a11y.tick() {
            self.announced = None;
        }
        if !self.a11y.running() || self.announced == Some(server.restarts) {
            return;
        }
        let restarts = server.restarts;
        if let Some(s) = server.screen()
            && s.set_root_text("AT_SPI_BUS", &a11y::address())
        {
            self.announced = Some(restarts);
        }
    }
}

impl Senses for Bundle {
    fn a11y(
        &mut self,
        q: &A11yQuery,
        screen: (u32, u32),
        deadline: std::time::Instant,
    ) -> Result<A11yTree, ControllerError> {
        self.a11y.tree(q, screen, deadline)
    }
    fn a11y_focus(
        &mut self,
        node: &str,
        deadline: std::time::Instant,
    ) -> Result<(), ControllerError> {
        self.a11y.focus(node, deadline)
    }
    fn a11y_invoke(
        &mut self,
        node: &str,
        action: Option<&str>,
        deadline: std::time::Instant,
    ) -> Result<(), ControllerError> {
        self.a11y.invoke(node, action, deadline)
    }
    fn ocr(
        &mut self,
        frame: &Frame,
        deadline: std::time::Instant,
    ) -> Result<(Vec<Word>, u64), ControllerError> {
        ocr::read(frame, deadline)
    }
}

fn status(server: &x::Server, bundle: &Bundle, (width, height): (u32, u32)) -> DisplayStatus {
    DisplayStatus {
        enabled: true,
        ready: server.ready(),
        width,
        height,
        restarts: server.restarts,
        error: server.error.clone(),
        protocol: PROTOCOL,
        features: bundle.features(),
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
    let mut bundle = Bundle::default();
    bundle.tick(&mut server);
    if !hello(status(&server, &bundle, size)) {
        return 1;
    }
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || read_lines(tx));
    let mut shots = serve::Shots::default();
    loop {
        let reply = match rx.recv_timeout(server.wait().max(Duration::from_millis(10))) {
            Ok(Msg::Line(line, at)) => {
                server.tick();
                bundle.tick(&mut server);
                let st = status(&server, &bundle, size);
                serve::handle(
                    &line,
                    at,
                    &st,
                    server.screen().map(|s| s as &mut dyn Screen),
                    &mut bundle,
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
                bundle.tick(&mut server);
                continue;
            }
        };
        if !write(&reply) {
            return 1;
        }
        server.tick();
        bundle.tick(&mut server);
    }
}
