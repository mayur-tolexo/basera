//! Xtigervnc: started, watched and restarted, and driven through one X connection.

use crate::image::Frame;
use crate::serve::{Key, Screen, fault};
use basera_api::display::{
    ControllerError, DISPLAY_NUMBER, MAX_TITLE_CHARS, MAX_WINDOWS, VNC_PORT, Window,
};
use std::collections::VecDeque;
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use x11rb::connection::{Connection, RequestConnection};
use x11rb::errors::ReplyError;
use x11rb::protocol::xproto::{self, ConnectionExt as _};
use x11rb::protocol::xtest::{self, ConnectionExt as _};
use x11rb::rust_connection::{DefaultStream, RustConnection};
use x11rb::wrapper::ConnectionExt as _;

const LOG: &str = "/tmp/x.log";
const START_TIMEOUT: Duration = Duration::from_secs(10);
const FIRST_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);
const NO_SYMBOL: u32 = 0;

pub struct XScreen {
    conn: RustConnection,
    root: xproto::Window,
    size: (u32, u32),
    /// Why GetImage's pixels can't be read as B, G, R, X, if they can't.
    layout: Result<(), String>,
    min_keycode: u8,
    per_keycode: usize,
    keymap: Vec<u32>,
    /// Spare keycodes bound to keysyms the keymap lacks, oldest first.
    bound: VecDeque<u8>,
    broken: bool,
}

impl std::fmt::Debug for XScreen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("XScreen").field("size", &self.size).finish()
    }
}

fn layout(setup: &xproto::Setup, screen: &xproto::Screen) -> Result<(), String> {
    let bpp = setup
        .pixmap_formats
        .iter()
        .find(|f| f.depth == screen.root_depth)
        .map(|f| f.bits_per_pixel);
    let visual = screen
        .allowed_depths
        .iter()
        .flat_map(|d| &d.visuals)
        .find(|v| v.visual_id == screen.root_visual);
    match (setup.image_byte_order, bpp, visual) {
        (xproto::ImageOrder::LSB_FIRST, Some(32), Some(v))
            if v.class == xproto::VisualClass::TRUE_COLOR
                && (v.red_mask, v.green_mask, v.blue_mask) == (0xff0000, 0xff00, 0xff) =>
        {
            Ok(())
        }
        (order, bpp, v) => Err(format!(
            "unsupported pixel layout: {order:?}, {bpp:?} bits per pixel, masks {:?}",
            v.map(|v| (v.red_mask, v.green_mask, v.blue_mask))
        )),
    }
}

impl XScreen {
    fn connect(socket: &str) -> Result<Self, String> {
        let stream = UnixStream::connect(socket).map_err(|e| format!("connect {socket}: {e}"))?;
        let (stream, _) =
            DefaultStream::from_unix_stream(stream).map_err(|e| format!("connect: {e}"))?;
        let conn = RustConnection::connect_to_stream(stream, 0).map_err(|e| e.to_string())?;
        if conn
            .extension_information(xtest::X11_EXTENSION_NAME)
            .map_err(|e| e.to_string())?
            .is_none()
        {
            return Err("the X server has no XTEST".into());
        }
        let setup = conn.setup();
        let screen = setup.roots.first().ok_or("the X server has no screen")?;
        let s = Self {
            root: screen.root,
            size: (
                u32::from(screen.width_in_pixels),
                u32::from(screen.height_in_pixels),
            ),
            layout: layout(setup, screen),
            min_keycode: setup.min_keycode,
            per_keycode: 0,
            keymap: Vec::new(),
            bound: VecDeque::new(),
            broken: false,
            conn,
        };
        Ok(s)
    }

    fn x(&mut self, e: impl Into<ReplyError>) -> ControllerError {
        let e = e.into();
        if matches!(e, ReplyError::ConnectionError(_)) {
            // X is gone; the supervisor restarts it, so the caller may retry.
            self.broken = true;
            return fault("not_ready", format!("lost the X server: {e}"));
        }
        fault("x_error", e.to_string())
    }

    fn fake(&mut self, kind: u8, detail: u8, x: i16, y: i16) -> Result<(), ControllerError> {
        let sent = self
            .conn
            .xtest_fake_input(kind, detail, x11rb::CURRENT_TIME, self.root, x, y, 0)
            .map(|_| ())
            .and_then(|()| self.conn.flush());
        sent.map_err(|e| self.x(e))
    }

    /// Drops queued events and errors nobody reads (MappingNotify, a refused FakeInput).
    fn drain(&mut self) {
        while let Ok(Some(_)) = self.conn.poll_for_event() {}
    }

    fn keysym_at(&self, code: u8, level: usize) -> u32 {
        let i = (usize::from(code) - usize::from(self.min_keycode)) * self.per_keycode + level;
        self.keymap.get(i).copied().unwrap_or(NO_SYMBOL)
    }

    fn codes(&self) -> impl Iterator<Item = u8> + '_ {
        let n = self.keymap.len().checked_div(self.per_keycode).unwrap_or(0);
        (0..n).filter_map(|i| u8::try_from(usize::from(self.min_keycode) + i).ok())
    }

    fn bind(&mut self, keysym: u32) -> Result<Key, ControllerError> {
        let free = self.codes().find(|c| {
            !self.bound.contains(c)
                && (0..self.per_keycode).all(|l| self.keysym_at(*c, l) == NO_SYMBOL)
        });
        let spare = free.or_else(|| self.bound.pop_front());
        let Some(code) = spare else {
            return Err(fault("x_error", "no spare keycode to bind"));
        };
        // Left bound rather than restored: a program reading the keymap late would see a
        // restored key as nothing. The oldest binding is reused when spares run out.
        let sent = self
            .conn
            .change_keyboard_mapping(1, code, 2, &[keysym, keysym])
            .map_err(ReplyError::from)
            .and_then(|c| c.check());
        sent.map_err(|e| self.x(e))?;
        let at = (usize::from(code) - usize::from(self.min_keycode)) * self.per_keycode;
        for l in 0..self.per_keycode {
            if let Some(k) = self.keymap.get_mut(at + l) {
                *k = if l < 2 { keysym } else { NO_SYMBOL };
            }
        }
        self.bound.push_back(code);
        Ok(Key { code, shift: false })
    }
}

impl XScreen {
    /// Sets a STRING property on the root window; false when X refused it.
    pub fn set_root_text(&mut self, name: &str, value: &str) -> bool {
        let r = self
            .conn
            .intern_atom(false, name.as_bytes())
            .map_err(ReplyError::from)
            .and_then(|c| c.reply());
        let Ok(atom) = r.map(|a| a.atom) else {
            return false;
        };
        self.conn
            .change_property8(
                xproto::PropMode::REPLACE,
                self.root,
                atom,
                xproto::AtomEnum::STRING,
                value.as_bytes(),
            )
            .map_err(ReplyError::from)
            .and_then(|c| c.check())
            .is_ok()
    }

    fn atom(&mut self, name: &str) -> Option<xproto::Atom> {
        let r = self
            .conn
            .intern_atom(true, name.as_bytes())
            .map_err(ReplyError::from)
            .and_then(|c| c.reply());
        r.ok().map(|a| a.atom).filter(|a| *a != x11rb::NONE)
    }

    /// `_NET_WM_NAME` when the program set one, else `WM_NAME`; the program's text, so cleaned
    /// of control characters and clipped.
    fn title(&mut self, w: xproto::Window, net: Option<(xproto::Atom, xproto::Atom)>) -> String {
        let read = |prop: xproto::Atom, ty: xproto::Atom| {
            self.conn
                .get_property(false, w, prop, ty, 0, 1024)
                .map_err(ReplyError::from)
                .and_then(|c| c.reply())
                .ok()
                .map(|r| r.value)
                .filter(|v| !v.is_empty())
        };
        let raw = net
            .and_then(|(name, utf8)| read(name, utf8))
            .map(|v| String::from_utf8_lossy(&v).into_owned())
            .or_else(|| {
                read(
                    xproto::AtomEnum::WM_NAME.into(),
                    xproto::AtomEnum::STRING.into(),
                )
                .map(|v| v.iter().map(|b| char::from(*b)).collect())
            })
            .unwrap_or_default();
        raw.chars()
            .filter(|c| !c.is_control())
            .take(MAX_TITLE_CHARS)
            .collect()
    }

    /// Whether `inner` is `outer` or inside it.
    fn within(&mut self, mut inner: xproto::Window, outer: xproto::Window) -> bool {
        for _ in 0..32 {
            if inner == outer {
                return true;
            }
            if inner == self.root || inner == x11rb::NONE {
                return false;
            }
            let r = self
                .conn
                .query_tree(inner)
                .map_err(ReplyError::from)
                .and_then(|c| c.reply());
            match r {
                Ok(t) => inner = t.parent,
                Err(_) => return false,
            }
        }
        false
    }
}

impl Screen for XScreen {
    fn size(&self) -> (u32, u32) {
        self.size
    }

    fn pointer(&mut self) -> Result<(i32, i32), ControllerError> {
        let r = self
            .conn
            .query_pointer(self.root)
            .map_err(ReplyError::from)
            .and_then(|c| c.reply());
        self.drain();
        r.map(|p| (i32::from(p.root_x), i32::from(p.root_y)))
            .map_err(|e| self.x(e))
    }

    fn motion(&mut self, x: i32, y: i32) -> Result<(), ControllerError> {
        let (Ok(x), Ok(y)) = (i16::try_from(x), i16::try_from(y)) else {
            return Err(fault("invalid_action", "coordinates out of range"));
        };
        self.fake(xproto::MOTION_NOTIFY_EVENT, 0, x, y)
    }

    fn button(&mut self, button: u8, press: bool) -> Result<(), ControllerError> {
        let kind = if press {
            xproto::BUTTON_PRESS_EVENT
        } else {
            xproto::BUTTON_RELEASE_EVENT
        };
        self.fake(kind, button, 0, 0)
    }

    fn focus_under_pointer(&mut self) -> Result<(), ControllerError> {
        let r = self
            .conn
            .query_pointer(self.root)
            .map_err(ReplyError::from)
            .and_then(|c| c.reply());
        let child = r.map_err(|e| self.x(e))?.child;
        if child == x11rb::NONE {
            return Ok(());
        }
        let raise = xproto::ConfigureWindowAux::new().stack_mode(xproto::StackMode::ABOVE);
        // A window that went away or isn't viewable refuses both; that isn't the call's fault.
        for r in [
            self.conn
                .configure_window(child, &raise)
                .map_err(ReplyError::from)
                .and_then(|c| c.check()),
            self.conn
                .set_input_focus(xproto::InputFocus::POINTER_ROOT, child, x11rb::CURRENT_TIME)
                .map_err(ReplyError::from)
                .and_then(|c| c.check()),
        ] {
            if let Err(e @ ReplyError::ConnectionError(_)) = r {
                return Err(self.x(e));
            }
        }
        Ok(())
    }

    fn refresh_keymap(&mut self) -> Result<(), ControllerError> {
        let setup = self.conn.setup();
        let (min, count) = (
            setup.min_keycode,
            setup.max_keycode.saturating_sub(setup.min_keycode) + 1,
        );
        let r = self
            .conn
            .get_keyboard_mapping(min, count)
            .map_err(ReplyError::from)
            .and_then(|c| c.reply());
        let m = r.map_err(|e| self.x(e))?;
        self.per_keycode = usize::from(m.keysyms_per_keycode);
        self.keymap = m.keysyms;
        Ok(())
    }

    fn key_for(&mut self, keysym: u32) -> Result<Key, ControllerError> {
        if self.keymap.is_empty() {
            self.refresh_keymap()?;
        }
        for (level, shift) in [(0, false), (1, true)] {
            if let Some(code) = self
                .codes()
                .find(|c| level < self.per_keycode && self.keysym_at(*c, level) == keysym)
            {
                return Ok(Key { code, shift });
            }
        }
        self.bind(keysym)
    }

    fn key(&mut self, code: u8, press: bool) -> Result<(), ControllerError> {
        let kind = if press {
            xproto::KEY_PRESS_EVENT
        } else {
            xproto::KEY_RELEASE_EVENT
        };
        self.fake(kind, code, 0, 0)
    }

    fn windows(&mut self) -> Result<Vec<Window>, ControllerError> {
        let r = self
            .conn
            .query_tree(self.root)
            .map_err(ReplyError::from)
            .and_then(|c| c.reply());
        let children = r.map_err(|e| self.x(e))?.children;
        let r = self
            .conn
            .get_input_focus()
            .map_err(ReplyError::from)
            .and_then(|c| c.reply());
        let focus = r.map_err(|e| self.x(e))?.focus;
        let net = self.atom("_NET_WM_NAME").zip(self.atom("UTF8_STRING"));
        let mut out = Vec::new();
        // Top of the stack first; a window that went away meanwhile is left out, and a flood of
        // them stops at the cap.
        for w in children.into_iter().rev() {
            if out.len() >= MAX_WINDOWS {
                break;
            }
            let attrs = self
                .conn
                .get_window_attributes(w)
                .map_err(ReplyError::from)
                .and_then(|c| c.reply());
            let geo = self
                .conn
                .get_geometry(w)
                .map_err(ReplyError::from)
                .and_then(|c| c.reply());
            let (Ok(a), Ok(g)) = (attrs, geo) else {
                continue;
            };
            // Menus and tooltips draw over everything without being windows to act on.
            if a.map_state != xproto::MapState::VIEWABLE || a.override_redirect {
                continue;
            }
            let title = self.title(w, net);
            let focused = self.within(focus, w);
            out.push(Window {
                id: w,
                title,
                x: i32::from(g.x),
                y: i32::from(g.y),
                width: u32::from(g.width),
                height: u32::from(g.height),
                focused,
            });
        }
        self.drain();
        Ok(out)
    }

    fn capture(&mut self) -> Result<Frame, ControllerError> {
        if let Err(e) = &self.layout {
            return Err(fault("x_error", e.clone()));
        }
        let (w, h) = self.size;
        let r = self
            .conn
            .get_image(
                xproto::ImageFormat::Z_PIXMAP,
                self.root,
                0,
                0,
                w as u16,
                h as u16,
                !0,
            )
            .map_err(ReplyError::from)
            .and_then(|c| c.reply());
        let img = r.map_err(|e| self.x(e))?;
        if img.data.len() != (w * h * 4) as usize {
            return Err(fault(
                "x_error",
                format!("GetImage returned {} bytes for {w}x{h}", img.data.len()),
            ));
        }
        Ok(Frame {
            width: w,
            height: h,
            bgrx: img.data,
        })
    }
}

/// Xtigervnc and the connection to it, restarted with backoff when either ends.
#[derive(Debug)]
pub struct Server {
    program: PathBuf,
    width: u32,
    height: u32,
    child: Option<Child>,
    screen: Option<XScreen>,
    started: Instant,
    backoff: Duration,
    next_start: Instant,
    attempted: bool,
    pub restarts: u32,
    pub error: Option<String>,
}

fn socket() -> String {
    format!("/tmp/.X11-unix/X{DISPLAY_NUMBER}")
}

fn log_tail() -> String {
    let mut s = String::new();
    if let Ok(mut f) = std::fs::File::open(LOG) {
        let len = f.metadata().map(|m| m.len()).unwrap_or(0);
        let _ = f.seek(SeekFrom::Start(len.saturating_sub(600)));
        let _ = f.read_to_string(&mut s);
    }
    let s = s.trim();
    // Only whole lines, and only the last few.
    let s = s.split_once('\n').map_or(s, |(_, rest)| rest);
    s.lines()
        .rev()
        .take(4)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join(" | ")
}

impl Server {
    pub fn new(program: PathBuf, width: u32, height: u32) -> Self {
        Self {
            program,
            width,
            height,
            child: None,
            screen: None,
            started: Instant::now(),
            backoff: FIRST_BACKOFF,
            next_start: Instant::now(),
            attempted: false,
            restarts: 0,
            error: None,
        }
    }

    pub fn ready(&self) -> bool {
        self.screen.is_some()
    }

    pub fn screen(&mut self) -> Option<&mut XScreen> {
        self.screen.as_mut()
    }

    fn spawn(&mut self) -> Result<(), String> {
        let lock = format!("/tmp/.X{DISPLAY_NUMBER}-lock");
        for stale in [lock.as_str(), socket().as_str()] {
            let _ = std::fs::remove_file(stale);
        }
        let log = std::fs::File::create(LOG).map_err(|e| format!("create {LOG}: {e}"))?;
        let err = log.try_clone().map_err(|e| e.to_string())?;
        let mut cmd = Command::new(&self.program);
        cmd.arg(format!(":{DISPLAY_NUMBER}"))
            .args(["-geometry", &format!("{}x{}", self.width, self.height)])
            .args(["-depth", "24", "-SecurityTypes", "None", "-localhost"])
            .args(["-rfbport", &VNC_PORT.to_string()])
            .args(["-AcceptCutText=0", "-SendCutText=0", "-SendPrimary=0"])
            .args(["-nolisten", "tcp", "-AlwaysShared", "-dpi", "96"])
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", "/tmp")
            .stdin(Stdio::null())
            .stdout(log)
            .stderr(err);
        // SAFETY: prctl only, between fork and exec.
        unsafe {
            cmd.pre_exec(|| {
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
                Ok(())
            });
        }
        let child = cmd
            .spawn()
            .map_err(|e| format!("start {}: {e}", self.program.display()))?;
        self.child = Some(child);
        self.started = Instant::now();
        let path = socket();
        loop {
            if let Some(Ok(Some(st))) = self.child.as_mut().map(Child::try_wait) {
                return Err(format!("Xtigervnc exited ({st}): {}", log_tail()));
            }
            if std::path::Path::new(&path).exists()
                && let Ok(s) = XScreen::connect(&path)
            {
                self.screen = Some(s);
                return Ok(());
            }
            if self.started.elapsed() > START_TIMEOUT {
                return Err(format!("Xtigervnc not up in 10 s: {}", log_tail()));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn stop(&mut self) {
        self.screen = None;
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    /// Starts X when it is due, or notices it has gone and schedules the next start.
    pub fn tick(&mut self) {
        if self.child.is_some() {
            let exited = self
                .child
                .as_mut()
                .and_then(|c| c.try_wait().ok().flatten());
            let broken = self.screen.as_ref().is_none_or(|s| s.broken);
            if exited.is_none() && !broken {
                return;
            }
            self.error = Some(match exited {
                Some(st) => format!("Xtigervnc exited ({st}): {}", log_tail()),
                None => "lost the connection to Xtigervnc".into(),
            });
            self.stop();
            if self.started.elapsed() >= MAX_BACKOFF {
                self.backoff = FIRST_BACKOFF;
            }
            self.next_start = Instant::now() + self.backoff;
            self.backoff = (self.backoff * 2).min(MAX_BACKOFF);
            return;
        }
        if Instant::now() < self.next_start {
            return;
        }
        self.start();
    }

    /// The first start, and every restart.
    pub fn start(&mut self) {
        if self.attempted {
            self.restarts += 1;
        }
        self.attempted = true;
        match self.spawn() {
            Ok(()) => self.error = None,
            Err(e) => {
                self.error = Some(e);
                self.stop();
                self.next_start = Instant::now() + self.backoff;
                self.backoff = (self.backoff * 2).min(MAX_BACKOFF);
            }
        }
    }

    /// How long until [`tick`](Self::tick) has something to do.
    pub fn wait(&self) -> Duration {
        if self.child.is_some() {
            return Duration::from_millis(250);
        }
        self.next_start.saturating_duration_since(Instant::now())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
    }
}
