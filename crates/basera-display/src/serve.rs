//! The JSON-line protocol and the actions, over any [`Screen`].

use crate::image::{self, Frame};
use crate::keys;
use basera_api::display::{
    A11yQuery, A11yTree, ActResult, Action, ActionResult, Button, CALL_DEADLINE_MS,
    ControllerError, DEFAULT_QUIET_MS, DEFAULT_STABLE_TIMEOUT_MS, DisplayStatus, MAX_OCR_WORDS,
    MAX_REPLY_BYTES, OcrResult, OcrText, Op, Rect, Reply, Request, Window, check_actions,
};
use std::time::{Duration, Instant};

pub fn fault(code: &str, message: impl Into<String>) -> ControllerError {
    ControllerError {
        code: code.into(),
        message: message.into(),
    }
}

/// A keycode, and whether Shift must be held for the keysym asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Key {
    pub code: u8,
    pub shift: bool,
}

/// The X server as the actions see it. Every input event is one call, so the deadline can be
/// checked before each.
pub trait Screen {
    fn size(&self) -> (u32, u32);
    fn pointer(&mut self) -> Result<(i32, i32), ControllerError>;
    fn motion(&mut self, x: i32, y: i32) -> Result<(), ControllerError>;
    fn button(&mut self, button: u8, press: bool) -> Result<(), ControllerError>;
    /// Raises and focuses the top-level window under the pointer, if any.
    fn focus_under_pointer(&mut self) -> Result<(), ControllerError>;
    /// Re-reads the keyboard mapping, which a program may have changed since the last call.
    fn refresh_keymap(&mut self) -> Result<(), ControllerError>;
    /// The key that sends `keysym`, binding a spare keycode to it when none does.
    fn key_for(&mut self, keysym: u32) -> Result<Key, ControllerError>;
    fn key(&mut self, code: u8, press: bool) -> Result<(), ControllerError>;
    fn capture(&mut self) -> Result<Frame, ControllerError>;
    fn windows(&mut self) -> Result<Vec<Window>, ControllerError>;
}

/// A word the OCR read, in display pixels; words of one line share `line`.
#[derive(Debug, Clone, PartialEq)]
pub struct Word {
    pub text: String,
    pub rect: Rect,
    pub confidence: f32,
    pub line: u32,
}

/// What the bundle can read beyond pixels: the accessibility tree and OCR.
pub trait Senses {
    fn a11y(
        &mut self,
        q: &A11yQuery,
        screen: (u32, u32),
        deadline: Instant,
    ) -> Result<A11yTree, ControllerError>;
    fn a11y_focus(&mut self, node: &str, deadline: Instant) -> Result<(), ControllerError>;
    fn a11y_invoke(
        &mut self,
        node: &str,
        action: Option<&str>,
        deadline: Instant,
    ) -> Result<(), ControllerError>;
    /// The words in `frame`, in its pixels, and the CPU milliseconds reading them took.
    fn ocr(
        &mut self,
        frame: &Frame,
        deadline: Instant,
    ) -> Result<(Vec<Word>, u64), ControllerError>;
}

/// A bundle with neither.
#[cfg(test)]
pub struct NoSenses;

#[cfg(test)]
fn unavailable<T>(what: &str) -> Result<T, ControllerError> {
    Err(fault(
        "not_available",
        format!("this display has no {what}"),
    ))
}

#[cfg(test)]
impl Senses for NoSenses {
    fn a11y(
        &mut self,
        _: &A11yQuery,
        _: (u32, u32),
        _: Instant,
    ) -> Result<A11yTree, ControllerError> {
        unavailable("accessibility bus")
    }
    fn a11y_focus(&mut self, _: &str, _: Instant) -> Result<(), ControllerError> {
        unavailable("accessibility bus")
    }
    fn a11y_invoke(&mut self, _: &str, _: Option<&str>, _: Instant) -> Result<(), ControllerError> {
        unavailable("accessibility bus")
    }
    fn ocr(&mut self, _: &Frame, _: Instant) -> Result<(Vec<Word>, u64), ControllerError> {
        unavailable("OCR")
    }
}

fn norm(s: &str) -> String {
    s.trim_matches(|c: char| !c.is_alphanumeric())
        .to_lowercase()
}

fn union(a: Rect, b: Rect) -> Rect {
    let (x0, y0) = (a.x.min(b.x), a.y.min(b.y));
    let (x1, y1) = (
        (a.x + a.width).max(b.x + b.width),
        (a.y + a.height).max(b.y + b.height),
    );
    Rect {
        x: x0,
        y: y0,
        width: x1 - x0,
        height: y1 - y0,
    }
}

/// Where `find` occurs as consecutive words of one line, any case and ignoring punctuation at
/// the words' edges; a single word may be part of a longer one.
pub fn find_text(words: &[Word], find: &str) -> Vec<OcrText> {
    let want: Vec<String> = find
        .split_whitespace()
        .map(norm)
        .filter(|w| !w.is_empty())
        .collect();
    let Some(first) = want.first() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (i, w) in words.iter().enumerate() {
        let hit = if want.len() == 1 {
            w.text.to_lowercase().contains(first.as_str())
        } else {
            norm(&w.text).ends_with(first.as_str())
        };
        if !hit {
            continue;
        }
        let Some(run) = words.get(i..i + want.len()) else {
            continue;
        };
        let last = want.len() - 1;
        let ok = run.iter().all(|r| r.line == w.line)
            && run.iter().enumerate().skip(1).all(|(j, r)| {
                let n = norm(&r.text);
                if j == last {
                    n.starts_with(want[j].as_str())
                } else {
                    n == want[j]
                }
            });
        if !ok {
            continue;
        }
        out.push(OcrText {
            text: run
                .iter()
                .map(|r| r.text.as_str())
                .collect::<Vec<_>>()
                .join(" "),
            rect: run.iter().skip(1).fold(w.rect, |a, r| union(a, r.rect)),
            confidence: run.iter().map(|r| r.confidence).fold(100.0, f32::min),
            line: None,
        });
    }
    out
}

/// The part of `frame` inside `r`, which the caller has checked is inside it.
fn crop(frame: &Frame, r: Rect) -> Frame {
    let row = frame.width as usize * 4;
    let mut bgrx = Vec::with_capacity(r.width as usize * r.height as usize * 4);
    for y in r.y..r.y + r.height {
        let start = y as usize * row + r.x as usize * 4;
        bgrx.extend_from_slice(&frame.bgrx[start..start + r.width as usize * 4]);
    }
    Frame {
        width: r.width,
        height: r.height,
        bgrx,
    }
}

fn ocr(
    s: &mut dyn Screen,
    senses: &mut dyn Senses,
    region: Option<Rect>,
    find: Option<&str>,
    deadline: Instant,
) -> Result<OcrResult, ControllerError> {
    let start = Instant::now();
    let frame = s.capture()?;
    let (w, h) = (frame.width, frame.height);
    let frame = match region {
        Some(r)
            if r.width == 0
                || r.height == 0
                || u64::from(r.x) + u64::from(r.width) > u64::from(w)
                || u64::from(r.y) + u64::from(r.height) > u64::from(h) =>
        {
            return Err(fault(
                "invalid_action",
                format!("region is outside the {w}x{h} display"),
            ));
        }
        Some(r) => crop(&frame, r),
        None => frame,
    };
    let (mut words, cpu_ms) = senses.ocr(&frame, deadline)?;
    if let Some(r) = region {
        for wd in &mut words {
            wd.rect.x += r.x;
            wd.rect.y += r.y;
        }
    }
    let matches = match find {
        Some(f) => find_text(&words, f),
        None => words
            .into_iter()
            .take(MAX_OCR_WORDS)
            .map(|w| OcrText {
                text: w.text,
                rect: w.rect,
                confidence: w.confidence,
                line: Some(w.line),
            })
            .collect(),
    };
    Ok(OcrResult {
        matches,
        cpu_ms,
        ms: start.elapsed().as_millis() as u64,
    })
}

/// The last frame captured, under a token unique to this controller, so a later screenshot can
/// say whether the screen changed since.
#[derive(Debug)]
pub struct Shots {
    nonce: [u8; 8],
    seq: u32,
    last: Option<Frame>,
}

impl Default for Shots {
    fn default() -> Self {
        let t = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        Self {
            nonce: ((t.as_nanos() as u64) ^ (u64::from(std::process::id()) << 32)).to_be_bytes(),
            seq: 0,
            last: None,
        }
    }
}

impl Shots {
    // 12 bytes make 16 URL-safe characters: fixed-length, so it fits any URL or header as is.
    fn token(&self) -> String {
        use base64::Engine;
        let mut raw = [0u8; 12];
        raw[..8].copy_from_slice(&self.nonce);
        raw[8..].copy_from_slice(&self.seq.to_be_bytes());
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw)
    }

    /// Keeps `frame` as the screen the next token names; answers that token and, when `since`
    /// named the frame before it, what changed (`None` inside: nothing did).
    fn take(&mut self, frame: &Frame, since: Option<&str>) -> (String, Option<Option<Rect>>) {
        let known = since == Some(self.token().as_str());
        let changed = match (&self.last, known) {
            // A caret blink keeps the caller's frame, so its token stays the one to compare with.
            (Some(prev), true) => Some(image::changed_beyond_caret(prev, frame)),
            _ => None,
        };
        if !matches!(changed, Some(None)) {
            self.seq = self.seq.wrapping_add(1);
            self.last = Some(frame.clone());
        }
        (self.token(), changed)
    }
}

/// The call's deadline, also on the wall clock: a checkpoint stops the monotonic clock, so after
/// a restore only the wall clock says the caller has long given up on the rest of the list.
struct Gate(Instant, std::time::SystemTime);

impl Gate {
    fn new(deadline: Instant) -> Self {
        let left = deadline.saturating_duration_since(Instant::now());
        Self(deadline, std::time::SystemTime::now() + left)
    }

    fn left(&self) -> Duration {
        let wall = self
            .1
            .duration_since(std::time::SystemTime::now())
            .unwrap_or_default();
        self.0.saturating_duration_since(Instant::now()).min(wall)
    }

    /// The deadline as an instant, for work that checks it itself.
    fn until(&self) -> Instant {
        Instant::now() + self.left()
    }

    fn check(&self) -> Result<(), ControllerError> {
        if self.left().is_zero() {
            return Err(fault("timeout", "the call's deadline passed"));
        }
        Ok(())
    }

    fn sleep(&self, ms: u64) -> Result<(), ControllerError> {
        let want = Duration::from_millis(ms);
        let left = self.left();
        std::thread::sleep(want.min(left));
        if want > left {
            return Err(fault("timeout", "the call's deadline passed during wait"));
        }
        Ok(())
    }
}

fn button_number(b: Button) -> u8 {
    match b {
        Button::Left => 1,
        Button::Middle => 2,
        Button::Right => 3,
    }
}

/// Refuses what [`check_actions`] allows but this screen can't do, before any input is sent.
fn plan(actions: &[Action], (w, h): (u32, u32)) -> Result<(), (usize, String)> {
    check_actions(actions)?;
    let inside = |x: i32, y: i32| x >= 0 && y >= 0 && (x as u32) < w && (y as u32) < h;
    for (i, a) in actions.iter().enumerate() {
        let mut points: Vec<(i32, i32)> = Vec::new();
        match a {
            Action::Move { x, y } => points.push((*x, *y)),
            Action::Click {
                x: Some(x),
                y: Some(y),
                ..
            }
            | Action::Scroll {
                x: Some(x),
                y: Some(y),
                ..
            } => points.push((*x, *y)),
            Action::Drag { path, .. } => points.extend(path.iter().map(|[x, y]| (*x, *y))),
            Action::Click { mark: Some(_), .. } => {
                return Err((i, "a mark is the daemon's to turn into x and y".into()));
            }
            Action::Key { keys } => {
                keys::chord(keys).map_err(|e| (i, e))?;
            }
            Action::Type { text } => {
                if let Some(n) = text
                    .chars()
                    .position(|c| c != '\r' && keys::char_keysym(c).is_none())
                {
                    return Err((i, format!("character {} of the text can't be typed", n + 1)));
                }
            }
            _ => {}
        }
        if let Some((x, y)) = points.into_iter().find(|(x, y)| !inside(*x, *y)) {
            return Err((i, format!("({x}, {y}) is outside the {w}x{h} display")));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
enum Input {
    Key(u8),
    Button(u8),
}

fn send(s: &mut dyn Screen, input: Input, press: bool) -> Result<(), ControllerError> {
    match input {
        Input::Key(code) => s.key(code, press),
        Input::Button(b) => s.button(b, press),
    }
}

/// Presses `inputs` in order, then releases them in reverse. Releases go out even past the
/// deadline: a key or button left down would repeat or drag in the agent's programs.
fn press(s: &mut dyn Screen, gate: &Gate, inputs: &[Input]) -> Result<(), ControllerError> {
    let mut held = 0;
    let mut result = Ok(());
    for i in inputs {
        if let Err(e) = gate.check().and_then(|()| send(s, *i, true)) {
            result = Err(e);
            break;
        }
        held += 1;
    }
    for i in inputs[..held].iter().rev() {
        let released = send(s, *i, false);
        if result.is_ok() {
            result = released;
        }
    }
    result
}

/// Presses the keys for `syms` (holding Shift where a keysym needs it), then releases them.
fn chord(s: &mut dyn Screen, gate: &Gate, syms: &[u32]) -> Result<(), ControllerError> {
    let mut inputs = Vec::new();
    let mut shift = false;
    for sym in syms {
        let key = s.key_for(*sym)?;
        if key.shift && !shift {
            inputs.push(Input::Key(s.key_for(keys::SHIFT_L)?.code));
            shift = true;
        }
        shift |= *sym == keys::SHIFT_L;
        inputs.push(Input::Key(key.code));
    }
    press(s, gate, &inputs)
}

/// Keys `key_down` holds, released in reverse by `key_up` or when the call ends.
#[derive(Debug, Default)]
struct Held(Vec<u8>);

impl Held {
    fn release(&mut self, s: &mut dyn Screen, codes: &[u8]) -> Result<(), ControllerError> {
        let mut result = Ok(());
        for code in codes.iter().rev() {
            if let Some(at) = self.0.iter().rposition(|c| c == code) {
                self.0.remove(at);
                let r = s.key(*code, false);
                if result.is_ok() {
                    result = r;
                }
            }
        }
        result
    }

    fn release_all(&mut self, s: &mut dyn Screen) -> Result<(), ControllerError> {
        let all = std::mem::take(&mut self.0);
        let mut result = Ok(());
        for code in all.iter().rev() {
            let r = s.key(*code, false);
            if result.is_ok() {
                result = r;
            }
        }
        result
    }
}

/// The keycodes for a chord, Shift first where a keysym needs it.
fn chord_codes(s: &mut dyn Screen, keys_: &str) -> Result<Vec<u8>, ControllerError> {
    let syms = keys::chord(keys_).map_err(|e| fault("invalid_action", e))?;
    let mut codes = Vec::new();
    for sym in syms {
        let key = s.key_for(sym)?;
        if key.shift {
            let shift = s.key_for(keys::SHIFT_L)?.code;
            if !codes.contains(&shift) {
                codes.push(shift);
            }
        }
        codes.push(key.code);
    }
    Ok(codes)
}

/// Polls until the screen hasn't changed for `quiet`, or `timeout` passes.
fn wait_stable(
    s: &mut dyn Screen,
    gate: &Gate,
    quiet: Duration,
    timeout: Duration,
) -> Result<(bool, u64), ControllerError> {
    const POLL: Duration = Duration::from_millis(50);
    let start = Instant::now();
    let mut prev = s.capture()?;
    let mut since = start;
    loop {
        if since.elapsed() >= quiet {
            return Ok((true, start.elapsed().as_millis() as u64));
        }
        if start.elapsed() >= timeout {
            return Ok((false, start.elapsed().as_millis() as u64));
        }
        gate.check()?;
        std::thread::sleep(POLL.min(gate.left()));
        let next = s.capture()?;
        if image::changed_beyond_caret(&prev, &next).is_some() {
            prev = next;
            since = Instant::now();
        }
    }
}

fn run_one(
    s: &mut dyn Screen,
    senses: &mut dyn Senses,
    gate: &Gate,
    held: &mut Held,
    shots: &mut Shots,
    action: &Action,
) -> Result<ActionResult, ControllerError> {
    let mut out = ActionResult::default();
    match action {
        Action::Move { x, y } => {
            gate.check()?;
            s.motion(*x, *y)?;
        }
        Action::Click {
            x,
            y,
            button,
            count,
            ..
        } => {
            if let (Some(x), Some(y)) = (x, y) {
                gate.check()?;
                s.motion(*x, *y)?;
            }
            let b = Input::Button(button_number(*button));
            for _ in 0..count.unwrap_or(1) {
                press(s, gate, &[b])?;
            }
            s.focus_under_pointer()?;
        }
        Action::MouseDown { button } | Action::MouseUp { button } => {
            gate.check()?;
            s.button(
                button_number(*button),
                matches!(action, Action::MouseDown { .. }),
            )?;
        }
        Action::Drag { path, button } => {
            let b = button_number(*button);
            let mut points = path.iter();
            if let Some([x, y]) = points.next() {
                gate.check()?;
                s.motion(*x, *y)?;
            }
            gate.check()?;
            s.button(b, true)?;
            for [x, y] in points {
                if let Err(e) = gate.check().and_then(|()| s.motion(*x, *y)) {
                    let _ = s.button(b, false);
                    return Err(e);
                }
            }
            s.button(b, false)?;
        }
        Action::Scroll { x, y, dx, dy } => {
            if let (Some(x), Some(y)) = (x, y) {
                gate.check()?;
                s.motion(*x, *y)?;
            }
            for (n, less, more) in [(*dy, 4u8, 5u8), (*dx, 6, 7)] {
                let b = Input::Button(if n < 0 { less } else { more });
                for _ in 0..n.unsigned_abs() {
                    press(s, gate, &[b])?;
                }
            }
        }
        Action::Type { text } => {
            for sym in text.chars().filter_map(keys::char_keysym) {
                chord(s, gate, &[sym])?;
            }
        }
        Action::Key { keys: k } => {
            let syms = keys::chord(k).map_err(|e| fault("invalid_action", e))?;
            chord(s, gate, &syms)?;
        }
        Action::Wait { ms } => gate.sleep(*ms)?,
        Action::Cursor => {}
        Action::Screenshot { format, quality } => {
            gate.check()?;
            let frame = s.capture()?;
            let mut img =
                image::encode(&frame, *format, *quality).map_err(|e| fault("internal", e))?;
            img.token = Some(shots.take(&frame, None).0);
            out.image = Some(img);
        }
        Action::KeyDown { keys: k } => {
            for code in chord_codes(s, k)? {
                gate.check()?;
                s.key(code, true)?;
                held.0.push(code);
            }
        }
        Action::KeyUp { keys: k } => {
            let codes = chord_codes(s, k)?;
            held.release(s, &codes)?;
        }
        Action::WaitStable {
            quiet_ms,
            timeout_ms,
        } => {
            let (stable, waited) = wait_stable(
                s,
                gate,
                Duration::from_millis(quiet_ms.unwrap_or(DEFAULT_QUIET_MS)),
                Duration::from_millis(timeout_ms.unwrap_or(DEFAULT_STABLE_TIMEOUT_MS)),
            )?;
            out.stable = Some(stable);
            out.waited_ms = Some(waited);
        }
        Action::Windows => out.windows = Some(s.windows()?),
        Action::A11yFocus { node } => {
            gate.check()?;
            senses.a11y_focus(node, gate.until())?;
        }
        Action::A11yInvoke { node, action } => {
            gate.check()?;
            senses.a11y_invoke(node, action.as_deref(), gate.until())?;
        }
    }
    Ok(out)
}

pub fn act(
    s: &mut dyn Screen,
    senses: &mut dyn Senses,
    shots: &mut Shots,
    actions: &[Action],
    deadline: Instant,
) -> ActResult {
    let mut out = ActResult::default();
    if let Err((i, msg)) = plan(actions, s.size()) {
        out.failed_at = Some(i);
        out.error = Some(fault("invalid_action", msg));
        return out;
    }
    let gate = Gate::new(deadline);
    if actions.iter().any(|a| {
        matches!(
            a,
            Action::Type { .. }
                | Action::Key { .. }
                | Action::KeyDown { .. }
                | Action::KeyUp { .. }
        )
    }) && let Err(e) = s.refresh_keymap()
    {
        out.failed_at = Some(0);
        out.error = Some(e);
        return out;
    }
    let mut held = Held::default();
    for (i, a) in actions.iter().enumerate() {
        match run_one(s, senses, &gate, &mut held, shots, a).and_then(|r| Ok((r, s.pointer()?))) {
            // Each image only in its own result: the daemon derives `image` from the last, so
            // the reply line's 8 MiB isn't spent on a copy.
            Ok((mut r, (x, y))) => {
                (r.x, r.y) = (x, y);
                out.results.push(r);
            }
            Err(e) => {
                out.failed_at = Some(i);
                out.error = Some(e);
                break;
            }
        }
    }
    // Held keys never outlive the call, whatever ended it.
    if let Err(e) = held.release_all(s)
        && out.error.is_none()
    {
        out.failed_at = Some(actions.len().saturating_sub(1));
        out.error = Some(e);
    }
    out
}

/// Answers one request line. `screen` is `None` while X isn't ready.
pub fn handle(
    line: &str,
    received: Instant,
    status: &DisplayStatus,
    screen: Option<&mut dyn Screen>,
    senses: &mut dyn Senses,
    shots: &mut Shots,
) -> Reply {
    let req: Request = match serde_json::from_str(line) {
        Ok(r) => r,
        Err(e) => {
            let id = serde_json::from_str::<serde_json::Value>(line)
                .ok()
                .and_then(|v| v.get("id")?.as_u64())
                .unwrap_or(0);
            return Reply {
                id,
                error: Some(fault("invalid_request", e.to_string())),
                ..Reply::default()
            };
        }
    };
    let mut reply = Reply {
        id: req.id,
        ..Reply::default()
    };
    if let Op::Status = req.op {
        reply.status = Some(status.clone());
        return reply;
    }
    let Some(s) = screen else {
        reply.error = Some(fault(
            "not_ready",
            status
                .error
                .clone()
                .unwrap_or_else(|| "the X server is starting".into()),
        ));
        return reply;
    };
    match req.op {
        Op::Status => {}
        Op::Screenshot {
            format,
            quality,
            if_changed_since,
        } => match s.capture() {
            Ok(frame) => match shots.take(&frame, if_changed_since.as_deref()) {
                (token, Some(None)) => reply.unchanged = Some(token),
                (token, changed) => match image::encode(&frame, format, quality) {
                    Ok(mut img) => {
                        img.token = Some(token);
                        img.changed = changed.flatten();
                        reply.image = Some(img);
                    }
                    Err(e) => reply.error = Some(fault("internal", e)),
                },
            },
            Err(e) => reply.error = Some(e),
        },
        Op::Act {
            actions,
            deadline_ms,
        } => {
            let deadline = received + Duration::from_millis(deadline_ms.min(CALL_DEADLINE_MS));
            reply.act = Some(act(s, senses, shots, &actions, deadline));
        }
        Op::A11y { query, deadline_ms } => {
            let deadline = received + Duration::from_millis(deadline_ms.min(CALL_DEADLINE_MS));
            match senses.a11y(&query, s.size(), deadline) {
                Ok(t) => reply.a11y = Some(t),
                Err(e) => reply.error = Some(e),
            }
        }
        Op::Ocr {
            region,
            find,
            deadline_ms,
        } => {
            let deadline = received + Duration::from_millis(deadline_ms.min(CALL_DEADLINE_MS));
            match ocr(s, senses, region, find.as_deref(), deadline) {
                Ok(r) => reply.ocr = Some(r),
                Err(e) => reply.error = Some(e),
            }
        }
    }
    reply
}

/// The reply as one line, newline included, or `too_large` in its place.
pub fn line(reply: &Reply) -> String {
    let mut out = serde_json::to_string(reply).unwrap_or_default();
    if out.len() + 1 > MAX_REPLY_BYTES {
        let refused = Reply {
            id: reply.id,
            error: Some(fault(
                "too_large",
                format!(
                    "the reply is {} bytes, over {MAX_REPLY_BYTES}; try jpeg or a lower quality",
                    out.len()
                ),
            )),
            ..Reply::default()
        };
        out = serde_json::to_string(&refused).unwrap_or_default();
    }
    out.push('\n');
    out
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use basera_api::display::ImageFormat;

    /// Records every input event, taking `sleep_per_event` for each.
    #[derive(Default)]
    struct Fake {
        events: Vec<String>,
        pos: (i32, i32),
        sleep_per_event: Duration,
        missing: Vec<u32>,
        /// Each capture differs from the last: a screen that never settles.
        busy: bool,
        frames: u8,
    }

    impl Fake {
        fn ev(&mut self, e: String) -> Result<(), ControllerError> {
            std::thread::sleep(self.sleep_per_event);
            self.events.push(e);
            Ok(())
        }
    }

    impl Screen for Fake {
        fn size(&self) -> (u32, u32) {
            (100, 50)
        }
        fn pointer(&mut self) -> Result<(i32, i32), ControllerError> {
            Ok(self.pos)
        }
        fn motion(&mut self, x: i32, y: i32) -> Result<(), ControllerError> {
            self.pos = (x, y);
            self.ev(format!("move {x},{y}"))
        }
        fn button(&mut self, b: u8, press: bool) -> Result<(), ControllerError> {
            self.ev(format!("{} {b}", if press { "down" } else { "up" }))
        }
        fn focus_under_pointer(&mut self) -> Result<(), ControllerError> {
            self.events.push("focus".into());
            Ok(())
        }
        fn refresh_keymap(&mut self) -> Result<(), ControllerError> {
            Ok(())
        }
        fn key_for(&mut self, keysym: u32) -> Result<Key, ControllerError> {
            if self.missing.contains(&keysym) {
                return Err(fault("x_error", "no key"));
            }
            let upper = (0x41..=0x5a).contains(&keysym);
            Ok(Key {
                code: (if upper { keysym + 0x20 } else { keysym } & 0xff) as u8,
                shift: upper,
            })
        }
        fn key(&mut self, code: u8, press: bool) -> Result<(), ControllerError> {
            self.ev(format!("key{} {code:#x}", if press { "+" } else { "-" }))
        }
        fn capture(&mut self) -> Result<Frame, ControllerError> {
            let mut bgrx = vec![0; 100 * 50 * 4];
            if self.busy {
                self.frames = self.frames.wrapping_add(1);
                // Wider than a caret, which would not count as a change.
                bgrx[0] = self.frames;
                bgrx[9 * 4] = self.frames;
            }
            Ok(Frame {
                width: 100,
                height: 50,
                bgrx,
            })
        }
        fn windows(&mut self) -> Result<Vec<Window>, ControllerError> {
            Ok(vec![Window {
                id: 7,
                title: "t".into(),
                x: 0,
                y: 0,
                width: 10,
                height: 10,
                focused: true,
            }])
        }
    }

    fn later() -> Instant {
        Instant::now() + Duration::from_secs(5)
    }

    #[test]
    fn click_moves_presses_and_focuses() {
        let mut f = Fake::default();
        let r = act(
            &mut f,
            &mut NoSenses,
            &mut Shots::default(),
            &[Action::Click {
                x: Some(10),
                y: Some(20),
                button: Button::Right,
                count: Some(2),
                mark: None,
            }],
            later(),
        );
        assert_eq!(
            r.results,
            vec![ActionResult {
                x: 10,
                y: 20,
                ..Default::default()
            }]
        );
        assert_eq!(
            f.events,
            ["move 10,20", "down 3", "up 3", "down 3", "up 3", "focus"]
        );
    }

    #[test]
    fn typing_holds_shift_for_upper_case_and_chords_release_in_reverse() {
        let mut f = Fake::default();
        let r = act(
            &mut f,
            &mut NoSenses,
            &mut Shots::default(),
            &[
                Action::Type {
                    text: "aB\r\n".into(),
                },
                Action::Key {
                    keys: "ctrl+t".into(),
                },
            ],
            later(),
        );
        assert!(r.error.is_none(), "{r:?}");
        let ctrl = 0xffe3u32 as u8;
        assert_eq!(
            f.events,
            [
                "key+ 0x61".to_string(),
                "key- 0x61".into(),
                "key+ 0xe1".into(),
                "key+ 0x62".into(),
                "key- 0x62".into(),
                "key- 0xe1".into(),
                "key+ 0xd".into(),
                "key- 0xd".into(),
                format!("key+ {ctrl:#x}"),
                "key+ 0x74".into(),
                "key- 0x74".into(),
                format!("key- {ctrl:#x}"),
            ]
        );
    }

    #[test]
    fn a_chord_with_a_key_that_cant_be_found_sends_nothing() {
        let mut f = Fake {
            missing: vec![0x74],
            ..Fake::default()
        };
        let r = act(
            &mut f,
            &mut NoSenses,
            &mut Shots::default(),
            &[Action::Key {
                keys: "ctrl+t".into(),
            }],
            later(),
        );
        assert_eq!(r.failed_at, Some(0));
        assert!(f.events.is_empty());
    }

    #[test]
    fn the_deadline_stops_input_between_events_not_just_actions() {
        let mut f = Fake {
            sleep_per_event: Duration::from_millis(20),
            ..Fake::default()
        };
        let r = act(
            &mut f,
            &mut NoSenses,
            &mut Shots::default(),
            &[
                Action::Move { x: 1, y: 1 },
                Action::Type {
                    text: "abcdefghij".into(),
                },
            ],
            Instant::now() + Duration::from_millis(150),
        );
        // What holds however slowly the machine runs: the call stops partway, inside an action
        // (the move plus all 10 keys is 21 events), and leaves no key down.
        assert_eq!(r.error.map(|e| e.code), Some("timeout".into()));
        assert_eq!(Some(r.results.len()), r.failed_at);
        assert!(f.events.len() < 21, "{:?}", f.events);
        let down = f.events.iter().filter(|e| e.starts_with("key+")).count();
        let up = f.events.iter().filter(|e| e.starts_with("key-")).count();
        assert_eq!(down, up, "a key was left down: {:?}", f.events);
    }

    #[test]
    fn a_drag_cut_short_releases_the_button() {
        let mut f = Fake {
            sleep_per_event: Duration::from_millis(20),
            ..Fake::default()
        };
        let path = (0..20).map(|i| [i, i]).collect();
        let r = act(
            &mut f,
            &mut NoSenses,
            &mut Shots::default(),
            &[Action::Drag {
                path,
                button: Button::Left,
            }],
            Instant::now() + Duration::from_millis(150),
        );
        assert_eq!(r.error.map(|e| e.code), Some("timeout".into()));
        // However far it got before the deadline: a button pressed is released last.
        if f.events.iter().any(|e| e == "down 1") {
            assert_eq!(
                f.events.last().map(String::as_str),
                Some("up 1"),
                "{:?}",
                f.events
            );
        }
    }

    #[test]
    fn wait_respects_the_deadline() {
        let mut f = Fake::default();
        let t = Instant::now();
        let r = act(
            &mut f,
            &mut NoSenses,
            &mut Shots::default(),
            &[Action::Wait { ms: 5_000 }],
            Instant::now() + Duration::from_millis(50),
        );
        assert!(t.elapsed() < Duration::from_secs(1));
        assert_eq!(r.error.map(|e| e.code), Some("timeout".into()));
    }

    #[test]
    fn points_off_screen_and_bad_keys_are_refused_before_any_input() {
        let mut f = Fake::default();
        let r = act(
            &mut f,
            &mut NoSenses,
            &mut Shots::default(),
            &[Action::Move { x: 1, y: 1 }, Action::Move { x: 100, y: 0 }],
            later(),
        );
        assert_eq!((r.failed_at, r.results.len()), (Some(1), 0));
        let r = act(
            &mut f,
            &mut NoSenses,
            &mut Shots::default(),
            &[
                Action::Cursor,
                Action::Key {
                    keys: "hyper+x".into(),
                },
            ],
            later(),
        );
        assert_eq!(r.failed_at, Some(1));
        assert_eq!(r.error.map(|e| e.code), Some("invalid_action".into()));
        assert!(f.events.is_empty());
    }

    #[test]
    fn scroll_sends_one_wheel_click_per_step() {
        let mut f = Fake::default();
        act(
            &mut f,
            &mut NoSenses,
            &mut Shots::default(),
            &[Action::Scroll {
                x: None,
                y: None,
                dx: 1,
                dy: -2,
            }],
            later(),
        );
        assert_eq!(
            f.events,
            ["down 4", "up 4", "down 4", "up 4", "down 7", "up 7"]
        );
    }

    #[test]
    fn requests_get_one_reply_with_their_id() {
        let status = DisplayStatus {
            enabled: true,
            ready: true,
            width: 100,
            height: 50,
            ..DisplayStatus::default()
        };
        let mut f = Fake::default();
        let r = handle(
            r#"{"id":3,"op":"status"}"#,
            Instant::now(),
            &status,
            None,
            &mut NoSenses,
            &mut Shots::default(),
        );
        assert_eq!((r.id, r.status.as_ref()), (3, Some(&status)));
        let r = handle(
            r#"{"id":4,"op":"screenshot","format":"jpeg"}"#,
            Instant::now(),
            &status,
            Some(&mut f),
            &mut NoSenses,
            &mut Shots::default(),
        );
        assert_eq!(r.image.map(|i| i.format), Some(ImageFormat::Jpeg));
        let r = handle(
            r#"{"id":5,"op":"act","actions":[{"type":"cursor"},{"type":"screenshot"}],"deadline_ms":1000}"#,
            Instant::now(),
            &status,
            Some(&mut f),
            &mut NoSenses,
            &mut Shots::default(),
        );
        let act = r.act.unwrap();
        assert_eq!(
            (act.results.len(), act.results[1].image.is_some()),
            (2, true)
        );
        let r = handle(
            r#"{"id":6,"op":"screenshot"}"#,
            Instant::now(),
            &status,
            None,
            &mut NoSenses,
            &mut Shots::default(),
        );
        assert_eq!(r.error.map(|e| e.code), Some("not_ready".into()));
        let r = handle(
            r#"{"id":7,"op":"fly"}"#,
            Instant::now(),
            &status,
            None,
            &mut NoSenses,
            &mut Shots::default(),
        );
        assert_eq!(
            (r.id, r.error.map(|e| e.code)),
            (7, Some("invalid_request".into()))
        );
        let r = handle(
            "not json",
            Instant::now(),
            &status,
            None,
            &mut NoSenses,
            &mut Shots::default(),
        );
        assert_eq!(r.id, 0);
    }

    #[test]
    fn replies_over_the_limit_become_too_large() {
        let big = Reply {
            id: 9,
            image: Some(basera_api::display::Image {
                format: ImageFormat::Png,
                width: 1,
                height: 1,
                data: "A".repeat(MAX_REPLY_BYTES),
                marks: None,
                token: None,
                changed: None,
                scale: None,
                region: None,
            }),
            ..Reply::default()
        };
        let l = line(&big);
        assert!(l.len() < 1000 && l.contains("too_large") && l.ends_with('\n'));
        let back: Reply = serde_json::from_str(l.trim_end()).unwrap();
        assert_eq!(back.id, 9);
    }

    #[test]
    fn held_keys_are_released_by_key_up_and_at_the_end_of_the_call() {
        let mut f = Fake::default();
        let r = act(
            &mut f,
            &mut NoSenses,
            &mut Shots::default(),
            &[
                Action::KeyDown {
                    keys: "shift".into(),
                },
                Action::Click {
                    x: Some(1),
                    y: Some(1),
                    button: Button::Left,
                    count: None,
                    mark: None,
                },
                Action::KeyDown {
                    keys: "ctrl".into(),
                },
            ],
            later(),
        );
        assert_eq!(r.error, None);
        let keys: Vec<_> = f.events.iter().filter(|e| e.starts_with("key")).collect();
        assert_eq!(keys.len(), 4, "two presses, two releases: {keys:?}");
        assert!(keys[2].starts_with("key-") && keys[3].starts_with("key-"));

        // On an error too: nothing stays held.
        let mut f = Fake::default();
        let r = act(
            &mut f,
            &mut NoSenses,
            &mut Shots::default(),
            &[
                Action::KeyDown {
                    keys: "shift".into(),
                },
                Action::Wait { ms: 200 },
            ],
            Instant::now() + Duration::from_millis(50),
        );
        assert_eq!(r.error.map(|e| e.code), Some("timeout".into()));
        assert_eq!(
            f.events.last().map(String::as_str).unwrap_or("").get(..4),
            Some("key-")
        );
    }

    #[test]
    fn every_screenshot_is_in_its_own_result_and_the_last_in_image() {
        let mut f = Fake::default();
        let shot = Action::Screenshot {
            format: ImageFormat::Png,
            quality: None,
        };
        let r = act(
            &mut f,
            &mut NoSenses,
            &mut Shots::default(),
            &[shot.clone(), Action::Cursor, shot],
            later(),
        );
        assert!(r.results[0].image.is_some() && r.results[1].image.is_none());
        assert!(r.results[2].image.is_some());
        assert_eq!(r.image, None, "the daemon takes the last from the results");
        assert!(r.results[0].image.as_ref().unwrap().token.is_some());
    }

    #[test]
    fn wait_stable_returns_when_the_screen_settles_or_at_its_timeout() {
        let stable = Action::WaitStable {
            quiet_ms: Some(100),
            timeout_ms: Some(400),
        };
        let r = act(
            &mut Fake::default(),
            &mut NoSenses,
            &mut Shots::default(),
            std::slice::from_ref(&stable),
            later(),
        );
        assert_eq!(r.results[0].stable, Some(true));
        assert!(r.results[0].waited_ms.unwrap() < 400);
        let mut busy = Fake {
            busy: true,
            ..Fake::default()
        };
        let r = act(
            &mut busy,
            &mut NoSenses,
            &mut Shots::default(),
            &[stable],
            later(),
        );
        assert_eq!((r.error, r.results[0].stable), (None, Some(false)));
        assert!(r.results[0].waited_ms.unwrap() >= 400);
    }

    #[test]
    fn a_token_says_whether_the_screen_changed_since() {
        let status = DisplayStatus {
            ready: true,
            ..DisplayStatus::default()
        };
        let (mut f, mut shots) = (Fake::default(), Shots::default());
        let shot = |since: Option<&str>, f: &mut Fake, shots: &mut Shots| {
            let req = match since {
                Some(t) => format!(r#"{{"id":1,"op":"screenshot","if_changed_since":"{t}"}}"#),
                None => r#"{"id":1,"op":"screenshot"}"#.to_string(),
            };
            handle(&req, Instant::now(), &status, Some(f), &mut NoSenses, shots)
        };
        let first = shot(None, &mut f, &mut shots).image.unwrap();
        let t1 = first.token.unwrap();
        let idle = shot(Some(&t1), &mut f, &mut shots);
        assert_eq!((idle.image, idle.unchanged), (None, Some(t1.clone())));
        f.busy = true;
        let moved = shot(Some(&t1), &mut f, &mut shots).image.unwrap();
        assert_eq!(
            moved.changed,
            Some(Rect {
                x: 0,
                y: 0,
                width: 10,
                height: 1
            })
        );
        assert_ne!(moved.token, Some(t1.clone()));
        for t in [&t1, moved.token.as_ref().unwrap()] {
            assert_eq!(t.len(), 16, "{t}");
            assert!(
                t.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
                "{t}"
            );
        }
        let stale = shot(Some(&t1), &mut f, &mut shots).image.unwrap();
        assert_eq!(stale.changed, None, "an old token gets the whole screen");
        let foreign = shot(Some("elsewhere.3"), &mut f, &mut shots).image.unwrap();
        assert_eq!(foreign.changed, None);
    }

    #[test]
    fn windows_come_back_in_the_action_result() {
        let r = act(
            &mut Fake::default(),
            &mut NoSenses,
            &mut Shots::default(),
            &[Action::Windows],
            later(),
        );
        assert_eq!(r.results[0].windows.as_ref().map(Vec::len), Some(1));
    }

    #[test]
    fn a_caret_blink_keeps_the_callers_token() {
        let blank = || crate::image::Frame {
            width: 64,
            height: 64,
            bgrx: vec![0xff; 64 * 64 * 4],
        };
        let mut shots = Shots::default();
        let (t1, _) = shots.take(&blank(), None);
        let mut caret = blank();
        for y in 0..20 {
            caret.bgrx[(y * 64 + 5) * 4] = 0;
        }
        assert_eq!(shots.take(&caret, Some(&t1)), (t1.clone(), Some(None)));
        let mut typed = caret.clone();
        typed.bgrx[(30 * 64 + 40) * 4] = 0;
        let (t2, changed) = shots.take(&typed, Some(&t1));
        assert_ne!(t2, t1);
        assert!(
            changed.flatten().is_some(),
            "the caller's frame was kept to compare with"
        );
    }
}
