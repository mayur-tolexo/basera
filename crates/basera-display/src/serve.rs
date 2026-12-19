//! The JSON-line protocol and the actions, over any [`Screen`].

use crate::image::{self, Frame};
use crate::keys;
use basera_api::display::{
    ActResult, Action, ActionResult, Button, CALL_DEADLINE_MS, ControllerError, DisplayStatus,
    MAX_REPLY_BYTES, Op, Reply, Request, check_actions,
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

fn run_one(
    s: &mut dyn Screen,
    gate: &Gate,
    action: &Action,
) -> Result<Option<basera_api::display::Image>, ControllerError> {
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
            return image::encode(&frame, *format, *quality)
                .map(Some)
                .map_err(|e| fault("internal", e));
        }
    }
    Ok(None)
}

pub fn act(s: &mut dyn Screen, actions: &[Action], deadline: Instant) -> ActResult {
    let mut out = ActResult::default();
    if let Err((i, msg)) = plan(actions, s.size()) {
        out.failed_at = Some(i);
        out.error = Some(fault("invalid_action", msg));
        return out;
    }
    let gate = Gate::new(deadline);
    if actions
        .iter()
        .any(|a| matches!(a, Action::Type { .. } | Action::Key { .. }))
        && let Err(e) = s.refresh_keymap()
    {
        out.failed_at = Some(0);
        out.error = Some(e);
        return out;
    }
    for (i, a) in actions.iter().enumerate() {
        match run_one(s, &gate, a).and_then(|img| Ok((img, s.pointer()?))) {
            Ok((img, (x, y))) => {
                out.results.push(ActionResult { x, y });
                out.image = img.or(out.image);
            }
            Err(e) => {
                out.failed_at = Some(i);
                out.error = Some(e);
                break;
            }
        }
    }
    out
}

/// Answers one request line. `screen` is `None` while X isn't ready.
pub fn handle(
    line: &str,
    received: Instant,
    status: &DisplayStatus,
    screen: Option<&mut dyn Screen>,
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
        Op::Screenshot { format, quality } => {
            match s
                .capture()
                .and_then(|f| image::encode(&f, format, quality).map_err(|e| fault("internal", e)))
            {
                Ok(img) => reply.image = Some(img),
                Err(e) => reply.error = Some(e),
            }
        }
        Op::Act {
            actions,
            deadline_ms,
        } => {
            let deadline = received + Duration::from_millis(deadline_ms.min(CALL_DEADLINE_MS));
            reply.act = Some(act(s, &actions, deadline));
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
            Ok(Frame {
                width: 100,
                height: 50,
                bgrx: vec![0; 100 * 50 * 4],
            })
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
            &[Action::Click {
                x: Some(10),
                y: Some(20),
                button: Button::Right,
                count: Some(2),
            }],
            later(),
        );
        assert_eq!(r.results, vec![ActionResult { x: 10, y: 20 }]);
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
            &[
                Action::Move { x: 1, y: 1 },
                Action::Type {
                    text: "abcdefghij".into(),
                },
            ],
            Instant::now() + Duration::from_millis(70),
        );
        assert_eq!(r.failed_at, Some(1));
        assert_eq!(r.error.map(|e| e.code), Some("timeout".into()));
        assert_eq!(r.results.len(), 1);
        assert!((3..=5).contains(&f.events.len()), "{:?}", f.events);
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
            &[Action::Drag {
                path,
                button: Button::Left,
            }],
            Instant::now() + Duration::from_millis(90),
        );
        assert_eq!(r.error.map(|e| e.code), Some("timeout".into()));
        assert_eq!(f.events.last().map(String::as_str), Some("up 1"));
    }

    #[test]
    fn wait_respects_the_deadline() {
        let mut f = Fake::default();
        let t = Instant::now();
        let r = act(
            &mut f,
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
            &[Action::Move { x: 1, y: 1 }, Action::Move { x: 100, y: 0 }],
            later(),
        );
        assert_eq!((r.failed_at, r.results.len()), (Some(1), 0));
        let r = act(
            &mut f,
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
        let r = handle(r#"{"id":3,"op":"status"}"#, Instant::now(), &status, None);
        assert_eq!((r.id, r.status.as_ref()), (3, Some(&status)));
        let r = handle(
            r#"{"id":4,"op":"screenshot","format":"jpeg"}"#,
            Instant::now(),
            &status,
            Some(&mut f),
        );
        assert_eq!(r.image.map(|i| i.format), Some(ImageFormat::Jpeg));
        let r = handle(
            r#"{"id":5,"op":"act","actions":[{"type":"cursor"},{"type":"screenshot"}],"deadline_ms":1000}"#,
            Instant::now(),
            &status,
            Some(&mut f),
        );
        let act = r.act.unwrap();
        assert_eq!((act.results.len(), act.image.is_some()), (2, true));
        let r = handle(
            r#"{"id":6,"op":"screenshot"}"#,
            Instant::now(),
            &status,
            None,
        );
        assert_eq!(r.error.map(|e| e.code), Some("not_ready".into()));
        let r = handle(r#"{"id":7,"op":"fly"}"#, Instant::now(), &status, None);
        assert_eq!(
            (r.id, r.error.map(|e| e.code)),
            (7, Some("invalid_request".into()))
        );
        let r = handle("not json", Instant::now(), &status, None);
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
            }),
            ..Reply::default()
        };
        let l = line(&big);
        assert!(l.len() < 1000 && l.contains("too_large") && l.ends_with('\n'));
        let back: Reply = serde_json::from_str(l.trim_end()).unwrap();
        assert_eq!(back.id, 9);
    }
}
