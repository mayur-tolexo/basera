//! An agent's display (RFC-0010): the spec field, the actions callers send, and the JSON lines
//! the daemon and `basera-display` exchange inside the sandbox.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const DEFAULT_WIDTH: u32 = 1280;
pub const DEFAULT_HEIGHT: u32 = 720;
pub const MIN_WIDTH: u32 = 320;
pub const MIN_HEIGHT: u32 = 200;
pub const MAX_WIDTH: u32 = 3840;
pub const MAX_HEIGHT: u32 = 2160;
/// Xtigervnc, the controller and a browser's first window don't fit in less.
pub const MIN_MEMORY_BYTES: u64 = 512 << 20;

pub const MAX_ACTIONS: usize = 64;
pub const MAX_TEXT_BYTES: usize = 16 << 10;
pub const MAX_WAIT_MS: u64 = 10_000;
pub const MAX_DRAG_POINTS: usize = 64;
pub const CALL_DEADLINE_MS: u64 = 30_000;
/// A 3840×2160 PNG of a photo is about 7 MiB; anything larger is refused, not relayed.
pub const MAX_REPLY_BYTES: usize = 8 << 20;

/// The X display number the agent's programs see as `DISPLAY=:1`.
pub const DISPLAY_NUMBER: u32 = 1;
/// RFB on the sandbox's loopback, reached only through the daemon's tunnel.
pub const VNC_PORT: u16 = 5901;
/// Where the bundle is bound, read-only, inside agents with a display.
pub const MOUNT: &str = "/opt/basera/display";
/// The controller, as pid 1 starts it: inside the bundle, which is its root.
pub const CONTROLLER: &str = "/basera-display";

/// The JSON-lines protocol between the daemon and `basera-display`. A restored controller keeps
/// the version it was started with, so changes are additive: a new op, action or field raises
/// this, and the daemon sends it only to controllers that report at least the version that
/// added it.
pub const PROTOCOL: u32 = 1;

/// `spec.display` on an Agent or AgentClass.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DisplaySpec {
    /// Pixels, 320 to 3840; 1280 when unset.
    #[serde(default = "default_width")]
    pub width: u32,
    /// Pixels, 200 to 2160; 720 when unset.
    #[serde(default = "default_height")]
    pub height: u32,
}

fn default_width() -> u32 {
    DEFAULT_WIDTH
}

fn default_height() -> u32 {
    DEFAULT_HEIGHT
}

impl Default for DisplaySpec {
    fn default() -> Self {
        Self {
            width: DEFAULT_WIDTH,
            height: DEFAULT_HEIGHT,
        }
    }
}

impl DisplaySpec {
    /// Why this size is refused, if it is.
    pub fn error(&self) -> Option<String> {
        if !(MIN_WIDTH..=MAX_WIDTH).contains(&self.width)
            || !(MIN_HEIGHT..=MAX_HEIGHT).contains(&self.height)
        {
            return Some(format!(
                "display {}x{} is outside {MIN_WIDTH}x{MIN_HEIGHT} to {MAX_WIDTH}x{MAX_HEIGHT}",
                self.width, self.height
            ));
        }
        None
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Button {
    #[default]
    Left,
    Middle,
    Right,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ImageFormat {
    #[default]
    Png,
    Jpeg,
}

impl ImageFormat {
    pub fn content_type(self) -> &'static str {
        match self {
            Self::Png => "image/png",
            Self::Jpeg => "image/jpeg",
        }
    }
}

/// One step of `POST display/actions`. Coordinates are display pixels.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Move {
        x: i32,
        y: i32,
    },
    /// Moves first when `x` and `y` are given, then clicks `count` times (1 to 3) and focuses
    /// the window clicked.
    Click {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        x: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        y: Option<i32>,
        #[serde(default)]
        button: Button,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        count: Option<u8>,
    },
    MouseDown {
        #[serde(default)]
        button: Button,
    },
    MouseUp {
        #[serde(default)]
        button: Button,
    },
    /// Presses at the first point, moves through the rest and releases at the last.
    Drag {
        path: Vec<[i32; 2]>,
        #[serde(default)]
        button: Button,
    },
    /// Wheel steps at `x`, `y` (or where the pointer is); positive `dy` scrolls down, positive
    /// `dx` right.
    Scroll {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        x: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        y: Option<i32>,
        #[serde(default)]
        dx: i32,
        #[serde(default)]
        dy: i32,
    },
    Type {
        text: String,
    },
    /// A chord such as `ctrl+shift+t`, `Return` or `alt+F4`: X keysym names or the aliases
    /// `ctrl`, `alt`, `shift`, `super`, `enter`, `esc`, `del`, joined by `+`.
    Key {
        keys: String,
    },
    Wait {
        ms: u64,
    },
    Cursor,
    /// Only as the last action.
    Screenshot {
        #[serde(default)]
        format: ImageFormat,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        quality: Option<u8>,
    },
}

impl Action {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Move { .. } => "move",
            Self::Click { .. } => "click",
            Self::MouseDown { .. } => "mouse_down",
            Self::MouseUp { .. } => "mouse_up",
            Self::Drag { .. } => "drag",
            Self::Scroll { .. } => "scroll",
            Self::Type { .. } => "type",
            Self::Key { .. } => "key",
            Self::Wait { .. } => "wait",
            Self::Cursor => "cursor",
            Self::Screenshot { .. } => "screenshot",
        }
    }
}

/// The first action that breaks a limit, by index, and why.
pub fn check_actions(actions: &[Action]) -> Result<(), (usize, String)> {
    if actions.is_empty() {
        return Err((0, "actions is empty".into()));
    }
    if actions.len() > MAX_ACTIONS {
        return Err((MAX_ACTIONS, format!("at most {MAX_ACTIONS} actions")));
    }
    let (mut text, mut wait) = (0usize, 0u64);
    for (i, a) in actions.iter().enumerate() {
        match a {
            Action::Click { count: Some(c), .. } if !(1..=3).contains(c) => {
                return Err((i, "count is 1 to 3".into()));
            }
            Action::Click { x, y, .. } | Action::Scroll { x, y, .. }
                if x.is_some() != y.is_some() =>
            {
                return Err((i, "give both x and y, or neither".into()));
            }
            Action::Drag { path, .. } if !(2..=MAX_DRAG_POINTS).contains(&path.len()) => {
                return Err((i, format!("path has 2 to {MAX_DRAG_POINTS} points")));
            }
            Action::Type { text: t } => text += t.len(),
            Action::Key { keys } if keys.trim().is_empty() => {
                return Err((i, "keys is empty".into()));
            }
            Action::Wait { ms } => wait = wait.saturating_add(*ms),
            Action::Screenshot {
                quality: Some(q), ..
            } if !(1..=100).contains(q) => {
                return Err((i, "quality is 1 to 100".into()));
            }
            Action::Screenshot { .. } if i + 1 != actions.len() => {
                return Err((i, "screenshot only as the last action".into()));
            }
            _ => {}
        }
        if text > MAX_TEXT_BYTES {
            return Err((
                i,
                format!("at most {MAX_TEXT_BYTES} bytes of text per call"),
            ));
        }
        if wait > MAX_WAIT_MS {
            return Err((i, format!("at most {MAX_WAIT_MS} ms of wait per call")));
        }
    }
    Ok(())
}

/// What `GET display` answers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DisplayStatus {
    pub enabled: bool,
    pub ready: bool,
    pub width: u32,
    pub height: u32,
    /// How often X was restarted since the controller started.
    pub restarts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// The controller's [`PROTOCOL`]; 0 when the display isn't running.
    #[serde(default)]
    pub protocol: u32,
}

/// A screenshot as JSON: in tool results and as the last action's result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Image {
    pub format: ImageFormat,
    pub width: u32,
    pub height: u32,
    /// Base64 (standard, padded).
    pub data: String,
}

/// One action's result: where the pointer is after it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ActionResult {
    pub x: i32,
    pub y: i32,
}

/// What `POST display/actions` answers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ActResult {
    pub results: Vec<ActionResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_at: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ControllerError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<Image>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ControllerError {
    /// `not_ready`, `timeout`, `invalid_action`, `x_error`, `internal`, `invalid_request` (a
    /// line that isn't a request) or `too_large` (a reply over [`MAX_REPLY_BYTES`]).
    pub code: String,
    pub message: String,
}

/// A line from the daemon to `basera-display`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Request {
    pub id: u64,
    #[serde(flatten)]
    pub op: Op,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    Status,
    Screenshot {
        #[serde(default)]
        format: ImageFormat,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        quality: Option<u8>,
    },
    /// `deadline_ms` is how long the controller has from reading the line; it checks it before
    /// every input event.
    Act {
        actions: Vec<Action>,
        deadline_ms: u64,
    },
}

/// A line from `basera-display` to the daemon. The first line it writes has `id` 0 and a
/// `status`; later ones answer a request by its id.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reply {
    pub id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<DisplayStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<Image>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub act: Option<ActResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ControllerError>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn actions_parse_in_their_json_form() {
        let a: Vec<Action> = serde_json::from_str(
            r#"[{"type":"click","x":10,"y":20},{"type":"type","text":"hi"},{"type":"key","keys":"Return"},
                {"type":"scroll","dy":3},{"type":"drag","path":[[0,0],[5,5]]},{"type":"screenshot","format":"jpeg"}]"#,
        )
        .unwrap_or_default();
        assert_eq!(a.len(), 6);
        assert_eq!(
            a[0],
            Action::Click {
                x: Some(10),
                y: Some(20),
                button: Button::Left,
                count: None
            }
        );
        assert_eq!(check_actions(&a), Ok(()));
    }

    #[test]
    fn unknown_fields_and_types_are_refused() {
        assert!(serde_json::from_str::<Action>(r#"{"type":"click","z":1}"#).is_err());
        assert!(serde_json::from_str::<Action>(r#"{"type":"teleport"}"#).is_err());
    }

    #[test]
    fn limits_name_the_action_that_breaks_them() {
        let shot = Action::Screenshot {
            format: ImageFormat::Png,
            quality: None,
        };
        assert_eq!(
            check_actions(&[shot.clone(), Action::Cursor]).map_err(|e| e.0),
            Err(0)
        );
        assert_eq!(
            check_actions(&[
                Action::Cursor,
                Action::Click {
                    x: Some(1),
                    y: None,
                    button: Button::Left,
                    count: None
                }
            ])
            .map_err(|e| e.0),
            Err(1)
        );
        let waits = vec![Action::Wait { ms: 6_000 }, Action::Wait { ms: 6_000 }];
        assert_eq!(check_actions(&waits).map_err(|e| e.0), Err(1));
        let text = "x".repeat(MAX_TEXT_BYTES + 1);
        assert_eq!(
            check_actions(&[Action::Type { text }]).map_err(|e| e.0),
            Err(0)
        );
        assert_eq!(check_actions(&[]).map_err(|e| e.0), Err(0));
        assert_eq!(
            check_actions(&vec![Action::Cursor; MAX_ACTIONS + 1]).map_err(|e| e.0),
            Err(MAX_ACTIONS)
        );
    }

    #[test]
    fn sizes_outside_the_range_are_refused() {
        assert!(DisplaySpec::default().error().is_none());
        assert!(
            DisplaySpec {
                width: 100,
                height: 720
            }
            .error()
            .is_some()
        );
        assert!(
            DisplaySpec {
                width: 1280,
                height: 5000
            }
            .error()
            .is_some()
        );
        let d: DisplaySpec = serde_json::from_str("{}").unwrap_or(DisplaySpec {
            width: 0,
            height: 0,
        });
        assert_eq!(d, DisplaySpec::default());
    }

    #[test]
    fn requests_and_replies_round_trip_as_lines() {
        let r = Request {
            id: 7,
            op: Op::Act {
                actions: vec![Action::Cursor],
                deadline_ms: 1000,
            },
        };
        let line = serde_json::to_string(&r).unwrap_or_default();
        assert!(line.contains(r#""op":"act""#), "{line}");
        assert_eq!(serde_json::from_str::<Request>(&line).ok(), Some(r));
    }
}
