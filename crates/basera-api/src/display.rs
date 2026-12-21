//! An agent's display: the spec field, the actions callers send, and the JSON lines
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
/// `wait_stable` when the call doesn't say.
pub const DEFAULT_QUIET_MS: u64 = 300;
pub const DEFAULT_STABLE_TIMEOUT_MS: u64 = 3_000;
/// Window titles are the agent's programs' text: clipped to this many characters.
pub const MAX_TITLE_CHARS: usize = 256;
/// More windows than this is the agent's programs flooding the reply: the list stops there.
pub const MAX_WINDOWS: usize = 512;
/// Accessible names, descriptions and OCR text are the agent's programs' text: clipped to this.
pub const MAX_A11Y_TEXT_CHARS: usize = 256;
/// The most accessibility nodes one call returns; the walk stops there with `truncated`.
pub const MAX_A11Y_NODES: usize = 2_000;
/// The most OCR words one call returns.
pub const MAX_OCR_WORDS: usize = 4_000;
/// The most marks one screenshot draws: more numbers than a model can tell apart.
pub const MAX_MARKS: usize = 300;
/// Node ids are `<bus name>|<object path>`.
pub const MAX_NODE_ID_BYTES: usize = 256;
/// The capabilities a controller reports in [`DisplayStatus::features`].
pub const FEATURE_A11Y: &str = "a11y";
pub const FEATURE_OCR: &str = "ocr";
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
pub const PROTOCOL: u32 = 3;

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
    /// the window clicked. `mark` clicks the centre of a mark from the last marked screenshot
    /// instead; the daemon turns it into `x` and `y`.
    Click {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        x: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        y: Option<i32>,
        #[serde(default)]
        button: Button,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        count: Option<u8>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mark: Option<u32>,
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
    /// Its image is in this action's result. Before protocol 2, only as the last action.
    Screenshot {
        #[serde(default)]
        format: ImageFormat,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        quality: Option<u8>,
    },
    /// Holds a chord's keys down until `key_up` or the end of the call (protocol 2).
    KeyDown {
        keys: String,
    },
    KeyUp {
        keys: String,
    },
    /// Returns once the screen hasn't changed for `quiet_ms`, or at `timeout_ms` with
    /// `stable: false`, which isn't a failure (protocol 2).
    WaitStable {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        quiet_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout_ms: Option<u64>,
    },
    /// The top-level windows, in this action's result (protocol 2).
    Windows,
    /// Gives keyboard focus to an accessibility node (protocol 3).
    A11yFocus {
        node: String,
    },
    /// Runs one of an accessibility node's actions, its first when `action` is unset: a button's
    /// `click`, a link's `jump` (protocol 3).
    A11yInvoke {
        node: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        action: Option<String>,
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
            Self::KeyDown { .. } => "key_down",
            Self::KeyUp { .. } => "key_up",
            Self::WaitStable { .. } => "wait_stable",
            Self::Windows => "windows",
            Self::A11yFocus { .. } => "a11y_focus",
            Self::A11yInvoke { .. } => "a11y_invoke",
        }
    }

    /// Whether it gives the display input, rather than only reading or waiting.
    pub fn is_input(&self) -> bool {
        !matches!(
            self,
            Self::Wait { .. }
                | Self::Cursor
                | Self::Screenshot { .. }
                | Self::WaitStable { .. }
                | Self::Windows
        )
    }
}

/// Who may give the display input (see `display/control`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Holder {
    /// The agent's calls and people in a live view.
    Shared,
    /// The agent's calls only: live views are view only.
    #[default]
    Agent,
    /// People in a live view only: the agent's input actions are refused.
    Human,
}

impl Holder {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::Agent => "agent",
            Self::Human => "human",
        }
    }
}

/// `GET display/control`: who holds the display's input now.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Control {
    pub holder: Holder,
    /// Who gave it to the holder.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
    /// Since when (RFC 3339).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
    /// Why, for the person asked to help.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// When a handoff to a person lapses back to the agent (RFC 3339).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<String>,
    /// While a person holds it: the page they use, with its secret. Shown to owners only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<String>,
    /// How the last handoff ended, once the agent holds the display again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<HandoffEnd>,
}

/// How a handoff to a person ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HandoffEnd {
    /// The person pressed Done.
    Done,
    /// An owner took the display back.
    Cancelled,
    /// Its `timeout_s` passed.
    Timeout,
}

impl HandoffEnd {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Done => "done",
            Self::Cancelled => "cancelled",
            Self::Timeout => "timeout",
        }
    }
}

/// `POST display/control`, and the `display_handoff` tool (with `holder` set to `human`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ControlRequest {
    pub holder: Holder,
    /// Why, shown to the person; at most 500 characters.
    #[serde(default)]
    pub message: Option<String>,
    /// For `human`: seconds until it returns to the agent, 10 to 86400; 1800 when unset.
    #[serde(default)]
    pub timeout_s: Option<u64>,
}

pub const MAX_CONTROL_MESSAGE_CHARS: usize = 500;
pub const DEFAULT_HANDOFF_S: u64 = 1800;
pub const MIN_HANDOFF_S: u64 = 10;
pub const MAX_HANDOFF_S: u64 = 86_400;
/// The longest `display/control/wait` holds a call.
pub const MAX_CONTROL_WAIT_S: u64 = 300;
/// Where a handoff's page and its routes live, ahead of `{tenant}/{agent}/{secret}`.
pub const HANDOFF_PREFIX: &str = "/handoffs";

impl ControlRequest {
    /// Why it is refused, if it is.
    pub fn error(&self) -> Option<String> {
        if self
            .message
            .as_ref()
            .is_some_and(|m| m.chars().count() > MAX_CONTROL_MESSAGE_CHARS)
        {
            return Some(format!(
                "message is at most {MAX_CONTROL_MESSAGE_CHARS} characters"
            ));
        }
        match (self.holder, self.timeout_s) {
            (Holder::Human, Some(t)) if !(MIN_HANDOFF_S..=MAX_HANDOFF_S).contains(&t) => {
                Some(format!("timeout_s is {MIN_HANDOFF_S} to {MAX_HANDOFF_S}"))
            }
            (Holder::Agent | Holder::Shared, Some(_)) => {
                Some("timeout_s is only for a handoff to a person".into())
            }
            _ => None,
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
            Action::Click {
                mark: Some(_),
                x,
                y,
                ..
            } if x.is_some() || y.is_some() => {
                return Err((i, "give a mark or x and y, not both".into()));
            }
            Action::A11yFocus { node } | Action::A11yInvoke { node, .. }
                if node.is_empty() || node.len() > MAX_NODE_ID_BYTES =>
            {
                return Err((i, format!("node is 1 to {MAX_NODE_ID_BYTES} bytes")));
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
            Action::Key { keys } | Action::KeyDown { keys } | Action::KeyUp { keys }
                if keys.trim().is_empty() =>
            {
                return Err((i, "keys is empty".into()));
            }
            Action::Wait { ms } => wait = wait.saturating_add(*ms),
            Action::WaitStable {
                quiet_ms,
                timeout_ms,
            } => {
                let (q, t) = (
                    quiet_ms.unwrap_or(DEFAULT_QUIET_MS),
                    timeout_ms.unwrap_or(DEFAULT_STABLE_TIMEOUT_MS),
                );
                if q == 0 || q > t {
                    return Err((i, "quiet_ms is 1 to timeout_ms".into()));
                }
                wait = wait.saturating_add(t);
            }
            Action::Screenshot {
                quality: Some(q), ..
            } if !(1..=100).contains(q) => {
                return Err((i, "quality is 1 to 100".into()));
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
    /// What its bundle can do beyond the screen: [`FEATURE_A11Y`], [`FEATURE_OCR`] (protocol 3).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub features: Vec<String>,
}

/// A screenshot as JSON: in tool results and in the result of a `screenshot` action.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Image {
    pub format: ImageFormat,
    pub width: u32,
    pub height: u32,
    /// Base64 (standard, padded).
    pub data: String,
    /// Names this screen for `if_changed_since` (protocol 2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// What changed since the token asked about, in this image's pixels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed: Option<Rect>,
    /// Display pixels per image pixel when the image was scaled (`scale_to`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scale: Option<f64>,
    /// The area of the display this image shows, in display pixels, when it isn't the whole
    /// screen (`region` or `crop`). Only the daemon sets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<Rect>,
    /// The numbered boxes drawn on a marked screenshot, in this image's pixels. Only the daemon
    /// sets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marks: Option<Vec<Mark>>,
}

/// Where a mark came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MarkSource {
    A11y,
    Ocr,
}

/// A numbered box on a marked screenshot: `{"type": "click", "mark": id}` clicks its centre.
/// `label` is the agent's programs' text: untrusted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Mark {
    pub id: u32,
    pub rect: Rect,
    pub source: MarkSource,
    /// The accessible role, for an `a11y` mark.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// The accessible name, or the text read.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub label: String,
    /// The accessibility node, for `a11y_invoke` and `a11y_focus`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
}

/// Which nodes `GET display/a11y` returns; every filter must match.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct A11yQuery {
    /// An accessible role, such as `push button`, `link` or `entry`; any case.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// Text the name contains; any case.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Only nodes with an action or that can take focus.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub interactive: bool,
    /// Only nodes showing on the screen, with a box.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub visible: bool,
    /// At most this many nodes, up to [`MAX_A11Y_NODES`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<u32>,
}

/// An accessibility node, as the agent's programs describe it: its text is untrusted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct A11yNode {
    /// For `a11y_focus` and `a11y_invoke`, while the program keeps the node.
    pub id: String,
    /// How deep in its program's tree; the program's root is 0.
    pub depth: u32,
    pub role: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// Such as `focused`, `focusable`, `checked`, `enabled`, `showing`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub states: Vec<String>,
    /// Its box on the display, clipped to it; unset when off screen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rect: Option<Rect>,
    /// What `a11y_invoke` can run on it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<String>,
    /// The program's own name for itself.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub app: String,
}

/// What `GET display/a11y` answers: matching nodes in tree order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct A11yTree {
    pub nodes: Vec<A11yNode>,
    /// The walk stopped at a limit: the node cap, or the call's deadline.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
    /// How many nodes were read, matching or not.
    pub walked: u32,
    pub ms: u64,
}

/// One run of text the OCR read, in display pixels. `text` is untrusted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OcrText {
    pub text: String,
    pub rect: Rect,
    /// 0 to 100.
    pub confidence: f32,
    /// Words read on one line share it; unset on a `find` match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
}

/// What `GET display/text` answers.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OcrResult {
    /// Each word read, or with `find`, each place the text was found (words joined on a line).
    pub matches: Vec<OcrText>,
    /// CPU the OCR used, in the agent's sandbox.
    pub cpu_ms: u64,
    pub ms: u64,
}

/// Fit a screenshot inside a box, keeping its aspect ratio and never enlarging it:
/// `"xga"` (1024×768), `"wxga"` (1280×800), or a longest edge in pixels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum ScaleTo {
    Named(ScaleName),
    LongEdge(u32),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ScaleName {
    Xga,
    Wxga,
}

impl ScaleTo {
    /// From a query value: `xga`, `wxga` or a number of pixels (64 to 3840).
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "xga" => Some(Self::Named(ScaleName::Xga)),
            "wxga" => Some(Self::Named(ScaleName::Wxga)),
            n => n
                .parse()
                .ok()
                .filter(|n| (64..=MAX_WIDTH).contains(n))
                .map(Self::LongEdge),
        }
    }

    /// Whether a longest edge is one the query string would take too.
    pub fn valid(self) -> bool {
        match self {
            Self::Named(_) => true,
            Self::LongEdge(n) => (64..=MAX_WIDTH).contains(&n),
        }
    }

    /// Display pixels per image pixel for a `width`×`height` screen: at least 1.
    pub fn factor(self, width: u32, height: u32) -> f64 {
        let (bw, bh) = match self {
            Self::Named(ScaleName::Xga) => (1024, 768),
            Self::Named(ScaleName::Wxga) => (1280, 800),
            Self::LongEdge(n) => (n.max(1), n.max(1)),
        };
        (f64::from(width) / f64::from(bw))
            .max(f64::from(height) / f64::from(bh))
            .max(1.0)
    }
}

/// Whether action coordinates are display pixels or the pixels of screenshots scaled by
/// `scale_to`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CoordinateSpace {
    #[default]
    Display,
    Scaled,
}

/// A rectangle, top left and size.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Rect {
    pub x: u32,
    pub y: u32,
    pub width: u32,
    pub height: u32,
}

/// A top-level window. `title` is the agent's programs' text: untrusted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Window {
    pub id: u32,
    pub title: String,
    pub x: i32,
    pub y: i32,
    pub width: u32,
    pub height: u32,
    pub focused: bool,
}

/// One action's result: where the pointer is after it, and what the action returns.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ActionResult {
    pub x: i32,
    pub y: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<Image>,
    /// `wait_stable`: whether the screen settled, and how long it waited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stable: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waited_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub windows: Option<Vec<Window>>,
}

impl Rect {
    /// The centre, as a click target.
    pub fn centre(&self) -> (i32, i32) {
        (
            (self.x + self.width / 2) as i32,
            (self.y + self.height / 2) as i32,
        )
    }
}

/// What `POST display/actions` answers. `image` is the last screenshot's.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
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
    /// line that isn't a request), `too_large` (a reply over [`MAX_REPLY_BYTES`]) or
    /// `not_available` (a feature its bundle lacks, or an a11y node or action that is gone).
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
        /// Protocol 2: answer `unchanged` when the screen is still the one this token names.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        if_changed_since: Option<String>,
    },
    /// `deadline_ms` is how long the controller has from reading the line; it checks it before
    /// every input event.
    Act {
        actions: Vec<Action>,
        deadline_ms: u64,
    },
    /// Protocol 3: the accessibility nodes matching the query.
    A11y {
        #[serde(flatten)]
        query: A11yQuery,
        deadline_ms: u64,
    },
    /// Protocol 3: the text on the screen, or in `region`; with `find`, only where that text is.
    Ocr {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        region: Option<Rect>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        find: Option<String>,
        deadline_ms: u64,
    },
}

/// A line from `basera-display` to the daemon. The first line it writes has `id` 0 and a
/// `status`; later ones answer a request by its id.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Reply {
    pub id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<DisplayStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<Image>,
    /// The screen is still the one `if_changed_since` named: no image, the same token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unchanged: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub act: Option<ActResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub a11y: Option<A11yTree>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ocr: Option<OcrResult>,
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
                count: None,
                mark: None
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
            check_actions(&[shot.clone(), Action::Cursor, shot.clone()]),
            Ok(()),
            "screenshots anywhere"
        );
        let stable = |q, t| Action::WaitStable {
            quiet_ms: Some(q),
            timeout_ms: Some(t),
        };
        assert_eq!(check_actions(&[stable(0, 100)]).map_err(|e| e.0), Err(0));
        assert_eq!(check_actions(&[stable(200, 100)]).map_err(|e| e.0), Err(0));
        assert_eq!(
            check_actions(&[stable(100, 6_000), Action::Wait { ms: 5_000 }]).map_err(|e| e.0),
            Err(1),
            "its timeout counts toward the wait budget"
        );
        assert_eq!(
            check_actions(&[Action::KeyDown { keys: " ".into() }]).map_err(|e| e.0),
            Err(0)
        );
        assert_eq!(
            check_actions(&[
                Action::Cursor,
                Action::Click {
                    x: Some(1),
                    y: None,
                    button: Button::Left,
                    count: None,
                    mark: None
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

    #[test]
    fn scaling_fits_the_box_and_never_enlarges() {
        let xga = ScaleTo::parse("xga").unwrap_or(ScaleTo::LongEdge(0));
        assert_eq!(xga.factor(1280, 720), 1.25, "1280x720 fits 1024 wide");
        assert_eq!(xga.factor(800, 600), 1.0);
        assert_eq!(ScaleTo::LongEdge(640).factor(1280, 960), 2.0);
        assert!(ScaleTo::parse("10").is_none() && ScaleTo::parse("big").is_none());
        let v: ScaleTo = serde_json::from_str(r#""wxga""#).unwrap_or(ScaleTo::LongEdge(0));
        assert_eq!(v, ScaleTo::Named(ScaleName::Wxga));
        let n: ScaleTo = serde_json::from_str("800").unwrap_or(ScaleTo::LongEdge(0));
        assert_eq!(n, ScaleTo::LongEdge(800));
    }
}
