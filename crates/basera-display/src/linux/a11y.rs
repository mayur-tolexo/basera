//! The accessibility bus: started beside X, announced on its root window, and read over AT-SPI.

use super::dbus::{Answer, Arg, Bus, V};
use crate::serve::fault;
use basera_api::display::{
    A11yNode, A11yQuery, A11yTree, ControllerError, MAX_A11Y_NODES, MAX_A11Y_TEXT_CHARS,
    MAX_NODE_ID_BYTES, Rect,
};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// The bus's abstract socket: the agent's programs share the sandbox's network namespace.
pub const BUS_NAME: &str = "basera-a11y";
pub const DBUS_DAEMON: &str = "/usr/bin/dbus-daemon";
pub const REGISTRYD: &str = "/usr/libexec/at-spi2-registryd";
const CONFIG: &str = "/tmp/a11y-bus.conf";
const REGISTRY: &str = "org.a11y.atspi.Registry";
const ROOT: &str = "/org/a11y/atspi/accessible/root";
const ACCESSIBLE: &str = "org.a11y.atspi.Accessible";
const COMPONENT: &str = "org.a11y.atspi.Component";
const ACTION: &str = "org.a11y.atspi.Action";
const PROPS: &str = "org.freedesktop.DBus.Properties";
/// How many nodes a walk reads before it stops, matching or not.
const MAX_WALK: usize = 20_000;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// Any user may connect: every process in the sandbox is the agent's own.
const BUS_CONFIG: &str = r#"<!DOCTYPE busconfig PUBLIC "-//freedesktop//DTD D-Bus Bus Configuration 1.0//EN" "http://www.freedesktop.org/standards/dbus/1.0/busconfig.dtd">
<busconfig>
  <type>accessibility</type>
  <listen>unix:abstract=basera-a11y</listen>
  <auth>EXTERNAL</auth>
  <auth>ANONYMOUS</auth>
  <allow_anonymous/>
  <policy context="default">
    <allow user="*"/>
    <allow own="*"/>
    <allow send_type="method_call"/>
    <allow send_type="signal"/>
    <allow send_type="method_return"/>
    <allow send_type="error"/>
    <allow receive_type="method_call"/>
    <allow receive_type="signal"/>
    <allow receive_type="method_return"/>
    <allow receive_type="error"/>
  </policy>
</busconfig>
"#;

/// AT-SPI's state bits, in order.
const STATES: [&str; 44] = [
    "invalid",
    "active",
    "armed",
    "busy",
    "checked",
    "collapsed",
    "defunct",
    "editable",
    "enabled",
    "expandable",
    "expanded",
    "focusable",
    "focused",
    "has_tooltip",
    "horizontal",
    "iconified",
    "modal",
    "multi_line",
    "multiselectable",
    "opaque",
    "pressed",
    "resizable",
    "selectable",
    "selected",
    "sensitive",
    "showing",
    "single_line",
    "stale",
    "transient",
    "vertical",
    "visible",
    "manages_descendants",
    "indeterminate",
    "required",
    "truncated",
    "animated",
    "invalid_entry",
    "supports_autocompletion",
    "selectable_text",
    "is_default",
    "visited",
    "checkable",
    "has_popup",
    "read_only",
];

pub fn address() -> String {
    format!("unix:abstract={BUS_NAME}")
}

fn spawn(program: &str, args: &[&str]) -> Result<Child, String> {
    let mut cmd = Command::new(program);
    cmd.args(args)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", "/tmp")
        .env(
            "DISPLAY",
            format!(":{}", basera_api::display::DISPLAY_NUMBER),
        )
        .env("AT_SPI_BUS_ADDRESS", address())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // SAFETY: prctl only, between fork and exec.
    unsafe {
        cmd.pre_exec(|| {
            libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
            Ok(())
        });
    }
    cmd.spawn().map_err(|e| format!("start {program}: {e}"))
}

fn alive(c: &mut Option<Child>) -> bool {
    match c.as_mut().map(Child::try_wait) {
        Some(Ok(None)) => true,
        Some(_) => {
            *c = None;
            false
        }
        None => false,
    }
}

/// The bus daemon and the registry, restarted when they exit, and our connection to the bus.
#[derive(Default)]
pub struct A11y {
    daemon: Option<Child>,
    registry: Option<Child>,
    bus: Option<Bus>,
    next_try: Option<Instant>,
}

impl std::fmt::Debug for A11y {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("A11y")
            .field("daemon", &self.daemon.is_some())
            .finish()
    }
}

/// Whether the bundle carries the bus.
pub fn available() -> bool {
    std::path::Path::new(DBUS_DAEMON).exists() && std::path::Path::new(REGISTRYD).exists()
}

impl A11y {
    /// Starts whatever isn't running; true when the daemon was (re)started, so X must be told.
    pub fn tick(&mut self) -> bool {
        if !available() || self.next_try.is_some_and(|t| Instant::now() < t) {
            return false;
        }
        let mut started = false;
        if !alive(&mut self.daemon) {
            self.bus = None;
            self.registry = None;
            let r = std::fs::write(CONFIG, BUS_CONFIG)
                .map_err(|e| e.to_string())
                .and_then(|()| spawn(DBUS_DAEMON, &["--config-file", CONFIG, "--nofork"]));
            match r {
                Ok(c) => {
                    self.daemon = Some(c);
                    started = true;
                }
                Err(_) => {
                    self.next_try = Some(Instant::now() + Duration::from_secs(5));
                    return false;
                }
            }
        }
        if !alive(&mut self.registry) {
            // It registers on a bus that must already listen.
            if self.wait_listening() {
                self.registry = spawn(REGISTRYD, &[]).ok();
            }
            if self.registry.is_none() {
                self.next_try = Some(Instant::now() + Duration::from_secs(5));
            }
        }
        started
    }

    fn wait_listening(&mut self) -> bool {
        let until = Instant::now() + CONNECT_TIMEOUT;
        while Instant::now() < until {
            if let Ok(b) = Bus::connect(BUS_NAME, CONNECT_TIMEOUT) {
                self.bus = Some(b);
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        false
    }

    pub fn running(&self) -> bool {
        self.daemon.is_some()
    }

    fn bus(&mut self) -> Result<&mut Bus, ControllerError> {
        if self.daemon.is_none() {
            return Err(fault(
                "not_available",
                "this display has no accessibility bus",
            ));
        }
        if self.bus.is_none() {
            self.bus = Some(
                Bus::connect(BUS_NAME, CONNECT_TIMEOUT)
                    .map_err(|e| fault("internal", format!("accessibility bus: {e}")))?,
            );
        }
        self.bus
            .as_mut()
            .ok_or_else(|| fault("internal", "accessibility bus"))
    }

    /// Calls once each of `calls` back to back and waits for every answer. A broken connection
    /// is dropped so the next call reconnects.
    fn batch(
        &mut self,
        calls: &[(String, String, &str, &str, Vec<Arg>)],
        deadline: Instant,
    ) -> Result<Vec<Answer>, ControllerError> {
        let bus = self.bus()?;
        let mut serials = Vec::with_capacity(calls.len());
        let mut r = Ok(());
        for (dest, path, iface, member, args) in calls {
            match bus.send(dest, path, iface, member, args) {
                Ok(s) => serials.push(s),
                Err(e) => {
                    r = Err(e);
                    break;
                }
            }
        }
        let got = r.and_then(|()| bus.wait(&serials, deadline));
        got.map_err(|e| {
            self.bus = None;
            if e.contains("in time") {
                fault("timeout", e)
            } else {
                fault("internal", format!("accessibility bus: {e}"))
            }
        })
    }

    /// The programs on the bus: from the registry, or each connection's root when it isn't up.
    fn apps(&mut self, deadline: Instant) -> Result<Vec<(String, String)>, ControllerError> {
        let calls = vec![(
            REGISTRY.to_owned(),
            ROOT.to_owned(),
            ACCESSIBLE,
            "GetChildren",
            vec![],
        )];
        if let Ok(v) = &self.batch(&calls, deadline)?[0] {
            return Ok(refs(v.first()));
        }
        let calls = vec![(
            "org.freedesktop.DBus".to_owned(),
            "/org/freedesktop/DBus".to_owned(),
            "org.freedesktop.DBus",
            "ListNames",
            vec![],
        )];
        let names = self.batch(&calls, deadline)?.remove(0).unwrap_or_default();
        Ok(names
            .first()
            .map(V::items)
            .unwrap_or_default()
            .iter()
            .filter_map(V::str)
            .filter(|n| n.starts_with(':'))
            .map(|n| (n.to_owned(), ROOT.to_owned()))
            .collect())
    }

    pub fn tree(
        &mut self,
        q: &A11yQuery,
        screen: (u32, u32),
        deadline: Instant,
    ) -> Result<A11yTree, ControllerError> {
        let start = Instant::now();
        let max = q
            .max
            .map_or(MAX_A11Y_NODES, |m| m as usize)
            .clamp(1, MAX_A11Y_NODES);
        let role = q.role.as_deref().map(str::to_lowercase);
        let name = q.name.as_deref().map(str::to_lowercase);
        let mut out = A11yTree::default();
        // Breadth first, one batch of calls per level: a round trip per level, not per node.
        // Each node carries its child indices from the top, which sort into tree order.
        let mut level: Vec<(String, String, String, Vec<u32>)> = self
            .apps(deadline)?
            .into_iter()
            .enumerate()
            .map(|(i, (b, p))| (b, p, String::new(), vec![i as u32]))
            .collect();
        let mut depth = 0u32;
        let mut walked = 0usize;
        let mut found: Vec<(Vec<u32>, A11yNode)> = Vec::new();
        while !level.is_empty() {
            if Instant::now() >= deadline || walked >= MAX_WALK {
                out.truncated = true;
                break;
            }
            level.truncate(MAX_WALK - walked);
            walked += level.len();
            let mut calls = Vec::new();
            for (bus, path, _, _) in &level {
                let c = |iface: &'static str, member: &'static str, args: Vec<Arg<'static>>| {
                    (bus.clone(), path.clone(), iface, member, args)
                };
                calls.push(c(ACCESSIBLE, "GetRoleName", vec![]));
                calls.push(c(
                    PROPS,
                    "Get",
                    vec![Arg::Str(ACCESSIBLE), Arg::Str("Name")],
                ));
                calls.push(c(
                    PROPS,
                    "Get",
                    vec![Arg::Str(ACCESSIBLE), Arg::Str("Description")],
                ));
                calls.push(c(ACCESSIBLE, "GetState", vec![]));
                calls.push(c(ACCESSIBLE, "GetInterfaces", vec![]));
                calls.push(c(ACCESSIBLE, "GetChildren", vec![]));
            }
            let first = match self.batch(&calls, deadline) {
                Ok(a) => a,
                Err(e) if e.code == "timeout" => {
                    out.truncated = true;
                    break;
                }
                Err(e) => return Err(e),
            };
            let mut next = Vec::new();
            let mut nodes = Vec::new();
            for (i, (bus, path, app, key)) in level.iter().enumerate() {
                let a = &first[i * 6..i * 6 + 6];
                let Ok(role_v) = &a[0] else { continue };
                let role_name = text(role_v.first());
                let states = state_names(a[3].as_ref().ok().and_then(|v| v.first()));
                let ifaces: Vec<String> = a[4]
                    .as_ref()
                    .ok()
                    .and_then(|v| v.first())
                    .map(V::items)
                    .unwrap_or_default()
                    .iter()
                    .filter_map(V::str)
                    .map(str::to_owned)
                    .collect();
                let node_name = text(a[1].as_ref().ok().and_then(|v| v.first()));
                // A program's own root names it.
                let app = if depth == 0 {
                    node_name.clone()
                } else {
                    app.clone()
                };
                let showing = states.iter().any(|s| s == "showing");
                // Children of what isn't showing aren't either; skipping them keeps walks of
                // pages with hidden tabs short.
                if !q.visible || showing || depth == 0 {
                    for (n, (b, p)) in refs(a[5].as_ref().ok().and_then(|v| v.first()))
                        .into_iter()
                        .enumerate()
                    {
                        let mut k = key.clone();
                        k.push(n as u32);
                        next.push((b, p, app.clone(), k));
                    }
                }
                nodes.push((
                    bus.clone(),
                    path.clone(),
                    key.clone(),
                    A11yNode {
                        id: format!("{bus}|{path}"),
                        depth,
                        role: role_name,
                        name: node_name,
                        description: text(a[2].as_ref().ok().and_then(|v| v.first())),
                        states,
                        rect: None,
                        actions: Vec::new(),
                        app,
                    },
                    ifaces,
                ));
            }
            let mut calls = Vec::new();
            let mut wants = Vec::new();
            for (bus, path, _, _, ifaces) in &nodes {
                let has = |i: &str| ifaces.iter().any(|x| x == i);
                let ext = has(COMPONENT);
                let act = has(ACTION);
                if ext {
                    calls.push((
                        bus.clone(),
                        path.clone(),
                        COMPONENT,
                        "GetExtents",
                        vec![Arg::U32(0)],
                    ));
                }
                if act {
                    calls.push((bus.clone(), path.clone(), ACTION, "GetActions", vec![]));
                }
                wants.push((ext, act));
            }
            let second = match self.batch(&calls, deadline) {
                Ok(a) => a,
                Err(e) if e.code == "timeout" => {
                    out.truncated = true;
                    break;
                }
                Err(e) => return Err(e),
            };
            let mut answers = second.into_iter();
            for ((_, _, key, mut node, _), (ext, act)) in nodes.into_iter().zip(wants) {
                if ext && let Some(Ok(v)) = answers.next() {
                    node.rect = clip(v.first(), screen);
                }
                if act && let Some(Ok(v)) = answers.next() {
                    node.actions = v
                        .first()
                        .map(V::items)
                        .unwrap_or_default()
                        .iter()
                        .filter_map(|a| a.items().first().and_then(V::str))
                        // Chromium gives every node actions without names.
                        .filter(|s| !s.is_empty())
                        .map(clip_text)
                        .take(16)
                        .collect();
                }
                if matches(&node, q, role.as_deref(), name.as_deref()) {
                    found.push((key, node));
                }
            }
            level = next;
            depth += 1;
        }
        found.sort_by(|a, b| a.0.cmp(&b.0));
        out.truncated |= found.len() > max;
        out.nodes = found.into_iter().take(max).map(|(_, n)| n).collect();
        out.walked = walked as u32;
        out.ms = start.elapsed().as_millis() as u64;
        Ok(out)
    }

    pub fn focus(&mut self, node: &str, deadline: Instant) -> Result<(), ControllerError> {
        let (bus, path) = parse_id(node)?;
        let calls = vec![(bus, path, COMPONENT, "GrabFocus", vec![])];
        done(self.batch(&calls, deadline)?.remove(0), "focus")
    }

    pub fn invoke(
        &mut self,
        node: &str,
        action: Option<&str>,
        deadline: Instant,
    ) -> Result<(), ControllerError> {
        let (bus, path) = parse_id(node)?;
        let index = match action {
            None => 0,
            Some(want) => {
                let calls = vec![(bus.clone(), path.clone(), ACTION, "GetActions", vec![])];
                let v = self.batch(&calls, deadline)?.remove(0).map_err(gone)?;
                let names: Vec<String> = v
                    .first()
                    .map(V::items)
                    .unwrap_or_default()
                    .iter()
                    .filter_map(|a| a.items().first().and_then(V::str))
                    .map(str::to_lowercase)
                    .collect();
                names
                    .iter()
                    .position(|n| *n == want.to_lowercase())
                    .ok_or_else(|| {
                        fault(
                            "not_available",
                            format!("the node has no action {want:?}; it has {names:?}"),
                        )
                    })? as i32
            }
        };
        let calls = vec![(bus, path, ACTION, "DoAction", vec![Arg::I32(index)])];
        done(self.batch(&calls, deadline)?.remove(0), "invoke")
    }
}

fn gone(e: String) -> ControllerError {
    fault(
        "not_available",
        format!("the node is gone or can't do that; list the tree again ({e})"),
    )
}

fn done(a: Answer, what: &str) -> Result<(), ControllerError> {
    let v = a.map_err(gone)?;
    if v.first().and_then(V::bool) == Some(false) {
        return Err(fault(
            "not_available",
            format!("the program refused to {what} the node"),
        ));
    }
    Ok(())
}

fn parse_id(node: &str) -> Result<(String, String), ControllerError> {
    let bad = || fault("invalid_action", format!("node {node:?} is not a node id"));
    let (bus, path) = node.split_once('|').ok_or_else(bad)?;
    let ok = node.len() <= MAX_NODE_ID_BYTES
        && bus.starts_with(':')
        && path.starts_with('/')
        && bus[1..].bytes().all(|b| b.is_ascii_digit() || b == b'.')
        && path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'/');
    if !ok {
        return Err(bad());
    }
    Ok((bus.to_owned(), path.to_owned()))
}

fn refs(v: Option<&V>) -> Vec<(String, String)> {
    v.map(V::items)
        .unwrap_or_default()
        .iter()
        .filter_map(|r| match r.items() {
            [b, p] => Some((b.str()?.to_owned(), p.str()?.to_owned())),
            _ => None,
        })
        .filter(|(b, p)| !b.is_empty() && p != "/org/a11y/atspi/null")
        .collect()
}

fn clip_text(s: &str) -> String {
    s.chars()
        .filter(|c| !c.is_control())
        .take(MAX_A11Y_TEXT_CHARS)
        .collect()
}

fn text(v: Option<&V>) -> String {
    v.and_then(V::str).map(clip_text).unwrap_or_default()
}

fn state_names(v: Option<&V>) -> Vec<String> {
    let words: Vec<u32> = v
        .map(V::items)
        .unwrap_or_default()
        .iter()
        .filter_map(V::u32)
        .collect();
    STATES
        .iter()
        .enumerate()
        .skip(1)
        .filter(|(i, _)| words.get(i / 32).is_some_and(|w| w & (1 << (i % 32)) != 0))
        .map(|(_, s)| (*s).to_owned())
        .collect()
}

/// An extents reply as a box on the screen, clipped to it; `None` when nothing of it shows.
fn clip(v: Option<&V>, (w, h): (u32, u32)) -> Option<Rect> {
    let [x, y, bw, bh] = v?.items() else {
        return None;
    };
    let (x, y, bw, bh) = (
        i64::from(x.i32()?),
        i64::from(y.i32()?),
        i64::from(bw.i32()?),
        i64::from(bh.i32()?),
    );
    let (x0, y0) = (x.max(0), y.max(0));
    let (x1, y1) = ((x + bw).min(i64::from(w)), (y + bh).min(i64::from(h)));
    (x1 > x0 && y1 > y0).then(|| Rect {
        x: x0 as u32,
        y: y0 as u32,
        width: (x1 - x0) as u32,
        height: (y1 - y0) as u32,
    })
}

/// Roles a person acts on, whether or not their program says they take focus.
const INTERACTIVE: [&str; 20] = [
    "button",
    "push button",
    "toggle button",
    "check box",
    "radio button",
    "link",
    "entry",
    "password text",
    "combo box",
    "menu item",
    "check menu item",
    "radio menu item",
    "page tab",
    "slider",
    "spin button",
    "switch",
    "list item",
    "tree item",
    "text",
    "search box",
];

fn interactive(n: &A11yNode) -> bool {
    !n.actions.is_empty()
        || n.states.iter().any(|x| x == "focusable")
        || INTERACTIVE.contains(&n.role.to_lowercase().as_str())
}

fn matches(n: &A11yNode, q: &A11yQuery, role: Option<&str>, name: Option<&str>) -> bool {
    let has = |s: &str| n.states.iter().any(|x| x == s);
    role.is_none_or(|r| n.role.to_lowercase() == r)
        && name.is_none_or(|w| n.name.to_lowercase().contains(w))
        && (!q.interactive || interactive(n))
        && (!q.visible || (has("showing") && n.rect.is_some()))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn states_read_both_words() {
        let v = V::Array(vec![V::U32((1 << 8) | (1 << 25)), V::U32(1 << (41 - 32))]);
        assert_eq!(state_names(Some(&v)), ["enabled", "showing", "checkable"]);
    }

    #[test]
    fn boxes_clip_to_the_screen() {
        let ext = |x, y, w, h| V::Struct(vec![V::I32(x), V::I32(y), V::I32(w), V::I32(h)]);
        assert_eq!(
            clip(Some(&ext(-10, 5, 30, 10)), (100, 50)),
            Some(Rect {
                x: 0,
                y: 5,
                width: 20,
                height: 10
            })
        );
        assert_eq!(clip(Some(&ext(200, 5, 30, 10)), (100, 50)), None);
        assert_eq!(clip(Some(&ext(0, 0, 0, 10)), (100, 50)), None);
    }

    #[test]
    fn node_ids_are_checked_before_they_reach_the_bus() {
        assert_eq!(
            parse_id(":1.22|/org/a11y/atspi/accessible/5").unwrap(),
            (":1.22".into(), "/org/a11y/atspi/accessible/5".into())
        );
        for bad in ["", "x|/a", ":1.2|a", ":1.2|/a b", ":1.2", "org.x|/a"] {
            assert!(parse_id(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn filters_all_have_to_match() {
        let n = A11yNode {
            id: ":1.1|/a".into(),
            depth: 3,
            role: "push button".into(),
            name: "Pay now".into(),
            description: String::new(),
            states: vec!["showing".into(), "focusable".into()],
            rect: Some(Rect {
                x: 1,
                y: 1,
                width: 5,
                height: 5,
            }),
            actions: vec!["click".into()],
            app: "Chromium".into(),
        };
        let q = A11yQuery {
            interactive: true,
            visible: true,
            ..Default::default()
        };
        assert!(matches(&n, &q, Some("push button"), Some("pay")));
        assert!(!matches(&n, &q, Some("link"), None));
        assert!(!matches(&n, &q, None, Some("cancel")));
        let hidden = A11yNode {
            rect: None,
            ..n.clone()
        };
        assert!(!matches(&hidden, &q, None, None));
        let panel = A11yNode {
            role: "panel".into(),
            states: vec!["showing".into()],
            actions: vec![],
            ..n.clone()
        };
        assert!(!matches(&panel, &q, None, None), "nothing to act on");
        let link = A11yNode {
            role: "link".into(),
            ..panel.clone()
        };
        assert!(matches(&link, &q, None, None), "a link, focusable or not");
    }
}
