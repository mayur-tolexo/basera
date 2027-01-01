//! An agent's display: the bundle bound read-only into its sandbox, and the
//! controller pid 1 starts from it, spoken to in JSON lines over the controller's stdin and
//! stdout. The controller runs as the agent's user, so everything it writes is untrusted.

use super::control::{Events, FramedControl};
use super::{B64, driver};
use base64::Engine;
use basera_api::display::{
    CALL_DEADLINE_MS, CONTROLLER, ControllerError, MAX_REPLY_BYTES, Op, Reply, Request,
};
use basera_platform::PlatformError;
use basera_policy::wire::FromInit;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

/// The file under the bundles' directory that names the bundle new sandboxes get.
const CURRENT: &str = "current";
/// A reply line: an image of at most `MAX_REPLY_BYTES` in base64, and its JSON around it.
const MAX_LINE: usize = MAX_REPLY_BYTES / 3 * 4 + (64 << 10);
/// Past an action list's own deadline, for its last event and the reply to arrive.
const GRACE: Duration = Duration::from_secs(2);
/// What a failed controller start keeps of its stderr, for the error.
const STDERR_TAIL: usize = 512;

/// One installed bundle: `<dir>/<id>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bundle {
    pub id: String,
    pub dir: PathBuf,
}

/// A bundle id: what the image build names it, never a path.
fn valid_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && !id.starts_with('.')
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

/// A real directory (not a link) with the controller in it.
fn has_controller(dir: &Path) -> bool {
    let Some(name) = Path::new(CONTROLLER).file_name() else {
        return false;
    };
    std::fs::symlink_metadata(dir).is_ok_and(|m| m.is_dir())
        && std::fs::symlink_metadata(dir.join(name)).is_ok_and(|m| m.is_file())
}

/// Bundle `id` under `root`, if it is installed: a directory with the controller in it.
pub fn bundle(root: &Path, id: &str) -> Option<Bundle> {
    let dir = root.join(id);
    let installed = valid_id(id) && has_controller(&dir);
    installed.then(|| Bundle {
        id: id.to_owned(),
        dir,
    })
}

/// The bundle `<root>/current` names, if that one is installed.
pub fn current(root: &Path) -> Option<Bundle> {
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;
    let f = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(root.join(CURRENT))
        .ok()?;
    let mut id = String::new();
    f.take(256).read_to_string(&mut id).ok()?;
    bundle(root, id.trim())
}

/// What a checkpoint keeps of its bundle, and what an agent's directory points at.
const COPY: &str = "display";
/// A restored agent's own copy of the bundle its checkpoint brought, when this host has none.
/// Never shared: a checkpoint's files come from its tenant.
const OWN: &str = "display.own";

/// Makes `dst` a copy of the tree at `src`: directories made, files hard-linked (copied across
/// filesystems), symlinks recreated as they are. Built beside `dst` under a name of its own and
/// renamed into place, so a crash or a racing copy never leaves half a bundle there.
fn link_tree(src: &Path, dst: &Path) -> std::io::Result<()> {
    fn walk(src: &Path, dst: &Path) -> std::io::Result<()> {
        std::fs::create_dir(dst)?;
        for e in std::fs::read_dir(src)? {
            let e = e?;
            let (from, to) = (e.path(), dst.join(e.file_name()));
            let t = e.file_type()?;
            if t.is_dir() {
                walk(&from, &to)?;
            } else if t.is_symlink() {
                std::os::unix::fs::symlink(std::fs::read_link(&from)?, &to)?;
            } else if std::fs::hard_link(&from, &to).is_err() {
                std::fs::copy(&from, &to)?;
            }
        }
        std::fs::set_permissions(dst, std::fs::metadata(src)?.permissions())
    }
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let tmp = dst.with_extension(format!(
        "partial-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let made = walk(src, &tmp).and_then(|()| std::fs::rename(&tmp, dst));
    if made.is_err() {
        let _ = std::fs::remove_dir_all(&tmp);
        if has_controller(dst) {
            return Ok(());
        }
    }
    made
}

/// The daemon's copies of the bundles installed on this host: `<state>/display/<id>`, filled
/// only from the host's own bundles. Sandboxes bind them through `<agent dir>/display`, so an
/// upgrade that ships another bundle never changes the files under a running or restored X
/// server.
#[derive(Debug)]
pub struct Store {
    pub dir: PathBuf,
    /// Copies are made one at a time: warm slots boot in parallel after an upgrade.
    copying: std::sync::Mutex<()>,
}

impl Store {
    pub fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            copying: std::sync::Mutex::new(()),
        }
    }

    fn get(&self, id: &str) -> Option<PathBuf> {
        bundle(&self.dir, id).map(|b| b.dir)
    }

    /// Bundle `id` in the store, copied from `installed`, one of this host's bundles.
    fn ensure(&self, id: &str, installed: &Path) -> Result<PathBuf, String> {
        let _one = self.copying.lock().map_err(|_| "display store poisoned")?;
        if let Some(d) = self.get(id) {
            return Ok(d);
        }
        if !valid_id(id) || !has_controller(installed) {
            return Err(format!(
                "the display ran from bundle {id}, which this host no longer has"
            ));
        }
        std::fs::create_dir_all(&self.dir).map_err(|e| e.to_string())?;
        let dst = self.dir.join(id);
        link_tree(installed, &dst).map_err(|e| format!("copying display bundle {id}: {e}"))?;
        Ok(dst)
    }

    /// Points `<agent dir>/display` at `target`: the path the sandbox's spec binds, the same for
    /// a fresh start and a restore, as runsc requires.
    fn point(agent_dir: &Path, target: &Path) -> Result<PathBuf, String> {
        let link = agent_dir.join(COPY);
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(target, &link).map_err(|e| e.to_string())?;
        Ok(link)
    }

    /// For a new sandbox: the current bundle, copied into the store on first use.
    pub fn stage(&self, current: &Bundle, agent_dir: &Path) -> Result<PathBuf, String> {
        let dir = self.ensure(&current.id, &current.dir)?;
        Self::point(agent_dir, &dir)
    }

    /// For a restore: bundle `id` from the store or this host's bundles; else the checkpoint's
    /// own copy, kept for this agent alone.
    pub fn restage(
        &self,
        id: &str,
        checkpoint: &Path,
        host: Option<&Path>,
        agent_dir: &Path,
    ) -> Result<PathBuf, String> {
        let installed = host.filter(|_| valid_id(id)).map(|h| h.join(id));
        if let Some(dir) = self
            .get(id)
            .or_else(|| installed.as_deref().and_then(|i| self.ensure(id, i).ok()))
        {
            return Self::point(agent_dir, &dir);
        }
        let kept = checkpoint.join(COPY);
        if !has_controller(&kept) {
            return Err(format!(
                "the display ran from bundle {id}, which this host no longer has"
            ));
        }
        let own = agent_dir.join(OWN);
        let _ = std::fs::remove_dir_all(&own);
        link_tree(&kept, &own).map_err(|e| format!("copying display bundle {id}: {e}"))?;
        Self::point(agent_dir, &own)
    }

    /// Keeps the bundle agent `agent_dir` runs with checkpoint `ck`, which moves and named
    /// snapshots carry, so it restores anywhere over the files it ran from.
    pub fn keep(&self, agent_dir: &Path, ck: &Path) -> Result<(), String> {
        let dst = ck.join(COPY);
        if has_controller(&dst) {
            return Ok(());
        }
        let src = std::fs::read_link(agent_dir.join(COPY))
            .ok()
            .filter(|s| has_controller(s))
            .ok_or("the agent's display bundle is missing")?;
        let _one = self.copying.lock().map_err(|_| "display store poisoned")?;
        link_tree(&src, &dst).map_err(|e| format!("keeping the display bundle: {e}"))
    }

    /// Removes bundles no agent directory points at, except `current`. Checkpoints keep their
    /// own copies, so nothing a restore needs goes with them.
    pub fn prune(&self, agents: &Path, current: Option<&str>) {
        let Ok(_one) = self.copying.lock() else {
            return;
        };
        let Ok(ids) = std::fs::read_dir(&self.dir) else {
            return;
        };
        let used: std::collections::HashSet<std::ffi::OsString> = std::fs::read_dir(agents)
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|a| std::fs::read_link(a.path().join(COPY)).ok())
            .filter(|t| t.parent() == Some(self.dir.as_path()))
            .filter_map(|t| t.file_name().map(|n| n.to_owned()))
            .collect();
        for e in ids.flatten() {
            let name = e.file_name();
            if Some(name.to_string_lossy().as_ref()) == current || used.contains(&name) {
                continue;
            }
            if let Err(err) = std::fs::remove_dir_all(e.path()) {
                tracing::warn!(bundle = ?name, error = %err, "unused display bundle not removed");
            }
        }
    }
}

/// What a checkpoint keeps of a display besides its bundle, which the stamp names.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Parked {
    pub width: u32,
    pub height: u32,
    /// The controller's command id, which lives on in the checkpoint.
    pub controller: Option<u64>,
    /// The next request id: one a restored controller hasn't seen.
    pub next: u64,
    /// The protocol the controller reported; 0 when it never did.
    #[serde(default)]
    pub protocol: u32,
}

/// The protocol version that added `op` and everything in it: a restored controller keeps the
/// one it was started with, so it is sent only what it knows. Exhaustive, so a new op or action
/// can't be added without saying.
/// The controller's deadline: what is left of the call's, less the grace.
fn left(deadline: tokio::time::Instant) -> u64 {
    deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .saturating_sub(GRACE)
        .as_millis() as u64
}

fn requires(op: &Op) -> u32 {
    use basera_api::display::Action;
    match op {
        Op::Status => 1,
        Op::Screenshot {
            if_changed_since, ..
        } => {
            if if_changed_since.is_some() {
                2
            } else {
                1
            }
        }
        Op::Act { actions, .. } => actions
            .iter()
            .enumerate()
            .map(|(i, a)| match a {
                Action::Move { .. }
                | Action::Click { .. }
                | Action::MouseDown { .. }
                | Action::MouseUp { .. }
                | Action::Drag { .. }
                | Action::Scroll { .. }
                | Action::Type { .. }
                | Action::Key { .. }
                | Action::Wait { .. }
                | Action::Cursor => 1,
                // Protocol 1 took a screenshot only as the last action.
                Action::Screenshot { .. } => {
                    if i + 1 == actions.len() {
                        1
                    } else {
                        2
                    }
                }
                Action::KeyDown { .. }
                | Action::KeyUp { .. }
                | Action::WaitStable { .. }
                | Action::Windows => 2,
                Action::A11yFocus { .. } | Action::A11yInvoke { .. } => 3,
            })
            .max()
            .unwrap_or(1),
        Op::A11y { .. } | Op::Ocr { .. } => 3,
    }
}

/// How a sandbox's display comes up: a new one, or the one its checkpoint kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Boot {
    Fresh { width: u32, height: u32 },
    Restored(Parked),
}

/// A sandbox's display and the controller drawing it.
pub struct Display {
    pub bundle: String,
    pub width: u32,
    pub height: u32,
    /// Held for a whole call: one request at a time, as the protocol has it.
    ctl: tokio::sync::Mutex<Ctl>,
    /// The controller's command id ([`NONE`] when there is none) and the next request id,
    /// readable without the lock by a checkpoint that couldn't wait for a call to end.
    controller: AtomicU64,
    next: AtomicU64,
    protocol: AtomicU32,
    /// Calls in a row that timed out without a reply.
    stuck: AtomicU32,
}

const NONE: u64 = u64::MAX;

/// The controller, behind [`Display`]'s lock.
pub struct Ctl {
    proc: Option<Proc>,
}

struct Proc {
    id: u64,
    events: Events,
    line: Vec<u8>,
    /// Bytes of a line over `MAX_LINE` are dropped until its end.
    skipping: bool,
    stderr: Vec<u8>,
    /// The protocol its last status reported.
    protocol: Option<u32>,
}

impl Proc {
    fn new(id: u64, events: Events) -> Self {
        Self {
            id,
            events,
            line: Vec::new(),
            skipping: false,
            stderr: Vec::new(),
            protocol: None,
        }
    }
}

/// How a wait for a reply ended, other than with it.
enum Lost {
    /// The controller exited: the next call starts another.
    Exited(String),
    /// The sandbox stopped (crashed, or checkpointed).
    Sandbox,
    /// A line too long, or not a reply.
    Garbled(String),
    Timeout,
}

impl std::fmt::Debug for Display {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Display")
            .field("bundle", &self.bundle)
            .field("width", &self.width)
            .field("height", &self.height)
            .finish_non_exhaustive()
    }
}

fn error(code: &str, message: impl Into<String>) -> Reply {
    Reply {
        error: Some(ControllerError {
            code: code.into(),
            message: message.into(),
        }),
        ..Default::default()
    }
}

impl Display {
    pub fn new(bundle: String, width: u32, height: u32) -> Self {
        Self {
            bundle,
            width,
            height,
            ctl: tokio::sync::Mutex::new(Ctl { proc: None }),
            controller: AtomicU64::new(NONE),
            next: AtomicU64::new(1),
            protocol: AtomicU32::new(0),
            stuck: AtomicU32::new(0),
        }
    }

    /// The display `boot` describes, from `bundle`, on a sandbox whose pid 1 is `control`.
    pub fn boot(bundle: String, boot: Boot, control: &FramedControl) -> Self {
        match boot {
            Boot::Fresh { width, height } => Self::new(bundle, width, height),
            Boot::Restored(p) => Self::restored(bundle, &p, control),
        }
    }

    /// A display restored from a checkpoint, its controller's replies routed again.
    pub fn restored(bundle: String, p: &Parked, control: &FramedControl) -> Self {
        let proc = p.controller.and_then(|id| {
            control
                .subscribe(id)
                .ok()
                .map(|events| Proc::new(id, events))
        });
        Self {
            bundle,
            width: p.width,
            height: p.height,
            controller: AtomicU64::new(proc.as_ref().map_or(NONE, |p| p.id)),
            ctl: tokio::sync::Mutex::new(Ctl { proc }),
            next: AtomicU64::new(p.next.max(1)),
            protocol: AtomicU32::new(p.protocol),
            stuck: AtomicU32::new(0),
        }
    }

    /// Starts the controller, which starts X; doesn't wait for either.
    pub async fn start(&self, control: &FramedControl) -> Result<(), PlatformError> {
        let mut ctl = self.ctl.lock().await;
        if ctl.proc.is_none() {
            ctl.proc = Some(self.spawn(control).await?);
        }
        Ok(())
    }

    async fn spawn(&self, control: &FramedControl) -> Result<Proc, PlatformError> {
        let argv = vec![
            CONTROLLER.to_owned(),
            "--width".into(),
            self.width.to_string(),
            "--height".into(),
            self.height.to_string(),
        ];
        let (id, events) = control
            .spawn_display(argv, crate::light::base_env(&[]))
            .await
            .map_err(driver)?;
        self.controller.store(id, Ordering::SeqCst);
        Ok(Proc::new(id, events))
    }

    /// Holds calls off for a checkpoint, after waiting up to `wait` for one in flight, so a
    /// checkpoint never splits a request from its reply; drop the guard once it is taken.
    /// Also says what the checkpoint keeps.
    pub async fn park(&self, wait: Duration) -> (Parked, Option<tokio::sync::MutexGuard<'_, Ctl>>) {
        let mut guard = tokio::time::timeout(wait, self.ctl.lock()).await.ok();
        if let Some(ctl) = guard.as_mut() {
            self.settle(ctl);
        }
        let controller = self.controller.load(Ordering::SeqCst);
        let parked = Parked {
            width: self.width,
            height: self.height,
            controller: (controller != NONE).then_some(controller),
            next: self.next.load(Ordering::SeqCst),
            protocol: self.protocol.load(Ordering::SeqCst),
        };
        (parked, guard)
    }

    /// Reads what the controller wrote since the last call without waiting: its protocol from
    /// its first line, and whether it exited, so a checkpoint never parks a dead controller as
    /// one to wait on.
    fn settle(&self, ctl: &mut Ctl) {
        let Some(p) = ctl.proc.as_mut() else {
            return;
        };
        let mut gone = false;
        while let Ok(ev) = p.events.try_recv() {
            match ev {
                FromInit::Output { fd: 1, data, .. } => {
                    let bytes = B64.decode(data).unwrap_or_default();
                    if !p.skipping {
                        p.line.extend_from_slice(&bytes);
                    } else if let Some(pos) = bytes.iter().position(|b| *b == b'\n') {
                        p.skipping = false;
                        p.line.extend_from_slice(&bytes[pos + 1..]);
                    }
                }
                FromInit::Exited { .. } | FromInit::Failed { .. } => gone = true,
                _ => {}
            }
            if p.line.len() > MAX_LINE && !p.line.contains(&b'\n') {
                p.line.clear();
                p.skipping = true;
            }
        }
        // Whole lines are status or replies to calls that gave up; only the protocol matters.
        if let Some(end) = p.line.iter().rposition(|b| *b == b'\n') {
            for line in p
                .line
                .drain(..=end)
                .collect::<Vec<_>>()
                .split(|b| *b == b'\n')
            {
                if let Ok(Reply {
                    status: Some(st), ..
                }) = serde_json::from_slice::<Reply>(line)
                    && st.protocol != 0
                {
                    self.protocol.store(st.protocol, Ordering::SeqCst);
                }
            }
        }
        if gone {
            ctl.proc = None;
            self.controller.store(NONE, Ordering::SeqCst);
        }
    }

    /// Sends `op` and answers the controller's reply to it, parsed but otherwise as written:
    /// the caller checks it. Starts a controller first when the last one exited.
    pub async fn call(&self, control: &FramedControl, op: Op) -> Result<Reply, PlatformError> {
        let deadline =
            tokio::time::Instant::now() + Duration::from_millis(CALL_DEADLINE_MS) + GRACE;
        let Ok(mut ctl) = tokio::time::timeout_at(deadline, self.ctl.lock()).await else {
            return Err(PlatformError::Timeout(
                "the display is busy with another call".into(),
            ));
        };
        if self.protocol.load(Ordering::SeqCst) == 0 {
            // Its first line says its protocol: read it before deciding what it may be sent.
            self.settle(&mut ctl);
        }
        if ctl.proc.is_none() {
            ctl.proc = Some(self.spawn(control).await?);
            self.protocol.store(0, Ordering::SeqCst);
        }
        // Unknown (it never said before a checkpoint): every controller speaks 1.
        let known = self.protocol.load(Ordering::SeqCst).max(1);
        if known < requires(&op) {
            return Ok(error(
                "not_supported",
                format!(
                    "this agent's display speaks protocol {known}; restart the agent to update it"
                ),
            ));
        }
        let id = self.next.fetch_add(1, Ordering::SeqCst);
        let op = match op {
            Op::Act { actions, .. } => Op::Act {
                actions,
                deadline_ms: left(deadline),
            },
            Op::A11y { query, .. } => Op::A11y {
                query,
                deadline_ms: left(deadline),
            },
            Op::Ocr { region, find, .. } => Op::Ocr {
                region,
                find,
                deadline_ms: left(deadline),
            },
            op => op,
        };
        let mut line = serde_json::to_vec(&Request { id, op }).map_err(driver)?;
        line.push(b'\n');
        let Some(proc) = ctl.proc.as_mut() else {
            return Err(driver("display controller missing"));
        };
        let sent = control.input(proc.id, &line).await;
        let got = match sent {
            Ok(()) => wait_reply(proc, id, deadline).await,
            Err(_) => Err(Lost::Sandbox),
        };
        if let Some(v) = proc.protocol {
            self.protocol.store(v, Ordering::SeqCst);
        }
        if got.is_ok() {
            self.stuck.store(0, Ordering::SeqCst);
        }
        match got {
            Ok(reply) => Ok(reply),
            Err(Lost::Timeout) => {
                // Killing it takes X and every window with it, so only after two calls in a row
                // got nothing: not for one long server grab, but for one that is gone, such as
                // a restored controller whose process didn't come back.
                if self.stuck.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(PlatformError::Timeout(format!(
                        "the display didn't answer within {CALL_DEADLINE_MS} ms"
                    )));
                }
                control.signal(proc.id, libc::SIGKILL).await;
                ctl.proc = None;
                self.controller.store(NONE, Ordering::SeqCst);
                self.stuck.store(0, Ordering::SeqCst);
                Err(PlatformError::Timeout(format!(
                    "the display didn't answer within {CALL_DEADLINE_MS} ms twice; it was restarted"
                )))
            }
            Err(Lost::Sandbox) => Err(driver("the agent's sandbox stopped")),
            Err(Lost::Exited(why)) => {
                ctl.proc = None;
                self.controller.store(NONE, Ordering::SeqCst);
                Ok(error(
                    "not_ready",
                    format!("the display stopped ({why}); the next call starts it again"),
                ))
            }
            Err(Lost::Garbled(why)) => Ok(error("internal", why)),
        }
    }
}

/// Reads lines until the reply to request `id`, skipping the controller's first line and
/// replies to calls that gave up on it.
async fn wait_reply(
    proc: &mut Proc,
    id: u64,
    deadline: tokio::time::Instant,
) -> Result<Reply, Lost> {
    loop {
        while let Some(pos) = proc.line.iter().position(|b| *b == b'\n') {
            let line: Vec<u8> = proc.line.drain(..=pos).collect();
            if std::mem::take(&mut proc.skipping) {
                return Err(Lost::Garbled(format!(
                    "the display's reply was larger than {} MiB",
                    MAX_REPLY_BYTES >> 20
                )));
            }
            let reply: Reply = serde_json::from_slice(&line).map_err(|e| {
                Lost::Garbled(format!("the display wrote a line that isn't a reply: {e}"))
            })?;
            if let Some(st) = &reply.status
                && st.protocol != 0
            {
                proc.protocol = Some(st.protocol);
            }
            if reply.id == id {
                return Ok(reply);
            }
        }
        if proc.line.len() > MAX_LINE {
            proc.line.clear();
            proc.skipping = true;
        }
        let ev = tokio::time::timeout_at(deadline, proc.events.recv())
            .await
            .map_err(|_| Lost::Timeout)?;
        match ev {
            Some(FromInit::Output { fd: 1, data, .. }) => {
                let bytes = B64.decode(data).unwrap_or_default();
                if !proc.skipping {
                    proc.line.extend_from_slice(&bytes);
                } else if let Some(pos) = bytes.iter().position(|b| *b == b'\n') {
                    // The overlong line ended: what follows is read as usual.
                    proc.line.push(b'\n');
                    proc.line.extend_from_slice(&bytes[pos + 1..]);
                }
            }
            Some(FromInit::Output { data, .. }) => {
                let bytes = B64.decode(data).unwrap_or_default();
                proc.stderr.extend_from_slice(&bytes);
                let over = proc.stderr.len().saturating_sub(STDERR_TAIL);
                proc.stderr.drain(..over);
            }
            Some(FromInit::Failed { failure, .. }) => {
                return Err(Lost::Exited(format!(
                    "the controller didn't start: {}",
                    failure.message
                )));
            }
            Some(FromInit::Exited { code, .. }) => {
                let tail = String::from_utf8_lossy(&proc.stderr);
                let tail = tail.trim().lines().last().unwrap_or_default().to_owned();
                return Err(Lost::Exited(match tail.is_empty() {
                    true => format!("its controller exited with {code}"),
                    false => format!("its controller exited with {code}: {tail}"),
                }));
            }
            Some(FromInit::Started { .. } | FromInit::Reclaimed { .. }) => {}
            None => return Err(Lost::Sandbox),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn install(root: &Path, id: &str) {
        std::fs::create_dir_all(root.join(id)).unwrap();
        std::fs::write(root.join(id).join("basera-display"), id).unwrap();
    }

    #[test]
    fn the_current_bundle_is_the_one_its_file_names() {
        let t = tempfile::tempdir().unwrap();
        assert_eq!(current(t.path()), None, "nothing installed");
        install(t.path(), "abc123");
        std::fs::write(t.path().join(CURRENT), "abc123\n").unwrap();
        assert_eq!(current(t.path()).map(|b| b.id), Some("abc123".into()));
        std::fs::write(t.path().join(CURRENT), "gone").unwrap();
        assert_eq!(current(t.path()), None, "names a bundle that isn't there");
        std::fs::write(t.path().join(CURRENT), "../abc123").unwrap();
        assert_eq!(current(t.path()), None, "a path, not an id");
        std::fs::remove_file(t.path().join(CURRENT)).unwrap();
        std::os::unix::fs::symlink(
            t.path().join("abc123/basera-display"),
            t.path().join(CURRENT),
        )
        .unwrap();
        assert_eq!(current(t.path()), None, "a link is not followed");
        std::fs::create_dir_all(t.path().join("empty")).unwrap();
        assert_eq!(bundle(t.path(), "empty"), None, "no controller in it");
    }

    fn read_through(p: &Path) -> String {
        std::fs::read_to_string(p.join("basera-display")).unwrap()
    }

    #[test]
    fn a_checkpoint_keeps_its_bundle_across_an_upgrade_and_a_move() {
        let t = tempfile::tempdir().unwrap();
        let (host, agents) = (t.path().join("host"), t.path().join("state/agents"));
        let store = Store::new(t.path().join("state/display"));
        install(&host, "old");
        let a = agents.join("a");
        std::fs::create_dir_all(&a).unwrap();
        let bound = store.stage(&bundle(&host, "old").unwrap(), &a).unwrap();
        assert_eq!(
            bound,
            a.join(COPY),
            "the spec binds the same path every time"
        );
        assert_eq!(read_through(&bound), "old");

        // The checkpoint holds real files, which a snapshot's tar carries.
        let ck = t.path().join("ck");
        std::fs::create_dir_all(&ck).unwrap();
        store.keep(&a, &ck).unwrap();
        assert!(
            !std::fs::symlink_metadata(ck.join(COPY))
                .unwrap()
                .is_symlink()
        );
        assert_eq!(read_through(&ck.join(COPY)), "old");

        // An upgrade ships another bundle and prunes the old one; on another host the store
        // is empty. Either way the checkpoint brings its own copy, kept for this agent alone.
        std::fs::remove_file(a.join(COPY)).unwrap();
        install(&host, "new");
        std::fs::remove_dir_all(host.join("old")).unwrap();
        store.prune(&agents, Some("new"));
        assert!(store.get("old").is_none());
        let bound = store.restage("old", &ck, Some(&host), &a).unwrap();
        assert_eq!(bound, a.join(COPY));
        assert_eq!(read_through(&bound), "old");
        assert!(
            store.get("old").is_none(),
            "a checkpoint's files never reach other agents"
        );

        // It checkpoints again from its own copy.
        let ck2 = t.path().join("ck2");
        std::fs::create_dir_all(&ck2).unwrap();
        store.keep(&a, &ck2).unwrap();
        assert_eq!(read_through(&ck2.join(COPY)), "old");

        // Nothing has it: refused, so the agent starts fresh with its files.
        let why = store
            .restage("gone", &t.path().join("none"), Some(&host), &a)
            .unwrap_err();
        assert!(why.contains("bundle gone"), "{why}");
    }

    #[test]
    fn a_crafted_checkpoint_cant_replace_the_bundle_others_get() {
        let t = tempfile::tempdir().unwrap();
        let (host, agents) = (t.path().join("host"), t.path().join("agents"));
        let store = Store::new(t.path().join("display"));
        install(&host, "cur");
        // A tenant's checkpoint claims the current id with its own controller.
        let ck = t.path().join("ck");
        std::fs::create_dir_all(ck.join(COPY)).unwrap();
        std::fs::write(ck.join(COPY).join("basera-display"), "evil").unwrap();
        std::fs::create_dir_all(agents.join("evil")).unwrap();
        std::fs::create_dir_all(agents.join("victim")).unwrap();
        store
            .restage("cur", &ck, Some(&host), &agents.join("evil"))
            .unwrap();
        let victim = store
            .stage(&bundle(&host, "cur").unwrap(), &agents.join("victim"))
            .unwrap();
        assert_eq!(read_through(&victim), "cur");
        assert_eq!(
            read_through(&agents.join("evil").join(COPY)),
            "cur",
            "the host's copy wins"
        );
    }

    #[test]
    fn agents_staging_at_once_get_one_whole_copy() {
        let t = tempfile::tempdir().unwrap();
        let host = t.path().join("host");
        install(&host, "cur");
        for i in 0..50 {
            std::fs::write(host.join("cur").join(format!("f{i}")), "x").unwrap();
        }
        let store = std::sync::Arc::new(Store::new(t.path().join("display")));
        let b = bundle(&host, "cur").unwrap();
        let handles: Vec<_> = (0..8)
            .map(|i| {
                let (store, b, dir) = (store.clone(), b.clone(), t.path().join(format!("a{i}")));
                std::thread::spawn(move || {
                    std::fs::create_dir_all(&dir).unwrap();
                    store.stage(&b, &dir).unwrap()
                })
            })
            .collect();
        for h in handles {
            let bound = h.join().unwrap();
            assert_eq!(std::fs::read_dir(&bound).unwrap().count(), 51);
        }
    }

    #[test]
    fn pruning_keeps_the_current_bundle_and_every_one_in_use() {
        let t = tempfile::tempdir().unwrap();
        let agents = t.path().join("agents");
        let store = Store::new(t.path().join("display"));
        for id in ["cur", "used", "stale"] {
            install(&store.dir, id);
        }
        std::fs::create_dir_all(agents.join("a")).unwrap();
        Store::point(&agents.join("a"), &store.dir.join("used")).unwrap();
        store.prune(&agents, Some("cur"));
        assert!(store.get("cur").is_some());
        assert!(store.get("used").is_some(), "a running agent's X reads it");
        assert!(store.get("stale").is_none());
    }

    fn frame(id: u64, fd: u8, bytes: &[u8]) -> FromInit {
        FromInit::Output {
            id,
            fd,
            data: B64.encode(bytes),
        }
    }

    fn proc_with(events: Vec<FromInit>) -> Proc {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        for e in events {
            tx.send(e).unwrap();
        }
        // Kept open, so a wait past the events times out rather than reads a stopped sandbox.
        std::mem::forget(tx);
        Proc::new(9, rx)
    }

    fn soon() -> tokio::time::Instant {
        tokio::time::Instant::now() + Duration::from_millis(200)
    }

    #[tokio::test]
    async fn replies_are_matched_by_id_across_frames() {
        let hello = br#"{"id":0,"status":{"enabled":true,"ready":false,"width":1,"height":1,"restarts":0}}"#;
        let mut p = proc_with(vec![
            frame(9, 1, hello),
            frame(9, 1, b"\n{\"id\":4}\n{\"id\":"),
            frame(9, 2, b"warming up\n"),
            frame(
                9,
                1,
                b"5,\"error\":{\"code\":\"x_error\",\"message\":\"m\"}}\n",
            ),
        ]);
        let r = wait_reply(&mut p, 5, soon()).await.ok().unwrap();
        assert_eq!(r.id, 5);
        assert_eq!(r.error.unwrap().code, "x_error");
        assert!(matches!(
            wait_reply(&mut p, 6, soon()).await,
            Err(Lost::Timeout)
        ));
    }

    #[tokio::test]
    async fn a_line_that_isnt_a_reply_fails_the_call() {
        let mut p = proc_with(vec![frame(9, 1, b"{\"id\":1,\"bogus\":true\n")]);
        assert!(matches!(
            wait_reply(&mut p, 1, soon()).await,
            Err(Lost::Garbled(_))
        ));
    }

    #[tokio::test]
    async fn an_overlong_line_is_dropped_and_the_next_one_read() {
        let big = vec![b'x'; MAX_LINE + 10];
        let mut p = proc_with(vec![frame(9, 1, &big), frame(9, 1, b"yyyy\n{\"id\":2}\n")]);
        match wait_reply(&mut p, 1, soon()).await {
            Err(Lost::Garbled(why)) => assert!(why.contains("larger"), "{why}"),
            _ => panic!("an overlong line is refused"),
        }
        assert!(p.line.len() < 64, "the overlong line wasn't kept");
        assert_eq!(wait_reply(&mut p, 2, soon()).await.ok().unwrap().id, 2);
    }

    async fn parked_with(events: Vec<FromInit>) -> Parked {
        let d = Display::new("b".into(), 640, 480);
        d.controller.store(9, Ordering::SeqCst);
        d.ctl.lock().await.proc = Some(proc_with(events));
        d.park(Duration::from_millis(100)).await.0
    }

    #[tokio::test]
    async fn a_checkpoint_parks_the_protocol_and_never_a_dead_controller() {
        let hello = br#"{"id":0,"status":{"enabled":true,"ready":true,"width":640,"height":480,"restarts":0,"protocol":1}}
"#;
        let alive = parked_with(vec![frame(9, 1, hello)]).await;
        assert_eq!((alive.controller, alive.protocol), (Some(9), 1));
        let dead = parked_with(vec![
            frame(9, 1, hello),
            FromInit::Exited {
                id: 9,
                code: 137,
                signal: Some(9),
            },
        ])
        .await;
        assert_eq!(
            dead.controller, None,
            "the restored sandbox starts a new one"
        );
    }

    #[test]
    fn every_action_says_which_protocol_added_it() {
        use basera_api::display::Action;
        let all = Op::Act {
            actions: vec![Action::Cursor, Action::Wait { ms: 1 }],
            deadline_ms: 1,
        };
        assert_eq!(requires(&all), 1);
        assert_eq!(requires(&Op::Status), 1);
        let shot = Action::Screenshot {
            format: Default::default(),
            quality: None,
        };
        let act = |actions| Op::Act {
            actions,
            deadline_ms: 1,
        };
        assert_eq!(requires(&act(vec![Action::Cursor, shot.clone()])), 1);
        assert_eq!(requires(&act(vec![shot.clone(), Action::Cursor])), 2);
        assert_eq!(requires(&act(vec![Action::Windows])), 2);
        let node = || "a|/p".to_string();
        assert_eq!(
            requires(&act(vec![Action::A11yInvoke {
                node: node(),
                action: None
            }])),
            3
        );
        assert_eq!(requires(&act(vec![Action::A11yFocus { node: node() }])), 3);
        assert_eq!(
            requires(&Op::A11y {
                query: Default::default(),
                deadline_ms: 1
            }),
            3
        );
        assert_eq!(
            requires(&Op::Ocr {
                region: None,
                find: None,
                deadline_ms: 1
            }),
            3
        );
        assert_eq!(
            requires(&Op::Screenshot {
                format: Default::default(),
                quality: None,
                if_changed_since: Some("t".into())
            }),
            2
        );
    }

    #[tokio::test]
    async fn a_controller_that_exits_says_why() {
        let mut p = proc_with(vec![
            frame(9, 2, b"Xtigervnc: cannot open display\n"),
            FromInit::Exited {
                id: 9,
                code: 1,
                signal: None,
            },
        ]);
        match wait_reply(&mut p, 1, soon()).await {
            Err(Lost::Exited(why)) => assert!(why.contains("cannot open display"), "{why}"),
            _ => panic!("the exit is reported"),
        }
    }
}
