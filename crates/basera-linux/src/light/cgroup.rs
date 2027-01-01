//! Per-agent cgroup v2 leaves under the subtree delegated to the daemon.

use basera_platform::{Resized, ResourceLimits, SandboxStats};
use std::collections::{HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

pub struct Cgroups {
    /// The cgroup2 mount, which paths given to runsc are relative to.
    mount: PathBuf,
    root: PathBuf,
    controllers: Vec<String>,
    /// Leaves whose largest process Basera killed for staying over their memory.
    memory_kills: Mutex<HashSet<PathBuf>>,
    /// Asks a leaf's sandbox to free memory itself; answers whether it asked.
    reclaimer: Mutex<Option<Reclaimer>>,
    /// What each leaf's sandbox answered: whether it killed something.
    answers: Mutex<HashMap<PathBuf, bool>>,
}

// By hand: the reclaimer is a closure.
impl std::fmt::Debug for Cgroups {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cgroups")
            .field("mount", &self.mount)
            .field("root", &self.root)
            .field("controllers", &self.controllers)
            .finish_non_exhaustive()
    }
}

/// Starts a reclaim in the sandbox of the leaf it is given, without waiting for it.
pub type Reclaimer = Arc<dyn Fn(&Path) -> bool + Send + Sync>;

/// How long a sandbox has after it freed memory before it is asked again, if still over.
const RECLAIM_GRACE: Duration = Duration::from_secs(1);
/// Times a sandbox is asked in one stay over the limit before Basera kills from outside.
const RECLAIM_TRIES: u32 = 3;
/// How long the watch waits for a sandbox's answer (its runtime gives up sooner).
const ANSWER_WAIT: Duration = Duration::from_secs(2);
/// How long a leaf three quarters of the way to `memory.max` may wait on its sandbox.
const CRITICAL_WAIT: Duration = Duration::from_millis(500);

/// How often leaves are checked against their memory.
const MEMORY_CHECK: Duration = Duration::from_millis(100);

/// Room between a leaf's `memory.high` (its limit) and `memory.max`: a quarter, at least 64 MiB.
/// The kernel's OOM killer must never run here, since systemd stops a whole unit (the daemon's
/// service, or a pod's container) when it kills anything in it; Basera kills first.
fn memory_margin(limit: u64) -> u64 {
    (limit / 4).max(64 << 20)
}

/// What a leaf holds that reclaim can't free: `memory.current` less its page cache. A big
/// write sits at `memory.high` while the kernel writes back and reclaims its cache, which is
/// no reason to kill. Shared memory stays counted: it holds a gVisor agent's own memory.
fn unreclaimable(current: u64, stat: &str) -> u64 {
    let field = |name: &str| {
        stat.lines()
            .find_map(|l| {
                l.strip_prefix(name)?
                    .strip_prefix(' ')?
                    .trim()
                    .parse::<u64>()
                    .ok()
            })
            .unwrap_or(0)
    };
    current.saturating_sub(field("file").saturating_sub(field("shmem")))
}

/// What a leaf over its limit gets: nothing yet, a request to its sandbox to kill its own largest
/// process (only that process dies), or a kill from outside (from a gVisor agent's host
/// processes, which may be its Sentry: then the whole sandbox dies).
#[derive(Debug, PartialEq, Eq)]
enum Act {
    Wait,
    Reclaim,
    Kill,
}

/// A request to a sandbox in one stay over the limit: the tries so far, the time since the last,
/// and its answer once given (whether it killed something).
type Asked = (u32, Duration, Option<bool>);

fn act(kill: bool, used: u64, high: u64, max: u64, asked: Option<Asked>) -> Act {
    if !kill {
        return Act::Wait;
    }
    // Close to memory.max the kernel's own OOM killer is next, and it must never run.
    // Saturating: mid-update a leaf's memory.high can pass its memory.max for a moment.
    let margin = max.saturating_sub(high);
    let critical = used >= high + margin / 4 * 3;
    let last_chance = used >= high + margin / 8 * 7;
    match asked {
        _ if last_chance => Act::Kill,
        None => Act::Reclaim,
        // Nothing to kill in there, or no answer: only a kill from outside frees it.
        Some((_, _, Some(false))) => Act::Kill,
        Some((_, since, None)) if since >= ANSWER_WAIT => Act::Kill,
        Some((_, since, _)) if critical && since >= CRITICAL_WAIT => Act::Kill,
        // One request at a time: an answer still coming may free enough.
        Some((_, _, None)) => Act::Wait,
        Some((_, since, Some(true))) if since < RECLAIM_GRACE => Act::Wait,
        Some((tries, _, Some(true))) if tries < RECLAIM_TRIES => Act::Reclaim,
        Some(_) => Act::Kill,
    }
}

/// One check of a leaf using `current` bytes against `high` and `max`, after `streak` checks
/// over `high` in a row: the new streak, and whether to kill. Reclaim brings a leaf that only
/// held cache back under `high`; one that stays over for half a second, or gets halfway to
/// `max`, is out of memory.
fn over_limit(streak: u32, current: u64, high: u64, max: u64) -> (u32, bool) {
    if current <= high {
        return (0, false);
    }
    let streak = streak + 1;
    (
        streak,
        streak >= 5 || current >= high + max.saturating_sub(high) / 2,
    )
}

/// The cgroup2 mount and the daemon's own cgroup under it.
fn own_cgroup_dir() -> Option<(PathBuf, PathBuf)> {
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
    let mount = mountinfo.lines().find_map(|line| {
        let (left, right) = line.split_once(" - ")?;
        (right.split_whitespace().next()? == "cgroup2")
            .then(|| left.split_whitespace().nth(4).map(PathBuf::from))
            .flatten()
    })?;
    let own = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let rel = own.lines().find_map(|l| l.strip_prefix("0::"))?;
    let dir = mount.join(rel.trim_start_matches('/'));
    Some((mount, dir))
}

/// Runs `f` up to `attempts` times while it fails with EBUSY.
fn retry_busy(
    attempts: u32,
    delay: Duration,
    mut f: impl FnMut() -> io::Result<()>,
) -> io::Result<()> {
    let mut left = attempts;
    loop {
        match f() {
            Err(e) if e.raw_os_error() == Some(libc::EBUSY) && left > 1 => {
                left -= 1;
                std::thread::sleep(delay);
            }
            r => return r,
        }
    }
}

impl Cgroups {
    /// Takes over the daemon's own cgroup: the daemon moves into a `daemon` leaf (cgroup v2
    /// forbids processes in a cgroup that delegates controllers), then cpu, memory and pids are
    /// enabled for agent leaves. Returns why not, if the host does not delegate.
    fn take_over() -> Result<Self, String> {
        let (mount, own) = own_cgroup_dir().ok_or("no cgroup v2 hierarchy")?;
        let daemon = own.join("daemon");
        std::fs::create_dir_all(&daemon).map_err(|e| format!("{}: {e}", daemon.display()))?;
        std::fs::write(daemon.join("cgroup.procs"), "0")
            .map_err(|e| format!("move into {}: {e}", daemon.display()))?;
        // Controllers can't be enabled for children while the cgroup itself holds processes,
        // and `basera up` from a shell shares its cgroup with that shell. Move the rest aside.
        let others = own.join("others");
        let move_aside = || -> io::Result<()> {
            let rest = std::fs::read_to_string(own.join("cgroup.procs")).unwrap_or_default();
            if !rest.trim().is_empty() {
                std::fs::create_dir_all(&others)?;
                for pid in rest.split_whitespace() {
                    // A process that exited meanwhile is fine; any other failure shows up below.
                    let _ = std::fs::write(others.join("cgroup.procs"), pid);
                }
            }
            Ok(())
        };
        let available = std::fs::read_to_string(own.join("cgroup.controllers")).unwrap_or_default();
        let wanted: Vec<String> = ["cpu", "memory", "pids"]
            .iter()
            .filter(|c| available.split_whitespace().any(|a| a == **c))
            .map(|c| c.to_string())
            .collect();
        let enable = wanted
            .iter()
            .map(|c| format!("+{c}"))
            .collect::<Vec<_>>()
            .join(" ");
        // In a pod, an exec probe can join our cgroup between the move and the write (EBUSY).
        retry_busy(10, Duration::from_millis(20), || {
            move_aside()?;
            if enable.is_empty() {
                return Ok(());
            }
            std::fs::write(own.join("cgroup.subtree_control"), &enable)
        })
        .map_err(|e| format!("enable {enable}: {e}"))?;
        Ok(Self {
            mount,
            root: own,
            controllers: wanted,
            memory_kills: Default::default(),
            reclaimer: Default::default(),
            answers: Default::default(),
        })
    }

    /// The daemon's cgroup, taken over once and shared by every runtime: a second take-over
    /// would nest the daemon inside its own `daemon` leaf.
    pub fn shared() -> Result<Arc<Self>, String> {
        static SHARED: OnceLock<Result<Arc<Cgroups>, String>> = OnceLock::new();
        SHARED
            .get_or_init(|| {
                let c = Arc::new(Self::take_over()?);
                let watched = c.clone();
                std::thread::Builder::new()
                    .name("basera-memory".into())
                    .spawn(move || watched.enforce_memory())
                    .map_err(|e| format!("start the memory watch: {e}"))?;
                Ok(c)
            })
            .clone()
    }

    /// `dir` as runsc's `linux.cgroupsPath` wants it: absolute from the cgroup2 mount.
    pub fn oci_path(&self, dir: &Path) -> Option<String> {
        dir.strip_prefix(&self.mount)
            .ok()
            .map(|r| format!("/{}", r.display()))
    }

    pub fn dir(&self, name: &str) -> PathBuf {
        self.root.join(name)
    }

    pub fn create(&self, name: &str, limits: &ResourceLimits) -> io::Result<PathBuf> {
        let dir = self.root.join(name);
        std::fs::create_dir_all(&dir)?;
        let has = |c: &str| self.controllers.iter().any(|x| x == c);
        if let Ok(mut k) = self.memory_kills.lock() {
            k.remove(&dir);
        }
        if let (Some(m), true) = (limits.memory_bytes, has("memory")) {
            set_memory(&dir, Some(m))?;
            // Without this a memory-limited agent would swap instead of being contained.
            let _ = std::fs::write(dir.join("memory.swap.max"), "0");
        }
        if let (Some(p), true) = (limits.pids, has("pids")) {
            std::fs::write(dir.join("pids.max"), p.to_string())?;
        }
        if let (Some(c), true) = (limits.cpu_millis, has("cpu")) {
            // cpu.max is "<quota> <period>" in microseconds; 1000 millicores is one full CPU.
            std::fs::write(dir.join("cpu.max"), format!("{} 100000", c * 100))?;
        }
        Ok(dir)
    }

    /// Rewrites a live leaf's limits; a limit that is no longer set goes back to `max`. Memory
    /// is left alone unless `memory`.
    pub fn update(&self, dir: &Path, limits: &ResourceLimits, memory: bool) -> io::Result<Resized> {
        let has = |c: &str| self.controllers.iter().any(|x| x == c);
        let mut done = Resized::default();
        if memory && has("memory") {
            set_memory(dir, limits.memory_bytes)?;
            done.memory = true;
        }
        if has("pids") {
            let v = limits.pids.map_or("max".into(), |p| p.to_string());
            std::fs::write(dir.join("pids.max"), v)?;
        }
        if has("cpu") {
            let v = limits
                .cpu_millis
                .map_or("max 100000".into(), |c| format!("{} 100000", c * 100));
            std::fs::write(dir.join("cpu.max"), v)?;
            done.cpu = true;
        }
        Ok(done)
    }

    /// The lowest CPU weight for `dir`, or back to the default.
    pub fn set_background(&self, dir: &Path, background: bool) -> io::Result<()> {
        if !self.controllers.iter().any(|c| c == "cpu") {
            return Ok(());
        }
        std::fs::write(dir.join("cpu.weight"), if background { "1" } else { "100" })
    }

    /// `memory.max` down to `memory.high` while a gVisor sandbox boots: the Sentry shows its
    /// workload the memory it finds there, which must be the limit, not the backstop.
    pub fn hold_at_limit(&self, dir: &Path) -> io::Result<()> {
        match high(dir) {
            Some(h) => std::fs::write(dir.join("memory.max"), h.to_string()),
            None => Ok(()),
        }
    }

    /// `memory.max` back to [`memory_margin`] above `memory.high`, once the sandbox is up.
    pub fn raise_backstop(&self, dir: &Path) -> io::Result<()> {
        match high(dir) {
            Some(h) => std::fs::write(dir.join("memory.max"), (h + memory_margin(h)).to_string()),
            None => Ok(()),
        }
    }

    /// Whether something in `dir` was killed for memory: by Basera, or by the kernel.
    pub fn oom_killed(&self, dir: &Path) -> bool {
        self.memory_kills.lock().is_ok_and(|k| k.contains(dir)) || kernel_oom_killed(dir)
    }

    /// Lets a runtime free a leaf's memory from inside its sandbox before Basera kills from
    /// outside; the reclaimer answers false for a leaf it doesn't run.
    pub fn set_reclaimer(&self, r: Reclaimer) {
        if let Ok(mut slot) = self.reclaimer.lock() {
            *slot = Some(r);
        }
    }

    /// A leaf's sandbox answered a reclaim: whether it killed a process.
    pub fn reclaimed(&self, leaf: &Path, killed: bool) {
        if let Ok(mut a) = self.answers.lock() {
            a.insert(leaf.to_path_buf(), killed);
        }
    }

    /// Basera's own OOM killer: every [`MEMORY_CHECK`], a leaf that stays over its
    /// `memory.high` is first asked to kill its own largest process, where its runtime can, and
    /// otherwise loses its largest host process (a gVisor agent's Sentry, or a Light agent's
    /// program), as the kernel would, but without the OOM kill that stops the systemd unit.
    fn enforce_memory(&self) {
        let mut streaks: HashMap<PathBuf, u32> = HashMap::new();
        let mut asked: HashMap<PathBuf, (u32, std::time::Instant, Option<bool>)> = HashMap::new();
        loop {
            std::thread::sleep(MEMORY_CHECK);
            let Ok(dirs) = std::fs::read_dir(&self.root) else {
                continue;
            };
            let mut seen = HashSet::new();
            for leaf in dirs.flatten().map(|d| d.path()) {
                let read = |f: &str| -> Option<u64> {
                    std::fs::read_to_string(leaf.join(f))
                        .ok()?
                        .trim()
                        .parse()
                        .ok()
                };
                let (Some(high), Some(max), Some(current)) = (
                    read("memory.high"),
                    read("memory.max"),
                    read("memory.current"),
                ) else {
                    continue;
                };
                let stat = std::fs::read_to_string(leaf.join("memory.stat")).unwrap_or_default();
                let used = unreclaimable(current, &stat);
                let streak = streaks.get(&leaf).copied().unwrap_or(0);
                let (streak, kill) = over_limit(streak, used, high, max);
                if let Some(killed) = self.answers.lock().ok().and_then(|mut a| a.remove(&leaf))
                    && let Some(a) = asked.get_mut(&leaf)
                {
                    a.2 = Some(killed);
                }
                if used <= high {
                    asked.remove(&leaf);
                }
                let state = asked
                    .get(&leaf)
                    .map(|(n, at, ans)| (*n, at.elapsed(), *ans));
                let mut decided = act(kill, used, high, max, state);
                if decided == Act::Reclaim {
                    let reclaimer = self.reclaimer.lock().ok().and_then(|r| r.clone());
                    if reclaimer.is_some_and(|r| r(&leaf)) {
                        let tries = state.map_or(0, |(n, _, _)| n) + 1;
                        asked.insert(leaf.clone(), (tries, std::time::Instant::now(), None));
                        tracing::info!(cgroup = %leaf.display(), current, high, tries, "out of memory: asked the sandbox to kill its largest process");
                    } else {
                        decided = Act::Kill;
                    }
                }
                if decided == Act::Kill && kill_largest(&leaf) {
                    tracing::warn!(cgroup = %leaf.display(), current, high, "out of memory: killed its largest process");
                    if let Ok(mut k) = self.memory_kills.lock() {
                        k.insert(leaf.clone());
                    }
                    streaks.remove(&leaf);
                    asked.remove(&leaf);
                } else {
                    streaks.insert(leaf.clone(), streak);
                }
                seen.insert(leaf);
            }
            streaks.retain(|l, _| seen.contains(l));
            asked.retain(|l, _| seen.contains(l));
        }
    }

    pub fn remove(&self, dir: &Path) {
        if let Ok(mut k) = self.memory_kills.lock() {
            k.remove(dir);
        }
        let _ = std::fs::write(dir.join("cgroup.kill"), "1");
        for _ in 0..50 {
            if std::fs::remove_dir(dir).is_ok() || !dir.exists() {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        tracing::warn!(cgroup = %dir.display(), "could not remove agent cgroup");
    }
}

/// `memory.high` at `limit` and `memory.max` [`memory_margin`] above it; `None` lifts both.
fn set_memory(dir: &Path, limit: Option<u64>) -> io::Result<()> {
    match limit {
        Some(m) => {
            std::fs::write(dir.join("memory.high"), m.to_string())?;
            std::fs::write(dir.join("memory.max"), (m + memory_margin(m)).to_string())
        }
        None => {
            std::fs::write(dir.join("memory.max"), "max")?;
            std::fs::write(dir.join("memory.high"), "max")
        }
    }
}

/// A leaf's `memory.high`, when it has one.
fn high(dir: &Path) -> Option<u64> {
    std::fs::read_to_string(dir.join("memory.high"))
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// SIGKILLs the process in `dir` holding the most memory; false when there is none.
fn kill_largest(dir: &Path) -> bool {
    let rss = |pid: i32| -> u64 {
        std::fs::read_to_string(format!("/proc/{pid}/status"))
            .unwrap_or_default()
            .lines()
            .find_map(|l| l.strip_prefix("VmRSS:"))
            .and_then(|v| v.split_whitespace().next()?.parse().ok())
            .unwrap_or(0)
    };
    let largest = std::fs::read_to_string(dir.join("cgroup.procs"))
        .unwrap_or_default()
        .split_whitespace()
        .filter_map(|p| p.parse::<i32>().ok())
        .max_by_key(|p| rss(*p));
    // SAFETY: kill(2) with a pid read from the leaf's own process list.
    largest.is_some_and(|pid| unsafe { libc::kill(pid, libc::SIGKILL) } == 0)
}

/// Whether the kernel's OOM killer has killed anything in this cgroup.
fn kernel_oom_killed(dir: &Path) -> bool {
    std::fs::read_to_string(dir.join("memory.events"))
        .unwrap_or_default()
        .lines()
        .filter_map(|l| l.strip_prefix("oom_kill "))
        .any(|n| n.trim().parse::<u64>().is_ok_and(|n| n > 0))
}

pub fn stats(dir: &Path) -> SandboxStats {
    let read = |f: &str| std::fs::read_to_string(dir.join(f)).unwrap_or_default();
    let usage = read("cpu.stat")
        .lines()
        .find_map(|l| l.strip_prefix("usage_usec "))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0);
    SandboxStats {
        cpu_usage_usec: usage,
        memory_bytes: read("memory.current").trim().parse().unwrap_or(0),
        pids: read("pids.current").trim().parse().unwrap_or(0),
    }
}

/// Freezes or thaws a cgroup and waits until the kernel reports it done, so a thawed agent is
/// running again when this returns.
pub async fn set_frozen(dir: &Path, frozen: bool) -> io::Result<()> {
    std::fs::write(dir.join("cgroup.freeze"), if frozen { "1" } else { "0" })?;
    let want = if frozen { "frozen 1" } else { "frozen 0" };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let events = std::fs::read_to_string(dir.join("cgroup.events"))?;
        if events.lines().any(|l| l == want) {
            return Ok(());
        }
        if std::time::Instant::now() > deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("cgroup did not reach {want}"),
            ));
        }
        tokio::time::sleep(std::time::Duration::from_micros(200)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fake(t: &tempfile::TempDir) -> Cgroups {
        Cgroups {
            mount: t.path().to_path_buf(),
            root: t.path().to_path_buf(),
            controllers: vec!["cpu".into(), "memory".into(), "pids".into()],
            memory_kills: Default::default(),
            reclaimer: Default::default(),
            answers: Default::default(),
        }
    }

    /// The kernel's own limit is the backstop: an OOM kill in a systemd unit stops the unit.
    #[test]
    fn memory_is_held_at_high_with_the_kernel_limit_above_it() {
        let t = tempfile::tempdir().unwrap();
        let c = fake(&t);
        let limits = ResourceLimits {
            memory_bytes: Some(1 << 30),
            ..Default::default()
        };
        let leaf = c.create("agent-m", &limits).unwrap();
        let read = |f: &str| std::fs::read_to_string(leaf.join(f)).unwrap();
        assert_eq!(read("memory.high"), (1u64 << 30).to_string());
        assert_eq!(read("memory.max"), ((1u64 << 30) + (256 << 20)).to_string());
        assert_eq!(
            memory_margin(128 << 20),
            64 << 20,
            "at least 64 MiB of room"
        );
    }

    /// gVisor sizes the memory a sandbox sees from memory.max when it boots.
    #[test]
    fn a_sandbox_boots_at_its_limit_and_gets_the_backstop_after() {
        let t = tempfile::tempdir().unwrap();
        let c = fake(&t);
        let limits = ResourceLimits {
            memory_bytes: Some(1 << 30),
            ..Default::default()
        };
        let leaf = c.create("agent-b", &limits).unwrap();
        let max = || std::fs::read_to_string(leaf.join("memory.max")).unwrap();
        c.hold_at_limit(&leaf).unwrap();
        assert_eq!(max(), (1u64 << 30).to_string());
        c.raise_backstop(&leaf).unwrap();
        assert_eq!(max(), ((1u64 << 30) + (256 << 20)).to_string());
        let open = c.create("agent-u", &ResourceLimits::default()).unwrap();
        c.hold_at_limit(&open).unwrap();
        c.raise_backstop(&open).unwrap();
        assert!(
            !open.join("memory.max").exists(),
            "no limit: nothing written"
        );
    }

    #[test]
    fn a_sandbox_is_asked_to_free_memory_before_it_is_killed_from_outside() {
        let (high, max) = (1000, 2000);
        let now = Duration::ZERO;
        let (grace, answer, critical) = (RECLAIM_GRACE, ANSWER_WAIT, CRITICAL_WAIT);
        assert_eq!(
            act(false, 1500, high, max, None),
            Act::Wait,
            "not over long enough"
        );
        assert_eq!(act(true, 1100, high, max, None), Act::Reclaim, "first, ask");
        assert_eq!(
            act(true, 1100, high, max, Some((1, now, None))),
            Act::Wait,
            "one at a time"
        );
        assert_eq!(
            act(true, 1100, high, max, Some((1, answer, None))),
            Act::Kill,
            "no answer"
        );
        assert_eq!(
            act(true, 1100, high, max, Some((1, now, Some(false)))),
            Act::Kill,
            "nothing to kill inside"
        );
        assert_eq!(
            act(true, 1100, high, max, Some((1, now, Some(true)))),
            Act::Wait,
            "give the kill time"
        );
        assert_eq!(
            act(true, 1100, high, max, Some((1, grace, Some(true)))),
            Act::Reclaim,
            "still over: ask again"
        );
        assert_eq!(
            act(
                true,
                1100,
                high,
                max,
                Some((RECLAIM_TRIES, grace, Some(true)))
            ),
            Act::Kill,
            "asked enough"
        );
        assert_eq!(
            act(true, 1800, high, max, None),
            Act::Reclaim,
            "critical, still asked once"
        );
        assert_eq!(
            act(true, 1800, high, max, Some((1, now, None))),
            Act::Wait,
            "briefly"
        );
        assert_eq!(
            act(true, 1800, high, max, Some((1, critical, None))),
            Act::Kill,
            "not for long"
        );
        assert_eq!(
            act(true, 1900, high, max, None),
            Act::Kill,
            "at the last chance, never waits"
        );
        assert_eq!(
            act(true, 1100, high, 900, Some((1, now, None))),
            Act::Kill,
            "memory.max below memory.high mid-update neither panics nor waits"
        );
        assert_eq!(
            over_limit(0, 1100, 1000, 900),
            (1, true),
            "nor does over_limit"
        );
    }

    #[test]
    fn a_leaf_over_its_high_mark_is_killed_only_once_it_stays_there() {
        let (high, max) = (1000, 1500);
        assert_eq!(over_limit(0, 900, high, max), (0, false), "under");
        assert_eq!(
            over_limit(0, 1100, high, max),
            (1, false),
            "reclaim may bring it back"
        );
        assert_eq!(over_limit(3, 1100, high, max), (4, false));
        assert_eq!(over_limit(4, 1100, high, max), (5, true), "it stayed over");
        assert_eq!(over_limit(4, 900, high, max), (0, false), "it came back");
        assert_eq!(
            over_limit(0, 1250, high, max),
            (1, true),
            "halfway to the kernel's limit"
        );
    }

    #[test]
    fn page_cache_is_not_held_against_a_leaf_but_shared_memory_is() {
        let gib = 1u64 << 30;
        let writing = format!(
            "anon {}\nfile {}\nshmem 0\nfile_dirty {}\n",
            200 << 20,
            gib - (200 << 20),
            512 << 20
        );
        assert_eq!(
            unreclaimable(gib, &writing),
            200 << 20,
            "a big write's cache"
        );
        let sentry = format!(
            "anon {}\nfile {}\nshmem {}\n",
            64 << 20,
            gib,
            gib - (64 << 20)
        );
        assert_eq!(
            unreclaimable(gib + (64 << 20), &sentry),
            gib,
            "a gVisor agent's memory is shmem"
        );
        assert_eq!(
            unreclaimable(gib, ""),
            gib,
            "no memory.stat: all of it counts"
        );
        assert_eq!(
            unreclaimable(gib, "file_mapped 5\n"),
            gib,
            "only the file line is the cache"
        );
    }

    #[test]
    fn a_kill_for_memory_reads_as_an_oom_kill() {
        let t = tempfile::tempdir().unwrap();
        let c = fake(&t);
        let leaf = c.create("agent-k", &ResourceLimits::default()).unwrap();
        assert!(!c.oom_killed(&leaf));
        c.memory_kills.lock().unwrap().insert(leaf.clone());
        assert!(c.oom_killed(&leaf));
        std::fs::write(leaf.join("memory.events"), "oom 0\noom_kill 1\n").unwrap();
        let other = c.create("agent-o", &ResourceLimits::default()).unwrap();
        std::fs::write(other.join("memory.events"), "oom_kill 1\n").unwrap();
        assert!(c.oom_killed(&other), "the kernel's count still counts");
    }

    #[test]
    fn a_background_leaf_gets_the_lowest_cpu_weight_until_raised() {
        let t = tempfile::tempdir().unwrap();
        let c = Cgroups {
            mount: t.path().to_path_buf(),
            root: t.path().to_path_buf(),
            controllers: vec!["cpu".into()],
            memory_kills: Default::default(),
            reclaimer: Default::default(),
            answers: Default::default(),
        };
        let leaf = c.create("agent-x", &ResourceLimits::default()).unwrap();
        c.set_background(&leaf, true).unwrap();
        assert_eq!(
            std::fs::read_to_string(leaf.join("cpu.weight")).unwrap(),
            "1"
        );
        c.set_background(&leaf, false).unwrap();
        assert_eq!(
            std::fs::read_to_string(leaf.join("cpu.weight")).unwrap(),
            "100"
        );
        let none = Cgroups {
            controllers: vec![],
            ..c
        };
        none.set_background(&leaf, true).unwrap();
        assert_eq!(
            std::fs::read_to_string(leaf.join("cpu.weight")).unwrap(),
            "100",
            "no cpu controller: untouched"
        );
    }

    #[test]
    fn busy_is_retried_until_it_clears() {
        let mut calls = 0;
        let r = retry_busy(5, Duration::ZERO, || {
            calls += 1;
            if calls < 3 {
                Err(io::Error::from_raw_os_error(16))
            } else {
                Ok(())
            }
        });
        assert!(r.is_ok());
        assert_eq!(calls, 3);
    }

    #[test]
    fn other_errors_and_lasting_busy_are_returned() {
        let mut calls = 0;
        let r = retry_busy(5, Duration::ZERO, || {
            calls += 1;
            Err(io::Error::from(io::ErrorKind::PermissionDenied))
        });
        assert_eq!(r.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(calls, 1);
        let mut calls = 0;
        let r = retry_busy(4, Duration::ZERO, || {
            calls += 1;
            Err(io::Error::from_raw_os_error(16))
        });
        assert_eq!(r.unwrap_err().raw_os_error(), Some(16));
        assert_eq!(calls, 4);
    }
}
