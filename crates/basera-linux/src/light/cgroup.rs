//! Per-agent cgroup v2 leaves under the subtree delegated to the daemon.

use basera_platform::{ResourceLimits, SandboxStats};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

#[derive(Debug)]
pub struct Cgroups {
    /// The cgroup2 mount, which paths given to runsc are relative to.
    mount: PathBuf,
    root: PathBuf,
    controllers: Vec<String>,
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
        let rest = std::fs::read_to_string(own.join("cgroup.procs")).unwrap_or_default();
        if !rest.trim().is_empty() {
            let others = own.join("others");
            std::fs::create_dir_all(&others).map_err(|e| format!("{}: {e}", others.display()))?;
            for pid in rest.split_whitespace() {
                // A process that exited meanwhile is fine; any other failure shows up below.
                let _ = std::fs::write(others.join("cgroup.procs"), pid);
            }
        }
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
        if !enable.is_empty() {
            std::fs::write(own.join("cgroup.subtree_control"), &enable)
                .map_err(|e| format!("enable {enable}: {e}"))?;
        }
        Ok(Self {
            mount,
            root: own,
            controllers: wanted,
        })
    }

    /// The daemon's cgroup, taken over once and shared by every runtime: a second take-over
    /// would nest the daemon inside its own `daemon` leaf.
    pub fn shared() -> Result<Arc<Self>, String> {
        static SHARED: OnceLock<Result<Arc<Cgroups>, String>> = OnceLock::new();
        SHARED
            .get_or_init(|| Self::take_over().map(Arc::new))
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
        if let (Some(m), true) = (limits.memory_bytes, has("memory")) {
            std::fs::write(dir.join("memory.max"), m.to_string())?;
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

    pub fn remove(&self, dir: &Path) {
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

/// Whether the kernel's OOM killer has killed anything in this cgroup.
pub fn oom_killed(dir: &Path) -> bool {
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
