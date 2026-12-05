//! Per-agent cgroup v2 leaves under the subtree delegated to the daemon.

use basera_platform::{Resized, ResourceLimits, SandboxStats};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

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

    /// Rewrites a live leaf's limits; a limit that is no longer set goes back to `max`. Memory
    /// is left alone unless `memory`.
    pub fn update(&self, dir: &Path, limits: &ResourceLimits, memory: bool) -> io::Result<Resized> {
        let has = |c: &str| self.controllers.iter().any(|x| x == c);
        let mut done = Resized::default();
        if memory && has("memory") {
            let v = limits.memory_bytes.map_or("max".into(), |m| m.to_string());
            std::fs::write(dir.join("memory.max"), v)?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_background_leaf_gets_the_lowest_cpu_weight_until_raised() {
        let t = tempfile::tempdir().unwrap();
        let c = Cgroups {
            mount: t.path().to_path_buf(),
            root: t.path().to_path_buf(),
            controllers: vec!["cpu".into()],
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
