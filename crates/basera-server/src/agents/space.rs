//! How full the node's disk is, and how much of it agents may still claim: everything a node
//! keeps (images, run dirs, checkpoints, disks, snapshots) lives under its state dir.

use std::path::Path;

/// Free and total bytes of a filesystem.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskSpace {
    /// What an unprivileged writer can still use.
    pub free: u64,
    pub total: u64,
}

/// How a node keeps its disk from filling: starts are refused once less than an agent's memory
/// (what its checkpoint may take) is left above the floor.
#[derive(Debug, Clone, Copy)]
pub struct DiskGuard {
    pub floor_bytes: u64,
    /// The floor is at least this share of the disk, in percent.
    pub floor_percent: u64,
    /// Disk sizes promised to agents may exceed the disk by this factor (placement checks it).
    pub overcommit: f64,
    /// Placement keeps room for running agents' checkpoints.
    pub reserve_checkpoints: bool,
    /// Reads the filesystem holding a path; replaceable so tests need no full disk.
    pub space: fn(&Path) -> Option<DiskSpace>,
}

/// [`DiskGuard::floor_bytes`] in the daemon unless configured; the chart sets a cluster's (50Gi).
pub const DISK_FLOOR: u64 = 2 << 30;
/// [`DiskGuard::floor_percent`] in the daemon unless configured; the chart sets a cluster's (15).
pub const DISK_FLOOR_PERCENT: u64 = 0;
/// [`DiskGuard::overcommit`] in the daemon unless configured.
pub const DISK_OVERCOMMIT: f64 = 3.0;

impl Default for DiskGuard {
    fn default() -> Self {
        Self {
            floor_bytes: DISK_FLOOR,
            floor_percent: DISK_FLOOR_PERCENT,
            overcommit: DISK_OVERCOMMIT,
            reserve_checkpoints: true,
            space: statvfs,
        }
    }
}

impl DiskGuard {
    /// What is kept free on a disk of `total` bytes.
    pub fn floor(&self, total: u64) -> u64 {
        self.floor_bytes
            .max(total / 100 * self.floor_percent.min(100))
    }
}

/// The node's disk and what it has promised, as `GET /capacity` and lease renewals report it.
#[derive(Debug, Clone, Copy, Default, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiskReport {
    pub free_bytes: u64,
    pub total_bytes: u64,
    /// Workspace and root disk sizes of the agents on this node, running or suspended.
    pub promised_bytes: u64,
    /// Memory of its running agents: what suspending them writes out.
    pub checkpoint_reserve_bytes: u64,
    pub floor_bytes: u64,
    pub overcommit: f64,
    pub reserve_checkpoints: bool,
}

#[cfg(unix)]
// The field types differ by platform: a no-op cast on one is a widening on another.
#[allow(clippy::unnecessary_cast)]
pub fn statvfs(path: &Path) -> Option<DiskSpace> {
    use std::os::unix::ffi::OsStrExt as _;
    let c = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    // SAFETY: zeroed is a valid statvfs, which the call only writes into.
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `c` is a NUL-terminated path and `st` a valid out pointer.
    if unsafe { libc::statvfs(c.as_ptr(), &mut st) } != 0 {
        return None;
    }
    let block = st.f_frsize as u64;
    Some(DiskSpace {
        free: (st.f_bavail as u64).saturating_mul(block),
        total: (st.f_blocks as u64).saturating_mul(block),
    })
}

#[cfg(not(unix))]
pub fn statvfs(_: &Path) -> Option<DiskSpace> {
    None
}

/// The sizes of the disk images under `disks` (`<tenant>/<file>`): sparse, so their length is
/// what each may grow to.
pub fn promised(disks: &Path) -> u64 {
    let Ok(tenants) = std::fs::read_dir(disks) else {
        return 0;
    };
    tenants
        .flatten()
        .filter_map(|t| std::fs::read_dir(t.path()).ok())
        .flat_map(|files| files.flatten())
        .filter_map(|f| f.metadata().ok())
        .filter(|m| m.is_file())
        .map(|m| m.len())
        .sum()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn the_floor_is_the_larger_of_bytes_and_share() {
        let g = DiskGuard::default();
        assert_eq!(
            g.floor(100 << 30),
            2 << 30,
            "a single daemon keeps a little free"
        );
        let cluster = DiskGuard {
            floor_bytes: 50 << 30,
            floor_percent: 15,
            ..DiskGuard::default()
        };
        assert_eq!(cluster.floor(100 << 30), 50 << 30, "small disk: the bytes");
        assert_eq!(cluster.floor(1000 << 30), 150 << 30, "large disk: 15%");
    }

    #[test]
    fn promised_sums_image_lengths_not_their_blocks() {
        let d = tempfile::tempdir().unwrap();
        let t = d.path().join("t");
        std::fs::create_dir_all(&t).unwrap();
        std::fs::File::create(t.join("a.ext4"))
            .unwrap()
            .set_len(5 << 30)
            .unwrap();
        std::fs::File::create(t.join("a.root.ext4"))
            .unwrap()
            .set_len(1 << 30)
            .unwrap();
        assert_eq!(promised(d.path()), 6 << 30);
        assert_eq!(promised(&d.path().join("missing")), 0);
    }

    #[cfg(unix)]
    #[test]
    fn statvfs_reads_the_state_dir() {
        let s = statvfs(Path::new(".")).unwrap();
        assert!(s.total > 0 && s.free <= s.total);
    }
}
