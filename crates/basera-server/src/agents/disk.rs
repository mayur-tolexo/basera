//! `spec.resources.disk`: an agent's workspace on its own ext4 image, loop-mounted, so writes
//! past the size fail with ENOSPC whatever the runtime. Mounting needs root (gVisor hosts, or
//! Light with `light.allow_root`); the image is sparse, so only what's written takes space.

use std::path::Path;
use std::process::Command;

/// Why a disk can't be set up, for the caller to turn into an API error.
#[derive(Debug, PartialEq, Eq)]
pub enum DiskError {
    /// This host can't enforce disk sizes; the agent should be refused.
    Unsupported(String),
    /// The request can't be met (e.g. a shrink).
    Invalid(String),
    Failed(String),
}

impl std::fmt::Display for DiskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DiskError::Unsupported(m) | DiskError::Invalid(m) | DiskError::Failed(m) => {
                f.write_str(m)
            }
        }
    }
}

fn run(cmd: &mut Command) -> Result<(), DiskError> {
    let what = format!("{cmd:?}");
    let out = cmd
        .output()
        .map_err(|e| DiskError::Failed(format!("{what}: {e}")))?;
    if out.status.success() {
        Ok(())
    } else {
        Err(DiskError::Failed(format!(
            "{what}: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )))
    }
}

/// The loop device mounted on `dir`, if any.
fn mounted_from(dir: &Path) -> Option<String> {
    let want = std::fs::canonicalize(dir).ok()?;
    let mounts = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
    mounts.lines().find_map(|l| {
        let f: Vec<&str> = l.split(' ').collect();
        let target = f.get(4)?;
        let sep = f.iter().position(|x| *x == "-")?;
        let source = f.get(sep + 2)?;
        (Path::new(target) == want).then(|| (*source).to_owned())
    })
}

fn can_mount() -> Result<(), DiskError> {
    // SAFETY: geteuid has no preconditions.
    if unsafe { libc::geteuid() } != 0 {
        return Err(DiskError::Unsupported(
            "spec.resources.disk needs the daemon to run as root: it mounts a size-limited \
             filesystem for the workspace (gVisor hosts do; Light needs light.allow_root)"
                .into(),
        ));
    }
    // Root in an unprivileged container can't mount either.
    let caps = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let eff = caps
        .lines()
        .find_map(|l| l.strip_prefix("CapEff:"))
        .and_then(|v| u64::from_str_radix(v.trim(), 16).ok())
        .unwrap_or(0);
    const CAP_SYS_ADMIN: u32 = 21;
    if eff & (1 << CAP_SYS_ADMIN) == 0 {
        return Err(DiskError::Unsupported(
            "spec.resources.disk needs CAP_SYS_ADMIN to mount the workspace's filesystem \
             (a privileged pod, or a root daemon on the host)"
                .into(),
        ));
    }
    for tool in ["mkfs.ext4", "mount", "resize2fs", "losetup"] {
        let found = std::env::var_os("PATH")
            .map(|p| std::env::split_paths(&p).any(|d| d.join(tool).is_file()))
            .unwrap_or(false);
        if !found {
            return Err(DiskError::Unsupported(format!(
                "spec.resources.disk needs {tool} (e2fsprogs, util-linux) on the host"
            )));
        }
    }
    Ok(())
}

/// Whether this host can enforce disk sizes.
pub fn supported() -> bool {
    can_mount().is_ok()
}

/// Makes `workspace` a mount of an ext4 image of `bytes`, moving in what it already holds, or
/// grows the image already mounted there. Idempotent.
pub fn ensure(workspace: &Path, image: &Path, bytes: u64) -> Result<(), DiskError> {
    can_mount()?;
    if let Some(dev) = mounted_from(workspace) {
        let have = std::fs::metadata(image).map(|m| m.len()).unwrap_or(0);
        if bytes < have {
            return Err(DiskError::Invalid(format!(
                "spec.resources.disk can only grow ({have} bytes now); recreate the agent to shrink it"
            )));
        }
        if bytes > have {
            std::fs::OpenOptions::new()
                .write(true)
                .open(image)
                .and_then(|f| f.set_len(bytes))
                .map_err(|e| DiskError::Failed(format!("{}: {e}", image.display())))?;
            run(Command::new("losetup").arg("-c").arg(&dev))?;
            run(Command::new("resize2fs").arg(&dev))?;
        }
        return Ok(());
    }
    let meta = std::fs::metadata(workspace)
        .map_err(|e| DiskError::Failed(format!("{}: {e}", workspace.display())))?;
    use std::os::unix::fs::MetadataExt as _;
    use std::os::unix::fs::PermissionsExt as _;
    if let Some(parent) = image.parent() {
        std::fs::create_dir_all(parent).map_err(|e| DiskError::Failed(e.to_string()))?;
    }
    let fresh = !image.exists();
    if fresh {
        let f = std::fs::File::create(image)
            .map_err(|e| DiskError::Failed(format!("{}: {e}", image.display())))?;
        f.set_len(bytes)
            .map_err(|e| DiskError::Failed(format!("{}: {e}", image.display())))?;
        run(Command::new("mkfs.ext4")
            .args(["-q", "-F", "-m", "0", "-E"])
            .arg(format!("root_owner={}:{}", meta.uid(), meta.gid()))
            .arg(image))?;
    }
    // What the workspace holds already moves into the new filesystem first.
    let staging = image.with_extension("mnt");
    std::fs::create_dir_all(&staging).map_err(|e| DiskError::Failed(e.to_string()))?;
    let mount = |dir: &Path| {
        run(Command::new("mount")
            .args(["-o", "loop,nosuid,nodev"])
            .arg(image)
            .arg(dir))
    };
    mount(&staging)?;
    let moved = (|| -> Result<(), DiskError> {
        let _ = std::fs::remove_dir(staging.join("lost+found"));
        let entries = std::fs::read_dir(workspace).map_err(|e| DiskError::Failed(e.to_string()))?;
        if entries.count() > 0 {
            let mut src = workspace.as_os_str().to_owned();
            src.push("/.");
            run(Command::new("cp").arg("-a").arg(src).arg(&staging))?;
        }
        std::fs::set_permissions(
            &staging,
            std::fs::Permissions::from_mode(meta.mode() & 0o7777),
        )
        .map_err(|e| DiskError::Failed(e.to_string()))
    })();
    let _ = run(Command::new("umount").arg(&staging));
    let _ = std::fs::remove_dir(&staging);
    moved?;
    for e in std::fs::read_dir(workspace)
        .map_err(|e| DiskError::Failed(e.to_string()))?
        .flatten()
    {
        let p = e.path();
        let _ = if p.is_dir() && !p.is_symlink() {
            std::fs::remove_dir_all(&p)
        } else {
            std::fs::remove_file(&p)
        };
    }
    mount(workspace)
}

/// Unmounts an agent's disk, if it has one, and deletes its image.
pub fn remove(workspace: &Path, image: &Path) {
    unmount(workspace);
    let _ = std::fs::remove_file(image);
}

/// Detaches whatever is mounted on `dir`, so deleting under it can't reach into a disk image.
pub fn unmount(dir: &Path) {
    if mounted_from(dir).is_some() {
        let _ = run(Command::new("umount").arg("-l").arg(dir));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root_with_tools() -> bool {
        can_mount().is_ok()
    }

    #[test]
    fn daemons_that_cannot_mount_refuse_disk_sizes() {
        if root_with_tools() {
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        let e = ensure(&ws, &tmp.path().join("d.ext4"), 64 << 20).unwrap_err();
        assert!(matches!(e, DiskError::Unsupported(_)), "{e}");
    }

    #[test]
    fn writes_past_the_size_fail_and_files_carry_over() {
        if !root_with_tools() {
            eprintln!("skipped: needs root with e2fsprogs and util-linux");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::write(ws.join("kept.txt"), "hello").unwrap();
        let img = tmp.path().join("d.ext4");
        ensure(&ws, &img, 32 << 20).unwrap();
        assert_eq!(
            std::fs::read_to_string(ws.join("kept.txt")).unwrap(),
            "hello"
        );
        assert!(!ws.join("lost+found").exists());
        // Idempotent, and the image is sparse.
        ensure(&ws, &img, 32 << 20).unwrap();
        let big = vec![0u8; 40 << 20];
        let e = std::fs::write(ws.join("big"), &big).unwrap_err();
        assert_eq!(e.raw_os_error(), Some(libc::ENOSPC), "{e}");
        let _ = std::fs::remove_file(ws.join("big"));
        // It grows in place, and won't shrink.
        ensure(&ws, &img, 64 << 20).unwrap();
        std::fs::write(ws.join("big"), &big).unwrap();
        assert!(matches!(
            ensure(&ws, &img, 16 << 20),
            Err(DiskError::Invalid(_))
        ));
        remove(&ws, &img);
        assert!(!img.exists());
    }
}
