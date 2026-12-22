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

const LOOP_CONTROL: &str = "/dev/loop-control";
const LOOP_MAJOR: u32 = 7;
/// `LOOP_CTL_GET_FREE` from linux/loop.h.
const LOOP_CTL_GET_FREE: libc::c_ulong = 0x4C82;
/// Nodes made past the next free loop device, so disks set up at the same time don't race for
/// one node.
const SPARE_LOOP_NODES: u32 = 8;

/// Makes device nodes in `dir` for the next free loop device and a few after it, and returns
/// the first one's number. A container's `/dev` is a copy taken when it started: once the
/// host's existing loop devices are in use, the kernel makes new ones the copy has no node for,
/// and `mount -o loop` fails.
fn loop_nodes(control: &Path, dir: &Path) -> Result<u32, DiskError> {
    use std::os::unix::io::AsRawFd as _;
    let ctl = std::fs::File::open(control)
        .map_err(|e| DiskError::Failed(format!("{}: {e}", control.display())))?;
    // SAFETY: LOOP_CTL_GET_FREE takes no argument and returns a device number or -1.
    let free = unsafe { libc::ioctl(ctl.as_raw_fd(), LOOP_CTL_GET_FREE as _) };
    if free < 0 {
        return Err(DiskError::Failed(format!(
            "no free loop device: {}",
            std::io::Error::last_os_error()
        )));
    }
    let first = free as u32;
    for n in first..first + SPARE_LOOP_NODES {
        let node = dir.join(format!("loop{n}"));
        if node.exists() {
            continue;
        }
        let c = std::ffi::CString::new(node.as_os_str().as_encoded_bytes())
            .map_err(|e| DiskError::Failed(e.to_string()))?;
        // SAFETY: c is a valid path; this makes a block device node for loop device n.
        let made = unsafe {
            libc::mknod(
                c.as_ptr(),
                libc::S_IFBLK | 0o660,
                libc::makedev(LOOP_MAJOR, n),
            )
        };
        if made != 0 && std::io::Error::last_os_error().raw_os_error() != Some(libc::EEXIST) {
            return Err(DiskError::Failed(format!(
                "{}: {}",
                node.display(),
                std::io::Error::last_os_error()
            )));
        }
    }
    Ok(first)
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

/// No write barriers: a sandbox's `sync` reaches the host as one flush per file, each a cache
/// flush through two filesystems, and the image is never what a lost node restores from.
const MOUNT_OPTIONS: &str = "loop,nosuid,nodev,barrier=0";

/// Remounts the image on `dir` without write barriers, for disks mounted before they were off.
fn no_barriers(dir: &Path) {
    if mounted_from(dir).is_none() {
        return;
    }
    if let Err(e) = run(Command::new("mount")
        .args(["-o", "remount,barrier=0"])
        .arg(dir))
    {
        tracing::warn!(dir = %dir.display(), error = %e, "disk keeps its write barriers");
    }
}

/// Switches the loop device on `dir` to direct I/O: a buffered one caches each write twice, both
/// copies charged to the agent's memory limit, so sustained writes crawl in writeback.
fn direct_io(dir: &Path) {
    let Some(dev) = mounted_from(dir) else {
        return;
    };
    // Only ever a loop device's path, so nothing else reaches losetup as an argument.
    if !is_loop_device(&dev) {
        tracing::warn!(device = %dev, "not a loop device; left as is");
        return;
    }
    if let Err(e) = run(Command::new("losetup").arg("--direct-io=on").arg(&dev)) {
        tracing::warn!(device = %dev, error = %e, "loop device stays buffered");
    }
}

fn is_loop_device(dev: &str) -> bool {
    let path = Path::new(dev);
    path.is_absolute()
        && path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix("loop"))
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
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
        // Disks mounted before direct I/O or with barriers switch over on the agent's next start.
        direct_io(workspace);
        no_barriers(workspace);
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
        // Lazy init and no discard: the image is sparse, so its blocks already read as zero, and
        // writing out the journal and inode tables would only cost time and space.
        run(Command::new("mkfs.ext4")
            .args(["-q", "-F", "-m", "0", "-E"])
            .arg(format!(
                "root_owner={}:{},lazy_itable_init=1,lazy_journal_init=1,nodiscard",
                meta.uid(),
                meta.gid()
            ))
            .arg(image))?;
    }
    if Path::new(LOOP_CONTROL).exists() {
        loop_nodes(Path::new(LOOP_CONTROL), Path::new("/dev"))?;
    }
    let mount = |dir: &Path| {
        run(Command::new("mount")
            .args(["-o", MOUNT_OPTIONS])
            .arg(image)
            .arg(dir))
    };
    let empty = std::fs::read_dir(workspace)
        .map_err(|e| DiskError::Failed(e.to_string()))?
        .next()
        .is_none();
    if fresh && empty {
        // A new agent: nothing to carry over, so mount it in place.
        mount(workspace)?;
        direct_io(workspace);
        let _ = std::fs::remove_dir(workspace.join("lost+found"));
        return std::fs::set_permissions(
            workspace,
            std::fs::Permissions::from_mode(meta.mode() & 0o7777),
        )
        .map_err(|e| DiskError::Failed(e.to_string()));
    }
    // What the workspace holds already moves into the new filesystem first.
    let staging = image.with_extension("mnt");
    std::fs::create_dir_all(&staging).map_err(|e| DiskError::Failed(e.to_string()))?;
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
    mount(workspace)?;
    direct_io(workspace);
    Ok(())
}

/// Bytes in use on an agent's disk mounted on `dir`; `None` when none is mounted there.
pub fn used(dir: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt as _;
    mounted_from(dir)?;
    let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
    // SAFETY: zeroed is a valid statvfs, which the call below fills in.
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: a NUL-terminated path and a statvfs to write into.
    if unsafe { libc::statvfs(path.as_ptr(), &mut st) } != 0 {
        return None;
    }
    let blocks = (st.f_blocks as u64).saturating_sub(st.f_bfree as u64);
    Some(blocks.saturating_mul(st.f_frsize as u64))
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

    /// Device nodes for the next free loop devices appear in `dir`, as a container whose `/dev`
    /// was copied at start needs once the host's existing ones are taken.
    #[test]
    fn nodes_for_free_loop_devices_are_made() {
        if !root_with_tools() || !Path::new(LOOP_CONTROL).exists() {
            eprintln!("skipped: needs root and /dev/loop-control");
            return;
        }
        use std::os::unix::fs::FileTypeExt as _;
        use std::os::unix::fs::MetadataExt as _;
        let dir = tempfile::tempdir().unwrap();
        let first = loop_nodes(Path::new(LOOP_CONTROL), dir.path()).unwrap();
        for n in first..first + SPARE_LOOP_NODES {
            let m = std::fs::metadata(dir.path().join(format!("loop{n}"))).unwrap();
            assert!(m.file_type().is_block_device(), "loop{n}");
            assert_eq!(
                (libc::major(m.rdev()), libc::minor(m.rdev())),
                (LOOP_MAJOR, n)
            );
        }
        // Again: the nodes are there, nothing fails.
        assert_eq!(
            loop_nodes(Path::new(LOOP_CONTROL), dir.path()).unwrap(),
            first
        );
    }

    /// Whether the loop device mounted on `dir` does direct I/O.
    fn loop_dio(dir: &Path) -> Option<bool> {
        let dev = mounted_from(dir)?;
        let name = Path::new(&dev).file_name()?.to_str()?.to_owned();
        let v = std::fs::read_to_string(format!("/sys/block/{name}/loop/dio")).ok()?;
        Some(v.trim() == "1")
    }

    /// Whether files in `dir` can be opened with O_DIRECT (tmpfs can't).
    fn takes_o_direct(dir: &Path) -> bool {
        use std::os::unix::fs::OpenOptionsExt as _;
        std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .custom_flags(libc::O_DIRECT)
            .open(dir.join("probe"))
            .is_ok()
    }

    #[test]
    fn only_a_loop_device_path_reaches_losetup() {
        assert!(is_loop_device("/dev/loop3"));
        assert!(is_loop_device("/var/lib/basera/dev/loop12"));
        for bad in [
            "-D",
            "/dev/loop",
            "/dev/loop1x",
            "loop3",
            "/dev/sda1",
            "/dev/loop3/../sda",
        ] {
            assert!(!is_loop_device(bad), "{bad}");
        }
    }

    #[test]
    fn a_disk_writes_through_its_loop_device_directly() {
        if !root_with_tools() {
            eprintln!("skipped: needs root with e2fsprogs and util-linux");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        if !takes_o_direct(tmp.path()) {
            eprintln!("skipped: the temporary directory takes no O_DIRECT");
            return;
        }
        let ws = tmp.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        let img = tmp.path().join("d.ext4");
        ensure(&ws, &img, 32 << 20).unwrap();
        assert_eq!(loop_dio(&ws), Some(true));
        // One mounted buffered, as before, switches on the next ensure.
        run(Command::new("losetup")
            .arg("--direct-io=off")
            .arg(mounted_from(&ws).unwrap()))
        .unwrap();
        assert_eq!(loop_dio(&ws), Some(false));
        ensure(&ws, &img, 32 << 20).unwrap();
        assert_eq!(loop_dio(&ws), Some(true));
        remove(&ws, &img);
    }

    /// Whether the filesystem mounted on `dir` writes without barriers.
    fn barriers_off(dir: &Path) -> bool {
        let dir = dir.canonicalize().unwrap();
        std::fs::read_to_string("/proc/self/mountinfo")
            .unwrap()
            .lines()
            .filter(|l| l.split(' ').nth(4) == Some(dir.to_str().unwrap()))
            .any(|l| l.contains("nobarrier") || l.contains("barrier=0"))
    }

    #[test]
    fn a_disk_mounts_without_write_barriers() {
        if !root_with_tools() {
            eprintln!("skipped: needs root with e2fsprogs and util-linux");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        let img = tmp.path().join("d.ext4");
        ensure(&ws, &img, 32 << 20).unwrap();
        assert!(barriers_off(&ws), "a new disk mounts without barriers");
        // One mounted with barriers, as before, switches on the next ensure.
        run(Command::new("mount")
            .args(["-o", "remount,barrier=1"])
            .arg(&ws))
        .unwrap();
        assert!(!barriers_off(&ws));
        ensure(&ws, &img, 32 << 20).unwrap();
        assert!(barriers_off(&ws), "an existing disk switches over");
        remove(&ws, &img);
    }

    #[test]
    fn a_new_empty_workspace_gets_its_disk() {
        if !root_with_tools() {
            eprintln!("skipped: needs root with e2fsprogs and util-linux");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        let img = tmp.path().join("d.ext4");
        ensure(&ws, &img, 32 << 20).unwrap();
        assert!(mounted_from(&ws).is_some());
        assert!(!ws.join("lost+found").exists());
        std::fs::write(ws.join("f"), "x").unwrap();
        remove(&ws, &img);
    }

    fn c(p: &Path) -> std::ffi::CString {
        std::ffi::CString::new(p.as_os_str().as_encoded_bytes()).unwrap()
    }

    /// A root agent's upper layer moved onto its own image (an agent from before root disks,
    /// or one restored from a snapshot) keeps its deletions and opaque directories, and the
    /// overlay over it honours them though the image is mounted nodev.
    #[test]
    fn an_upper_layer_moved_onto_an_image_still_hides_what_it_deleted() {
        if !root_with_tools() {
            eprintln!("skipped: needs root with e2fsprogs and util-linux");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let (lower, overlay, merged) = (
            tmp.path().join("lower"),
            tmp.path().join("overlay"),
            tmp.path().join("merged"),
        );
        for d in [&lower.join("d"), &overlay.join("upper/d"), &merged] {
            std::fs::create_dir_all(d).unwrap();
        }
        std::fs::write(lower.join("gone"), "lower").unwrap();
        std::fs::write(lower.join("d/old"), "lower").unwrap();
        std::fs::write(overlay.join("upper/installed"), "upper").unwrap();
        // As overlayfs writes them: a 0/0 character device for a deletion, an xattr for an
        // opaque directory.
        // SAFETY: valid path; a whiteout is a 0/0 character device.
        assert_eq!(
            unsafe { libc::mknod(c(&overlay.join("upper/gone")).as_ptr(), libc::S_IFCHR, 0,) },
            0
        );
        // SAFETY: valid path and value.
        assert_eq!(
            unsafe {
                libc::setxattr(
                    c(&overlay.join("upper/d")).as_ptr(),
                    c"trusted.overlay.opaque".as_ptr(),
                    b"y".as_ptr().cast(),
                    1,
                    0,
                )
            },
            0
        );
        let img = tmp.path().join("u.root.ext4");
        ensure(&overlay, &img, 64 << 20).unwrap();
        std::fs::create_dir_all(overlay.join("work")).unwrap();
        let opts = format!(
            "lowerdir={},upperdir={},workdir={}",
            lower.display(),
            overlay.join("upper").display(),
            overlay.join("work").display()
        );
        run(Command::new("mount")
            .args(["-t", "overlay", "overlay", "-o", &opts])
            .arg(&merged))
        .unwrap();
        let seen = (
            merged.join("gone").exists(),
            merged.join("d/old").exists(),
            std::fs::read_to_string(merged.join("installed")).ok(),
        );
        let _ = run(Command::new("umount").arg(&merged));
        remove(&overlay, &img);
        assert_eq!(seen, (false, false, Some("upper".to_owned())));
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
