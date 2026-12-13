//! Host probes. Each one makes the real syscall and reports what came back (ADR-011).

use basera_platform::{HostReport, Probe, ProbeStatus};
use std::ffi::CStr;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;

const LANDLOCK_CREATE_RULESET_VERSION: libc::c_uint = 1;
const SECCOMP_GET_ACTION_AVAIL: libc::c_uint = 2;
const SECCOMP_RET_KILL_PROCESS: u32 = 0x8000_0000;

pub fn host_report() -> HostReport {
    let root = unsafe { libc::geteuid() } == 0;
    HostReport {
        os: "linux".into(),
        arch: std::env::consts::ARCH.into(),
        kernel: kernel_release(),
        probes: vec![
            landlock(),
            seccomp(),
            cgroup_v2(root),
            user_namespaces(root),
            network_namespaces(root),
            runsc(),
            runsc_checkpoint(),
            sandbox_root(),
            kvm(),
            ebpf(),
        ],
    }
}

fn kernel_release() -> String {
    // SAFETY: uname fills a caller-owned struct; release is NUL-terminated on success.
    unsafe {
        let mut u: libc::utsname = std::mem::zeroed();
        if libc::uname(&mut u) != 0 {
            return "unknown".into();
        }
        CStr::from_ptr(u.release.as_ptr())
            .to_string_lossy()
            .into_owned()
    }
}

fn errno() -> i32 {
    io::Error::last_os_error().raw_os_error().unwrap_or(0)
}

fn landlock() -> Probe {
    // SAFETY: with the VERSION flag the kernel ignores attr/size and only returns the ABI.
    let ret = unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            std::ptr::null::<libc::c_void>(),
            0usize,
            LANDLOCK_CREATE_RULESET_VERSION,
        )
    };
    landlock_from(ret, errno())
}

fn landlock_from(ret: libc::c_long, errno: i32) -> Probe {
    match (ret, errno) {
        (abi, _) if abi > 0 => Probe::new(
            "landlock",
            ProbeStatus::Ok,
            format!("ABI {abi}; {}", landlock_rights(abi)),
        ),
        (_, libc::EOPNOTSUPP) => Probe::new(
            "landlock",
            ProbeStatus::Disabled,
            "compiled in but not enabled; add landlock to the lsm= boot parameter",
        ),
        (_, libc::ENOSYS) => Probe::new(
            "landlock",
            ProbeStatus::Missing,
            "kernel built without Landlock (needs 5.13+)",
        ),
        (_, e) => Probe::new("landlock", ProbeStatus::Unknown, format!("errno {e}")),
    }
}

/// What each ABI adds, per the kernel's userspace-api/landlock documentation. Later ABIs are
/// reported by number only until Basera uses their rights.
fn landlock_rights(abi: libc::c_long) -> &'static str {
    match abi {
        1 => "filesystem access",
        2 => "filesystem access + rename/link across dirs",
        3 => "+ truncate",
        4 => "+ TCP bind/connect by port",
        5 => "+ ioctl on devices",
        6 => "+ abstract unix socket and signal scoping",
        7 => "+ audit logging of denials",
        8 => "ABI 7 rights; nothing new that Basera uses",
        9 => "+ connect to pathname unix sockets (ResolveUnix)",
        _ => "everything Basera uses (through ABI 9); UDP rules from ABI 10 not used yet",
    }
}

fn seccomp() -> Probe {
    let action = SECCOMP_RET_KILL_PROCESS;
    // SAFETY: GET_ACTION_AVAIL only reads the u32 we pass.
    let ret = unsafe {
        libc::syscall(
            libc::SYS_seccomp,
            SECCOMP_GET_ACTION_AVAIL,
            0,
            &action as *const u32,
        )
    };
    match (ret, errno()) {
        (0, _) => Probe::new(
            "seccomp",
            ProbeStatus::Ok,
            "filter mode with SECCOMP_RET_KILL_PROCESS",
        ),
        (_, libc::ENOSYS) => Probe::new(
            "seccomp",
            ProbeStatus::Missing,
            "kernel built without seccomp",
        ),
        (_, libc::EINVAL) => Probe::new(
            "seccomp",
            ProbeStatus::Disabled,
            "filter mode or KILL_PROCESS unavailable",
        ),
        (_, e) => Probe::new("seccomp", ProbeStatus::Unknown, format!("errno {e}")),
    }
}

fn cgroup_v2(root: bool) -> Probe {
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
    let Some(mount) = cgroup2_mount(&mountinfo) else {
        return Probe::new(
            "cgroup-v2",
            ProbeStatus::Missing,
            "no cgroup2 mount (v1 or hybrid only)",
        );
    };
    let own = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let dir = match own_cgroup(&own) {
        Some(rel) => mount.join(rel.trim_start_matches('/')),
        None => mount.clone(),
    };
    let controllers = std::fs::read_to_string(dir.join("cgroup.controllers"))
        .unwrap_or_default()
        .trim()
        .to_owned();
    let writable = writable(&dir);
    let status = if writable {
        ProbeStatus::Ok
    } else {
        ProbeStatus::Disabled
    };
    let who = if root { "root" } else { "this user" };
    let delegation = if writable {
        "writable by"
    } else {
        "not delegated to"
    };
    Probe::new(
        "cgroup-v2",
        status,
        format!("{} [{controllers}], {delegation} {who}", dir.display()),
    )
}

fn cgroup2_mount(mountinfo: &str) -> Option<PathBuf> {
    mountinfo.lines().find_map(|line| {
        let (left, right) = line.split_once(" - ")?;
        (right.split_whitespace().next()? == "cgroup2")
            .then(|| left.split_whitespace().nth(4).map(PathBuf::from))
            .flatten()
    })
}

fn own_cgroup(proc_self_cgroup: &str) -> Option<&str> {
    proc_self_cgroup.lines().find_map(|l| l.strip_prefix("0::"))
}

fn writable(p: &Path) -> bool {
    let Ok(c) = std::ffi::CString::new(p.as_os_str().as_encoded_bytes()) else {
        return false;
    };
    // SAFETY: access only reads the path.
    unsafe { libc::access(c.as_ptr(), libc::W_OK) == 0 }
}

/// Runs `unshare(flags)` in a forked child so the probe never changes this process.
fn unshare_in_child(flags: libc::c_int) -> io::Result<i32> {
    // SAFETY: the child only calls the async-signal-safe unshare and _exit, so forking from a
    // multi-threaded process is sound.
    unsafe {
        match libc::fork() {
            -1 => Err(io::Error::last_os_error()),
            0 => {
                let code = if libc::unshare(flags) == 0 {
                    0
                } else {
                    errno()
                };
                libc::_exit(code)
            }
            pid => {
                let mut status = 0;
                if libc::waitpid(pid, &mut status, 0) < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(if libc::WIFEXITED(status) {
                    libc::WEXITSTATUS(status)
                } else {
                    -1
                })
            }
        }
    }
}

fn apparmor_userns_note() -> String {
    match std::fs::read_to_string("/proc/sys/kernel/apparmor_restrict_unprivileged_userns") {
        Ok(v) if v.trim() == "1" => {
            "; AppArmor restricts unprivileged user namespaces (kernel.apparmor_restrict_unprivileged_userns=1): install Basera's AppArmor profile or set that sysctl to 0".into()
        }
        _ => String::new(),
    }
}

/// Creates a user namespace and maps our uid in it, in a forked child. Creating it is not
/// enough: Ubuntu's AppArmor lets unshare succeed but strips the new namespace's capabilities,
/// so the uid map write is what actually proves user namespaces are usable.
fn userns_child(also: libc::c_int) -> io::Result<i32> {
    // SAFETY: plain getters, read before forking.
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
    // SAFETY: the child only makes raw syscalls and _exit; it allocates nothing.
    unsafe {
        match libc::fork() {
            -1 => Err(io::Error::last_os_error()),
            0 => {
                let code = if libc::unshare(libc::CLONE_NEWUSER) != 0 {
                    errno()
                } else {
                    let write = |path: &[u8], data: &[u8]| -> bool {
                        let fd = libc::open(path.as_ptr().cast(), libc::O_WRONLY);
                        if fd < 0 {
                            return false;
                        }
                        let ok = libc::write(fd, data.as_ptr().cast(), data.len())
                            == data.len() as isize;
                        libc::close(fd);
                        ok
                    };
                    let mut uid_map = [0u8; 32];
                    let mut gid_map = [0u8; 32];
                    let u = fmt_map(&mut uid_map, uid);
                    let g = fmt_map(&mut gid_map, gid);
                    if !write(b"/proc/self/setgroups\0", b"deny")
                        || !write(b"/proc/self/uid_map\0", u)
                        || !write(b"/proc/self/gid_map\0", g)
                    {
                        libc::EPERM
                    } else if also != 0 && libc::unshare(also) != 0 {
                        errno()
                    } else {
                        0
                    }
                };
                libc::_exit(code)
            }
            pid => {
                let mut status = 0;
                if libc::waitpid(pid, &mut status, 0) < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(if libc::WIFEXITED(status) {
                    libc::WEXITSTATUS(status)
                } else {
                    -1
                })
            }
        }
    }
}

/// "0 <id> 1" without allocating, for use between fork and exit.
fn fmt_map(buf: &mut [u8; 32], id: u32) -> &[u8] {
    let mut digits = [0u8; 10];
    let mut n = id;
    let mut len = 0;
    loop {
        digits[len] = b'0' + (n % 10) as u8;
        len += 1;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    buf[0] = b'0';
    buf[1] = b' ';
    for i in 0..len {
        buf[2 + i] = digits[len - 1 - i];
    }
    buf[2 + len] = b' ';
    buf[3 + len] = b'1';
    &buf[..4 + len]
}

fn user_namespaces(root: bool) -> Probe {
    let how = if root { "as root" } else { "unprivileged" };
    match userns_child(0) {
        Ok(0) => Probe::new(
            "user-namespaces",
            ProbeStatus::Ok,
            format!("created and mapped a user namespace {how}"),
        ),
        Ok(e) => Probe::new(
            "user-namespaces",
            ProbeStatus::Disabled,
            format!(
                "cannot create and map a user namespace {how}: {}{}",
                io::Error::from_raw_os_error(e),
                apparmor_userns_note()
            ),
        ),
        Err(e) => Probe::new(
            "user-namespaces",
            ProbeStatus::Unknown,
            format!("fork failed: {e}"),
        ),
    }
}

fn network_namespaces(root: bool) -> Probe {
    let flags = libc::CLONE_NEWNET;
    let how = if root {
        "as root"
    } else {
        "inside a user namespace"
    };
    let result = if root {
        unshare_in_child(flags)
    } else {
        userns_child(flags)
    };
    match result {
        Ok(0) => Probe::new(
            "network-namespaces",
            ProbeStatus::Ok,
            format!("unshare(CLONE_NEWNET) works {how}"),
        ),
        Ok(e) => Probe::new(
            "network-namespaces",
            ProbeStatus::Disabled,
            format!(
                "unshare(CLONE_NEWNET) {how} failed: {}",
                io::Error::from_raw_os_error(e)
            ),
        ),
        Err(e) => Probe::new(
            "network-namespaces",
            ProbeStatus::Unknown,
            format!("fork failed: {e}"),
        ),
    }
}

fn find_in_path(bin: &str) -> Option<PathBuf> {
    std::env::var_os("PATH")
        .into_iter()
        .flat_map(|p| std::env::split_paths(&p).collect::<Vec<_>>())
        .map(|d| d.join(bin))
        .find(|p| p.is_file())
}

fn runsc() -> Probe {
    let Some(path) = find_in_path("runsc") else {
        return Probe::new("runsc", ProbeStatus::Missing, "runsc not found in PATH");
    };
    match Command::new(&path).arg("--version").output() {
        Ok(o) if o.status.success() => {
            let v = String::from_utf8_lossy(&o.stdout);
            let first = v.lines().next().unwrap_or("").to_owned();
            Probe::new(
                "runsc",
                ProbeStatus::Ok,
                format!("{} ({})", first, path.display()),
            )
        }
        Ok(o) => Probe::new(
            "runsc",
            ProbeStatus::Unknown,
            format!("--version exited {}", o.status),
        ),
        Err(e) => Probe::new("runsc", ProbeStatus::Unknown, e.to_string()),
    }
}

/// The pin of the files gVisor agents without an image run programs from: a restore reads
/// them again, so a checkpoint restores only over the same ones.
fn sandbox_root() -> Probe {
    match crate::gvisor::pin(Path::new("/")) {
        Some(pin) => Probe::new("sandbox-root", ProbeStatus::Ok, format!("pinned: {pin}")),
        None => Probe::new(
            "sandbox-root",
            ProbeStatus::Missing,
            "not pinned: a package upgrade on this host can make suspended gVisor agents without an image lose their processes",
        ),
    }
}

fn runsc_checkpoint() -> Probe {
    let Some(path) = find_in_path("runsc") else {
        return Probe::new(
            "runsc-checkpoint",
            ProbeStatus::Missing,
            "runsc not found in PATH",
        );
    };
    match Command::new(&path).args(["help", "checkpoint"]).output() {
        Ok(o) if o.status.success() => Probe::new(
            "runsc-checkpoint",
            ProbeStatus::Ok,
            "checkpoint subcommand present (a real checkpoint needs root; measured in M4)",
        ),
        Ok(_) => Probe::new(
            "runsc-checkpoint",
            ProbeStatus::Missing,
            "this runsc has no checkpoint subcommand",
        ),
        Err(e) => Probe::new("runsc-checkpoint", ProbeStatus::Unknown, e.to_string()),
    }
}

fn kvm() -> Probe {
    match std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/kvm")
    {
        Ok(_) => Probe::new("kvm", ProbeStatus::Ok, "/dev/kvm opened read-write"),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            Probe::new("kvm", ProbeStatus::Missing, "/dev/kvm absent")
        }
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => Probe::new(
            "kvm",
            ProbeStatus::Disabled,
            "/dev/kvm present but not accessible to this user",
        ),
        Err(e) => Probe::new("kvm", ProbeStatus::Unknown, e.to_string()),
    }
}

/// Reported only. Basera never requires eBPF.
fn ebpf() -> Probe {
    match std::fs::read_to_string("/proc/sys/kernel/unprivileged_bpf_disabled") {
        Ok(v) => {
            let detail = match v.trim() {
                "0" => "available; unprivileged bpf allowed (optional, never required)",
                _ => "available to root only (optional, never required)",
            };
            Probe::new("ebpf", ProbeStatus::Ok, detail)
        }
        Err(_) => Probe::new(
            "ebpf",
            ProbeStatus::Missing,
            "kernel built without bpf (optional)",
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use basera_platform::probe::PROBE_NAMES;

    #[test]
    fn landlock_interpretation() {
        let cases = [
            (6, 0, ProbeStatus::Ok, "ABI 6"),
            (4, 0, ProbeStatus::Ok, "TCP"),
            (-1, libc::EOPNOTSUPP, ProbeStatus::Disabled, "lsm="),
            (-1, libc::ENOSYS, ProbeStatus::Missing, "5.13"),
            (-1, libc::EPERM, ProbeStatus::Unknown, "errno"),
        ];
        for (ret, e, status, needle) in cases {
            let p = landlock_from(ret, e);
            assert_eq!(p.status, status, "{ret} {e}");
            assert!(p.detail.contains(needle), "{}", p.detail);
        }
    }

    #[test]
    fn finds_cgroup2_mount() {
        let mi = "22 1 0:21 / /proc rw - proc proc rw\n\
                  30 25 0:26 / /sys/fs/cgroup rw,nosuid - cgroup2 cgroup2 rw,nsdelegate\n";
        assert_eq!(cgroup2_mount(mi), Some(PathBuf::from("/sys/fs/cgroup")));
        assert_eq!(cgroup2_mount("22 1 0:21 / /proc rw - proc proc rw\n"), None);
    }

    #[test]
    fn parses_own_cgroup() {
        assert_eq!(
            own_cgroup("0::/user.slice/u.scope\n"),
            Some("/user.slice/u.scope")
        );
        assert_eq!(own_cgroup("1:name=systemd:/x\n"), None);
    }

    #[test]
    fn report_has_every_probe() {
        let r = host_report();
        for n in PROBE_NAMES {
            assert!(r.probe(n).is_some(), "missing probe {n}");
        }
        assert_eq!(r.probes.len(), PROBE_NAMES.len());
    }
}

#[cfg(test)]
mod map_tests {
    #[test]
    fn formats_id_maps() {
        let mut b = [0u8; 32];
        assert_eq!(super::fmt_map(&mut b, 1000), b"0 1000 1");
        assert_eq!(super::fmt_map(&mut b, 0), b"0 0 1");
        assert_eq!(super::fmt_map(&mut b, 4294967295), b"0 4294967295 1");
    }
}
