use basera_policy::fdpass;
use basera_policy::wire::{self, FromInit, InitSpec, Mode, Request, SetupFailure, ToInit};
use basera_policy::{Access, Grant, Layer, is_beneath};
use std::ffi::CString;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{FromRawFd, RawFd};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Exit code for a failure before the agent's program started (as `env` and `chroot` use).
const SETUP_FAILED: i32 = 125;

struct Failure {
    stage: &'static str,
    errno: i32,
    message: String,
}

type Result<T> = std::result::Result<T, Failure>;

fn fail(stage: &'static str, e: io::Error) -> Failure {
    Failure {
        stage,
        errno: e.raw_os_error().unwrap_or(0),
        message: e.to_string(),
    }
}

/// Like `fail`, with context in the message but the OS error code kept.
fn fail_at(stage: &'static str, e: io::Error, what: impl std::fmt::Display) -> Failure {
    Failure {
        stage,
        errno: e.raw_os_error().unwrap_or(0),
        message: format!("{what}: {e}"),
    }
}

fn fail_msg(stage: &'static str, message: impl Into<String>) -> Failure {
    Failure {
        stage,
        errno: 0,
        message: message.into(),
    }
}

fn last_err(stage: &'static str) -> Failure {
    fail(stage, io::Error::last_os_error())
}

fn check(stage: &'static str, ret: libc::c_int) -> Result<()> {
    if ret < 0 {
        Err(last_err(stage))
    } else {
        Ok(())
    }
}

/// Writes a setup failure to the status descriptor, if the daemon passed one, and exits.
fn report(f: Failure) -> ! {
    let body = SetupFailure {
        stage: f.stage.into(),
        errno: f.errno,
        message: f.message,
    };
    if let Ok(json) = serde_json::to_vec(&body) {
        // SAFETY: fd 4 is ours if the daemon passed it; a closed fd just makes write fail.
        let mut status = std::mem::ManuallyDrop::new(unsafe { File::from_raw_fd(wire::STATUS_FD) });
        let _ = status.write_all(&json);
    }
    eprintln!("basera-exec: {}: {}", body.stage, body.message);
    std::process::exit(SETUP_FAILED)
}

pub fn main() {
    // The status pipe must close when the program execs (that EOF is how the daemon learns it
    // started) and must never leak into the agent's processes.
    // SAFETY: fcntl on a descriptor number; harmless if fd 4 is not open.
    unsafe { libc::fcntl(wire::STATUS_FD, libc::F_SETFD, libc::FD_CLOEXEC) };
    // gVisor starts us as the container's entrypoint with the request in a file.
    let args: Vec<String> = std::env::args().collect();
    if args.len() == 3 && args[1] == "--sandbox" {
        let spec = std::fs::read(&args[2])
            .map_err(|e| fail_at("read request", e, &args[2]))
            .and_then(|b| {
                serde_json::from_slice::<Request>(&b)
                    .map_err(|e| fail_msg("parse request", e.to_string()))
            });
        let result = match spec.map(|r| r.mode) {
            Ok(Mode::Sandbox(s)) => sandbox::serve(s),
            Ok(_) => Err(fail_msg("request", "--sandbox needs a Sandbox request")),
            Err(f) => Err(f),
        };
        if let Err(f) = result {
            report(f)
        }
        return;
    }
    let req = match read_request() {
        Ok(r) => r,
        Err(f) => report(f),
    };
    let result = match req.mode {
        Mode::Init(spec) => init(spec),
        Mode::Sandbox(_) => Err(fail_msg(
            "request",
            "a Sandbox request comes with --sandbox",
        )),
    };
    if let Err(f) = result {
        report(f)
    }
}

fn read_request() -> Result<Request> {
    // SAFETY: the daemon passes the request on fd 3; we take ownership and close it after.
    let mut f = unsafe { File::from_raw_fd(wire::REQUEST_FD) };
    let mut buf = Vec::new();
    f.read_to_end(&mut buf)
        .map_err(|e| fail("read request", e))?;
    drop(f);
    let req: Request =
        serde_json::from_slice(&buf).map_err(|e| fail_msg("parse request", e.to_string()))?;
    if req.version != wire::VERSION {
        return Err(fail_msg(
            "version",
            format!(
                "request v{} but helper speaks v{}",
                req.version,
                wire::VERSION
            ),
        ));
    }
    Ok(req)
}

fn write_file(path: &str, data: &str) -> Result<()> {
    std::fs::write(path, data).map_err(|e| fail_at("write", e, path))
}

fn join_cgroup(cgroup: &Option<PathBuf>) -> Result<()> {
    if let Some(cg) = cgroup {
        std::fs::write(cg.join("cgroup.procs"), "0")
            .map_err(|e| fail_at("join cgroup", e, cg.display()))?;
    }
    Ok(())
}

fn cstr(p: &Path) -> Result<CString> {
    CString::new(p.as_os_str().as_encoded_bytes())
        .map_err(|_| fail_msg("path", format!("{} contains NUL", p.display())))
}

fn mount(
    src: Option<&Path>,
    dst: &Path,
    fstype: Option<&str>,
    flags: libc::c_ulong,
    data: Option<&str>,
) -> Result<()> {
    let src = src.map(cstr).transpose()?;
    let dst_c = cstr(dst)?;
    let fstype = fstype.map(|t| CString::new(t).unwrap_or_default());
    let data = data.map(|d| CString::new(d).unwrap_or_default());
    // SAFETY: every pointer is a valid NUL-terminated string or null.
    let ret = unsafe {
        libc::mount(
            src.as_ref().map_or(std::ptr::null(), |s| s.as_ptr()),
            dst_c.as_ptr(),
            fstype.as_ref().map_or(std::ptr::null(), |s| s.as_ptr()),
            flags,
            data.as_ref()
                .map_or(std::ptr::null(), |s| s.as_ptr().cast()),
        )
    };
    if ret < 0 {
        let e = io::Error::last_os_error();
        return Err(fail_at("mount", e, dst.display()));
    }
    Ok(())
}

/// Flags a read-only remount of a bind must keep: an unprivileged user namespace may not
/// clear nosuid, nodev or noexec that the source mount carries. Read on the destination,
/// which after the bind reports the source's mount.
/// Missing from musl's libc; the kernel's value is stable.
const ST_RELATIME: libc::c_ulong = 4096;

fn locked_flags(p: &Path) -> libc::c_ulong {
    let Ok(c) = cstr(p) else { return 0 };
    // SAFETY: statvfs fills a caller-owned struct.
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut st) } != 0 {
        return 0;
    }
    let mut f = 0;
    for (st_flag, ms_flag) in [
        (libc::ST_NOSUID, libc::MS_NOSUID),
        (libc::ST_NODEV, libc::MS_NODEV),
        (libc::ST_NOEXEC, libc::MS_NOEXEC),
        (libc::ST_NOATIME, libc::MS_NOATIME),
        (libc::ST_NODIRATIME, libc::MS_NODIRATIME),
        (ST_RELATIME, libc::MS_RELATIME),
    ] {
        if st.f_flag & st_flag != 0 {
            f |= ms_flag;
        }
    }
    f
}

/// Binds `via` (an fd path) onto `dst`, then remounts it read-only unless writable, keeping
/// the flags the source mount carries.
fn bind_from(via: &Path, dst: &Path, writable: bool) -> Result<()> {
    mount(Some(via), dst, None, libc::MS_BIND | libc::MS_REC, None)?;
    let mut flags = libc::MS_BIND | libc::MS_REMOUNT | libc::MS_NOSUID | locked_flags(dst);
    if !writable {
        flags |= libc::MS_RDONLY;
    }
    mount(None, dst, None, flags, None)
}

const DEVICES: &[&str] = &["null", "zero", "full", "random", "urandom", "tty"];

/// Builds the agent's root on a tmpfs: read-only host directories, a few devices, fresh /proc,
/// /tmp and /dev/shm, and the workspace. Nothing else of the host, in particular not the daemon's
/// socket or state directory, exists inside.
fn build_root(spec: &InitSpec) -> Result<()> {
    mount(
        None,
        Path::new("/"),
        None,
        libc::MS_REC | libc::MS_PRIVATE,
        None,
    )?;
    // Open every source before the new root's tmpfs goes up: the host may keep the workspace
    // (or anything else) under the directory that tmpfs is about to hide.
    enum Src {
        Bind(File, bool),
        Link(PathBuf),
    }
    // open(2) directly with exactly O_PATH | O_CLOEXEC: through OpenOptions the flag did not
    // reach the kernel on musl, and opening a socket without O_PATH fails with ENXIO.
    let open_path = |p: &Path| -> Result<File> {
        let c = cstr(p)?;
        // SAFETY: c is a valid C string; we own the returned descriptor.
        let fd = unsafe { libc::open(c.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
        if fd < 0 {
            return Err(fail_at("open", io::Error::last_os_error(), p.display()));
        }
        // SAFETY: fd was just returned by open and is owned by nobody else.
        Ok(unsafe { File::from_raw_fd(fd) })
    };
    let mut sources = vec![];
    for src in &spec.ro_binds {
        match std::fs::symlink_metadata(src) {
            Err(_) => continue,
            // Merged-/usr systems make /bin and /lib symlinks; recreate the link, not a bind.
            Ok(m) if m.file_type().is_symlink() => sources.push((
                src.clone(),
                Src::Link(std::fs::read_link(src).map_err(|e| fail("readlink", e))?),
            )),
            Ok(m) => sources.push((src.clone(), Src::Bind(open_path(src)?, m.is_dir()))),
        }
    }
    let workspace = open_path(&spec.workspace)?;
    let egress = spec.egress_socket.as_deref().map(open_path).transpose()?;
    let ports = spec.ports_socket.as_deref().map(open_path).transpose()?;
    let fd_path = |f: &File| {
        use std::os::fd::AsRawFd;
        PathBuf::from(format!("/proc/self/fd/{}", f.as_raw_fd()))
    };

    let root = Path::new("/tmp");
    mount(
        Some(Path::new("tmpfs")),
        root,
        Some("tmpfs"),
        libc::MS_NOSUID | libc::MS_NODEV,
        Some("mode=0755,size=64m"),
    )?;
    let mk = |p: &Path| std::fs::create_dir_all(p).map_err(|e| fail_at("mkdir", e, p.display()));

    for (src, kind) in &sources {
        let dst = root.join(src.strip_prefix("/").unwrap_or(src));
        if let Some(parent) = dst.parent() {
            mk(parent)?;
        }
        match kind {
            Src::Link(target) => {
                std::os::unix::fs::symlink(target, &dst).map_err(|e| fail("symlink", e))?
            }
            Src::Bind(f, is_dir) => {
                if *is_dir {
                    mk(&dst)?;
                } else {
                    File::create(&dst).map_err(|e| fail("create", e))?;
                }
                bind_from(&fd_path(f), &dst, false)?;
            }
        }
    }

    // The daemon's own files under a bound directory: an empty tmpfs over a directory, /dev/null
    // over a file.
    for h in &spec.hidden {
        let under = sources
            .iter()
            .any(|(src, kind)| matches!(kind, Src::Bind(..)) && h.starts_with(src));
        let dst = root.join(h.strip_prefix("/").unwrap_or(h));
        if !under || !dst.exists() {
            continue;
        }
        if dst.is_dir() {
            mount(
                Some(Path::new("tmpfs")),
                &dst,
                Some("tmpfs"),
                libc::MS_RDONLY | libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
                Some("size=4k,mode=0755"),
            )?;
        } else {
            bind_from(Path::new("/dev/null"), &dst, false)?;
        }
    }

    let dev = root.join("dev");
    mk(&dev)?;
    for d in DEVICES {
        let src = Path::new("/dev").join(d);
        if src.exists() {
            let dst = dev.join(d);
            File::create(&dst).map_err(|e| fail("create device", e))?;
            mount(Some(&src), &dst, None, libc::MS_BIND, None)?;
        }
    }
    for (link, target) in [
        ("stdin", "/proc/self/fd/0"),
        ("stdout", "/proc/self/fd/1"),
        ("stderr", "/proc/self/fd/2"),
        ("fd", "/proc/self/fd"),
    ] {
        let _ = std::os::unix::fs::symlink(target, dev.join(link));
    }

    let proc_dir = root.join("proc");
    mk(&proc_dir)?;
    mount(
        Some(Path::new("proc")),
        &proc_dir,
        Some("proc"),
        libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
        None,
    )?;
    let tmp = root.join("tmp");
    mk(&tmp)?;
    mount(
        Some(Path::new("tmpfs")),
        &tmp,
        Some("tmpfs"),
        libc::MS_NOSUID | libc::MS_NODEV,
        Some("mode=1777,size=512m"),
    )?;
    // POSIX shared memory and named semaphores live here: without it shm_open and sem_open
    // fail, and with them Python's multiprocessing locks. Charged to the agent's cgroup, as /tmp.
    let shm = dev.join("shm");
    mk(&shm)?;
    mount(
        Some(Path::new("tmpfs")),
        &shm,
        Some("tmpfs"),
        libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
        Some("mode=1777,size=512m"),
    )?;
    let ws = root.join("workspace");
    mk(&ws)?;
    bind_from(&fd_path(&workspace), &ws, true)?;
    drop(workspace);
    if let Some(sock) = &egress {
        let dst = root.join(wire::EGRESS_SOCKET.trim_start_matches('/'));
        if let Some(parent) = dst.parent() {
            mk(parent)?;
        }
        File::create(&dst).map_err(|e| fail("create", e))?;
        mount(Some(&fd_path(sock)), &dst, None, libc::MS_BIND, None)?;
    }
    drop(egress);
    if let Some(sock) = &ports {
        let dst = root.join(wire::PORTS_SOCKET.trim_start_matches('/'));
        if let Some(parent) = dst.parent() {
            mk(parent)?;
        }
        File::create(&dst).map_err(|e| fail("create", e))?;
        mount(Some(&fd_path(sock)), &dst, None, libc::MS_BIND, None)?;
    }
    drop(ports);
    drop(sources);

    let old = root.join(".old-root");
    mk(&old)?;
    let (new_c, old_c) = (cstr(root)?, cstr(&old)?);
    // SAFETY: pivot_root takes two valid paths; there is no libc wrapper.
    check("pivot_root", unsafe {
        libc::syscall(libc::SYS_pivot_root, new_c.as_ptr(), old_c.as_ptr())
    } as libc::c_int)?;
    std::env::set_current_dir("/").map_err(|e| fail("chdir", e))?;
    let old_in_new = cstr(Path::new("/.old-root"))?;
    // SAFETY: detaching the old root is what removes every host path from the namespace.
    check("umount old root", unsafe {
        libc::umount2(old_in_new.as_ptr(), libc::MNT_DETACH)
    })?;
    let _ = std::fs::remove_dir("/.old-root");
    mount(
        None,
        Path::new("/"),
        None,
        libc::MS_REMOUNT | libc::MS_BIND | libc::MS_RDONLY | libc::MS_NOSUID | libc::MS_NODEV,
        None,
    )?;

    let host = CString::new(spec.hostname.as_str()).unwrap_or_default();
    // SAFETY: sethostname copies at most len bytes from a valid pointer.
    check("sethostname", unsafe {
        libc::sethostname(host.as_ptr(), spec.hostname.len())
    })?;
    loopback_up()
}

fn loopback_up() -> Result<()> {
    // SAFETY: a plain datagram socket used only for the interface ioctls below.
    let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0) };
    check("socket", fd)?;
    // SAFETY: ifreq is plain old data; the name fits in IFNAMSIZ.
    let mut ifr: libc::ifreq = unsafe { std::mem::zeroed() };
    for (i, b) in b"lo".iter().enumerate() {
        ifr.ifr_name[i] = *b as libc::c_char;
    }
    let r = unsafe { libc::ioctl(fd, libc::SIOCGIFFLAGS as _, &mut ifr) };
    if r == 0 {
        unsafe {
            ifr.ifr_ifru.ifru_flags |= libc::IFF_UP as libc::c_short;
            libc::ioctl(fd, libc::SIOCSIFFLAGS as _, &ifr);
        }
    }
    unsafe { libc::close(fd) };
    Ok(())
}

/// Creates the agent's namespaces and stays as its pid 1. Prints the init's host pid as
/// `{"initPid": N}` on fd 4 once the root is ready and the policy is prepared, then serves
/// commands on fd 5 until the daemon closes it.
fn init(spec: InitSpec) -> Result<()> {
    let abi = landlock_abi();
    if abi < spec.min_landlock_abi as i64 {
        return Err(fail_msg(
            "landlock",
            format!(
                "kernel Landlock ABI is {abi}, this agent's runtime requires at least {}",
                spec.min_landlock_abi
            ),
        ));
    }
    // SAFETY: plain getters.
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
    join_cgroup(&spec.cgroup)?;
    let flags = libc::CLONE_NEWUSER
        | libc::CLONE_NEWNS
        | libc::CLONE_NEWNET
        | libc::CLONE_NEWPID
        | libc::CLONE_NEWUTS
        | libc::CLONE_NEWIPC;
    // SAFETY: single-threaded here, as unshare(CLONE_NEWUSER) requires.
    check("unshare", unsafe { libc::unshare(flags) })?;
    write_file("/proc/self/setgroups", "deny")?;
    write_file("/proc/self/uid_map", &format!("0 {uid} 1"))?;
    write_file("/proc/self/gid_map", &format!("0 {gid} 1"))?;

    let mut ready = [0 as RawFd; 2];
    // SAFETY: pipe2 fills a two-element array.
    check("pipe", unsafe {
        libc::pipe2(ready.as_mut_ptr(), libc::O_CLOEXEC)
    })?;
    // SAFETY: still single-threaded; the child only runs code in this file.
    let child = unsafe { libc::fork() };
    if child < 0 {
        return Err(last_err("fork"));
    }
    if child == 0 {
        // pid 1 of the new pid namespace. It lives as long as the agent, so it must not hold
        // the daemon's status pipe open.
        unsafe {
            libc::close(wire::STATUS_FD);
            libc::close(ready[0]);
            libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
        }
        let mut w = unsafe { File::from_raw_fd(ready[1]) };
        let prepared = build_root(&spec).and_then(|()| Prepared::new(&spec));
        match prepared {
            Ok(prepared) => {
                if spec.egress_socket.is_some() {
                    use std::os::fd::AsRawFd;
                    start_relay(w.as_raw_fd());
                }
                let _ = w.write_all(b"K");
                drop(w);
                serve(prepared, spec.ports_socket.is_some())
            }
            Err(f) => {
                let _ = w.write_all(format!("E{}: {}", f.stage, f.message).as_bytes());
                std::process::exit(SETUP_FAILED)
            }
        }
    }
    // Only pid 1 serves the control socket; our copy would hide the daemon's EOF from it.
    unsafe {
        libc::close(wire::CONTROL_FD);
        libc::close(ready[1]);
    }
    let mut r = unsafe { File::from_raw_fd(ready[0]) };
    let mut msg = String::new();
    let _ = r.read_to_string(&mut msg);
    if msg != "K" {
        return Err(fail_msg(
            "build root",
            msg.trim_start_matches('E').to_string(),
        ));
    }
    // SAFETY: fd 4 is the daemon's status pipe.
    let mut status = unsafe { File::from_raw_fd(wire::STATUS_FD) };
    let _ = status.write_all(format!("{{\"initPid\":{child}}}").as_bytes());
    drop(status);
    let mut st = 0;
    // SAFETY: waits for our own child.
    unsafe { libc::waitpid(child, &mut st, 0) };
    std::process::exit(0)
}

/// The agent's way out: 127.0.0.1:3128 inside its network namespace, forwarded to the
/// daemon's egress gateway, which decides what may be reached. Runs as a child of pid 1, so it
/// dies with the agent.
/// Pid 1's own helpers (the egress relay, ingress and file helpers): a memory reclaim never picks
/// one, since nothing would start it again.
static HELPERS: std::sync::Mutex<std::collections::BTreeSet<i32>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

pub(crate) fn helper(pid: i32) {
    if let Ok(mut h) = HELPERS.lock() {
        h.insert(pid);
    }
}

/// The helpers among `alive`, forgetting those that exited.
pub(crate) fn helpers(alive: &std::collections::BTreeSet<i32>) -> std::collections::BTreeSet<i32> {
    let Ok(mut h) = HELPERS.lock() else {
        return Default::default();
    };
    h.retain(|p| alive.contains(p));
    h.clone()
}

fn start_relay(ready_fd: RawFd) {
    // ready_fd is -1 when there is no ready pipe to close (the sandbox mode).
    // SAFETY: still single-threaded here; the child becomes the relay.
    let pid = unsafe { libc::fork() };
    if pid != 0 {
        helper(pid);
        return;
    }
    // The init waits for EOF on the ready pipe; a copy held here would make it wait forever.
    unsafe {
        libc::close(ready_fd);
        libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
    }
    let listener = match std::net::TcpListener::bind(("127.0.0.1", wire::EGRESS_PROXY_PORT)) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("basera-exec: egress relay: {e}");
            std::process::exit(SETUP_FAILED)
        }
    };
    for conn in listener.incoming().flatten() {
        std::thread::spawn(move || relay(conn));
    }
    std::process::exit(0)
}

fn relay(client: std::net::TcpStream) {
    let Ok(upstream) = std::os::unix::net::UnixStream::connect(wire::EGRESS_SOCKET) else {
        return;
    };
    splice(client, upstream);
}

/// Copies both ways until each side has sent all it will, passing on half-closes.
fn splice(tcp: std::net::TcpStream, unix: std::os::unix::net::UnixStream) {
    let (Ok(mut t_read), Ok(mut u_write)) = (tcp.try_clone(), unix.try_clone()) else {
        return;
    };
    let mut t_write = tcp;
    let mut u_read = unix;
    let up = std::thread::spawn(move || {
        let _ = std::io::copy(&mut t_read, &mut u_write);
        let _ = u_write.shutdown(std::net::Shutdown::Write);
    });
    let _ = std::io::copy(&mut u_read, &mut t_write);
    let _ = t_write.shutdown(std::net::Shutdown::Write);
    let _ = up.join();
}

/// In a child pid 1 forked to help the daemon. pid 1's descriptors (control socket, signalfd,
/// commands' pipes) must not live on in it: a held stdin pipe would keep a command from ever
/// seeing end of input.
pub(crate) fn detach_helper() {
    // SAFETY: closing inherited descriptors in the child; it opens what it needs afterwards.
    unsafe {
        if libc::syscall(libc::SYS_close_range, 3u32, u32::MAX, 0u32) != 0 {
            for fd in 3..4096 {
                libc::close(fd);
            }
        }
        libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
    }
}

/// How long a [`start_ingress`] child tries to reach the agent's port.
const INGRESS_CONNECT: std::time::Duration = std::time::Duration::from_secs(2);

/// A server inside listening on `port` at 127.0.0.1, or at ::1 only: Node and the dev servers
/// built on it bind `localhost` there.
fn dial_local(port: u16) -> std::io::Result<std::net::TcpStream> {
    let v4 = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    match std::net::TcpStream::connect_timeout(&v4, INGRESS_CONNECT) {
        Ok(t) => Ok(t),
        Err(e) => {
            let v6 = std::net::SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, port));
            std::net::TcpStream::connect_timeout(&v6, INGRESS_CONNECT).map_err(|_| e)
        }
    }
}

/// Reaches 127.0.0.1:`port` (or ::1) inside the sandbox for the daemon: a forked child connects, dials
/// the ports socket, says which request it answers ([`wire::IngressHello`]) and relays bytes.
/// Forking keeps pid 1 single-threaded; the child dies with it.
pub(crate) fn start_ingress(id: u64, port: u16, socket: &Path, nonce: String) {
    // SAFETY: called from pid 1, which is single-threaded; the child becomes the relay.
    let pid = unsafe { libc::fork() };
    if pid != 0 {
        helper(pid);
        return;
    }
    detach_helper();
    let tcp = dial_local(port);
    if let Ok(t) = &tcp {
        let _ = t.set_nodelay(true);
    }
    let Ok(mut daemon) = std::os::unix::net::UnixStream::connect(socket) else {
        std::process::exit(0)
    };
    let hello = wire::IngressHello {
        id,
        nonce,
        error: tcp.as_ref().err().map(|e| e.to_string()),
    };
    let mut line = serde_json::to_vec(&hello).unwrap_or_default();
    line.push(b'\n');
    if daemon.write_all(&line).is_err() {
        std::process::exit(0)
    }
    if let Ok(tcp) = tcp {
        splice(tcp, daemon);
    }
    std::process::exit(0)
}

/// The policy every command gets, prepared once: the seccomp programs and one Landlock ruleset
/// per layer. A forked child applies its copies, which costs microseconds instead of the
/// milliseconds it takes to compile the filter and open every granted path again.
struct Prepared {
    seccomp: Vec<seccompiler::BpfProgram>,
    layers: Vec<(&'static str, LayerPlan)>,
}

enum LayerPlan {
    /// The layer restricts nothing.
    Open,
    Ready(Option<landlock::RulesetCreated>),
    /// Some granted path did not exist yet, so the ruleset is built again in each child, which
    /// is how a path created later gets its rule.
    PerCommand(Layer, Option<Vec<PathBuf>>),
}

impl Prepared {
    fn new(spec: &InitSpec) -> Result<Self> {
        let roots: Vec<PathBuf> = spec
            .layers
            .platform
            .fs
            .iter()
            .flatten()
            .map(|g| canonical(&g.path))
            .collect();
        let mut layers = vec![];
        for (name, layer) in spec.layers.iter() {
            // Tenant and agent grants must resolve inside what the platform allows, so a
            // symlink cannot point a grant somewhere the platform never meant to expose.
            let check = (name != "platform").then(|| roots.clone());
            let named = |f: Failure| Failure {
                message: format!("{name} layer: {}", f.message),
                ..f
            };
            let plan = match build_ruleset(layer, check.as_deref()).map_err(named)? {
                None => LayerPlan::Open,
                Some((rs, true)) => LayerPlan::Ready(Some(rs)),
                Some((_, false)) => LayerPlan::PerCommand(layer.clone(), check),
            };
            layers.push((name, plan));
        }
        Ok(Self {
            seccomp: seccomp::programs()?,
            layers,
        })
    }

    /// In a freshly forked child: lock it down. Consumes this process's copy of the rulesets.
    fn apply(&mut self) -> Result<()> {
        // SAFETY: prctl with constant arguments.
        check("no_new_privs", unsafe {
            libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0)
        })?;
        for p in &self.seccomp {
            seccompiler::apply_filter(p).map_err(|e| fail_msg("seccomp", e.to_string()))?;
        }
        for (name, plan) in &mut self.layers {
            let named = |f: Failure| Failure {
                message: format!("{name} layer: {}", f.message),
                ..f
            };
            match plan {
                LayerPlan::Open => {}
                LayerPlan::Ready(rs) => {
                    let rs = rs
                        .take()
                        .ok_or_else(|| fail_msg("landlock", "ruleset used twice"))?;
                    enforce(rs).map_err(named)?;
                }
                LayerPlan::PerCommand(layer, roots) => {
                    if let Some((rs, _)) = build_ruleset(layer, roots.as_deref()).map_err(named)? {
                        enforce(rs).map_err(named)?;
                    }
                }
            }
        }
        Ok(())
    }
}

fn send(msg: &FromInit) {
    if let Ok(body) = serde_json::to_vec(msg) {
        let _ = fdpass::send(wire::CONTROL_FD, &body, &[]);
    }
}

/// pid 1's loop: run commands the daemon asks for, report how they end, reap orphans.
fn serve(mut prepared: Prepared, ports: bool) -> ! {
    // SIGCHLD arrives through a signalfd, so one poll() covers requests and exits.
    // SAFETY: sigset manipulation on a local set; signalfd with valid arguments.
    let sfd = unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGCHLD);
        libc::sigprocmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        libc::signalfd(-1, &set, libc::SFD_CLOEXEC | libc::SFD_NONBLOCK)
    };
    if sfd < 0 {
        std::process::exit(SETUP_FAILED);
    }
    let mut running: std::collections::HashMap<i32, u64> = std::collections::HashMap::new();
    let mut buf = vec![0u8; wire::MAX_MESSAGE];
    loop {
        let mut fds = [
            libc::pollfd {
                fd: wire::CONTROL_FD,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: sfd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: polls two descriptors we own.
        if unsafe { libc::poll(fds.as_mut_ptr(), 2, -1) } < 0 {
            continue;
        }
        if fds[1].revents != 0 {
            let mut info = [0u8; std::mem::size_of::<libc::signalfd_siginfo>()];
            // SAFETY: drains the signalfd into a correctly sized buffer.
            while unsafe { libc::read(sfd, info.as_mut_ptr().cast(), info.len()) } > 0 {}
            loop {
                let mut st = 0;
                // SAFETY: reaps any child; pid 1 adopts every orphan in the namespace.
                let pid = unsafe { libc::waitpid(-1, &mut st, libc::WNOHANG) };
                if pid <= 0 {
                    break;
                }
                if let Some(id) = running.remove(&pid) {
                    let (code, signal) = exit_status(st);
                    send(&FromInit::Exited { id, code, signal });
                }
            }
        }
        if fds[0].revents == 0 {
            continue;
        }
        let (n, received) = match fdpass::recv(wire::CONTROL_FD, &mut buf) {
            Ok(r) => r,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            // The daemon is gone; as pid 1, exiting takes every process of the agent with it.
            Err(_) => std::process::exit(0),
        };
        if n == 0 {
            std::process::exit(0);
        }
        let Ok(req) = serde_json::from_slice::<ToInit>(&buf[..n]) else {
            continue;
        };
        match req {
            // Framed mode only (gVisor); this mode passes stdio as descriptors, and the daemon
            // resizes a terminal through the master end it holds.
            ToInit::Input { .. } | ToInit::CloseInput { .. } | ToInit::Resize { .. } => {}
            // On the host's kernel the daemon's own changes wake the agent's watchers, and the
            // daemon watches the workspace itself.
            ToInit::File { .. } | ToInit::Watch { .. } => {}
            // Its socket is never reconnected.
            ToInit::Token { .. } => {}
            // The host's kernel sees these processes, so the daemon kills for memory itself.
            ToInit::Reclaim { .. } => {}
            // Commands write to descriptors the daemon holds, so a slow reader stalls them already.
            ToInit::Consumed { .. } => {}
            ToInit::Connect { id, port, nonce } => {
                if ports {
                    start_ingress(id, port, Path::new(wire::PORTS_SOCKET), nonce);
                }
            }
            ToInit::Freeze { frozen } => {
                // kill(-1) from pid 1 reaches every process in the namespace except pid 1.
                // SAFETY: plain kill.
                unsafe { libc::kill(-1, if frozen { libc::SIGSTOP } else { libc::SIGCONT }) };
            }
            ToInit::Signal { id, signal } => {
                if let Some((pid, _)) = running.iter().find(|(_, v)| **v == id) {
                    // SAFETY: the command leads its own process group (see spawn).
                    unsafe { libc::kill(-*pid, signal) };
                }
            }
            ToInit::Spawn {
                id,
                argv,
                env,
                cwd,
                tty,
                confirm,
                ..
            } => {
                if received.len() != 3 || argv.is_empty() {
                    send(&FromInit::Failed {
                        id,
                        failure: failure_of(fail_msg(
                            "request",
                            "spawn needs argv and three descriptors",
                        )),
                    });
                    send(&FromInit::Exited {
                        id,
                        code: SETUP_FAILED,
                        signal: None,
                    });
                    continue;
                }
                // A terminal's caller learns at once whether the program started, so it never
                // opens a session for a program that isn't there: execve closes this pipe, a
                // failure writes to it first.
                let status = match tty.is_some() || confirm {
                    true => match cloexec_pipe() {
                        Ok(p) => Some(p),
                        Err(f) => {
                            send(&FromInit::Failed {
                                id,
                                failure: failure_of(f),
                            });
                            send(&FromInit::Exited {
                                id,
                                code: SETUP_FAILED,
                                signal: None,
                            });
                            continue;
                        }
                    },
                    false => None,
                };
                // SAFETY: pid 1 is single-threaded, so the child may run any code.
                let pid = unsafe { libc::fork() };
                if pid == 0 {
                    let f = spawn_child(&mut prepared, &argv, &env, &cwd, &received, tty.is_some());
                    let failure = failure_of(f);
                    match &status {
                        Some((_, w)) => {
                            use std::os::fd::AsRawFd;
                            let body = serde_json::to_vec(&failure).unwrap_or_default();
                            // SAFETY: writes to the pipe this child holds.
                            unsafe { libc::write(w.as_raw_fd(), body.as_ptr().cast(), body.len()) };
                        }
                        None => send(&FromInit::Failed { id, failure }),
                    }
                    // SAFETY: exits the child without running pid 1's destructors.
                    unsafe { libc::_exit(SETUP_FAILED) }
                }
                if pid > 0
                    && let Some((r, w)) = status
                {
                    drop(w);
                    let mut body = Vec::new();
                    let _ = std::io::Read::read_to_end(&mut std::fs::File::from(r), &mut body);
                    if !body.is_empty() {
                        let mut st = 0;
                        // SAFETY: reaps our own child, so its exit isn't reported twice.
                        unsafe { libc::waitpid(pid, &mut st, 0) };
                        if let Ok(failure) = serde_json::from_slice(&body) {
                            send(&FromInit::Failed { id, failure });
                        }
                        send(&FromInit::Exited {
                            id,
                            code: SETUP_FAILED,
                            signal: None,
                        });
                        drop(received);
                        continue;
                    }
                }
                if pid < 0 {
                    send(&FromInit::Failed {
                        id,
                        failure: failure_of(last_err("fork")),
                    });
                    send(&FromInit::Exited {
                        id,
                        code: SETUP_FAILED,
                        signal: None,
                    });
                } else {
                    running.insert(pid, id);
                    send(&FromInit::Started { id, pid });
                }
                drop(received);
            }
        }
    }
}

/// A wait status as an exit code (128 + the signal when killed) and the signal.
pub(crate) fn exit_status(st: libc::c_int) -> (i32, Option<i32>) {
    if libc::WIFEXITED(st) {
        (libc::WEXITSTATUS(st), None)
    } else {
        (128 + libc::WTERMSIG(st), Some(libc::WTERMSIG(st)))
    }
}

fn cloexec_pipe() -> Result<(std::os::fd::OwnedFd, std::os::fd::OwnedFd)> {
    use std::os::fd::FromRawFd;
    let mut fds = [0; 2];
    // SAFETY: pipe2 fills a two-element array.
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } < 0 {
        return Err(last_err("pipe"));
    }
    // SAFETY: both descriptors were just created and are owned by nobody else.
    Ok(unsafe {
        (
            std::os::fd::OwnedFd::from_raw_fd(fds[0]),
            std::os::fd::OwnedFd::from_raw_fd(fds[1]),
        )
    })
}

fn failure_of(f: Failure) -> SetupFailure {
    SetupFailure {
        stage: f.stage.into(),
        errno: f.errno,
        message: f.message,
    }
}

/// The forked child: stdio, its own process group, the prepared policy, then execve. Returns
/// only on failure.
fn spawn_child(
    prepared: &mut Prepared,
    argv: &[String],
    env: &[(String, String)],
    cwd: &Path,
    stdio: &[std::os::fd::OwnedFd],
    tty: bool,
) -> Failure {
    use std::os::fd::AsRawFd;
    // SAFETY: plain descriptor and signal-mask calls in a single-threaded child.
    unsafe {
        for (target, fd) in stdio.iter().enumerate() {
            if libc::dup2(fd.as_raw_fd(), target as i32) < 0 {
                return last_err("dup2");
            }
        }
        // Signals blocked in pid 1 would stay blocked across execve.
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigprocmask(libc::SIG_SETMASK, &set, std::ptr::null_mut());
        if tty {
            // A terminal's session leader: the slave becomes the controlling terminal, so
            // job control and ^C reach the foreground group. The session is a group too, so a
            // kill still reaches everything the program starts.
            if libc::setsid() < 0 {
                return last_err("setsid");
            }
            if libc::ioctl(0, libc::TIOCSCTTY, 0) < 0 {
                return last_err("ioctl(TIOCSCTTY)");
            }
        } else {
            // Own process group, so a timeout or kill reaches everything the program starts.
            libc::setpgid(0, 0);
        }
    }
    if let Err(e) = std::env::set_current_dir(cwd) {
        return fail_at("chdir", e, cwd.display());
    }
    if let Err(f) = prepared.apply() {
        return f;
    }
    let mut cmd = Command::new(&argv[0]);
    cmd.args(&argv[1..])
        .env_clear()
        .envs(env.iter().map(|(k, v)| (k, v)));
    let e = cmd.exec();
    fail_at("execve", e, &argv[0])
}

fn landlock_abi() -> i64 {
    // SAFETY: with the VERSION flag the kernel only returns the ABI number.
    unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            std::ptr::null::<libc::c_void>(),
            0usize,
            1u32,
        )
    }
}

fn canonical(p: &Path) -> PathBuf {
    std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
}

mod ll {
    pub use landlock::{
        ABI, Access, AccessFs, AccessNet, NetPort, PathBeneath, PathFd, Ruleset, RulesetAttr,
        RulesetCreatedAttr, RulesetStatus,
    };
}

/// Rights through ABI 9, which adds `ResolveUnix` (connect to pathname Unix sockets). Best
/// effort keeps older kernels working; `min_landlock_abi` was checked first, so a runtime that
/// requires more never runs with less.
const TARGET_ABI: ll::ABI = ll::ABI::V9;

/// Builds one layer's ruleset. `None` when the layer restricts nothing; the flag says whether
/// every granted path existed (a missing one gets no rule, so the ruleset is incomplete).
fn build_ruleset(
    layer: &Layer,
    roots: Option<&[PathBuf]>,
) -> Result<Option<(landlock::RulesetCreated, bool)>> {
    use ll::{Access as _, RulesetAttr as _, RulesetCreatedAttr as _};
    if layer.fs.is_none() && layer.net.is_none() {
        return Ok(None);
    }
    let mut complete = true;
    let lerr = |e: landlock::RulesetError| fail_msg("landlock", e.to_string());
    let mut rs = ll::Ruleset::default();
    if layer.fs.is_some() {
        rs = rs
            .handle_access(ll::AccessFs::from_all(TARGET_ABI))
            .map_err(lerr)?;
    }
    if layer.net.is_some() {
        rs = rs.handle_access(ll::AccessNet::ConnectTcp).map_err(lerr)?;
    }
    let mut created = rs.create().map_err(lerr)?;
    for Grant { path, access } in layer.fs.iter().flatten() {
        let real = canonical(path);
        if !real.exists() {
            complete = false;
            continue;
        }
        if let Some(roots) = roots
            && !roots.iter().any(|r| is_beneath(&real, r))
        {
            return Err(fail_msg(
                "landlock",
                format!(
                    "{} resolves to {}, outside the platform's grants",
                    path.display(),
                    real.display()
                ),
            ));
        }
        let mut rights = landlock::BitFlags::<ll::AccessFs>::empty();
        // Not AccessFs::from_read: that set includes Execute, which would make every read grant
        // an execute grant too.
        if access.contains(Access::READ) {
            rights |= ll::AccessFs::ReadFile | ll::AccessFs::ReadDir;
        }
        if access.contains(Access::WRITE) {
            rights |= ll::AccessFs::from_write(TARGET_ABI);
        }
        if access.contains(Access::EXECUTE) {
            rights |= ll::AccessFs::Execute;
        }
        if !real.is_dir() {
            rights &= ll::AccessFs::from_file(TARGET_ABI);
        }
        let fd = ll::PathFd::new(&real)
            .map_err(|e| fail_msg("landlock", format!("{}: {e}", real.display())))?;
        created = created
            .add_rule(ll::PathBeneath::new(fd, rights))
            .map_err(lerr)?;
    }
    for g in layer.net.iter().flatten() {
        // UDP rules need ABI 10; until then the network namespace has no route out anyway.
        // A grant of every port of one host is the gateway's to enforce, not the kernel's.
        if g.proto == basera_core::NetProto::Tcp && g.port != basera_policy::ANY_PORT {
            created = created
                .add_rule(ll::NetPort::new(g.port, ll::AccessNet::ConnectTcp))
                .map_err(lerr)?;
        }
    }
    Ok(Some((created, complete)))
}

fn enforce(rs: landlock::RulesetCreated) -> Result<()> {
    let status = rs
        .restrict_self()
        .map_err(|e| fail_msg("landlock", e.to_string()))?;
    if status.ruleset == ll::RulesetStatus::NotEnforced {
        return Err(fail_msg(
            "landlock",
            "the kernel enforced none of this layer's rules",
        ));
    }
    Ok(())
}

mod files;
mod sandbox;
mod seccomp;

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::dial_local;

    /// `node -e "http.createServer().listen(3000, 'localhost')"` listens on ::1 only.
    #[test]
    fn a_server_on_ipv6_loopback_only_is_reached() {
        let Ok(l) = std::net::TcpListener::bind((std::net::Ipv6Addr::LOCALHOST, 0)) else {
            return eprintln!("SKIP: no IPv6 loopback here");
        };
        let port = l.local_addr().unwrap().port();
        assert!(
            dial_local(port).is_ok(),
            "::1 is tried when 127.0.0.1 refuses"
        );
        let v4 = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        assert!(dial_local(v4.local_addr().unwrap().port()).is_ok());
        drop(l);
        let err = dial_local(port).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::ConnectionRefused, "{err}");
    }
}
