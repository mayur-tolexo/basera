use basera_policy::wire::{self, ExecSpec, InitSpec, Mode, Request, SetupFailure};
use basera_policy::{Access, Grant, Layer, Layers, is_beneath};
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
    let req = match read_request() {
        Ok(r) => r,
        Err(f) => report(f),
    };
    let result = match req.mode {
        Mode::Init(spec) => init(spec),
        Mode::Exec(spec) => exec(spec),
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

/// Builds the agent's root on a tmpfs: read-only host directories, a few devices, fresh /proc
/// and /tmp, and the workspace. Nothing else of the host, in particular not the daemon's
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
/// `{"initPid": N}` on fd 4 once the root is ready.
fn init(spec: InitSpec) -> Result<()> {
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
        match build_root(&spec) {
            Ok(()) => {
                if spec.egress_socket.is_some() {
                    use std::os::fd::AsRawFd;
                    start_relay(w.as_raw_fd());
                }
                let _ = w.write_all(b"K");
                drop(w);
                reap_forever()
            }
            Err(f) => {
                let _ = w.write_all(format!("E{}: {}", f.stage, f.message).as_bytes());
                std::process::exit(SETUP_FAILED)
            }
        }
    }
    unsafe { libc::close(ready[1]) };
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
fn start_relay(ready_fd: RawFd) {
    // SAFETY: still single-threaded here; the child becomes the relay.
    let pid = unsafe { libc::fork() };
    if pid != 0 {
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
    let (Ok(mut c_read), Ok(mut u_write)) = (client.try_clone(), upstream.try_clone()) else {
        return;
    };
    let mut c_write = client;
    let mut u_read = upstream;
    let up = std::thread::spawn(move || {
        let _ = std::io::copy(&mut c_read, &mut u_write);
        let _ = u_write.shutdown(std::net::Shutdown::Write);
    });
    let _ = std::io::copy(&mut u_read, &mut c_write);
    let _ = c_write.shutdown(std::net::Shutdown::Write);
    let _ = up.join();
}

fn reap_forever() -> ! {
    loop {
        let mut st = 0;
        // SAFETY: reaps any child; pid 1 adopts every orphan in the namespace.
        let r = unsafe { libc::waitpid(-1, &mut st, 0) };
        if r < 0 {
            // SAFETY: nothing to reap; sleep until a signal or a new child.
            unsafe { libc::pause() };
        }
    }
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

fn setns_all(init_pid: i32) -> Result<()> {
    use std::os::fd::AsRawFd;
    // Open every namespace first: once we join the mount namespace, /proc is the agent's own
    // and the init's host pid no longer resolves. user goes first, since it grants the
    // capabilities the other joins need.
    let mut fds = vec![];
    for ns in ["user", "mnt", "net", "uts", "ipc", "pid"] {
        let path = format!("/proc/{init_pid}/ns/{ns}");
        let f = File::open(&path).map_err(|e| fail_at("open namespace", e, &path))?;
        fds.push((ns, f));
    }
    for (ns, f) in &fds {
        // SAFETY: f is an open namespace descriptor; we are single-threaded.
        check("setns", unsafe { libc::setns(f.as_raw_fd(), 0) }).map_err(|e| Failure {
            message: format!("{ns}: {}", e.message),
            ..e
        })?;
    }
    Ok(())
}

fn exec(spec: ExecSpec) -> Result<()> {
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
    join_cgroup(&spec.cgroup)?;
    setns_all(spec.init_pid)?;
    // SAFETY: single-threaded; the child enters the pid namespace joined above.
    let child = unsafe { libc::fork() };
    if child < 0 {
        return Err(last_err("fork"));
    }
    if child == 0 {
        // Own process group, so a timeout kills everything the program started.
        unsafe {
            libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
            libc::setpgid(0, 0);
        }
        if let Err(f) = run(&spec) {
            report(f)
        }
        unreachable_exit()
    }
    // The child writes setup failures itself; our copy would keep the daemon's read open.
    unsafe { libc::close(wire::STATUS_FD) };
    CHILD.store(child, std::sync::atomic::Ordering::SeqCst);
    // SAFETY: the handlers only call kill and _exit, both async-signal-safe.
    unsafe {
        libc::signal(libc::SIGTERM, on_term as *const () as libc::sighandler_t);
        libc::signal(libc::SIGUSR1, on_forward as *const () as libc::sighandler_t);
        libc::signal(libc::SIGUSR2, on_forward as *const () as libc::sighandler_t);
    }
    let mut st = 0;
    // SAFETY: waits for our own child.
    if unsafe { libc::waitpid(child, &mut st, 0) } < 0 {
        return Err(last_err("wait"));
    }
    let code = if libc::WIFEXITED(st) {
        libc::WEXITSTATUS(st)
    } else {
        128 + libc::WTERMSIG(st)
    };
    std::process::exit(code)
}

static CHILD: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(0);

/// The daemon's timeout signal: take the program's whole process group down with us.
extern "C" fn on_term(_: libc::c_int) {
    let child = CHILD.load(std::sync::atomic::Ordering::SeqCst);
    unsafe {
        if child > 0 {
            libc::kill(-child, libc::SIGKILL);
        }
        libc::_exit(124);
    }
}

/// Graceful signals from the daemon: USR1 becomes TERM and USR2 becomes INT for the group.
extern "C" fn on_forward(sig: libc::c_int) {
    let child = CHILD.load(std::sync::atomic::Ordering::SeqCst);
    let to = if sig == libc::SIGUSR1 {
        libc::SIGTERM
    } else {
        libc::SIGINT
    };
    if child > 0 {
        unsafe { libc::kill(-child, to) };
    }
}

fn unreachable_exit() -> ! {
    std::process::exit(SETUP_FAILED)
}

/// In the agent's namespaces: lock down, then become the agent's program.
fn run(spec: &ExecSpec) -> Result<()> {
    std::env::set_current_dir(&spec.cwd).map_err(|e| fail_at("chdir", e, spec.cwd.display()))?;
    // SAFETY: prctl with constant arguments.
    check("no_new_privs", unsafe {
        libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0)
    })?;
    seccomp::install()?;
    apply_landlock(&spec.layers)?;
    let mut cmd = Command::new(&spec.argv[0]);
    cmd.args(&spec.argv[1..])
        .env_clear()
        .envs(spec.env.iter().map(|(k, v)| (k, v)));
    let e = cmd.exec();
    Err(fail_at("execve", e, &spec.argv[0]))
}

fn apply_landlock(layers: &Layers) -> Result<()> {
    let roots: Vec<PathBuf> = layers
        .platform
        .fs
        .iter()
        .flatten()
        .map(|g| canonical(&g.path))
        .collect();
    for (name, layer) in layers.iter() {
        // Tenant and agent grants must resolve inside what the platform allows, so a symlink
        // cannot point a grant somewhere the platform never meant to expose.
        let check_roots = name != "platform";
        restrict(layer, check_roots.then_some(roots.as_slice())).map_err(|f| Failure {
            message: format!("{name} layer: {}", f.message),
            ..f
        })?;
    }
    Ok(())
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

fn restrict(layer: &Layer, roots: Option<&[PathBuf]>) -> Result<()> {
    use ll::{Access as _, RulesetAttr as _, RulesetCreatedAttr as _};
    if layer.fs.is_none() && layer.net.is_none() {
        return Ok(());
    }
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
        if g.proto == basera_core::NetProto::Tcp {
            created = created
                .add_rule(ll::NetPort::new(g.port, ll::AccessNet::ConnectTcp))
                .map_err(lerr)?;
        }
    }
    let status = created.restrict_self().map_err(lerr)?;
    if status.ruleset == ll::RulesetStatus::NotEnforced {
        return Err(fail_msg(
            "landlock",
            "the kernel enforced none of this layer's rules",
        ));
    }
    Ok(())
}

mod seccomp;
