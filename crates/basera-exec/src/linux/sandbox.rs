//! `basera-exec --sandbox SPEC`: pid 1 inside a sandbox someone else built (gVisor). The
//! sandbox already provides the namespaces and root, and gVisor implements no Landlock, so this
//! mode only applies the seccomp programs. Descriptors can't cross gVisor's host-socket bridge,
//! so stdio is framed: each command's output comes back as `Output` messages, or, for a pipe
//! attach, the command dials its stdio back to the daemon itself.
//!
//! The control socket is reconnected whenever it ends: after a checkpoint is restored, the old
//! connection reads EOF while every process, interpreter and pipe in here carries on.

use super::{
    Failure, Result, SETUP_FAILED, fail_at, fail_msg, last_err, seccomp, start_ingress, start_relay,
};
use base64::Engine;
use basera_policy::wire::{self, FromInit, SandboxInit, ToInit};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;

/// After a command exits, how long to keep collecting output a background child may still be
/// writing to the same pipes. Then the exit is reported and the pipes are let go.
const OUTPUT_GRACE: Duration = Duration::from_millis(100);

/// A running command's bookkeeping until its exit is reported.
struct Job {
    id: u64,
    pid: i32,
    /// Output pipes still open; `Exited` waits until both are drained.
    open: usize,
    exit: Option<(i32, Option<i32>, std::time::Instant)>,
    stdin: Option<OwnedFd>,
    /// A command's input pipe is written without blocking: what it hasn't taken yet waits
    /// here, so a large input it reads slowly, or never, can't stall this loop. A terminal's
    /// input is written directly.
    buffered: bool,
    pending: Vec<u8>,
    /// Close the input once `pending` is written.
    close_input: bool,
    /// Output bytes the daemon may have sent and not passed on before its pipes stop being
    /// read; `None` reads them as fast as they come.
    window: Option<usize>,
    /// Output sent and not yet [`ToInit::Consumed`].
    unacked: usize,
}

/// Its output waits in its pipes until the daemon passes on what it has.
fn held(job: &Job) -> bool {
    job.window.is_some_and(|w| job.unacked >= w)
}

/// Writes what the pipe takes now; on an error (the command closed its input or exited) the
/// rest is dropped with the pipe. A drained input asked to close is closed.
fn flush_input(job: &mut Job) {
    if let Some(fd) = &job.stdin {
        while !job.pending.is_empty() {
            // SAFETY: writes from our buffer to a pipe we own.
            let n = unsafe {
                libc::write(
                    fd.as_raw_fd(),
                    job.pending.as_ptr().cast(),
                    job.pending.len(),
                )
            };
            if n > 0 {
                job.pending.drain(..n as usize);
                continue;
            }
            if std::io::Error::last_os_error().kind() != std::io::ErrorKind::WouldBlock {
                job.pending.clear();
                job.stdin = None;
            }
            break;
        }
    }
    if job.pending.is_empty() && job.close_input {
        job.stdin = None;
    }
}

fn pipe() -> Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0; 2];
    // SAFETY: pipe2 fills a two-element array.
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } < 0 {
        return Err(last_err("pipe"));
    }
    // SAFETY: both descriptors were just created and are owned by nobody else.
    Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
}

fn connect(path: &Path) -> UnixStream {
    loop {
        if let Ok(s) = UnixStream::connect(path) {
            return s;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// After a restore the daemon takes only a connection that opens with the token it last
/// gave; one that predates tokens skips the hello. Nothing is awaited in return.
fn reconnect(path: &Path, token: Option<&str>) -> UnixStream {
    loop {
        let mut s = connect(path);
        let Some(token) = token else {
            return s;
        };
        let hello = wire::Reconnect::Hello {
            token: token.to_owned(),
        };
        if wire::write_frame(&mut s, &hello).is_ok() {
            return s;
        }
    }
}

pub fn serve(spec: SandboxInit) -> Result<()> {
    // A root agent's processes are uid 0 too: without this they could read the token from
    // pid 1's memory. Programs it execs are dumpable again.
    // SAFETY: prctl with constant arguments.
    if unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) } != 0 {
        return Err(last_err("dumpable"));
    }
    let seccomp = seccomp::programs()?;
    if spec.egress {
        start_relay(-1);
    }
    // SIGCHLD through a signalfd, so one poll() covers requests, exits and output.
    // SAFETY: sigset manipulation on a local set; signalfd with valid arguments.
    let sfd = unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGCHLD);
        libc::sigprocmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        libc::signalfd(-1, &set, libc::SFD_CLOEXEC | libc::SFD_NONBLOCK)
    };
    if sfd < 0 {
        return Err(last_err("signalfd"));
    }
    if spec.own_root {
        hostname_in_hosts();
    }
    let mut ctl = connect(&spec.control);
    let mut token: Option<String> = None;
    let mut jobs: HashMap<u64, Job> = HashMap::new();
    // Output pipe -> (job id, 1 or 2).
    let mut outputs: HashMap<RawFd, (u64, u8, OwnedFd)> = HashMap::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let mut fds = vec![
            libc::pollfd {
                fd: ctl.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: sfd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        fds.extend(
            outputs
                .iter()
                .filter(|(_, (id, _, _))| !jobs.get(id).is_some_and(held))
                .map(|(fd, _)| libc::pollfd {
                    fd: *fd,
                    events: libc::POLLIN,
                    revents: 0,
                }),
        );
        let inputs_from = fds.len();
        let waiting: HashMap<RawFd, u64> = jobs
            .values()
            .filter(|j| !j.pending.is_empty())
            .filter_map(|j| Some((j.stdin.as_ref()?.as_raw_fd(), j.id)))
            .collect();
        fds.extend(waiting.keys().map(|fd| libc::pollfd {
            fd: *fd,
            events: libc::POLLOUT,
            revents: 0,
        }));
        // Wake when the earliest exited job's output grace runs out; a held job's doesn't run.
        let timeout = jobs
            .values()
            .filter(|j| !held(j))
            .filter_map(|j| {
                j.exit
                    .map(|(_, _, at)| OUTPUT_GRACE.saturating_sub(at.elapsed()).as_millis() as i32)
            })
            .min()
            .unwrap_or(-1);
        // SAFETY: polls descriptors we own.
        if unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, timeout) } < 0 {
            continue;
        }
        let send = |ctl: &mut UnixStream, msg: &FromInit| {
            if wire::write_frame(ctl, msg).is_err() {
                // The daemon is gone or this is a restored checkpoint: reconnect and go on.
                *ctl = reconnect(&spec.control, token.as_deref());
                // A restore reconnects, and a fork restores under a name of its own.
                if spec.own_root {
                    hostname_in_hosts();
                }
                // Again on the new connection: a sandbox kept running has sessions waiting for it.
                let _ = wire::write_frame(ctl, msg);
            }
        };
        for p in &fds[inputs_from..] {
            if p.revents != 0
                && let Some(job) = waiting.get(&p.fd).and_then(|id| jobs.get_mut(id))
            {
                flush_input(job);
            }
        }
        for p in &fds[2..inputs_from] {
            if p.revents == 0 {
                continue;
            }
            // SAFETY: reads into our buffer from a pipe we own.
            let n = unsafe { libc::read(p.fd, buf.as_mut_ptr().cast(), buf.len()) };
            if n > 0 {
                if let Some((id, which, _)) = outputs.get(&p.fd) {
                    let msg = FromInit::Output {
                        id: *id,
                        fd: *which,
                        data: B64.encode(&buf[..n as usize]),
                    };
                    send(&mut ctl, &msg);
                    if let Some(job) = jobs.get_mut(id)
                        && job.window.is_some()
                    {
                        job.unacked += n as usize;
                    }
                }
                continue;
            }
            if let Some((id, _, fd)) = outputs.remove(&p.fd) {
                drop(fd);
                if let Some(job) = jobs.get_mut(&id) {
                    job.open -= 1;
                    if job.open == 0
                        && let Some((code, signal, _)) = job.exit
                    {
                        jobs.remove(&id);
                        send(&mut ctl, &FromInit::Exited { id, code, signal });
                    }
                }
            }
        }
        if fds[1].revents != 0 {
            let mut info = [0u8; std::mem::size_of::<libc::signalfd_siginfo>()];
            // SAFETY: drains the signalfd into a correctly sized buffer.
            while unsafe { libc::read(sfd, info.as_mut_ptr().cast(), info.len()) } > 0 {}
            loop {
                let mut st = 0;
                // SAFETY: reaps any child; pid 1 adopts every orphan in the sandbox.
                let pid = unsafe { libc::waitpid(-1, &mut st, libc::WNOHANG) };
                if pid <= 0 {
                    break;
                }
                let (code, signal) = super::exit_status(st);
                let Some(id) = jobs.values().find(|j| j.pid == pid).map(|j| j.id) else {
                    continue;
                };
                let done = match jobs.get_mut(&id) {
                    Some(job) => {
                        job.exit = Some((code, signal, std::time::Instant::now()));
                        job.open == 0
                    }
                    None => false,
                };
                if done {
                    jobs.remove(&id);
                    send(&mut ctl, &FromInit::Exited { id, code, signal });
                }
            }
        }
        // Grace over: report the exit and stop reading pipes a background child still holds.
        let overdue: Vec<u64> = jobs
            .values()
            .filter(|j| !held(j))
            .filter(|j| {
                j.exit
                    .is_some_and(|(_, _, at)| at.elapsed() >= OUTPUT_GRACE)
            })
            .map(|j| j.id)
            .collect();
        for id in overdue {
            if let Some(job) = jobs.remove(&id) {
                outputs.retain(|_, (owner, _, _)| *owner != id);
                if let Some((code, signal, _)) = job.exit {
                    send(&mut ctl, &FromInit::Exited { id, code, signal });
                }
            }
        }
        if fds[0].revents == 0 {
            continue;
        }
        let req: ToInit = match wire::read_frame(&mut ctl) {
            Ok(r) => r,
            Err(_) => {
                ctl = reconnect(&spec.control, token.as_deref());
                if spec.own_root {
                    hostname_in_hosts();
                }
                continue;
            }
        };
        match req {
            ToInit::Spawn {
                id,
                argv,
                env,
                cwd,
                stdin,
                tty,
                streams,
                root,
                window,
                ..
            } => match match &streams {
                Some(dials) => spawn_dialed(
                    &seccomp,
                    (spec.uid, spec.gid),
                    &argv,
                    &env,
                    Place {
                        root: root.as_deref(),
                        cwd: &cwd,
                        sync: None,
                    },
                    (spec.ports.as_deref(), dials),
                ),
                None => start(
                    &seccomp,
                    (spec.uid, spec.gid),
                    &argv,
                    &env,
                    Place {
                        root: root.as_deref(),
                        cwd: &cwd,
                        sync: None,
                    },
                    stdin,
                    tty,
                ),
            } {
                Ok(Started {
                    pid,
                    outs,
                    input,
                    buffered,
                }) => {
                    let open = outs.len();
                    for (which, fd) in outs {
                        outputs.insert(fd.as_raw_fd(), (id, which, fd));
                    }
                    jobs.insert(
                        id,
                        Job {
                            id,
                            pid,
                            open,
                            exit: None,
                            stdin: input,
                            buffered,
                            pending: Vec::new(),
                            close_input: false,
                            window: window.map(|w| w as usize),
                            unacked: 0,
                        },
                    );
                    send(&mut ctl, &FromInit::Started { id, pid });
                }
                Err(f) => {
                    let failure = wire::SetupFailure {
                        stage: f.stage.into(),
                        errno: f.errno,
                        message: f.message,
                    };
                    send(&mut ctl, &FromInit::Failed { id, failure });
                    send(
                        &mut ctl,
                        &FromInit::Exited {
                            id,
                            code: SETUP_FAILED,
                            signal: None,
                        },
                    );
                }
            },
            ToInit::Input { id, data } => {
                if let (Some(job), Ok(bytes)) = (jobs.get_mut(&id), B64.decode(&data))
                    && job.buffered
                {
                    job.pending.extend_from_slice(&bytes);
                    flush_input(job);
                } else if let (Some(job), Ok(bytes)) = (jobs.get(&id), B64.decode(data))
                    && let Some(fd) = &job.stdin
                {
                    let mut f = std::mem::ManuallyDrop::new(unsafe {
                        std::fs::File::from_raw_fd(fd.as_raw_fd())
                    });
                    let _ = f.write_all(&bytes);
                }
            }
            ToInit::CloseInput { id } => {
                if let Some(job) = jobs.get_mut(&id) {
                    job.close_input = true;
                    flush_input(job);
                }
            }
            ToInit::Signal { id, signal } => {
                if let Some(job) = jobs.get(&id) {
                    // SAFETY: the command leads its own process group.
                    unsafe { libc::kill(-job.pid, signal) };
                }
            }
            ToInit::Resize { id, cols, rows } => {
                // A terminal command's input end is its master, where the size lives.
                if let Some(fd) = jobs.get(&id).and_then(|j| j.stdin.as_ref()) {
                    set_size(fd.as_raw_fd(), wire::TtySize { cols, rows });
                }
            }
            // The gVisor driver freezes with runsc pause, outside the sandbox.
            ToInit::Freeze { .. } => {}
            ToInit::Token { token: t } => token = Some(t),
            ToInit::Consumed { id, bytes } => {
                if let Some(job) = jobs.get_mut(&id) {
                    let was = held(job);
                    job.unacked = job.unacked.saturating_sub(bytes as usize);
                    // An exited command's grace restarts once its pipes are read again.
                    if was
                        && !held(job)
                        && let Some((_, _, at)) = job.exit.as_mut()
                    {
                        *at = std::time::Instant::now();
                    }
                }
            }
            ToInit::Reclaim { id } => {
                let procs = processes();
                let keep = super::helpers(&procs.iter().map(|p| p.0).collect());
                let (pid, comm, rss_kb) = largest(&procs, &keep).unwrap_or((0, String::new(), 0));
                if pid > 0 {
                    // SAFETY: a pid read from this sandbox's own /proc, never pid 1.
                    unsafe { libc::kill(pid, libc::SIGKILL) };
                }
                send(
                    &mut ctl,
                    &FromInit::Reclaimed {
                        id,
                        pid,
                        comm,
                        rss_kb,
                    },
                );
            }
            ToInit::Connect { id, port, nonce } => {
                if let Some(ports) = &spec.ports {
                    start_ingress(id, port, ports, nonce);
                }
            }
            ToInit::File { id, nonce, change } => {
                if let Some(ports) = &spec.ports {
                    let hello = wire::IngressHello {
                        id,
                        nonce,
                        error: None,
                    };
                    super::files::start(hello, change, ports, (spec.uid, spec.gid), &seccomp);
                }
            }
            // Watched in here, the agent's own changes and the API's (made by `File`) both show.
            ToInit::Watch {
                id,
                nonce,
                path,
                recursive,
                max_depth,
            } => {
                if let Some(ports) = &spec.ports {
                    let hello = wire::IngressHello {
                        id,
                        nonce,
                        error: None,
                    };
                    let ids = (spec.uid, spec.gid);
                    super::files::child(hello, ports, ids, &seccomp, |daemon, root| {
                        use basera_policy::watch::{Via, serve};
                        serve(daemon, &root, &path, recursive, max_depth, Via::Cwd, || {})
                    });
                }
            }
        }
    }
}

/// Ends the line pid 1 adds to `/etc/hosts`, so it can tell its own from the image's.
const HOSTS_MARK: &str = "# basera hostname";

/// Names the sandbox's hostname in `/etc/hosts`, as Docker does: Java's getLocalHost, Erlang
/// and others look it up. Where the root is read-only this does nothing.
fn hostname_in_hosts() {
    let mut buf = [0u8; 256];
    // SAFETY: gethostname writes at most buf.len() bytes into a buffer we own.
    if unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) } != 0 {
        return;
    }
    let len = buf.iter().position(|b| *b == 0).unwrap_or(buf.len());
    let Ok(host) = std::str::from_utf8(&buf[..len]) else {
        return;
    };
    let hosts = std::fs::read_to_string("/etc/hosts").unwrap_or_default();
    let Some(new) = with_hostname(&hosts, host) else {
        return;
    };
    // Replaced, never half-written: everything in the sandbox reads this file.
    let tmp = "/etc/.hosts.basera.tmp";
    if std::fs::write(tmp, new)
        .and_then(|()| std::fs::rename(tmp, "/etc/hosts"))
        .is_err()
    {
        let _ = std::fs::remove_file(tmp);
    }
}

/// `hosts` naming `host` on a line of pid 1's own, replacing one it added for another name;
/// `None` when a line names it already.
fn with_hostname(hosts: &str, host: &str) -> Option<String> {
    if host.is_empty() || host.contains(char::is_whitespace) {
        return None;
    }
    let names = |l: &str| {
        l.split('#')
            .next()
            .unwrap_or_default()
            .split_whitespace()
            .skip(1)
            .any(|n| n == host)
    };
    if hosts.lines().any(names) {
        return None;
    }
    let mut out: String = hosts
        .lines()
        .filter(|l| !l.trim_end().ends_with(HOSTS_MARK))
        .map(|l| format!("{l}\n"))
        .collect();
    out.push_str(&format!("127.0.1.1\t{host}\t{HOSTS_MARK}\n"));
    Some(out)
}

/// One process of the sandbox: pid, name, resident KiB and `oom_score_adj`.
type Proc = (i32, String, u64, i32);

/// Every process this pid 1 can see, itself aside.
fn processes() -> Vec<Proc> {
    let Ok(dir) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    dir.flatten()
        .filter_map(|e| e.file_name().to_str()?.parse::<i32>().ok())
        .filter(|pid| *pid != std::process::id() as i32)
        .filter_map(|pid| {
            let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
            let field = |name: &str| {
                status
                    .lines()
                    .find_map(|l| l.strip_prefix(name))
                    .map(|v| v.trim().to_owned())
            };
            let rss = field("VmRSS:")
                .and_then(|v| v.split_whitespace().next()?.parse().ok())
                .unwrap_or(0);
            let adj = std::fs::read_to_string(format!("/proc/{pid}/oom_score_adj"))
                .ok()
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0);
            Some((pid, field("Name:").unwrap_or_default(), rss, adj))
        })
        .collect()
}

/// The process a kernel's OOM killer would pick, roughly: the largest, never one that opted out
/// nor one of pid 1's own helpers in `keep`.
fn largest(procs: &[Proc], keep: &std::collections::BTreeSet<i32>) -> Option<(i32, String, u64)> {
    procs
        .iter()
        .filter(|(pid, _, rss, adj)| *pid > 1 && *rss > 0 && *adj > -1000 && !keep.contains(pid))
        .max_by_key(|(_, _, rss, _)| *rss)
        .map(|(pid, comm, rss, _)| (*pid, comm.clone(), *rss))
}

/// A started command: its output descriptors (1 or 2, and the descriptor) and its input.
struct Started {
    pid: i32,
    outs: Vec<(u8, OwnedFd)>,
    input: Option<OwnedFd>,
    /// `input` is a non-blocking pipe (see `Job::buffered`).
    buffered: bool,
}

fn start(
    seccomp: &[seccompiler::BpfProgram],
    ids: (u32, u32),
    argv: &[String],
    env: &[(String, String)],
    place: Place<'_>,
    with_stdin: bool,
    tty: Option<wire::TtySize>,
) -> Result<Started> {
    if let Some(size) = tty {
        let (pid, master, input) = spawn_tty(seccomp, ids, argv, env, place, size)?;
        return Ok(Started {
            pid,
            outs: vec![(1, master)],
            input: Some(input),
            buffered: false,
        });
    }
    let (pid, out, err, input) = spawn(seccomp, ids, argv, env, place, with_stdin)?;
    if let Some(fd) = &input {
        // SAFETY: sets a flag on a pipe end we own; the command's end keeps blocking reads.
        unsafe {
            let flags = libc::fcntl(fd.as_raw_fd(), libc::F_GETFL);
            libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK);
        }
    }
    Ok(Started {
        pid,
        outs: vec![(1, out), (2, err)],
        buffered: input.is_some(),
        input,
    })
}

fn set_size(fd: RawFd, size: wire::TtySize) {
    let ws = libc::winsize {
        ws_row: size.rows,
        ws_col: size.cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: TIOCSWINSZ on a terminal descriptor we own, with a valid winsize.
    unsafe { libc::ioctl(fd, libc::TIOCSWINSZ, &ws) };
}

/// Opens a terminal pair in the sandbox's devpts: the master stays with pid 1, the slave's
/// path goes to the child.
fn open_pty(size: wire::TtySize) -> Result<(OwnedFd, std::ffi::CString)> {
    // SAFETY: posix_openpt/grantpt/unlockpt/ptsname_r on the descriptor just opened.
    unsafe {
        let m = libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC);
        if m < 0 {
            return Err(last_err("posix_openpt"));
        }
        let master = OwnedFd::from_raw_fd(m);
        if libc::grantpt(m) != 0 || libc::unlockpt(m) != 0 {
            return Err(last_err("unlockpt"));
        }
        let mut name = [0 as libc::c_char; 128];
        if libc::ptsname_r(m, name.as_mut_ptr(), name.len()) != 0 {
            return Err(last_err("ptsname"));
        }
        set_size(m, size);
        let path = std::ffi::CStr::from_ptr(name.as_ptr()).to_owned();
        Ok((master, path))
    }
}

/// Like [`spawn`], on a terminal: returns the pid, the master to read output from, and a
/// second master descriptor for input and resizing.
fn spawn_tty(
    seccomp: &[seccompiler::BpfProgram],
    ids: (u32, u32),
    argv: &[String],
    env: &[(String, String)],
    place: Place<'_>,
    size: wire::TtySize,
) -> Result<(i32, OwnedFd, OwnedFd)> {
    if place.root.is_some() {
        return Err(fail_msg("root", "a root is for commands with plain stdio"));
    }
    if argv.is_empty() {
        return Err(fail_msg("request", "empty argv"));
    }
    let (master, slave) = open_pty(size)?;
    let input = master
        .try_clone()
        .map_err(|e| fail_at("dup", e, "terminal"))?;
    let (st_r, st_w) = pipe()?;
    // SAFETY: this pid 1 is single-threaded (the relay is a separate process).
    let pid = unsafe { libc::fork() };
    if pid < 0 {
        return Err(last_err("fork"));
    }
    if pid == 0 {
        drop((master, input));
        let f = child_tty(seccomp, ids, argv, env, place, &slave);
        report(&st_w, f);
    }
    drop(st_w);
    wait_started(st_r, pid)?;
    Ok((pid, master, input))
}

/// The child's side of a failure before execve: written to the status pipe, then exit.
fn report(st_w: &OwnedFd, f: Failure) -> ! {
    let body = serde_json::to_vec(&wire::SetupFailure {
        stage: f.stage.into(),
        errno: f.errno,
        message: f.message,
    })
    .unwrap_or_default();
    let mut st =
        std::mem::ManuallyDrop::new(unsafe { std::fs::File::from_raw_fd(st_w.as_raw_fd()) });
    let _ = st.write_all(&body);
    // SAFETY: leaves the child without running pid 1's destructors.
    unsafe { libc::_exit(SETUP_FAILED) }
}

/// Reads the status pipe: empty once execve closed it, a failure otherwise.
fn wait_started(st_r: OwnedFd, pid: i32) -> Result<()> {
    let mut status = Vec::new();
    let _ = std::fs::File::from(st_r).read_to_end(&mut status);
    if status.is_empty() {
        return Ok(());
    }
    let f: wire::SetupFailure =
        serde_json::from_slice(&status).map_err(|e| fail_msg("spawn", e.to_string()))?;
    // The child already exited; reap it here so its exit isn't reported twice.
    let mut st = 0;
    // SAFETY: waits for our own child.
    unsafe { libc::waitpid(pid, &mut st, 0) };
    Err(Failure {
        stage: leak(f.stage),
        errno: f.errno,
        message: f.message,
    })
}

/// Forks and execs one command. A failure before execve comes back through a status pipe the
/// exec closes, so "not found" and "refused" are told apart from a non-zero exit.
fn spawn(
    seccomp: &[seccompiler::BpfProgram],
    ids: (u32, u32),
    argv: &[String],
    env: &[(String, String)],
    place: Place<'_>,
    with_stdin: bool,
) -> Result<(i32, OwnedFd, OwnedFd, Option<OwnedFd>)> {
    if argv.is_empty() {
        return Err(fail_msg("request", "empty argv"));
    }
    let (out_r, out_w) = pipe()?;
    let (err_r, err_w) = pipe()?;
    let (in_r, in_w) = if with_stdin {
        let (r, w) = pipe()?;
        (Some(r), Some(w))
    } else {
        (None, None)
    };
    let (st_r, st_w) = pipe()?;
    if let Some(root) = place.root
        && ids.0 != 0
    {
        traversable(root);
    }
    let sync = match place.root {
        Some(_) if ids.0 != 0 => Some(MapSync::new()?),
        _ => None,
    };
    let place = Place {
        sync: sync.as_ref().map(MapSync::child_ends),
        ..place
    };
    // SAFETY: this pid 1 is single-threaded (the relay is a separate process).
    let pid = unsafe { libc::fork() };
    if pid < 0 {
        return Err(last_err("fork"));
    }
    if pid == 0 {
        let f = child(
            seccomp,
            ids,
            argv,
            env,
            place,
            in_r.as_ref(),
            [&out_w, &err_w],
        );
        report(&st_w, f);
    }
    drop((out_w, err_w, in_r, st_w));
    if let Some(sync) = sync {
        sync.map(pid, ids);
    }
    wait_started(st_r, pid)?;
    Ok((pid, out_r, err_r, in_w))
}

/// Like [`spawn`], with the command's stdin, stdout and stderr being connections it dials to
/// the daemon's ports socket, one per hello, before it execs: pid 1 holds none of them, so the
/// daemon reading slowly holds the command up and nobody else.
fn spawn_dialed(
    seccomp: &[seccompiler::BpfProgram],
    ids: (u32, u32),
    argv: &[String],
    env: &[(String, String)],
    place: Place<'_>,
    (socket, dials): (Option<&Path>, &[wire::Dial; 3]),
) -> Result<Started> {
    if place.root.is_some() {
        return Err(fail_msg("root", "a root is for commands with plain stdio"));
    }
    if argv.is_empty() {
        return Err(fail_msg("request", "empty argv"));
    }
    let Some(socket) = socket else {
        return Err(fail_msg(
            "request",
            "this sandbox has no ports socket to stream over",
        ));
    };
    let (st_r, st_w) = pipe()?;
    // SAFETY: this pid 1 is single-threaded (the relay is a separate process).
    let pid = unsafe { libc::fork() };
    if pid < 0 {
        return Err(last_err("fork"));
    }
    if pid == 0 {
        let f = child_dialed(seccomp, ids, argv, env, place, socket, dials);
        report(&st_w, f);
    }
    drop(st_w);
    wait_started(st_r, pid)?;
    Ok(Started {
        pid,
        outs: vec![],
        input: None,
        buffered: false,
    })
}

/// The child of [`spawn_dialed`]: each stream is a dialled connection that opens with its hello.
fn child_dialed(
    seccomp: &[seccompiler::BpfProgram],
    ids: (u32, u32),
    argv: &[String],
    env: &[(String, String)],
    place: Place<'_>,
    socket: &Path,
    dials: &[wire::Dial; 3],
) -> Failure {
    for (target, d) in dials.iter().enumerate() {
        let mut s = match UnixStream::connect(socket) {
            Ok(s) => s,
            Err(e) => return fail_at("connect", e, socket.display()),
        };
        let hello = wire::IngressHello {
            id: d.id,
            nonce: d.nonce.clone(),
            error: None,
        };
        let mut line = serde_json::to_vec(&hello).unwrap_or_default();
        line.push(b'\n');
        if let Err(e) = s.write_all(&line) {
            return fail_at("connect", e, socket.display());
        }
        if s.as_raw_fd() == target as i32 {
            // Already in place (that standard descriptor was closed): keep it, inheritable.
            let fd = std::os::fd::IntoRawFd::into_raw_fd(s);
            // SAFETY: clears close-on-exec on the descriptor we just took.
            unsafe { libc::fcntl(fd, libc::F_SETFD, 0) };
            continue;
        }
        // SAFETY: dup2 onto a standard descriptor in a single-threaded child; the copy drops
        // close-on-exec, the original closes with `s`.
        if unsafe { libc::dup2(s.as_raw_fd(), target as i32) } < 0 {
            return last_err("dup2");
        }
    }
    // SAFETY: plain process-group call in a single-threaded child.
    unsafe { libc::setpgid(0, 0) };
    finish_child(seccomp, ids, argv, env, place)
}

/// Setup failure stages are a handful of fixed words; keep them `'static` like local ones.
fn leak(s: String) -> &'static str {
    match s.as_str() {
        "execve" => "execve",
        "chdir" => "chdir",
        "seccomp" => "seccomp",
        "dup2" => "dup2",
        "setgroups" => "setgroups",
        "setgid" => "setgid",
        "setuid" => "setuid",
        "connect" => "connect",
        "root" => "root",
        _ => "spawn",
    }
}

/// The terminal child: a new session whose controlling terminal is the slave, then the same
/// identity, privilege and seccomp steps as [`child`].
fn child_tty(
    seccomp: &[seccompiler::BpfProgram],
    ids: (u32, u32),
    argv: &[String],
    env: &[(String, String)],
    place: Place<'_>,
    slave: &std::ffi::CStr,
) -> Failure {
    // SAFETY: session, terminal and descriptor calls in a single-threaded child.
    unsafe {
        if libc::setsid() < 0 {
            return last_err("setsid");
        }
        let fd = libc::open(slave.as_ptr(), libc::O_RDWR);
        if fd < 0 {
            return last_err("open terminal");
        }
        if libc::ioctl(fd, libc::TIOCSCTTY, 0) < 0 {
            return last_err("ioctl(TIOCSCTTY)");
        }
        for target in 0..3 {
            if libc::dup2(fd, target) < 0 {
                return last_err("dup2");
            }
        }
        if fd > 2 {
            libc::close(fd);
        }
    }
    finish_child(seccomp, ids, argv, env, place)
}

fn child(
    seccomp: &[seccompiler::BpfProgram],
    (uid, gid): (u32, u32),
    argv: &[String],
    env: &[(String, String)],
    place: Place<'_>,
    stdin: Option<&OwnedFd>,
    [stdout, stderr]: [&OwnedFd; 2],
) -> Failure {
    // SAFETY: descriptor and signal-mask calls in a single-threaded child.
    unsafe {
        let null;
        let input = match stdin {
            Some(fd) => fd.as_raw_fd(),
            None => {
                null = libc::open(c"/dev/null".as_ptr(), libc::O_RDONLY);
                null
            }
        };
        for (target, fd) in [(0, input), (1, stdout.as_raw_fd()), (2, stderr.as_raw_fd())] {
            if libc::dup2(fd, target) < 0 {
                return last_err("dup2");
            }
        }
        libc::setpgid(0, 0);
    }
    finish_child(seccomp, (uid, gid), argv, env, place)
}

/// Where a command runs: `cwd`, inside `root` when the request gave it one (`ToInit::Spawn`).
#[derive(Clone, Copy)]
struct Place<'a> {
    root: Option<&'a Path>,
    cwd: &'a Path,
    /// The child's ends of [`MapSync`]: it says when its namespace exists, then waits for pid 1
    /// to map its user.
    sync: Option<(RawFd, RawFd)>,
}

/// pid 1 maps a non-root command's user into the namespace it made for `root`: from inside, that
/// needs the child to be dumpable, which would let the agent's processes reach it before its
/// seccomp filter is on.
struct MapSync {
    ready: (OwnedFd, OwnedFd),
    go: (OwnedFd, OwnedFd),
}

impl MapSync {
    fn new() -> Result<Self> {
        Ok(Self {
            ready: pipe()?,
            go: pipe()?,
        })
    }

    fn child_ends(&self) -> (RawFd, RawFd) {
        (self.ready.1.as_raw_fd(), self.go.0.as_raw_fd())
    }

    /// In pid 1, after the fork: waits for the child's namespace, writes its maps, lets it go.
    /// A child that failed first closes its end, and reports why on its status pipe.
    fn map(self, pid: i32, (uid, gid): (u32, u32)) {
        let Self { ready, go } = self;
        drop((ready.1, go.0));
        let mut b = [0u8; 1];
        // SAFETY: reads one byte into a local buffer from a pipe we own.
        if unsafe { libc::read(ready.0.as_raw_fd(), b.as_mut_ptr().cast(), 1) } != 1 {
            return;
        }
        // No setgroups "deny": that needs CAP_SYS_ADMIN, and pid 1's CAP_SETGID lets it write the
        // gid map without; the map holds only the command's own gid anyway.
        let ok = [
            (format!("/proc/{pid}/uid_map"), format!("{uid} {uid} 1")),
            (format!("/proc/{pid}/gid_map"), format!("{gid} {gid} 1")),
        ]
        .iter()
        .all(|(f, body)| std::fs::write(f, body).is_ok());
        let b = [u8::from(ok)];
        // SAFETY: writes one byte from a local buffer to a pipe we own.
        unsafe { libc::write(go.1.as_raw_fd(), b.as_ptr().cast(), 1) };
    }
}

fn mount(
    src: &str,
    dst: &Path,
    fstype: Option<&str>,
    flags: libc::c_ulong,
    data: Option<&str>,
) -> Result<()> {
    let c = |s: &str| std::ffi::CString::new(s).map_err(|_| fail_msg("root", "a path has a NUL"));
    let (src_c, dst_c) = (c(src)?, c(&dst.to_string_lossy())?);
    let fstype = fstype.map(c).transpose()?;
    let data = data.map(c).transpose()?;
    // SAFETY: valid C strings or null, as mount(2) takes them.
    let r = unsafe {
        libc::mount(
            src_c.as_ptr(),
            dst_c.as_ptr(),
            fstype.as_ref().map_or(std::ptr::null(), |f| f.as_ptr()),
            flags,
            data.as_ref()
                .map_or(std::ptr::null(), |d| d.as_ptr().cast()),
        )
    };
    if r != 0 {
        let e = std::io::Error::last_os_error();
        return Err(fail_at(
            "root",
            e,
            format!("mount {src} on {}", dst.display()),
        ));
    }
    Ok(())
}

/// Lets every user pass through the directories above `root`: the runtime creates a missing
/// mount point's parents (`/opt/basera`) as 0700 root's, which the agent's user can't enter.
/// Execute only, so their listings stay private.
fn traversable(root: &Path) {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    for dir in root.ancestors().skip(1) {
        if dir == Path::new("/") {
            break;
        }
        let Ok(m) = std::fs::metadata(dir) else {
            continue;
        };
        if m.uid() == 0 && m.is_dir() && m.mode() & 0o011 != 0o011 {
            let _ = std::fs::set_permissions(
                dir,
                std::fs::Permissions::from_mode((m.mode() & 0o7777) | 0o011),
            );
        }
    }
}

/// Moves this child into `root`: a user and mount namespace of its own (the user maps to
/// itself), `/proc` and `/dev` bound in, a private tmpfs at `/tmp`, then chroot. Runs as the
/// command's user, before seccomp, which forbids all of it afterwards.
fn enter_root(root: &Path, (uid, gid): (u32, u32), sync: Option<(RawFd, RawFd)>) -> Result<()> {
    // SAFETY: unshare with namespace flags only.
    if unsafe { libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNS) } != 0 {
        return Err(last_err("root"));
    }
    match sync {
        // Undumpable since it dropped to the agent's user, so pid 1 writes its maps.
        Some((ready, go)) => {
            let mut b = [1u8];
            // SAFETY: one byte to and from pipes this child holds.
            let ok = unsafe {
                libc::write(ready, b.as_ptr().cast(), 1) == 1
                    && libc::read(go, b.as_mut_ptr().cast(), 1) == 1
            };
            if !ok || b[0] != 1 {
                return Err(fail_msg("root", "pid 1 could not map the command's user"));
            }
        }
        // A root agent's command: uid 0 to itself needs CAP_SETFCAP, which it has.
        None => {
            for (file, body) in [
                ("/proc/self/setgroups", "deny".to_string()),
                ("/proc/self/uid_map", format!("{uid} {uid} 1")),
                ("/proc/self/gid_map", format!("{gid} {gid} 1")),
            ] {
                std::fs::write(file, body).map_err(|e| fail_at("root", e, file))?;
            }
        }
    }
    mount(
        "none",
        Path::new("/"),
        None,
        libc::MS_REC | libc::MS_PRIVATE,
        None,
    )?;
    for dir in ["proc", "dev"] {
        let to = root.join(dir);
        mount(
            &format!("/{dir}"),
            &to,
            None,
            libc::MS_BIND | libc::MS_REC,
            None,
        )?;
    }
    let tmp = root.join("tmp");
    let flags = libc::MS_NOSUID | libc::MS_NODEV;
    mount(
        "tmpfs",
        &tmp,
        Some("tmpfs"),
        flags,
        Some("mode=1777,size=64m"),
    )?;
    let c = std::ffi::CString::new(root.as_os_str().as_encoded_bytes())
        .map_err(|_| fail_msg("root", "the root has a NUL"))?;
    // SAFETY: a valid C string.
    if unsafe { libc::chroot(c.as_ptr()) } != 0 {
        return Err(fail_at(
            "root",
            std::io::Error::last_os_error(),
            root.display(),
        ));
    }
    Ok(())
}

/// Everything after stdio: signal mask, the agent's identity, no new privileges, root, cwd,
/// seccomp, execve. Returns only on failure.
fn finish_child(
    seccomp: &[seccompiler::BpfProgram],
    (uid, gid): (u32, u32),
    argv: &[String],
    env: &[(String, String)],
    place: Place<'_>,
) -> Failure {
    // SAFETY: signal-mask and identity calls in a single-threaded child.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigprocmask(libc::SIG_SETMASK, &set, std::ptr::null_mut());
        if uid != 0 {
            if libc::setgroups(0, std::ptr::null()) != 0 {
                return last_err("setgroups");
            }
            if libc::setgid(gid) != 0 {
                return last_err("setgid");
            }
            if libc::setuid(uid) != 0 {
                return last_err("setuid");
            }
        }
        if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
            return last_err("no_new_privs");
        }
    }
    if let Some(root) = place.root
        && let Err(f) = enter_root(root, (uid, gid), place.sync)
    {
        return f;
    }
    if let Err(e) = std::env::set_current_dir(place.cwd) {
        return fail_at("chdir", e, place.cwd.display());
    }
    for p in seccomp {
        if let Err(e) = seccompiler::apply_filter(p) {
            return fail_msg("seccomp", e.to_string());
        }
    }
    let mut cmd = Command::new(&argv[0]);
    cmd.args(&argv[1..])
        .env_clear()
        .envs(env.iter().map(|(k, v)| (k, v)));
    let e = cmd.exec();
    fail_at("execve", e, &argv[0])
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use std::os::unix::net::UnixListener;

    #[test]
    fn the_hostname_is_named_once_and_follows_a_fork() {
        let base = "127.0.0.1\tlocalhost\n";
        let named = with_hostname(base, "a1").unwrap();
        assert_eq!(named, format!("{base}127.0.1.1\ta1\t{HOSTS_MARK}\n"));
        assert_eq!(with_hostname(&named, "a1"), None, "named already");
        // A fork restores with its source's file and a name of its own.
        let forked = with_hostname(&named, "f2").unwrap();
        assert_eq!(forked, format!("{base}127.0.1.1\tf2\t{HOSTS_MARK}\n"));
        // The image's own line for the name is enough, and never removed.
        assert_eq!(
            with_hostname("10.0.0.5 box # mine\n10.0.0.6 a1\n", "a1"),
            None
        );
        assert_eq!(with_hostname("", "a b"), None, "never a name with spaces");
        assert_eq!(with_hostname("", "").as_deref(), None);
        assert_eq!(
            with_hostname("", "solo").unwrap(),
            format!("127.0.1.1\tsolo\t{HOSTS_MARK}\n"),
            "a missing or empty file"
        );
    }

    #[test]
    fn the_largest_process_is_picked_never_pid_1_nor_one_that_opted_out() {
        let p = |pid, rss, adj| (pid, format!("p{pid}"), rss, adj);
        let none = std::collections::BTreeSet::new();
        assert_eq!(
            largest(
                &[p(1, 9000, 0), p(7, 300, 0), p(9, 500, 0), p(11, 800, -1000)],
                &none
            ),
            Some((9, "p9".to_string(), 500))
        );
        assert_eq!(largest(&[p(1, 9000, 0)], &none), None, "nothing but pid 1");
        assert_eq!(
            largest(&[p(4, 0, 0)], &none),
            None,
            "a zombie holds nothing"
        );
        let relay = std::collections::BTreeSet::from([9]);
        assert_eq!(
            largest(&[p(7, 300, 0), p(9, 500, 0)], &relay),
            Some((7, "p7".to_string(), 300)),
            "never pid 1's own helper"
        );
        assert!(
            processes()
                .iter()
                .all(|(pid, ..)| *pid != std::process::id() as i32),
            "never itself"
        );
    }

    #[test]
    fn a_reconnect_opens_with_the_token_held() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.sock");
        let listener = UnixListener::bind(&path).unwrap();
        drop(reconnect(&path, Some("ab12")));
        let (mut s, _) = listener.accept().unwrap();
        let hello: wire::Reconnect = wire::read_frame(&mut s).unwrap();
        assert_eq!(
            hello,
            wire::Reconnect::Hello {
                token: "ab12".into()
            }
        );
    }

    #[test]
    fn without_a_token_a_reconnect_sends_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.sock");
        let listener = UnixListener::bind(&path).unwrap();
        drop(reconnect(&path, None));
        let (mut s, _) = listener.accept().unwrap();
        let mut rest = vec![];
        s.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty(), "{rest:?}");
    }
}
