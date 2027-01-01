//! The Light tier (docs/design/m2-light-tier.md): namespaces, seccomp, cgroups and three
//! stacked Landlock rulesets on the host kernel. Access control for one trusted owner, not a
//! tenant boundary, which is why it reports `Isolation::AccessControl`.

mod cgroup;
mod control;
mod helper;
mod pty;

use async_trait::async_trait;
use basera_core::{Checkpoint, Isolation, Tier};
use basera_platform::{
    AgentRef, Chunk, ExecIo, ExecLimits, ExecOutput, ExecSpec, InterpreterOutput,
    InterpreterRequest, Isolator, PipeHandle, PlatformError, ProbeStatus, PtyHandle, PtySize,
    Resized, ResourceLimits, RuntimeCapabilities, SandboxSpec, SandboxStats, SetupFailure,
    TraceEvent, WorkerId, kernel,
};
use basera_policy::wire::{self, FromInit, InitSpec, Mode, Request, TtySize};
use control::{Control, Events};
use std::collections::HashMap;
use std::os::fd::{FromRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::unix::pipe;
use tokio::process::Child;

pub use cgroup::{Cgroups, Reclaimer, stats as cgroup_stats};

/// Inside the sandbox the agent sees these host directories read-only and nothing else.
pub const DEFAULT_RO_BINDS: &[&str] =
    &["/usr", "/bin", "/sbin", "/lib", "/lib64", "/lib32", "/etc"];

#[derive(Debug, Clone)]
pub struct LightConfig {
    /// Path to the `basera-exec` helper.
    pub exec_path: PathBuf,
    pub ro_binds: Vec<PathBuf>,
    /// Try to take over the daemon's cgroup for per-agent limits.
    pub cgroups: bool,
    /// Run agents without cgroup limits when the host does not delegate (M2 design D4).
    pub allow_without_cgroup: bool,
    /// Allow a root daemon to run Light agents. Off by default: the agent's uid 0 would be the
    /// host's root, so it could read every root-only file its grants cover (such as /etc/shadow).
    pub allow_root: bool,
    /// Report every command the agent's pid 1 starts and its exit, as a runtime trace.
    pub trace: bool,
    /// Host paths no sandbox may see, even under `ro_binds`: the daemon's own config and
    /// secrets. Each one inside a bind is covered by an empty one.
    pub hidden: Vec<PathBuf>,
    /// Watches open at once across every agent. Each is an inotify instance of the daemon's
    /// user, whose own tools share the kernel's limit on those (often 128).
    pub max_watches: usize,
}

/// [`LightConfig::max_watches`] unless configured.
pub const MAX_WATCHES: usize = 64;

impl LightConfig {
    pub fn new(exec_path: PathBuf) -> Self {
        Self {
            exec_path,
            ro_binds: DEFAULT_RO_BINDS.iter().map(PathBuf::from).collect(),
            cgroups: true,
            allow_without_cgroup: false,
            allow_root: false,
            trace: false,
            hidden: Vec::new(),
            max_watches: MAX_WATCHES,
        }
    }
}

struct Kernel {
    id: u64,
    events: Events,
    stdin: pipe::Sender,
    stdout: BufReader<pipe::Receiver>,
}

struct Worker {
    init_pid: i32,
    init: tokio::sync::Mutex<Option<Child>>,
    control: Arc<Control>,
    /// Gone with the worker, which removes its socket.
    ingress: Option<Arc<crate::ingress::Ingress>>,
    cgroup: Option<PathBuf>,
    kernels: crate::contexts::Contexts<Kernel>,
    trace: Mutex<Option<tokio::sync::mpsc::Receiver<TraceEvent>>>,
}

/// Trace events waiting for the daemon before more are counted as dropped.
const TRACE_BUFFER: usize = 1024;

/// A close-on-exec pipe: (read end, write end).
fn os_pipe() -> std::io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0; 2];
    // SAFETY: pipe2 fills a two-element array.
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: both descriptors were just created and are owned by nobody else.
    Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
}

fn dev_null() -> std::io::Result<OwnedFd> {
    Ok(std::fs::File::open("/dev/null")?.into())
}

/// Kills a pipe command whose start was given up on.
struct KillOnDrop(Option<(Arc<Control>, u64)>);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if let Some((control, id)) = self.0.take()
            && let Ok(rt) = tokio::runtime::Handle::try_current()
        {
            rt.spawn(async move { control.signal(id, libc::SIGKILL).await });
        }
    }
}

pub struct LightRuntime {
    cfg: LightConfig,
    cgroups: Option<Arc<Cgroups>>,
    unavailable: Option<String>,
    workers: Mutex<HashMap<String, Arc<Worker>>>,
    /// Watches open now, across agents.
    watching: Arc<std::sync::atomic::AtomicUsize>,
}

/// A watch's place in [`LightRuntime::watching`], given back when its thread ends.
struct WatchSlot(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for WatchSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl std::fmt::Debug for LightRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LightRuntime")
            .field("unavailable", &self.unavailable)
            .finish()
    }
}

fn driver(e: impl std::fmt::Display) -> PlatformError {
    PlatformError::Driver(e.to_string())
}

/// D1: without user, mount and network namespaces and Landlock, the sandbox would be weaker
/// than documented, so the runtime reports itself unavailable instead of degrading.
fn availability(cfg: &LightConfig) -> Option<String> {
    // SAFETY: plain getter.
    if unsafe { libc::geteuid() } == 0 && !cfg.allow_root {
        return Some(
            "the daemon runs as root, and Light agents would run as the host's root: use the gvisor runtime, or run basera as an ordinary user"
                .into(),
        );
    }
    if !cfg.exec_path.is_file() {
        return Some(format!("helper {} not found", cfg.exec_path.display()));
    }
    let report = crate::probe::host_report();
    for name in ["landlock", "user-namespaces", "network-namespaces"] {
        match report.probe(name) {
            Some(p) if p.status == ProbeStatus::Ok => {}
            Some(p) => return Some(format!("{name}: {}", p.detail)),
            None => return Some(format!("{name}: not probed")),
        }
    }
    None
}

impl LightRuntime {
    pub fn new(cfg: LightConfig) -> Self {
        let unavailable = availability(&cfg);
        let cgroups = match (cfg.cgroups, &unavailable) {
            (true, None) => match Cgroups::shared() {
                Ok(c) => Some(c),
                Err(e) => {
                    tracing::warn!(reason = %e, "no cgroup delegation; Light agents get no resource limits");
                    None
                }
            },
            _ => None,
        };
        Self {
            cfg,
            cgroups,
            unavailable,
            workers: Mutex::default(),
            watching: Arc::default(),
        }
    }

    fn worker(&self, id: &WorkerId) -> Result<Arc<Worker>, PlatformError> {
        self.workers
            .lock()
            .map_err(|_| driver("worker table poisoned"))?
            .get(&id.0)
            .cloned()
            .ok_or_else(|| PlatformError::NotFound(id.0.clone()))
    }
}

pub(crate) fn base_env(extra: &[String]) -> Vec<(String, String)> {
    let mut env: Vec<(String, String)> = [
        (
            "PATH",
            "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        ),
        ("HOME", "/workspace"),
        ("LANG", "C.UTF-8"),
        ("TERM", "dumb"),
    ]
    .iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    for kv in extra {
        if let Some((k, v)) = kv.split_once('=') {
            env.retain(|(ek, _)| ek != k);
            env.push((k.to_string(), v.to_string()));
        }
    }
    env
}

/// `cwd` is relative to the workspace, or absolute inside it.
pub fn resolve_cwd(cwd: Option<&Path>) -> Result<PathBuf, PlatformError> {
    let ws = Path::new("/workspace");
    let p = match cwd {
        None => return Ok(ws.to_path_buf()),
        Some(c) if c.is_absolute() => c.to_path_buf(),
        Some(c) => ws.join(c),
    };
    if !basera_policy::is_normal_absolute(&p) || !p.starts_with(ws) {
        return Err(PlatformError::PolicyDenied {
            action: "cwd",
            target: p.display().to_string(),
        });
    }
    Ok(p)
}

/// After a command exits, how long to keep collecting output a background child may still be
/// writing to the same pipes, before returning what arrived.
const OUTPUT_GRACE: Duration = Duration::from_millis(100);

/// Reads until EOF, or until `stop` fires (the command exited and the grace ran out).
async fn read_capped(
    mut r: impl AsyncRead + Unpin,
    cap: usize,
    sink: Option<tokio::sync::mpsc::Sender<Chunk>>,
    wrap: fn(Vec<u8>) -> Chunk,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> (Vec<u8>, bool) {
    let mut out = Vec::new();
    let mut truncated = false;
    let mut buf = [0u8; 8192];
    loop {
        let read = tokio::select! {
            r = r.read(&mut buf) => r,
            _ = stop.wait_for(|s| *s) => break,
        };
        let n = match read {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        if let Some(s) = &sink {
            let _ = s.send(wrap(buf[..n].to_vec())).await;
        }
        let room = cap.saturating_sub(out.len());
        if n > room {
            truncated = true;
        }
        out.extend_from_slice(&buf[..n.min(room)]);
    }
    (out, truncated)
}

fn setup_failure(status: &[u8]) -> Option<SetupFailure> {
    if status.is_empty() {
        return None;
    }
    let f: wire::SetupFailure = serde_json::from_slice(status).ok()?;
    Some(SetupFailure {
        stage: f.stage,
        errno: f.errno,
        message: f.message,
    })
}

fn kill(pid: i32, sig: i32) {
    if pid > 0 {
        // SAFETY: signalling a pid we started.
        unsafe { libc::kill(pid, sig) };
    }
}

#[async_trait]
impl Isolator for LightRuntime {
    fn capabilities(&self) -> RuntimeCapabilities {
        RuntimeCapabilities {
            tier: Tier::Light,
            isolation: Isolation::AccessControl,
            exec: true,
            processes: false,
            interpreter: true,
            egress: true,
            transparent_egress: false,
            freeze: true,
            images: false,
            pty: true,
            pipes: true,
            ports: true,
            accelerators: false,
            display: false,
            checkpoint: Checkpoint::FilesystemOnly,
            unavailable: self.unavailable.clone(),
        }
    }

    async fn create(
        &self,
        agent: &AgentRef,
        workspace: &Path,
        spec: &SandboxSpec,
    ) -> Result<WorkerId, PlatformError> {
        if let Some(why) = &self.unavailable {
            return Err(driver(format!(
                "the Light tier is unavailable on this host: {why}"
            )));
        }
        let wants_limits = spec.resources != Default::default();
        let cgroup = match &self.cgroups {
            Some(c) => Some(c.create(&format!("agent-{}", agent.uid), &spec.resources)?),
            None if wants_limits => {
                return Err(driver(
                    "this agent requests resource limits but the host delegates no cgroup to basera",
                ));
            }
            None if !self.cfg.allow_without_cgroup => {
                return Err(driver(
                    "no cgroup delegation; set light.allow_without_cgroup = true to run Light agents without limits",
                ));
            }
            None => None,
        };
        // Layers that restrict ports must still let programs reach the in-sandbox relay; the
        // gateway, not Landlock, decides which hosts and ports are reachable beyond it.
        let mut layers = spec.layers.clone();
        if spec.egress_socket.is_some() {
            for layer in [&mut layers.platform, &mut layers.tenant, &mut layers.agent] {
                if let Some(net) = layer.net.as_mut() {
                    net.push(basera_policy::PortGrant {
                        proto: basera_core::NetProto::Tcp,
                        port: wire::EGRESS_PROXY_PORT,
                        host: None,
                    });
                }
            }
        }
        // Bound before pid 1 starts: it bind-mounts the socket into the sandbox. An agent whose
        // socket can't be bound (a path too long for a socket) still runs, without ports.
        let ingress = spec.ports_socket.as_deref().and_then(|path| {
            crate::ingress::Ingress::bind(path)
                .inspect_err(
                    |e| tracing::warn!(path = %path.display(), error = %e, "no ports socket"),
                )
                .ok()
        });
        let req = Request {
            version: wire::VERSION,
            mode: Mode::Init(InitSpec {
                workspace: workspace.to_path_buf(),
                ro_binds: self.cfg.ro_binds.clone(),
                cgroup: cgroup.clone(),
                hostname: spec
                    .hostname
                    .clone()
                    .unwrap_or_else(|| agent.name.to_string()),
                layers,
                min_landlock_abi: spec.min_landlock_abi,
                egress_socket: spec.egress_socket.clone(),
                ports_socket: ingress.as_ref().map(|i| i.path().to_path_buf()),
                hidden: self.cfg.hidden.clone(),
            }),
        };
        let (ours, theirs) = basera_policy::fdpass::pair()?;
        let spawned = {
            use std::os::fd::AsRawFd;
            helper::spawn(
                &self.cfg.exec_path,
                &req,
                theirs.as_raw_fd(),
                Stdio::null(),
                Stdio::null(),
                Stdio::piped(),
            )?
        };
        drop(theirs);
        let (mut child, status) = spawned.status().await?;
        let init_pid = match serde_json::from_slice::<serde_json::Value>(&status)
            .ok()
            .and_then(|v| v["initPid"].as_i64())
        {
            Some(p) => p as i32,
            None => {
                let mut err = String::new();
                if let Some(mut e) = child.stderr.take() {
                    let _ = e.read_to_string(&mut err).await;
                }
                let _ = child.kill().await;
                if let (Some(c), Some(dir)) = (&self.cgroups, &cgroup) {
                    c.remove(dir);
                }
                let why = setup_failure(&status)
                    .map(|f| format!("{}: {}", f.stage, f.message))
                    .unwrap_or(err);
                return Err(driver(format!(
                    "could not start the agent's sandbox: {why}"
                )));
            }
        };
        let (trace_tx, trace_rx) = match self.cfg.trace {
            true => {
                let (tx, rx) = tokio::sync::mpsc::channel(TRACE_BUFFER);
                (Some(tx), Some(rx))
            }
            false => (None, None),
        };
        let control = Control::start(ours, trace_tx)?;
        let w = Arc::new(Worker {
            init_pid,
            init: tokio::sync::Mutex::new(Some(child)),
            control,
            ingress,
            cgroup,
            kernels: Default::default(),
            trace: Mutex::new(trace_rx),
        });
        self.workers
            .lock()
            .map_err(|_| driver("worker table poisoned"))?
            .insert(agent.uid.clone(), w);
        Ok(WorkerId(agent.uid.clone()))
    }

    async fn exec(
        &self,
        worker: &WorkerId,
        spec: &ExecSpec,
        limits: ExecLimits,
        io: ExecIo,
    ) -> Result<ExecOutput, PlatformError> {
        let w = self.worker(worker)?;
        let cwd = resolve_cwd(spec.cwd.as_deref())?;
        let mut argv = vec![spec.program.clone()];
        argv.extend(spec.args.iter().cloned());
        let (out_r, out_w) = os_pipe()?;
        let (err_r, err_w) = os_pipe()?;
        let (stdin, feed) = match &spec.stdin {
            Some(data) => {
                let (r, w) = os_pipe()?;
                (r, Some((w, data.clone().into_bytes())))
            }
            None => (dev_null()?, None),
        };
        let (id, mut events) = w
            .control
            .spawn(argv, base_env(&spec.env), cwd, [&stdin, &out_w, &err_w])
            .await?;
        // pid 1 holds its own copies now; ours would keep the pipes from ever reaching EOF.
        drop((stdin, out_w, err_w));
        if let Some((w, data)) = feed {
            // Written beside the run, so a program that writes before it reads, or never reads,
            // isn't held up; closing the pipe after is the end of its input.
            let mut tx = pipe::Sender::from_owned_fd(w)?;
            tokio::spawn(async move {
                let _ = tx.write_all(&data).await;
            });
        }
        let ExecIo {
            sink, mut signals, ..
        } = io;
        let (stop_tx, stop) = tokio::sync::watch::channel(false);
        let out_task = tokio::spawn(read_capped(
            pipe::Receiver::from_owned_fd(out_r)?,
            limits.max_output,
            sink.clone(),
            Chunk::Stdout,
            stop.clone(),
        ));
        let err_task = tokio::spawn(read_capped(
            pipe::Receiver::from_owned_fd(err_r)?,
            limits.max_output,
            sink,
            Chunk::Stderr,
            stop,
        ));
        let deadline = tokio::time::sleep(limits.timeout);
        tokio::pin!(deadline);
        let mut timed_out = false;
        let mut failure = None;
        let code = loop {
            tokio::select! {
                ev = events.recv() => match ev {
                    // Output arrives on the pipes in this mode, never as frames.
                    Some(FromInit::Started { .. })
                    | Some(FromInit::Output { .. })
                    | Some(FromInit::Reclaimed { .. }) => {}
                    Some(FromInit::Failed { failure: f, .. }) => failure = Some(f),
                    Some(FromInit::Exited { code, .. }) => break code,
                    None => {
                        out_task.abort();
                        err_task.abort();
                        return Err(driver("the agent's sandbox stopped"));
                    }
                },
                _ = &mut deadline, if !timed_out => {
                    timed_out = true;
                    w.control.signal(id, libc::SIGKILL).await;
                }
                Some(sig) = async { match signals.as_mut() { Some(s) => s.recv().await, None => std::future::pending().await } } => {
                    let n = sig.number();
                    w.control.signal(id, n).await;
                }
            }
        };
        // A background child may still hold the pipes; don't wait for it beyond the grace.
        tokio::spawn(async move {
            tokio::time::sleep(OUTPUT_GRACE).await;
            let _ = stop_tx.send(true);
        });
        let (out, out_trunc) = out_task.await.map_err(driver)?;
        let (err, err_trunc) = err_task.await.map_err(driver)?;
        Ok(ExecOutput {
            stdout: String::from_utf8_lossy(&out).into_owned(),
            stderr: String::from_utf8_lossy(&err).into_owned(),
            exit_code: code,
            truncated: out_trunc || err_trunc,
            timed_out,
            setup_failure: failure.map(|f| SetupFailure {
                stage: f.stage,
                errno: f.errno,
                message: f.message,
            }),
            // Light's memory kills stop the sandbox; none is reported per command.
            oom_killed: false,
        })
    }

    async fn pty(
        &self,
        worker: &WorkerId,
        spec: &ExecSpec,
        size: PtySize,
    ) -> Result<PtyHandle, PlatformError> {
        let w = self.worker(worker)?;
        let cwd = resolve_cwd(spec.cwd.as_deref())?;
        let mut argv = vec![spec.program.clone()];
        argv.extend(spec.args.iter().cloned());
        let (master, slave) = pty::open(size)?;
        let (id, events) = w
            .control
            .spawn_tty(
                argv,
                base_env(&crate::tty_env(&spec.env)),
                cwd,
                &slave,
                TtySize {
                    cols: size.cols,
                    rows: size.rows,
                },
            )
            .await?;
        // pid 1 holds its own copy; ours would keep the terminal open after the command ends.
        drop(slave);
        pty::start(master, w.control.clone(), id, events, &spec.program).await
    }

    async fn pipe(&self, worker: &WorkerId, spec: &ExecSpec) -> Result<PipeHandle, PlatformError> {
        let w = self.worker(worker)?;
        let cwd = resolve_cwd(spec.cwd.as_deref())?;
        let mut argv = vec![spec.program.clone()];
        argv.extend(spec.args.iter().cloned());
        let (in_r, in_w) = os_pipe()?;
        let (out_r, out_w) = os_pipe()?;
        let (err_r, err_w) = os_pipe()?;
        let (id, mut events) = w
            .control
            .spawn_confirmed(argv, base_env(&spec.env), cwd, [&in_r, &out_w, &err_w])
            .await?;
        // pid 1 holds its own copies; ours would keep the pipes from ever reaching EOF.
        drop((in_r, out_w, err_w));
        // A call cut short before the handle exists leaves nothing running.
        let mut guard = KillOnDrop(Some((w.control.clone(), id)));
        crate::started(&mut events, &spec.program).await?;
        let (stdin, stdout, stderr) = (
            pipe::Sender::from_owned_fd(in_w)?,
            pipe::Receiver::from_owned_fd(out_r)?,
            pipe::Receiver::from_owned_fd(err_r)?,
        );
        guard.0 = None;
        let (signals, sig_rx) = tokio::sync::mpsc::channel(4);
        let control = w.control.clone();
        let exit = crate::follow_pipe(
            events,
            sig_rx,
            move |sig| {
                let control = control.clone();
                async move { control.signal(id, sig).await }
            },
            None,
        );
        Ok(PipeHandle {
            stdin: Box::new(stdin),
            stdout: Box::new(stdout),
            stderr: Box::new(stderr),
            signals,
            exit,
        })
    }

    async fn interpreter_run(
        &self,
        worker: &WorkerId,
        req: &InterpreterRequest,
        sink: Option<basera_platform::InterpreterSink>,
    ) -> Result<InterpreterOutput, PlatformError> {
        let w = self.worker(worker)?;
        let ctx = w.kernels.get(&req.context).await?;
        let mut slot = if req.wait {
            ctx.slot.lock().await
        } else {
            ctx.slot.try_lock().map_err(|_| {
                PlatformError::Busy(format!(
                    "interpreter context {:?} is running a cell",
                    req.context
                ))
            })?
        };
        if slot.is_none() {
            let argv = vec![
                "python3".into(),
                "-u".into(),
                "-c".into(),
                kernel::SCRIPT.into(),
            ];
            let (in_r, in_w) = os_pipe()?;
            let (out_r, out_w) = os_pipe()?;
            let null = dev_null()?;
            let (id, events) = w
                .control
                .spawn(
                    argv,
                    base_env(&req.env),
                    ctx.cwd.clone(),
                    [&in_r, &out_w, &null],
                )
                .await?;
            drop((in_r, out_w, null));
            ctx.started(id);
            *slot = Some(Kernel {
                id,
                events,
                stdin: pipe::Sender::from_owned_fd(in_w)?,
                stdout: BufReader::new(pipe::Receiver::from_owned_fd(out_r)?),
            });
        }
        let Some(k) = slot.as_mut() else {
            return Err(driver("interpreter missing"));
        };
        let id = k.id;
        let control = w.control.clone();
        let mut timed_out = false;
        let outcome: Result<InterpreterOutput, Option<std::io::Error>> = async {
            k.stdin
                .write_all(kernel::request_line(&req.code, &req.envs).as_bytes())
                .await
                .map_err(Some)?;
            k.stdin.flush().await.map_err(Some)?;
            let mut c = kernel::Collector::new(basera_platform::MAX_CELL_OUTPUT);
            let timer = tokio::time::sleep(req.timeout);
            tokio::pin!(timer);
            let mut line = String::new();
            loop {
                line.clear();
                let read = k.stdout.read_line(&mut line);
                tokio::pin!(read);
                // The read stays the same future across the timer, so no partial line is lost.
                let n = loop {
                    tokio::select! {
                        n = &mut read => break n.map_err(Some)?,
                        _ = &mut timer => {
                            if timed_out {
                                return Err(None);
                            }
                            // Ctrl-C first: the cell ends and the context keeps its state.
                            timed_out = true;
                            control.signal(id, libc::SIGINT).await;
                            timer.as_mut().reset(tokio::time::Instant::now() + basera_platform::INTERRUPT_GRACE);
                        }
                    }
                };
                if n == 0 {
                    return Err(Some(std::io::Error::other("the interpreter exited")));
                }
                let frame = kernel::parse_frame(&line).map_err(|e| Some(std::io::Error::other(e)))?;
                let end = matches!(frame, kernel::Frame::End { .. });
                if let (Some(s), Some(e)) = (&sink, c.push(frame)) {
                    let _ = s.send(e).await;
                }
                if end {
                    let mut out = c.finish();
                    out.timed_out = timed_out;
                    return Ok(out);
                }
            }
        }
        .await;
        match outcome {
            Ok(mut out) => {
                ctx.ran(out.memory_bytes);
                out.generation = Some(ctx.generation());
                Ok(out)
            }
            Err(why) => {
                let mut failure = None;
                ctx.lose_kernel();
                if let Some(mut k) = slot.take() {
                    w.control.signal(k.id, libc::SIGKILL).await;
                    // If python3 never started, pid 1 sent the reason before the exit.
                    let _ = tokio::time::timeout(Duration::from_secs(1), async {
                        while let Some(ev) = k.events.recv().await {
                            match ev {
                                FromInit::Failed { failure: f, .. } => failure = Some(f.message),
                                FromInit::Exited { .. } => break,
                                FromInit::Started { .. }
                                | FromInit::Output { .. }
                                | FromInit::Reclaimed { .. } => {}
                            }
                        }
                    })
                    .await;
                }
                if let Some(f) = failure {
                    return Err(driver(format!(
                        "could not start python3 in the sandbox: {f}"
                    )));
                }
                Err(match why {
                    None => PlatformError::Timeout(
                        "the interpreter didn't stop after an interrupt; its state was reset"
                            .into(),
                    ),
                    Some(_) => driver("the interpreter exited; its state was reset"),
                })
            }
        }
    }

    async fn interpreter_contexts(
        &self,
        worker: &WorkerId,
    ) -> Result<Vec<basera_platform::InterpreterContext>, PlatformError> {
        Ok(self.worker(worker)?.kernels.list().await)
    }

    async fn interpreter_create(
        &self,
        worker: &WorkerId,
        context: &str,
        cwd: Option<&Path>,
    ) -> Result<(), PlatformError> {
        let cwd = crate::contexts::context_cwd(cwd)?;
        self.worker(worker)?.kernels.create(context, cwd).await
    }

    async fn interpreter_stop(
        &self,
        worker: &WorkerId,
        context: &str,
        remove: bool,
    ) -> Result<bool, PlatformError> {
        let w = self.worker(worker)?;
        let Some(ctx) = w.kernels.find(context).await else {
            return Ok(false);
        };
        // A cell running there sees its interpreter exit and clears its own slot.
        if let Some(id) = ctx.lose_kernel() {
            w.control.signal(id, libc::SIGKILL).await;
        }
        if let Ok(mut slot) = ctx.slot.try_lock() {
            *slot = None;
        }
        if remove {
            w.kernels.remove(context).await;
        }
        Ok(true)
    }

    async fn connect_port(
        &self,
        worker: &WorkerId,
        port: u16,
    ) -> Result<Box<dyn basera_platform::PortStream>, PlatformError> {
        let w = self.worker(worker)?;
        let ingress = w
            .ingress
            .clone()
            .ok_or_else(|| driver("this agent was started without a ports socket"))?;
        let control = w.control.clone();
        let stream = ingress
            .connect(port, true, |id, nonce| async move {
                control.connect(id, port, nonce).await
            })
            .await?;
        Ok(Box::new(stream))
    }

    /// Watched by the daemon: the agent shares the host's kernel, so its changes and the API's
    /// both show here. Ends when its pid 1 does.
    async fn watch(
        &self,
        worker: &WorkerId,
        workspace: &Path,
        path: &Path,
        recursive: bool,
        max_depth: usize,
    ) -> Result<tokio::sync::mpsc::Receiver<basera_platform::WatchEvent>, PlatformError> {
        let w = self.worker(worker)?;
        let slot = WatchSlot(self.watching.clone());
        let max = self.cfg.max_watches;
        if self
            .watching
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            >= max
        {
            return Err(PlatformError::Exhausted(format!(
                "this host's Light agents already have {max} watches open"
            )));
        }
        let (ours, mut theirs) = std::os::unix::net::UnixStream::pair()?;
        let (ws, rel) = (workspace.to_path_buf(), path.to_path_buf());
        std::thread::Builder::new()
            .name("basera-watch".into())
            .spawn(move || {
                use basera_policy::watch::{Via, refuse, serve};
                let done = move || drop(slot);
                match std::fs::File::open(&ws).map(OwnedFd::from) {
                    Ok(root) => serve(
                        &mut theirs,
                        &root,
                        &rel,
                        recursive,
                        max_depth,
                        Via::Proc,
                        done,
                    ),
                    Err(e) => {
                        done();
                        refuse(&mut theirs, &e);
                    }
                }
            })
            .map_err(driver)?;
        ours.set_nonblocking(true)?;
        let stream = tokio::net::UnixStream::from_std(ours)?;
        crate::watching::follow(stream, path.to_path_buf(), w.control.closed(), None, None).await
    }

    async fn stop(&self, worker: &WorkerId) -> Result<(), PlatformError> {
        let w = self
            .workers
            .lock()
            .map_err(|_| driver("worker table poisoned"))?
            .remove(&worker.0);
        let Some(w) = w else { return Ok(()) };
        // Killing pid 1 below ends the interpreters along with everything else.
        w.kernels.clear().await;
        // Killing pid 1 of the namespace kills every process in it.
        kill(w.init_pid, libc::SIGKILL);
        if let Some(mut init) = w.init.lock().await.take() {
            let _ = init.kill().await;
        }
        if let (Some(c), Some(dir)) = (&self.cgroups, &w.cgroup) {
            c.remove(dir);
        }
        Ok(())
    }

    fn take_trace(&self, worker: &WorkerId) -> Option<tokio::sync::mpsc::Receiver<TraceEvent>> {
        self.worker(worker).ok()?.trace.lock().ok()?.take()
    }

    fn exited(&self, worker: &WorkerId) -> Option<tokio::sync::watch::Receiver<bool>> {
        self.worker(worker).ok().map(|w| w.control.closed())
    }

    fn exit_reason(&self, worker: &WorkerId) -> &'static str {
        match (
            &self.cgroups,
            self.worker(worker).ok().and_then(|w| w.cgroup.clone()),
        ) {
            (Some(c), Some(dir)) if c.oom_killed(&dir) => "OOMKilled",
            _ => "exited",
        }
    }

    async fn freeze(&self, worker: &WorkerId) -> Result<(), PlatformError> {
        let w = self.worker(worker)?;
        match &w.cgroup {
            // The cgroup freezer: invisible to the processes, and it covers ones forked later.
            Some(dir) => cgroup::set_frozen(dir, true).await.map_err(driver),
            // Without a cgroup, pid 1 stops everything else in the namespace.
            None => w.control.freeze(true).await.map_err(driver),
        }
    }

    async fn thaw(&self, worker: &WorkerId) -> Result<(), PlatformError> {
        let w = self.worker(worker)?;
        match &w.cgroup {
            Some(dir) => cgroup::set_frozen(dir, false).await.map_err(driver),
            None => w.control.freeze(false).await.map_err(driver),
        }
    }

    async fn stats(&self, worker: &WorkerId) -> Result<SandboxStats, PlatformError> {
        let w = self.worker(worker)?;
        Ok(w.cgroup.as_deref().map(cgroup::stats).unwrap_or_default())
    }

    async fn resize(
        &self,
        worker: &WorkerId,
        limits: &ResourceLimits,
    ) -> Result<Resized, PlatformError> {
        let w = self.worker(worker)?;
        match (&self.cgroups, &w.cgroup) {
            (Some(c), Some(dir)) => c.update(dir, limits, true).map_err(driver),
            _ => Ok(Resized::default()),
        }
    }
}
