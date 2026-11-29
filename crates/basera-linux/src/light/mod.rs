//! The Light tier (docs/design/m2-light-tier.md): namespaces, seccomp, cgroups and three
//! stacked Landlock rulesets on the host kernel. Access control for one trusted owner, not a
//! tenant boundary, which is why it reports `Isolation::AccessControl`.

mod cgroup;
mod helper;

use async_trait::async_trait;
use basera_core::{Checkpoint, Isolation, Tier};
use basera_platform::{
    AgentRef, Chunk, ExecIo, ExecLimits, ExecOutput, ExecSpec, InterpreterOutput, Isolator,
    PlatformError, ProbeStatus, RuntimeCapabilities, SandboxSpec, SandboxStats, SetupFailure,
    Signal, WorkerId, kernel,
};
use basera_policy::wire::{self, InitSpec, Mode, Request};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};

pub use cgroup::Cgroups;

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
}

impl LightConfig {
    pub fn new(exec_path: PathBuf) -> Self {
        Self {
            exec_path,
            ro_binds: DEFAULT_RO_BINDS.iter().map(PathBuf::from).collect(),
            cgroups: true,
            allow_without_cgroup: false,
        }
    }
}

struct Kernel {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

struct Worker {
    init_pid: i32,
    init: tokio::sync::Mutex<Option<Child>>,
    cgroup: Option<PathBuf>,
    spec: SandboxSpec,
    kernels: tokio::sync::Mutex<HashMap<String, Kernel>>,
}

pub struct LightRuntime {
    cfg: LightConfig,
    cgroups: Option<Cgroups>,
    unavailable: Option<String>,
    workers: Mutex<HashMap<String, Arc<Worker>>>,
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
            (true, None) => match Cgroups::take_over() {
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

    fn exec_request(
        &self,
        w: &Worker,
        argv: Vec<String>,
        env: Vec<(String, String)>,
        cwd: PathBuf,
    ) -> Request {
        Request {
            version: wire::VERSION,
            mode: Mode::Exec(wire::ExecSpec {
                init_pid: w.init_pid,
                cgroup: w.cgroup.clone(),
                layers: w.spec.layers.clone(),
                min_landlock_abi: w.spec.min_landlock_abi,
                argv,
                env,
                cwd,
            }),
        }
    }
}

fn base_env(extra: &[String]) -> Vec<(String, String)> {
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

async fn read_capped(
    mut r: impl AsyncRead + Unpin,
    cap: usize,
    sink: Option<tokio::sync::mpsc::Sender<Chunk>>,
    wrap: fn(Vec<u8>) -> Chunk,
) -> (Vec<u8>, bool) {
    let mut out = Vec::new();
    let mut truncated = false;
    let mut buf = [0u8; 8192];
    loop {
        let n = match r.read(&mut buf).await {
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
        let req = Request {
            version: wire::VERSION,
            mode: Mode::Init(InitSpec {
                workspace: workspace.to_path_buf(),
                ro_binds: self.cfg.ro_binds.clone(),
                cgroup: cgroup.clone(),
                hostname: agent.name.to_string(),
                egress_socket: spec.egress_socket.clone(),
            }),
        };
        let spawned = helper::spawn(
            &self.cfg.exec_path,
            &req,
            Stdio::null(),
            Stdio::null(),
            Stdio::piped(),
        )?;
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
        // Layers that restrict ports must still let programs reach the in-sandbox relay; the
        // gateway, not Landlock, decides which hosts and ports are reachable beyond it.
        let mut spec = spec.clone();
        if spec.egress_socket.is_some() {
            for layer in [
                &mut spec.layers.platform,
                &mut spec.layers.tenant,
                &mut spec.layers.agent,
            ] {
                if let Some(net) = layer.net.as_mut() {
                    net.push(basera_policy::PortGrant {
                        proto: basera_core::NetProto::Tcp,
                        port: wire::EGRESS_PROXY_PORT,
                        host: None,
                    });
                }
            }
        }
        let w = Arc::new(Worker {
            init_pid,
            init: tokio::sync::Mutex::new(Some(child)),
            cgroup,
            spec,
            kernels: tokio::sync::Mutex::new(HashMap::new()),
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
        let req = self.exec_request(&w, argv, base_env(&spec.env), cwd);
        let spawned = helper::spawn(
            &self.cfg.exec_path,
            &req,
            Stdio::null(),
            Stdio::piped(),
            Stdio::piped(),
        )?;
        let mut child = spawned.child;
        let status_file = spawned.status;
        let (stdout, stderr) = (child.stdout.take(), child.stderr.take());
        let pid = child.id().map(|p| p as i32).unwrap_or(0);
        let ExecIo { sink, mut signals } = io;
        let out_task = tokio::spawn(read_capped(
            stdout.ok_or_else(|| driver("no stdout"))?,
            limits.max_output,
            sink.clone(),
            Chunk::Stdout,
        ));
        let err_task = tokio::spawn(read_capped(
            stderr.ok_or_else(|| driver("no stderr"))?,
            limits.max_output,
            sink,
            Chunk::Stderr,
        ));
        let status_task = tokio::task::spawn_blocking(move || {
            use std::io::Read;
            let mut f = status_file;
            let mut b = Vec::new();
            let _ = f.read_to_end(&mut b);
            b
        });
        // The helper maps these onto the program's whole process group: USR1 -> TERM,
        // USR2 -> INT, TERM -> KILL (see basera-exec).
        let deadline = tokio::time::sleep(limits.timeout);
        tokio::pin!(deadline);
        let mut timed_out = false;
        let status = loop {
            tokio::select! {
                r = child.wait() => break r?,
                _ = &mut deadline, if !timed_out => {
                    timed_out = true;
                    kill(pid, libc::SIGTERM);
                }
                Some(sig) = async { match signals.as_mut() { Some(s) => s.recv().await, None => std::future::pending().await } } => {
                    kill(pid, match sig { Signal::Term => libc::SIGUSR1, Signal::Int => libc::SIGUSR2, Signal::Kill => libc::SIGTERM });
                }
            }
        };
        let code = status.code().unwrap_or(-1);
        let (out, out_trunc) = out_task.await.map_err(driver)?;
        let (err, err_trunc) = err_task.await.map_err(driver)?;
        let setup = status_task.await.map_err(driver)?;
        Ok(ExecOutput {
            stdout: String::from_utf8_lossy(&out).into_owned(),
            stderr: String::from_utf8_lossy(&err).into_owned(),
            exit_code: code,
            truncated: out_trunc || err_trunc,
            timed_out,
            setup_failure: setup_failure(&setup),
        })
    }

    async fn interpreter_run(
        &self,
        worker: &WorkerId,
        context: &str,
        code: &str,
        timeout: Duration,
    ) -> Result<InterpreterOutput, PlatformError> {
        let w = self.worker(worker)?;
        let mut kernels = w.kernels.lock().await;
        if !kernels.contains_key(context) {
            let argv = vec![
                "python3".into(),
                "-u".into(),
                "-c".into(),
                kernel::SCRIPT.into(),
            ];
            let req = self.exec_request(&w, argv, base_env(&[]), PathBuf::from("/workspace"));
            let spawned = helper::spawn(
                &self.cfg.exec_path,
                &req,
                Stdio::piped(),
                Stdio::piped(),
                Stdio::null(),
            )?;
            let (mut child, status) = spawned.status().await?;
            if let Some(f) = setup_failure(&status) {
                let _ = child.kill().await;
                return Err(driver(format!(
                    "could not start python3 in the sandbox: {}",
                    f.message
                )));
            }
            let stdin = child.stdin.take().ok_or_else(|| driver("no stdin"))?;
            let stdout = BufReader::new(child.stdout.take().ok_or_else(|| driver("no stdout"))?);
            kernels.insert(
                context.to_owned(),
                Kernel {
                    child,
                    stdin,
                    stdout,
                },
            );
        }
        let Some(k) = kernels.get_mut(context) else {
            return Err(driver("interpreter missing"));
        };
        let call = async {
            k.stdin
                .write_all(kernel::request_line(code).as_bytes())
                .await?;
            k.stdin.flush().await?;
            let mut line = String::new();
            let n = k.stdout.read_line(&mut line).await?;
            Ok::<_, std::io::Error>((n, line))
        };
        match tokio::time::timeout(timeout, call).await {
            Ok(Ok((n, line))) if n > 0 => kernel::parse_response(&line).map_err(driver),
            outcome => {
                if let Some(mut k) = kernels.remove(context) {
                    let _ = k.child.kill().await;
                }
                Err(match outcome {
                    Err(_) => PlatformError::Timeout(
                        "the interpreter timed out; its state was reset".into(),
                    ),
                    _ => driver("the interpreter exited; its state was reset"),
                })
            }
        }
    }

    async fn stop(&self, worker: &WorkerId) -> Result<(), PlatformError> {
        let w = self
            .workers
            .lock()
            .map_err(|_| driver("worker table poisoned"))?
            .remove(&worker.0);
        let Some(w) = w else { return Ok(()) };
        for (_, mut k) in w.kernels.lock().await.drain() {
            let _ = k.child.kill().await;
        }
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

    async fn stats(&self, worker: &WorkerId) -> Result<SandboxStats, PlatformError> {
        let w = self.worker(worker)?;
        Ok(w.cgroup.as_deref().map(cgroup::stats).unwrap_or_default())
    }
}
