//! Agent lifecycle and tools against a fake runtime, so they run on every OS. The real Light
//! tier is exercised by crates/basera-exec/tests/light.rs.

use crate::agents::{AgentManager, AgentsConfig, JournalSync};
use crate::{Principal, routes_with_agents};
use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use basera_core::{Checkpoint, Isolation, TenantId, Tier};
use basera_platform::accelerator::Accelerator;
use basera_platform::*;
use basera_snapshot::SnapshotStore as _;
use basera_store::Store;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tower::ServiceExt;

/// Watches the fake holds open: the path each watches, and where its changes go.
type Watching = Vec<(std::path::PathBuf, tokio::sync::mpsc::Sender<WatchEvent>)>;

#[derive(Default)]
struct Fake {
    isolation: Option<Isolation>,
    no_exec: bool,
    can_freeze: bool,
    can_image: bool,
    can_checkpoint: bool,
    created: Mutex<Vec<String>>,
    restored: Mutex<Vec<String>>,
    stopped: Mutex<Vec<String>>,
    frozen: Mutex<Vec<String>>,
    /// One per started sandbox: sending true is the sandbox dying.
    deaths: Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>,
    oom: std::sync::atomic::AtomicBool,
    /// What a live resize applies, and every resize asked for.
    resizes: Resized,
    resized: Mutex<Vec<ResourceLimits>>,
    /// Set when a `serve` program is signalled.
    killed: std::sync::atomic::AtomicBool,
    /// Every signal a `serve` program got.
    signalled: Mutex<Vec<Signal>>,
    /// What listens inside: port → a host address standing in for it.
    ports: Mutex<HashMap<u16, std::net::SocketAddr>>,
    /// Trace events the next sandbox reports.
    trace: Mutex<Vec<TraceEvent>>,
    /// The spec of every sandbox created, by agent name.
    specs: Mutex<Vec<(String, SandboxSpec)>>,
    /// How long each checkpoint takes.
    checkpoint_delay: Mutex<Duration>,
    /// How long each sandbox takes to start.
    start_delay: Mutex<Duration>,
    /// The spec of every terminal opened.
    ptys: Mutex<Vec<ExecSpec>>,
    /// Refuse every restore, as a checkpoint from another runtime version would be.
    fail_restore: std::sync::atomic::AtomicBool,
    /// While set, warm slots stay booting.
    hold_warm: std::sync::atomic::AtomicBool,
    /// Every sandbox raised to normal CPU priority.
    foregrounded: Mutex<Vec<String>>,
    /// `serve` commands: the last id given, those running per worker, and those a restored
    /// worker kept from its checkpoint.
    next_cmd: std::sync::atomic::AtomicU64,
    /// The environment each `serve` started with.
    serve_env: Mutex<Vec<Vec<String>>>,
    serve_timeouts: Mutex<Vec<Duration>>,
    serving: Mutex<HashMap<String, std::collections::BTreeSet<u64>>>,
    survivors: Mutex<HashMap<String, std::collections::BTreeSet<u64>>>,
    /// Interpreter contexts: id → (cwd, interpreters lost).
    contexts: Mutex<std::collections::BTreeMap<String, (std::path::PathBuf, u64)>>,
    /// Reports egress, so agents get a gateway.
    can_egress: bool,
    /// The memory a sandbox reports using; 4 KiB when unset.
    memory_used: std::sync::atomic::AtomicU64,
    /// The CPU a sandbox reports having used; 1.5 s when unset.
    cpu_used: std::sync::atomic::AtomicU64,
    /// Fails every stats read, as a runtime that can't report usage does.
    stats_fail: std::sync::atomic::AtomicBool,
    /// The spec of every sandbox restored.
    restored_specs: Mutex<Vec<SandboxSpec>>,
    /// Attaches accelerator devices.
    can_accelerate: bool,
    /// Stops fail, as when runsc can't delete a sandbox; creates fail.
    fail_stop: std::sync::atomic::AtomicBool,
    fail_create: std::sync::atomic::AtomicBool,
    /// Makes workspace changes itself, as gVisor does inside its sandbox.
    sandbox_files: bool,
    /// Each sandbox's workspace, by worker.
    workspaces: Mutex<HashMap<String, std::path::PathBuf>>,
    /// The workspace changes it made, as `op path`.
    changes: Arc<Mutex<Vec<String>>>,
    /// Open watches by worker, with the path each watches: a test plays their changes.
    watches: Mutex<HashMap<String, Watching>>,
    /// Pipe programs running now, and the spec of every one started.
    piped: Arc<std::sync::atomic::AtomicUsize>,
    pipe_specs: Mutex<Vec<ExecSpec>>,
    /// Refuse watches, as a host out of room for them does.
    no_watch_room: std::sync::atomic::AtomicBool,
    /// Gives agents displays: each sandbox created with one, by worker, and every op sent.
    can_display: bool,
    displays: Mutex<HashMap<String, basera_api::display::DisplaySpec>>,
    display_ops: Mutex<Vec<basera_api::display::Op>>,
    /// The next display reply, as a controller would write it, instead of a well-formed one.
    display_reply: Mutex<Option<basera_api::display::Reply>>,
    /// Answers as a protocol-1 controller restored from 0.6.0 does.
    display_v1: std::sync::atomic::AtomicBool,
    /// Checkpoints keep the sandbox running, as gVisor's do; every sandbox resumed after one.
    keeps: bool,
    kept_resumed: Mutex<Vec<String>>,
}

/// [`Fake`]'s workspace changes: plain host writes, recorded. A path under `out` leads out of
/// the workspace, as a symlink would.
struct FakeFiles {
    ws: std::path::PathBuf,
    changes: Arc<Mutex<Vec<String>>>,
}

impl FakeFiles {
    fn note(&self, op: &str, path: &std::path::Path) -> Result<std::path::PathBuf, PlatformError> {
        self.changes
            .lock()
            .unwrap()
            .push(format!("{op} {}", path.display()));
        if path.starts_with("out") {
            return Err(PlatformError::OutsideWorkspace(
                "the path leads out of /workspace".into(),
            ));
        }
        Ok(self.ws.join(path))
    }
}

#[async_trait]
impl WorkspaceFiles for FakeFiles {
    async fn write(
        &self,
        path: &std::path::Path,
        at: WriteAt,
    ) -> Result<Box<dyn FileWriter>, PlatformError> {
        use std::io::Seek;
        let p = self.note("write", path)?;
        if at.create {
            std::fs::create_dir_all(p.parent().unwrap())?;
        }
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(at.create)
            .truncate(at.truncate)
            .open(&p)?;
        let size = f.metadata()?.len();
        f.seek(std::io::SeekFrom::Start(at.offset))?;
        Ok(Box::new(FakeWriter {
            f,
            size,
            written: 0,
        }))
    }
    async fn set_len(&self, path: &std::path::Path, len: u64) -> Result<(), PlatformError> {
        let p = self.note("set_len", path)?;
        Ok(std::fs::OpenOptions::new()
            .write(true)
            .open(p)?
            .set_len(len)?)
    }
    async fn remove(&self, path: &std::path::Path, recursive: bool) -> Result<bool, PlatformError> {
        let p = self.note("remove", path)?;
        match std::fs::symlink_metadata(&p) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Ok(m) if m.is_dir() && recursive => std::fs::remove_dir_all(&p)?,
            Ok(m) if m.is_dir() => std::fs::remove_dir(&p)?,
            _ => std::fs::remove_file(&p)?,
        }
        Ok(true)
    }
    async fn rename(
        &self,
        from: &std::path::Path,
        to: &std::path::Path,
    ) -> Result<(), PlatformError> {
        let (src, dst) = (self.note("rename", from)?, self.note("to", to)?);
        std::fs::create_dir_all(dst.parent().unwrap())?;
        Ok(std::fs::rename(src, dst)?)
    }
}

struct FakeWriter {
    f: std::fs::File,
    size: u64,
    written: u64,
}

#[async_trait]
impl FileWriter for FakeWriter {
    fn size(&self) -> u64 {
        self.size
    }
    async fn write(&mut self, bytes: &[u8]) -> Result<(), PlatformError> {
        use std::io::Write;
        self.f.write_all(bytes)?;
        self.written += bytes.len() as u64;
        Ok(())
    }
    async fn finish(self: Box<Self>) -> Result<u64, PlatformError> {
        Ok(self.written)
    }
}

impl Fake {
    fn started_serves(&self) -> u64 {
        self.next_cmd.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// A long-running server: ends on a signal or its timeout, and stops with its sandbox
    /// (a checkpoint), when it stays running inside the checkpoint.
    async fn serve(
        &self,
        w: &WorkerId,
        id: u64,
        limits: ExecLimits,
        sink: Option<tokio::sync::mpsc::Sender<Chunk>>,
        mut signals: Option<tokio::sync::mpsc::Receiver<Signal>>,
    ) -> Result<ExecOutput, PlatformError> {
        self.serving
            .lock()
            .unwrap()
            .entry(w.0.clone())
            .or_default()
            .insert(id);
        if let Some(s) = &sink {
            let _ = s.send(Chunk::Stdout(b"listening\n".to_vec())).await;
        }
        let mut death = self.deaths.lock().unwrap().get(&w.0).map(|d| d.subscribe());
        let out = tokio::select! {
            sig = async { match signals.as_mut() { Some(r) => r.recv().await, None => std::future::pending().await } } => {
                if let Some(sig) = sig {
                    self.signalled.lock().unwrap().push(sig);
                }
                self.killed.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(ExecOutput { exit_code: 143, ..Default::default() })
            }
            _ = tokio::time::sleep(limits.timeout) => Ok(ExecOutput { timed_out: true, ..Default::default() }),
            _ = async { match death.as_mut() { Some(d) => { let _ = d.wait_for(|gone| *gone).await; } None => std::future::pending().await } } => {
                return Err(PlatformError::Driver("the agent's sandbox stopped".into()));
            }
        };
        if let Some(set) = self.serving.lock().unwrap().get_mut(&w.0) {
            set.remove(&id);
        }
        out
    }

    /// The context, made in the workspace on first use as the runtimes do.
    fn context(&self, id: &str) -> Result<String, PlatformError> {
        let mut c = self.contexts.lock().unwrap();
        if !c.contains_key(id) && c.len() >= MAX_CONTEXTS {
            return Err(PlatformError::Exhausted("too many".into()));
        }
        let (_, losses) = c.entry(id.to_owned()).or_insert(("/workspace".into(), 0));
        Ok(format!("1.{losses}"))
    }
}

impl Fake {
    fn kill(&self, worker: &str, oom: bool) {
        self.oom.store(oom, std::sync::atomic::Ordering::SeqCst);
        if let Some(tx) = self.deaths.lock().unwrap().get(worker) {
            tx.send_replace(true);
        }
    }
}

#[async_trait]
impl Isolator for Fake {
    fn capabilities(&self) -> RuntimeCapabilities {
        RuntimeCapabilities {
            tier: Tier::Light,
            isolation: self.isolation.unwrap_or(Isolation::TenantBoundary),
            exec: !self.no_exec,
            processes: !self.no_exec,
            interpreter: true,
            egress: self.can_egress,
            transparent_egress: false,
            freeze: self.can_freeze,
            images: self.can_image,
            pty: true,
            pipes: true,
            ports: true,
            accelerators: self.can_accelerate,
            display: self.can_display,
            checkpoint: if self.can_checkpoint {
                Checkpoint::Memory
            } else {
                Checkpoint::FilesystemOnly
            },
            unavailable: None,
        }
    }
    async fn create(
        &self,
        agent: &AgentRef,
        workspace: &std::path::Path,
        spec: &SandboxSpec,
    ) -> Result<WorkerId, PlatformError> {
        assert!(workspace.is_dir());
        let delay = *self.start_delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        if self.fail_create.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(PlatformError::Driver("runsc run failed".into()));
        }
        self.workspaces
            .lock()
            .unwrap()
            .insert(agent.uid.clone(), workspace.to_path_buf());
        self.created.lock().unwrap().push(agent.name.to_string());
        self.specs
            .lock()
            .unwrap()
            .push((agent.name.to_string(), spec.clone()));
        if let Some(d) = &spec.display {
            self.displays
                .lock()
                .unwrap()
                .insert(agent.uid.clone(), d.clone());
        }
        while agent.name.to_string().starts_with("warm-")
            && self.hold_warm.load(std::sync::atomic::Ordering::SeqCst)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.deaths
            .lock()
            .unwrap()
            .insert(agent.uid.clone(), tokio::sync::watch::channel(false).0);
        Ok(WorkerId(agent.uid.clone()))
    }
    fn files(&self, worker: &WorkerId) -> Option<Arc<dyn WorkspaceFiles>> {
        if !self.sandbox_files {
            return None;
        }
        let ws = self.workspaces.lock().unwrap().get(&worker.0)?.clone();
        Some(Arc::new(FakeFiles {
            ws,
            changes: self.changes.clone(),
        }))
    }
    async fn watch(
        &self,
        worker: &WorkerId,
        _workspace: &std::path::Path,
        path: &std::path::Path,
        _recursive: bool,
        _max_depth: usize,
    ) -> Result<tokio::sync::mpsc::Receiver<WatchEvent>, PlatformError> {
        if self.no_watch_room.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(PlatformError::Exhausted("no room".into()));
        }
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        self.watches
            .lock()
            .unwrap()
            .entry(worker.0.clone())
            .or_default()
            .push((path.to_path_buf(), tx));
        Ok(rx)
    }
    fn exited(&self, worker: &WorkerId) -> Option<tokio::sync::watch::Receiver<bool>> {
        self.deaths
            .lock()
            .unwrap()
            .get(&worker.0)
            .map(|t| t.subscribe())
    }
    fn exit_reason(&self, _: &WorkerId) -> &'static str {
        if self.oom.load(std::sync::atomic::Ordering::SeqCst) {
            "OOMKilled"
        } else {
            "exited"
        }
    }
    fn take_trace(&self, _: &WorkerId) -> Option<tokio::sync::mpsc::Receiver<TraceEvent>> {
        let events = std::mem::take(&mut *self.trace.lock().unwrap());
        if events.is_empty() {
            return None;
        }
        let (tx, rx) = tokio::sync::mpsc::channel(events.len().max(1));
        for e in events {
            tx.try_send(e).unwrap();
        }
        Some(rx)
    }
    async fn exec(
        &self,
        w: &WorkerId,
        spec: &ExecSpec,
        limits: ExecLimits,
        io: ExecIo,
    ) -> Result<ExecOutput, PlatformError> {
        let ExecIo {
            sink,
            mut signals,
            started,
        } = io;
        match spec.program.as_str() {
            "cat" => {
                let input = spec.stdin.clone().unwrap_or_default();
                if let Some(s) = &sink {
                    let _ = s.send(Chunk::Stdout(input.clone().into_bytes())).await;
                }
                Ok(ExecOutput {
                    stdout: input,
                    ..Default::default()
                })
            }
            "echo" => {
                let line = format!("{}\n", spec.args.join(" "));
                if let Some(s) = &sink {
                    for part in line.as_bytes().chunks(3) {
                        let _ = s.send(Chunk::Stdout(part.to_vec())).await;
                    }
                }
                Ok(ExecOutput {
                    stdout: line,
                    ..Default::default()
                })
            }
            "serve" => {
                self.serve_env.lock().unwrap().push(spec.env.clone());
                self.serve_timeouts.lock().unwrap().push(limits.timeout);
                let id = self
                    .next_cmd
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    + 1;
                if let Some(tx) = started {
                    let _ = tx.send(id);
                }
                self.serve(w, id, limits, sink, signals.take()).await
            }
            // Runs its sandbox out of memory: the kernel (or Basera) kills it mid-call.
            "oom" => {
                self.kill(&w.0, true);
                Err(PlatformError::Driver("the agent's sandbox stopped".into()))
            }
            "env" => Ok(ExecOutput {
                stdout: spec.env.join("\n"),
                ..Default::default()
            }),
            // Killed inside its sandbox for memory; the sandbox runs on.
            "oomed" => Ok(ExecOutput {
                exit_code: 137,
                oom_killed: true,
                ..Default::default()
            }),
            "forbidden" => Ok(ExecOutput {
                exit_code: 125,
                setup_failure: Some(SetupFailure {
                    stage: "execve".into(),
                    errno: 13,
                    message: "Permission denied".into(),
                }),
                ..Default::default()
            }),
            other => Ok(ExecOutput {
                exit_code: 127,
                setup_failure: Some(SetupFailure {
                    stage: "execve".into(),
                    errno: 2,
                    message: format!("{other}: not found"),
                }),
                ..Default::default()
            }),
        }
    }
    /// Echoes the context and code; a cell `show` also shows a value, `slow` times out
    /// keeping its state, `hang` is killed losing it, `busy` finds its context running a cell
    /// `envs` prints the cell's environment and `env` the one the interpreter starts with.
    async fn interpreter_run(
        &self,
        _: &WorkerId,
        req: &basera_platform::InterpreterRequest,
        sink: Option<basera_platform::InterpreterSink>,
    ) -> Result<InterpreterOutput, PlatformError> {
        use basera_platform::{InterpreterEvent, InterpreterResult};
        let generation = self.context(&req.context)?;
        if req.code == "busy" && !req.wait {
            return Err(PlatformError::Busy("running a cell".into()));
        }
        if req.code == "hang" {
            if let Some((_, losses)) = self.contexts.lock().unwrap().get_mut(&req.context) {
                *losses += 1;
            }
            return Err(PlatformError::Timeout("killed".into()));
        }
        let line = match req.code.as_str() {
            "envs" => format!("{:?}\n", req.envs),
            "env" => format!("{}\n", req.env.join("\n")),
            code => format!("{}:{code}\n", req.context),
        };
        if let Some(s) = &sink {
            let _ = s.send(InterpreterEvent::Stdout(line.clone())).await;
        }
        let mut out = InterpreterOutput {
            stdout: line,
            execution_count: Some(1),
            generation: Some(generation),
            ..Default::default()
        };
        if req.code == "show" {
            let r = InterpreterResult {
                data: serde_json::from_value(json!({"text/plain": "42", "text/html": "<b>42</b>"}))
                    .unwrap(),
                main: true,
            };
            if let Some(s) = &sink {
                let _ = s.send(InterpreterEvent::Result(r.clone())).await;
            }
            out.results.push(r);
        }
        if req.code == "slow" {
            out.timed_out = true;
            out.error = Some(basera_platform::InterpreterError {
                name: "KeyboardInterrupt".into(),
                value: String::new(),
                traceback: String::new(),
            });
        }
        Ok(out)
    }
    async fn interpreter_contexts(
        &self,
        _: &WorkerId,
    ) -> Result<Vec<InterpreterContext>, PlatformError> {
        Ok(self
            .contexts
            .lock()
            .unwrap()
            .iter()
            .map(|(id, (cwd, losses))| InterpreterContext {
                id: id.clone(),
                busy: false,
                cwd: cwd.clone(),
                memory_bytes: None,
                generation: format!("1.{losses}"),
            })
            .collect())
    }
    async fn interpreter_create(
        &self,
        _: &WorkerId,
        context: &str,
        cwd: Option<&std::path::Path>,
    ) -> Result<(), PlatformError> {
        let mut c = self.contexts.lock().unwrap();
        if c.contains_key(context) {
            return Err(PlatformError::Exists(format!("{context} exists")));
        }
        if c.len() >= MAX_CONTEXTS {
            return Err(PlatformError::Exhausted("too many".into()));
        }
        let cwd = cwd.map_or("/workspace".into(), std::path::Path::to_path_buf);
        c.insert(context.to_owned(), (cwd, 0));
        Ok(())
    }
    async fn interpreter_stop(
        &self,
        _: &WorkerId,
        context: &str,
        remove: bool,
    ) -> Result<bool, PlatformError> {
        let mut c = self.contexts.lock().unwrap();
        if remove {
            return Ok(c.remove(context).is_some());
        }
        Ok(c.get_mut(context).map(|(_, losses)| *losses += 1).is_some())
    }
    /// Echoes input; `exit` ends the program with code 0, a signal with 128 + 15.
    async fn pty(
        &self,
        _: &WorkerId,
        spec: &ExecSpec,
        size: PtySize,
    ) -> Result<PtyHandle, PlatformError> {
        if spec.program == "nope" {
            return Err(PlatformError::NotFound("nope: not found".into()));
        }
        self.ptys.lock().unwrap().push(spec.clone());
        let (out_tx, output) = tokio::sync::mpsc::channel(16);
        let (input, mut in_rx) = tokio::sync::mpsc::channel::<PtyInput>(16);
        let (exit_tx, exit) = tokio::sync::oneshot::channel();
        // `tick` writes a byte every 50 ms until it is hung up.
        let ticks = spec.program == "tick";
        tokio::spawn(async move {
            let _ = out_tx
                .send(format!("{}x{}$ ", size.cols, size.rows).into_bytes())
                .await;
            if ticks {
                loop {
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_millis(50)) => {
                            let _ = out_tx.send(b"t".to_vec()).await;
                        }
                        i = in_rx.recv() => if i.is_none() { break },
                    }
                }
            }
            let code = loop {
                match in_rx.recv().await {
                    Some(PtyInput::Data(d)) if d.starts_with(b"exit") => break 0,
                    Some(PtyInput::Data(d)) => {
                        let _ = out_tx.send(d).await;
                    }
                    Some(PtyInput::Resize(s)) => {
                        let _ = out_tx
                            .send(format!("[{}x{}]", s.cols, s.rows).into_bytes())
                            .await;
                    }
                    Some(PtyInput::Signal(_)) | None => break 143,
                }
            };
            drop(out_tx);
            let _ = exit_tx.send(code);
        });
        Ok(PtyHandle {
            output,
            input,
            exit,
        })
    }
    /// `cat` copies its input to its output; `split` writes `out` and `err` and exits 3;
    /// `sleep` runs until signalled; `flood` writes to its output for ever; `tick` writes a byte
    /// every 50 ms. Each ends, killed, with its sandbox.
    async fn pipe(&self, w: &WorkerId, spec: &ExecSpec) -> Result<PipeHandle, PlatformError> {
        use tokio::io::AsyncWriteExt;
        if !["cat", "split", "sleep", "flood", "tick"].contains(&spec.program.as_str()) {
            return Err(PlatformError::NotFound(format!(
                "{}: not found",
                spec.program
            )));
        }
        self.pipe_specs.lock().unwrap().push(spec.clone());
        let (stdin, mut prog_in) = tokio::io::duplex(1 << 16);
        let (mut prog_out, stdout) = tokio::io::duplex(1 << 16);
        let (mut prog_err, stderr) = tokio::io::duplex(1 << 16);
        let (signals, mut sig_rx) = tokio::sync::mpsc::channel(4);
        let (tx, exit) = tokio::sync::oneshot::channel();
        let mut death = self.deaths.lock().unwrap().get(&w.0).map(|d| d.subscribe());
        let (program, running) = (spec.program.clone(), self.piped.clone());
        running.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tokio::spawn(async move {
            let run = async {
                match program.as_str() {
                    "cat" => {
                        let _ = tokio::io::copy(&mut prog_in, &mut prog_out).await;
                        ExitStatus {
                            code: 0,
                            signal: None,
                        }
                    }
                    "split" => {
                        let _ = prog_out.write_all(b"out").await;
                        let _ = prog_err.write_all(b"err").await;
                        ExitStatus {
                            code: 3,
                            signal: None,
                        }
                    }
                    "tick" => {
                        loop {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            if prog_out.write_all(b"t").await.is_err() {
                                break;
                            }
                        }
                        ExitStatus {
                            code: 1,
                            signal: None,
                        }
                    }
                    "flood" => {
                        let block = vec![b'y'; 1 << 16];
                        while prog_out.write_all(&block).await.is_ok() {}
                        ExitStatus {
                            code: 1,
                            signal: None,
                        }
                    }
                    _ => std::future::pending().await,
                }
            };
            let status = tokio::select! {
                s = run => s,
                sig = sig_rx.recv() => ExitStatus::killed(sig.map_or(9, |s: Signal| s.number())),
                _ = async { match death.as_mut() { Some(d) => { let _ = d.wait_for(|gone| *gone).await; } None => std::future::pending().await } } => ExitStatus::killed(9),
            };
            running.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            let _ = tx.send(status);
        });
        Ok(PipeHandle {
            stdin: Box::new(stdin),
            stdout: Box::new(stdout),
            stderr: Box::new(stderr),
            signals,
            exit,
        })
    }
    /// A display that is always up: a PNG or JPEG header of its size for a screenshot, the
    /// pointer at (1, 2) after each action, and a `wait` of 9 s or more past its deadline.
    async fn display(
        &self,
        w: &WorkerId,
        op: basera_api::display::Op,
    ) -> Result<basera_api::display::Reply, PlatformError> {
        use basera_api::display::*;
        self.display_ops.lock().unwrap().push(op.clone());
        if let Some(r) = self.display_reply.lock().unwrap().take() {
            return Ok(r);
        }
        let Some(d) = self.displays.lock().unwrap().get(&w.0).cloned() else {
            return Ok(match op {
                Op::Status => Reply {
                    status: Some(DisplayStatus::default()),
                    ..Default::default()
                },
                _ => Reply {
                    error: Some(ControllerError {
                        code: "not_enabled".into(),
                        message: "no display".into(),
                    }),
                    ..Default::default()
                },
            });
        };
        // Real images, so the daemon can scale and cut them.
        let image = |format: ImageFormat| {
            use base64::Engine;
            let b = crate::agents::display_shape::encode(
                &crate::agents::display_shape::Rgb {
                    width: d.width,
                    height: d.height,
                    px: vec![200; (d.width * d.height * 3) as usize],
                },
                format,
                None,
            )
            .unwrap();
            Image {
                format,
                width: d.width,
                height: d.height,
                data: base64::engine::general_purpose::STANDARD.encode(b),
                token: Some("t1".into()),
                changed: None,
                scale: None,
                region: None,
                marks: None,
            }
        };
        let v1 = self.display_v1.load(std::sync::atomic::Ordering::SeqCst);
        let outdated = || Reply {
            error: Some(ControllerError {
                code: "not_supported".into(),
                message: "restart the agent to update it".into(),
            }),
            ..Default::default()
        };
        Ok(match op {
            Op::Status => Reply {
                status: Some(DisplayStatus {
                    enabled: true,
                    ready: true,
                    width: d.width,
                    height: d.height,
                    restarts: 0,
                    error: None,
                    protocol: PROTOCOL,
                    features: vec![FEATURE_A11Y.into(), FEATURE_OCR.into()],
                }),
                ..Default::default()
            },
            Op::A11y { .. } | Op::Ocr { .. } if v1 => outdated(),
            // A button the OCR also reads, and a line of text nothing else covers.
            Op::A11y { .. } => Reply {
                a11y: Some(A11yTree {
                    nodes: vec![A11yNode {
                        id: ":1.2|/org/a11y/atspi/accessible/7".into(),
                        depth: 4,
                        role: "button".into(),
                        name: "Pay now".into(),
                        description: String::new(),
                        states: vec!["showing".into(), "focusable".into()],
                        rect: Some(Rect {
                            x: 100,
                            y: 50,
                            width: 80,
                            height: 30,
                        }),
                        actions: vec![],
                        app: "Browser".into(),
                    }],
                    truncated: false,
                    walked: 40,
                    ms: 3,
                }),
                ..Default::default()
            },
            Op::Ocr { find, .. } => {
                let word = |text: &str, x, y, line| OcrText {
                    text: text.into(),
                    rect: Rect {
                        x,
                        y,
                        width: 30,
                        height: 12,
                    },
                    confidence: 90.0,
                    line: Some(line),
                };
                let words = vec![
                    word("Pay", 110, 58, 1),
                    word("now", 145, 58, 1),
                    word("Terms", 100, 200, 2),
                ];
                let matches = match find {
                    Some(f) => words
                        .into_iter()
                        .filter(|w| w.text.eq_ignore_ascii_case(&f))
                        .map(|w| OcrText { line: None, ..w })
                        .collect(),
                    None => words,
                };
                Reply {
                    ocr: Some(OcrResult {
                        matches,
                        cpu_ms: 4_000,
                        ms: 4_100,
                    }),
                    ..Default::default()
                }
            }
            Op::Screenshot {
                if_changed_since: Some(_),
                ..
            } if self.display_v1.load(std::sync::atomic::Ordering::SeqCst) => Reply {
                error: Some(ControllerError {
                    code: "not_supported".into(),
                    message: "restart the agent to update it".into(),
                }),
                ..Default::default()
            },
            Op::Screenshot {
                if_changed_since: Some(t),
                ..
            } if t == "t1" => Reply {
                unchanged: Some(t),
                ..Default::default()
            },
            Op::Screenshot { format, .. } => Reply {
                image: Some(image(format)),
                ..Default::default()
            },
            Op::Act { actions, .. } => {
                let mut act = ActResult::default();
                for (i, a) in actions.iter().enumerate() {
                    if matches!(a, Action::Wait { ms } if *ms >= 9000) {
                        act.failed_at = Some(i);
                        act.error = Some(ControllerError {
                            code: "timeout".into(),
                            message: "deadline".into(),
                        });
                        break;
                    }
                    let mut r = ActionResult {
                        x: 1,
                        y: 2,
                        ..Default::default()
                    };
                    match a {
                        Action::Move { x, y }
                        | Action::Click {
                            x: Some(x),
                            y: Some(y),
                            ..
                        } => (r.x, r.y) = (*x, *y),
                        // Protocol 1 put its one screenshot in `image`, protocol 2 in its result.
                        Action::Screenshot { format, .. }
                            if self.display_v1.load(std::sync::atomic::Ordering::SeqCst) =>
                        {
                            act.image = Some(image(*format));
                        }
                        Action::Screenshot { format, .. } => r.image = Some(image(*format)),
                        Action::WaitStable { .. } => {
                            r.stable = Some(true);
                            r.waited_ms = Some(300);
                        }
                        Action::Windows => {
                            r.windows = Some(vec![Window {
                                id: 5,
                                title: "Doc \u{1b}[31m".into(),
                                x: 0,
                                y: 0,
                                width: 640,
                                height: 480,
                                focused: true,
                            }])
                        }
                        _ => {}
                    }
                    act.results.push(r);
                }
                Reply {
                    act: Some(act),
                    ..Default::default()
                }
            }
        })
    }
    async fn connect_port(
        &self,
        _: &WorkerId,
        port: u16,
    ) -> Result<Box<dyn PortStream>, PlatformError> {
        let addr = self.ports.lock().unwrap().get(&port).copied();
        let addr = addr.ok_or_else(|| PlatformError::Refused(format!("port {port}")))?;
        Ok(Box::new(tokio::net::TcpStream::connect(addr).await?))
    }
    async fn stop(&self, w: &WorkerId) -> Result<(), PlatformError> {
        if self.fail_stop.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(PlatformError::Driver(
                "runsc delete failed; the sandbox is still there".into(),
            ));
        }
        self.stopped.lock().unwrap().push(w.0.clone());
        // Watches end with the sandbox, without an end of their own.
        self.watches.lock().unwrap().remove(&w.0);
        // As with the real runtimes, commands still running end with the sandbox.
        if let Some(tx) = self.deaths.lock().unwrap().get(&w.0) {
            tx.send_replace(true);
        }
        Ok(())
    }
    async fn stats(&self, _: &WorkerId) -> Result<SandboxStats, PlatformError> {
        if self.stats_fail.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(PlatformError::Driver("stats unavailable".into()));
        }
        let used = self.memory_used.load(std::sync::atomic::Ordering::SeqCst);
        let cpu = self.cpu_used.load(std::sync::atomic::Ordering::SeqCst);
        Ok(SandboxStats {
            cpu_usage_usec: if cpu == 0 { 1_500_000 } else { cpu },
            memory_bytes: if used == 0 { 4096 } else { used },
            pids: 1,
        })
    }
    async fn freeze(&self, w: &WorkerId) -> Result<(), PlatformError> {
        self.frozen.lock().unwrap().push(w.0.clone());
        Ok(())
    }
    async fn thaw(&self, w: &WorkerId) -> Result<(), PlatformError> {
        self.frozen.lock().unwrap().retain(|x| x != &w.0);
        Ok(())
    }
    async fn checkpoint_paused(
        &self,
        w: &WorkerId,
        dir: &std::path::Path,
    ) -> Result<(), PlatformError> {
        if !self.keeps {
            return Err(PlatformError::Unsupported {
                what: "checkpoint_paused",
                platform: "fake",
                hint: "",
            });
        }
        let delay = *self.checkpoint_delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        std::fs::create_dir_all(dir)?;
        std::fs::write(dir.join("memory"), &w.0)?;
        Ok(())
    }
    async fn resume_checkpointed(&self, w: &WorkerId) -> Result<(), PlatformError> {
        self.kept_resumed.lock().unwrap().push(w.0.clone());
        Ok(())
    }
    async fn checkpoint(&self, w: &WorkerId, dir: &std::path::Path) -> Result<(), PlatformError> {
        let delay = *self.checkpoint_delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        std::fs::create_dir_all(dir)?;
        std::fs::write(dir.join("memory"), &w.0)?;
        let running: Vec<u64> = self
            .serving
            .lock()
            .unwrap()
            .get(&w.0)
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default();
        std::fs::write(dir.join("commands"), serde_json::to_vec(&running).unwrap())?;
        let watches = self.watches.lock().unwrap().remove(&w.0);
        for (_, tx) in watches.unwrap_or_default() {
            let _ = tx.try_send(WatchEvent::End {
                reason: WatchEnd::Suspended,
            });
        }
        // As with runsc, the checkpointed sandbox is gone.
        if let Some(tx) = self.deaths.lock().unwrap().get(&w.0) {
            tx.send_replace(true);
        }
        Ok(())
    }
    async fn restore(
        &self,
        agent: &AgentRef,
        workspace: &std::path::Path,
        spec: &SandboxSpec,
        dir: &std::path::Path,
    ) -> Result<WorkerId, PlatformError> {
        self.restored_specs.lock().unwrap().push(spec.clone());
        assert!(workspace.is_dir());
        self.workspaces
            .lock()
            .unwrap()
            .insert(agent.uid.clone(), workspace.to_path_buf());
        assert!(dir.join("memory").exists(), "a checkpoint to restore");
        if self.fail_restore.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(PlatformError::Driver(
                "checkpoint from another runsc".into(),
            ));
        }
        self.restored.lock().unwrap().push(agent.name.to_string());
        let kept: Vec<u64> = std::fs::read(dir.join("commands"))
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default();
        self.survivors
            .lock()
            .unwrap()
            .insert(agent.uid.clone(), kept.into_iter().collect());
        self.deaths
            .lock()
            .unwrap()
            .insert(agent.uid.clone(), tokio::sync::watch::channel(false).0);
        Ok(WorkerId(agent.uid.clone()))
    }
    async fn resize(&self, _: &WorkerId, l: &ResourceLimits) -> Result<Resized, PlatformError> {
        self.resized.lock().unwrap().push(*l);
        Ok(self.resizes)
    }
    fn surviving(&self, w: &WorkerId) -> Vec<u64> {
        self.survivors
            .lock()
            .unwrap()
            .get(&w.0)
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default()
    }
    async fn reattach(
        &self,
        w: &WorkerId,
        id: u64,
        limits: ExecLimits,
        io: ExecIo,
    ) -> Result<ExecOutput, PlatformError> {
        let kept = self
            .survivors
            .lock()
            .unwrap()
            .get_mut(&w.0)
            .is_some_and(|s| s.remove(&id));
        assert!(kept, "reattach only what survived");
        self.serve(w, id, limits, io.sink, io.signals).await
    }
    async fn foreground(&self, w: &WorkerId) -> Result<(), PlatformError> {
        self.foregrounded.lock().unwrap().push(w.0.clone());
        Ok(())
    }
}

struct Env {
    app: Router,
    mgr: Arc<AgentManager>,
    fake: Arc<Fake>,
    store: Arc<Store>,
    state: tempfile::TempDir,
}

/// How long the refill waits for claims to pause, in these tests.
const TEST_WARM_QUIET: Duration = Duration::from_millis(400);
/// Small, so a test reaches the limit quickly.
const TEST_MAX_STREAMS: usize = 3;
const TEST_DISPLAY_VIEWS: usize = 2;
/// Short, so a test sees an idle view closed.
const TEST_VIEW_IDLE: Duration = Duration::from_millis(600);

fn owner(t: &str) -> Principal {
    Principal {
        name: "local:test".into(),
        tenant: Some(TenantId::new(t).unwrap()),
        platform_admin: true,
        cluster: false,
    }
}

async fn env_with(fake: Fake, principal: Principal, idle: Duration) -> Env {
    env_with_sync(fake, principal, idle, JournalSync::Always).await
}

async fn env_with_sync(fake: Fake, principal: Principal, idle: Duration, sync: JournalSync) -> Env {
    env_full(fake, principal, idle, sync, None).await
}

async fn env_full(
    fake: Fake,
    principal: Principal,
    idle: Duration,
    sync: JournalSync,
    capacity: Option<crate::agents::Capacity>,
) -> Env {
    env_build(fake, principal, idle, sync, capacity, Keeping::default()).await
}

/// How a node keeps snapshots: a cluster sink and router, or a single daemon's store.
#[derive(Default)]
struct Keeping {
    sink: Option<Arc<dyn crate::agents::SnapshotSink>>,
    router: Option<String>,
    snapshots: Option<Arc<dyn basera_snapshot::SnapshotStore>>,
    snapshot_secret: Option<crate::agents::sealed::SnapshotSecret>,
    snapshot_keys: Option<basera_snapshot::Keyring>,
    accelerators: Option<Arc<Inventory>>,
    disk: Option<crate::agents::DiskGuard>,
    images: Option<basera_image::ImagePolicy>,
}

async fn env_build(
    fake: Fake,
    principal: Principal,
    idle: Duration,
    sync: JournalSync,
    capacity: Option<crate::agents::Capacity>,
    keep: Keeping,
) -> Env {
    let Keeping {
        sink: snapshot_sink,
        router,
        snapshots,
        snapshot_secret,
        snapshot_keys,
        accelerators,
        disk,
        images,
    } = keep;
    let store = Arc::new(Store::open_in_memory().unwrap());
    let state = tempfile::tempdir().unwrap();
    let fake = Arc::new(fake);
    let mut runtimes: HashMap<String, Arc<dyn Isolator>> = HashMap::new();
    runtimes.insert("fake".into(), fake.clone());
    let mgr = AgentManager::new(
        store.clone(),
        AgentsConfig {
            state_dir: state.path().to_path_buf(),
            owner_tenant: Some(TenantId::new("me").unwrap()),
            runtimes,
            reap_every: Duration::from_millis(50),
            default_idle: idle,
            default_suspend_after: Duration::from_secs(3600),
            default_backup_every: None,
            journal_sync: sync,
            images: images.unwrap_or_default(),
            capacity,
            snapshot_sink,
            router,
            snapshots,
            preview_domain: Some("preview.test".into()),
            snapshot_secret,
            snapshot_keys,
            root_image: Some(ROOT_IMAGE.into()),
            presets: Default::default(),
            warm_concurrency: 2,
            warm_quiet: TEST_WARM_QUIET,
            max_streams: TEST_MAX_STREAMS,
            display_views: TEST_DISPLAY_VIEWS,
            display_view_idle: TEST_VIEW_IDLE,
            devtools_port: crate::agents::DEVTOOLS_PORT,
            display_ocr_cpu: crate::agents::DISPLAY_OCR_CPU,
            root_disk: 0,
            labels: Some(Default::default()),
            accelerators,
            max_watches: crate::agents::MAX_WATCHES,
            upstreams: Default::default(),
            watch_timeout: crate::agents::WATCH_TIMEOUT,
            watch_max_depth: crate::agents::WATCH_MAX_DEPTH,
            disk,
        },
    );
    mgr.run_background();
    let mgr_handle = mgr.clone();
    let app = routes_with_agents(store.clone(), principal, Some(mgr)).unwrap();
    let e = Env {
        app,
        mgr: mgr_handle,
        fake,
        store,
        state,
    };
    put(&e, "/apis/basera.dev/v1alpha1/runtimeclasses/fake", json!({"apiVersion": "basera.dev/v1alpha1", "kind": "RuntimeClass", "metadata": {"name": "fake"}, "spec": {"driver": "fake"}})).await;
    put(&e, "/apis/basera.dev/v1alpha1/agentclasses/default", json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass", "metadata": {"name": "default"}, "spec": {"runtimeClass": "fake"}})).await;
    e
}

/// A single daemon keeping snapshots in a local store under the returned directory.
async fn env_snapshots(fake: Fake) -> (Env, basera_snapshot::LocalStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = basera_snapshot::LocalStore::new(dir.path());
    let e = env_build(
        fake,
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        None,
        Keeping {
            snapshots: Some(Arc::new(store.clone())),
            ..Default::default()
        },
    )
    .await;
    (e, store, dir)
}

/// A chunk in a cluster: with a snapshot sink and router as `baserad` would wire them.
async fn env_cluster(
    sink: Option<Arc<dyn crate::agents::SnapshotSink>>,
    router: Option<String>,
) -> Env {
    env_build(
        Fake::default(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        None,
        Keeping {
            sink,
            router,
            ..Default::default()
        },
    )
    .await
}

async fn env() -> Env {
    env_with(Fake::default(), owner("me"), Duration::from_secs(600)).await
}

async fn call(e: &Env, method: &str, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(
            body.map(|b| Body::from(b.to_string()))
                .unwrap_or_else(Body::empty),
        )
        .unwrap();
    let resp = e.app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn call_h(
    e: &Env,
    method: &str,
    uri: &str,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let req = req
        .body(
            body.map(|b| Body::from(b.to_string()))
                .unwrap_or_else(Body::empty),
        )
        .unwrap();
    let resp = e.app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn put(e: &Env, uri: &str, body: Value) -> (StatusCode, Value) {
    call(e, "PUT", uri, Some(body)).await
}

const A: &str = "/apis/basera.dev/v1alpha1/agents";

async fn agent(e: &Env, name: &str, spec: Value) {
    let (code, body) = put(e, &format!("{A}/{name}"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": name}, "spec": spec})).await;
    assert!(code.is_success(), "{body}");
}

async fn tool(e: &Env, name: &str, tool: &str, input: Value) -> (StatusCode, Value) {
    call(e, "POST", &format!("{A}/{name}/tools/{tool}"), Some(input)).await
}

async fn phase(e: &Env, name: &str) -> String {
    call(e, "GET", &format!("{A}/{name}"), None).await.1["status"]["phase"]
        .as_str()
        .unwrap_or("")
        .to_string()
}

async fn journal_types(e: &Env, name: &str) -> Vec<String> {
    let (_, evs) = call(e, "GET", &format!("{A}/{name}/events?limit=1000"), None).await;
    evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["type"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn first_tool_call_starts_the_agent_and_is_journalled() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    assert_eq!(phase(&e, "a").await, "Created");
    let (code, out) = tool(
        &e,
        "a",
        "exec",
        json!({"program": "echo", "args": ["hi", "there"]}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(
        out,
        json!({"stdout": "hi there\n", "stderr": "", "exit_code": 0, "truncated": false})
    );
    assert_eq!(phase(&e, "a").await, "Running");
    assert_eq!(e.fake.created.lock().unwrap().as_slice(), ["a"]);
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(e.fake.created.lock().unwrap().len(), 1, "started once");
    let types = journal_types(&e, "a").await;
    assert!(
        types.ends_with(&["tool_call".into(), "tool_result".into()]),
        "{types:?}"
    );
}

/// Waits up to a second for agent `name` to reach `want`.
async fn reach(e: &Env, name: &str, want: &str) {
    for _ in 0..100 {
        if phase(e, name).await == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(phase(e, name).await, want);
}

#[tokio::test]
async fn an_agent_its_owner_resumes_starts_without_waiting_for_a_call() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
    agent(&e, "a", json!({"class": "default", "state": "Suspended"})).await;
    reach(&e, "a", "Suspended").await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
    assert_eq!(
        e.fake.created.lock().unwrap().len(),
        2,
        "started again with no call"
    );
}

/// A fork is created asleep; its owner setting it running starts it, as for an agent it resumed.
#[tokio::test]
async fn a_fork_its_owner_sets_running_starts_without_waiting_for_a_call() {
    let (e, _store, _dir) = env_snapshots(Fake::default()).await;
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "notes.txt", "v1").await;
    let (code, snap) = snapshot(&e, "a", "s1").await;
    assert_eq!(code, StatusCode::CREATED, "{snap}");
    agent(
        &e,
        "b",
        json!({"class": "default", "state": "Suspended", "from": {"agent": "a", "snapshot": "s1"}}),
    )
    .await;
    reach(&e, "b", "Suspended").await;
    agent(&e, "b", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "b", "Running").await;
}

#[tokio::test]
async fn a_fork_reserves_its_uid_with_its_start_held() {
    let e = env().await;
    let (uid, held) = e.mgr.reserve_fork().await.unwrap();
    assert!(
        e.mgr.start_gate(&uid).try_lock().is_err(),
        "nothing may start it before its snapshot is in place"
    );
    e.mgr.unreserve_fork(&uid, held);
    assert!(e.mgr.start_gate(&uid).try_lock().is_ok());
}

#[tokio::test]
async fn an_agent_suspended_for_idleness_waits_for_a_call_after_a_spec_change() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    let (_, obj) = call(&e, "GET", &format!("{A}/a"), None).await;
    e.mgr
        .suspend(obj["metadata"]["uid"].as_str().unwrap(), "idle")
        .await;
    reach(&e, "a", "Suspended").await;
    agent(
        &e,
        "a",
        json!({"class": "default", "state": "Running", "env": [{"name": "X", "value": "1"}]}),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        phase(&e, "a").await,
        "Suspended",
        "a spec change doesn't wake it"
    );
}

#[tokio::test]
async fn an_agent_created_running_starts_without_waiting_for_a_call() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    for _ in 0..100 {
        if phase(&e, "a").await == "Running" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(phase(&e, "a").await, "Running");
    assert_eq!(e.fake.created.lock().unwrap().as_slice(), ["a"]);
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(
        e.fake.created.lock().unwrap().len(),
        1,
        "the call found it started"
    );
    // Applying it again doesn't start a second sandbox.
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(e.fake.created.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn interval_journal_answers_first_and_commits_within_the_window() {
    let window = Duration::from_millis(300);
    let e = env_with_sync(
        Fake::default(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Interval(window),
    )
    .await;
    agent(&e, "a", json!({"class": "default"})).await;
    // Starting waits for its phase change; calls on a running agent don't wait at all.
    tool(&e, "a", "exec", json!({"program": "true"})).await;
    let t = std::time::Instant::now();
    let (code, _) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK);
    assert!(
        t.elapsed() < window,
        "the call waited for the journal: {:?}",
        t.elapsed()
    );
    let mut types = journal_types(&e, "a").await;
    for _ in 0..50 {
        if types.ends_with(&["tool_call".into(), "tool_result".into()]) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        types = journal_types(&e, "a").await;
    }
    assert!(
        types.ends_with(&["tool_call".into(), "tool_result".into()]),
        "{types:?}"
    );
}

#[tokio::test]
async fn interval_journal_keeps_up_beyond_one_batch_and_flushes() {
    let window = Duration::from_millis(200);
    let e = env_with_sync(
        Fake::default(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Interval(window),
    )
    .await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "exec", json!({"program": "true"})).await;
    // 300 calls is 600 entries, more than two batches, inside one window.
    let calls = (0..300).map(|_| tool(&e, "a", "exec", json!({"program": "true"})));
    futures_util::future::join_all(calls).await;
    crate::agents::flush_all().await;
    let n = journal_types(&e, "a")
        .await
        .iter()
        .filter(|t| *t == "tool_result")
        .count();
    assert_eq!(n, 301, "every result is durable after a flush");
}

#[tokio::test]
async fn images_need_a_runtime_and_a_policy_that_allow_them() {
    let e = env().await;
    agent(
        &e,
        "a",
        json!({"class": "default", "image": "docker.io/library/alpine:3.20"}),
    )
    .await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "true"})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");
    assert!(
        out["message"]
            .as_str()
            .unwrap()
            .contains("can't run images"),
        "{out}"
    );

    let e = env_with(
        Fake {
            can_image: true,
            ..Default::default()
        },
        owner("me"),
        Duration::from_secs(600),
    )
    .await;
    // The agent's own layer narrows /tmp to read-only: an image root would undo that.
    agent(
        &e,
        "b",
        json!({"class": "default", "image": "docker.io/library/alpine:3.20",
               "policy": {"fs": [{"path": "/tmp", "access": ["read"]}, {"path": "/workspace", "access": ["read", "write", "execute"]}]}}),
    )
    .await;
    let (code, out) = tool(&e, "b", "exec", json!({"program": "true"})).await;
    assert_eq!(code, StatusCode::FORBIDDEN, "{out}");
    assert!(out["message"].as_str().unwrap().contains("/tmp"), "{out}");
}

#[tokio::test]
async fn an_agent_deleted_while_it_starts_leaves_no_sandbox() {
    let fake = Fake {
        start_delay: Mutex::new(Duration::from_secs(1)),
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    // Created asking to run, so it starts at once; delete it while its sandbox is made.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (code, body) = call(&e, "DELETE", &format!("{A}/a"), None).await;
    assert!(code.is_success(), "{body}");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        e.fake.created.lock().unwrap().as_slice(),
        ["a"],
        "the start made its sandbox"
    );
    assert_eq!(e.mgr.running(), 0, "a sandbox outlived its deleted agent");
    let (code, _) = call(&e, "GET", &format!("{A}/a/stats"), None).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
}

async fn uid_of(e: &Env, name: &str) -> String {
    call(e, "GET", &format!("{A}/{name}"), None).await.1["metadata"]["uid"]
        .as_str()
        .unwrap()
        .to_string()
}

async fn class_with_restart(e: &Env, policy: &str) {
    put(e, "/apis/basera.dev/v1alpha1/agentclasses/default", json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass", "metadata": {"name": "default"}, "spec": {"runtimeClass": "fake", "restartPolicy": policy}})).await;
}

#[tokio::test]
async fn a_dead_sandbox_fails_the_agent_and_restarts_on_demand() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    let uid = uid_of(&e, "a").await;
    e.fake.kill(&uid, false);
    wait_phase(&e, "a", "Failed").await;
    assert!(
        journal_types(&e, "a")
            .await
            .contains(&"sandbox_exited".to_string())
    );
    assert!(
        e.fake.stopped.lock().unwrap().contains(&uid),
        "dead sandbox cleaned up"
    );
    let (code, _) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "the next call starts it again");
    assert_eq!(e.fake.created.lock().unwrap().len(), 2);
}

/// The call that ran its sandbox out of memory says so, not only that the sandbox stopped.
#[tokio::test]
async fn a_call_that_runs_out_of_memory_says_so() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "oom"})).await;
    assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR, "{out}");
    assert_eq!(
        out["code"], "sandbox_error",
        "the code clients match on is unchanged"
    );
    assert!(
        out["message"].as_str().unwrap().contains("out of memory"),
        "{out}"
    );
}

#[tokio::test]
async fn restart_policy_always_restarts_with_the_oom_reason_recorded() {
    let e = env().await;
    class_with_restart(&e, "Always").await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    let uid = uid_of(&e, "a").await;
    e.fake.kill(&uid, true);
    wait_phase(&e, "a", "Failed").await;
    let (_, a) = call(&e, "GET", &format!("{A}/a"), None).await;
    assert_eq!(a["status"]["message"], "sandbox exited: OOMKilled");
    // The first restart comes after a 1 s backoff, with no call needed.
    wait_phase(&e, "a", "Running").await;
    assert_eq!(e.fake.created.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn restart_policy_never_holds_the_agent_until_it_is_updated() {
    let e = env().await;
    class_with_restart(&e, "Never").await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    let uid = uid_of(&e, "a").await;
    e.fake.kill(&uid, false);
    wait_phase(&e, "a", "Failed").await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::CONFLICT, "{out}");
    assert_eq!(out["code"], "agent_failed");
    // Updating the agent (a new generation) lets it start again.
    agent(&e, "a", json!({"class": "default", "idleTimeout": "5m"})).await;
    let (code, _) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK);
}

#[test]
fn restart_backoff_doubles_to_five_minutes() {
    use crate::agents::backoff_for_tests as b;
    assert_eq!(b(0), Duration::from_secs(1));
    assert_eq!(b(1), Duration::from_secs(2));
    assert_eq!(b(5), Duration::from_secs(32));
    assert_eq!(b(30), Duration::from_secs(300));
}

#[tokio::test]
async fn a_trusted_gateway_runs_tools_in_the_daemon_protocol() {
    let e = env().await;
    agent(&e, "sb-1", json!({"class": "default"})).await;
    let gw = crate::gateway::router(
        e.mgr.clone(),
        crate::gateway::GatewayConfig {
            tenant: "me".into(),
            agent_header: "x-sandbox-id".into(),
        },
    );
    let send = |headers: Vec<(&'static str, &'static str)>, body: Value| {
        let gw = gw.clone();
        async move {
            let mut req = Request::builder().method("POST").uri("/v1/tools/call");
            for (k, v) in headers {
                req = req.header(k, v);
            }
            let resp = gw
                .oneshot(req.body(Body::from(body.to_string())).unwrap())
                .await
                .unwrap();
            let status = resp.status();
            let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
                .await
                .unwrap();
            (status, serde_json::from_slice::<Value>(&bytes).unwrap())
        }
    };
    let (code, out) = send(
        vec![("x-sandbox-id", "SB-1"), ("x-protocol-version", "1")],
        json!({"tool": "exec", "args": {"program": "echo", "args": ["hi"]}}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["result"]["stdout"], "hi\n");
    let (code, out) = send(
        vec![("x-sandbox-id", "nope")],
        json!({"tool": "exec", "args": {"program": "echo"}}),
    )
    .await;
    assert_eq!(
        (code, out["reason_code"].as_str()),
        (StatusCode::NOT_FOUND, Some("not_found"))
    );
    let (code, _) = send(vec![], json!({"tool": "exec", "args": {}})).await;
    assert_eq!(code, StatusCode::FORBIDDEN, "no agent header, no call");
}

/// Free bytes the fake disk of `a_node_keeps_room_on_its_disk` reports.
static FAKE_FREE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn fake_space(_: &std::path::Path) -> Option<crate::agents::DiskSpace> {
    Some(crate::agents::DiskSpace {
        free: FAKE_FREE.load(std::sync::atomic::Ordering::SeqCst),
        total: 1000 << 30,
    })
}

#[tokio::test]
async fn a_node_keeps_room_on_its_disk() {
    let cap = crate::agents::Capacity {
        cpu_millis: 4000,
        memory_bytes: 8 << 30,
        cpu_overcommit: 1.0,
        default_cpu_millis: 500,
        default_memory_bytes: 256 << 20,
    };
    let guard = crate::agents::DiskGuard {
        space: fake_space,
        floor_percent: 15,
        ..Default::default()
    };
    // 15% of 1000 GiB: the floor.
    let floor: u64 = 150 << 30;
    FAKE_FREE.store(floor + (100 << 20), std::sync::atomic::Ordering::SeqCst);
    let e = env_build(
        Fake::default(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        Some(cap),
        Keeping {
            disk: Some(guard),
            ..Default::default()
        },
    )
    .await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::INSUFFICIENT_STORAGE, "{out}");
    assert_eq!(out["code"], "insufficient_storage", "{out}");
    let r = e.mgr.capacity("n1").disk.unwrap();
    assert_eq!(
        (r.free_bytes, r.total_bytes, r.floor_bytes),
        (floor + (100 << 20), 1000 << 30, floor)
    );
    // Room for its 256 MiB checkpoint above the floor: it starts.
    FAKE_FREE.store(floor + (1 << 30), std::sync::atomic::Ordering::SeqCst);
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    let r = e.mgr.capacity("n1").disk.unwrap();
    assert_eq!(
        r.checkpoint_reserve_bytes,
        256 << 20,
        "its memory, once running"
    );
    let text = crate::metrics::get().encode();
    assert!(
        text.contains("basera_chunk_checkpoint_reserve_bytes"),
        "{text}"
    );
}

#[tokio::test]
async fn a_node_reports_its_promised_disk() {
    let guard = crate::agents::DiskGuard {
        space: fake_space,
        ..Default::default()
    };
    let e = env_build(
        Fake::default(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        None,
        Keeping {
            disk: Some(guard),
            ..Default::default()
        },
    )
    .await;
    let disks = e.state.path().join("disks").join("me");
    std::fs::create_dir_all(&disks).unwrap();
    std::fs::File::create(disks.join("u.ext4"))
        .unwrap()
        .set_len(10 << 30)
        .unwrap();
    std::fs::File::create(disks.join("u.root.ext4"))
        .unwrap()
        .set_len(2 << 30)
        .unwrap();
    assert_eq!(e.mgr.capacity("n1").disk.unwrap().promised_bytes, 12 << 30);
}

#[tokio::test]
async fn a_node_refuses_agents_beyond_its_capacity() {
    let cap = crate::agents::Capacity {
        cpu_millis: 1000,
        memory_bytes: 512 << 20,
        cpu_overcommit: 1.0,
        default_cpu_millis: 500,
        default_memory_bytes: 256 << 20,
    };
    let e = env_full(
        Fake::default(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        Some(cap),
    )
    .await;
    for n in ["a", "b", "c"] {
        agent(&e, n, json!({"class": "default"})).await;
    }
    assert_eq!(
        tool(&e, "a", "exec", json!({"program": "echo"})).await.0,
        StatusCode::OK
    );
    assert_eq!(
        tool(&e, "b", "exec", json!({"program": "echo"})).await.0,
        StatusCode::OK
    );
    let (code, out) = tool(&e, "c", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::INSUFFICIENT_STORAGE, "{out}");
    assert_eq!(out["code"], "insufficient_capacity");
    let r = e.mgr.capacity("n1");
    assert_eq!(
        (r.agents, r.reserved_cpu_millis, r.reserved_memory_bytes),
        (2, 1000, 512 << 20)
    );
    // Deleting one frees its share.
    call(&e, "DELETE", &format!("{A}/a"), None).await;
    for _ in 0..40 {
        if e.mgr.capacity("n1").agents == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        tool(&e, "c", "exec", json!({"program": "echo"})).await.0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn class_and_runtime_must_exist() {
    let e = env().await;
    agent(&e, "a", json!({"class": "nope"})).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");
    let (code, _) = tool(&e, "ghost", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    agent(&e, "b", json!({"class": "default"})).await;
    let (code, _) = tool(&e, "b", "no_such_tool", json!({})).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    let (code, out) = tool(&e, "b", "exec", json!({"program": "echo", "bogus": 1})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");
}

#[tokio::test]
async fn access_control_runtimes_serve_only_the_owner() {
    let fake = Fake {
        isolation: Some(Isolation::AccessControl),
        ..Default::default()
    };
    let e = env_with(fake, owner("visitor"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("single_tenant_runtime")),
        "{out}"
    );
    assert!(e.fake.created.lock().unwrap().is_empty());
}

#[tokio::test]
async fn idle_agents_park_and_wake_on_the_next_call() {
    let e = env_with(Fake::default(), owner("me"), Duration::from_millis(200)).await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    for _ in 0..40 {
        if phase(&e, "a").await == "Suspended" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(phase(&e, "a").await, "Suspended");
    assert_eq!(e.fake.stopped.lock().unwrap().len(), 1);
    let (code, _) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(phase(&e, "a").await, "Running");
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let phases: Vec<_> = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|x| x["type"] == "status")
        .map(|x| {
            x["payload"]["status"]["phase"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(
        phases,
        ["Running", "Suspending", "Suspended", "Resuming", "Running"]
    );
}

#[tokio::test]
async fn owner_suspend_refuses_calls_and_parks_a_running_agent() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    agent(&e, "a", json!({"class": "default", "state": "Suspended"})).await;
    for _ in 0..40 {
        if phase(&e, "a").await == "Suspended" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(phase(&e, "a").await, "Suspended");
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::CONFLICT, Some("agent_suspended"))
    );
}

#[tokio::test]
async fn deleting_an_agent_scrubs_its_workspace() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(
        &e,
        "a",
        "fs_write",
        json!({"path": "notes.txt", "content": "secret"}),
    )
    .await;
    let uid = call(&e, "GET", &format!("{A}/a"), None).await.1["metadata"]["uid"]
        .as_str()
        .unwrap()
        .to_string();
    let ws = e.state.path().join("workspaces/me").join(&uid);
    assert!(ws.join("notes.txt").exists());
    call(&e, "DELETE", &format!("{A}/a"), None).await;
    for _ in 0..40 {
        if !ws.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(!ws.exists(), "workspace removed");
    agent(&e, "a", json!({"class": "default"})).await;
    let (_, out) = tool(&e, "a", "fs_exists", json!({"path": "notes.txt"})).await;
    assert_eq!(out["exists"], false, "a recreated agent starts empty");
}

#[tokio::test]
async fn file_tools_respect_the_tenant_policy() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, out) = tool(
        &e,
        "a",
        "fs_write",
        json!({"path": "src/main.py", "content": "print(1)\n"}),
    )
    .await;
    assert_eq!(
        (code, out["bytes_written"].as_i64()),
        (StatusCode::OK, Some(9)),
        "{out}"
    );
    assert_eq!(
        tool(
            &e,
            "a",
            "fs_read",
            json!({"path": "/workspace/src/main.py"})
        )
        .await
        .1["content"],
        "print(1)\n"
    );
    let (_, l) = tool(&e, "a", "fs_list", json!({"recursive": true})).await;
    let paths: Vec<_> = l["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["path"].as_str().unwrap())
        .collect();
    assert_eq!(paths, ["src", "src/main.py"]);
    assert_eq!(
        tool(
            &e,
            "a",
            "fs_move",
            json!({"source": "src/main.py", "destination": "app.py"})
        )
        .await
        .1["entry"]["path"],
        "app.py"
    );
    assert_eq!(
        tool(&e, "a", "fs_stat", json!({"path": "app.py"})).await.1["entry"]["type"],
        "file"
    );
    assert_eq!(
        tool(&e, "a", "fs_read", json!({"path": "../../etc/passwd"}))
            .await
            .0,
        StatusCode::FORBIDDEN
    );

    put(&e, "/apis/basera.dev/v1alpha1/policies/default", json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Policy", "metadata": {"name": "default"}, "spec": {"fs": [{"path": "/workspace", "access": ["read"]}]}})).await;
    agent(&e, "b", json!({"class": "default"})).await;
    let (code, out) = tool(&e, "b", "fs_write", json!({"path": "x", "content": "y"})).await;
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("policy_denied")),
        "{out}"
    );
    assert!(
        out["message"].as_str().unwrap().contains("tenant"),
        "names the layer: {out}"
    );
    assert!(
        journal_types(&e, "b")
            .await
            .contains(&"policy_denied".to_string())
    );
}

#[tokio::test]
async fn background_processes_log_and_die_on_request() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, p) = tool(
        &e,
        "a",
        "process_start",
        json!({"program": "serve", "args": ["--port", "8080"]}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{p}");
    let id = p["process_id"].as_str().unwrap().to_string();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (_, list) = tool(&e, "a", "process_list", json!({})).await;
    assert_eq!(list["processes"][0]["state"], "running");
    let (_, logs) = tool(&e, "a", "process_logs", json!({"process_id": id})).await;
    assert_eq!(logs["entries"][0]["data"], "listening\n");
    let (_, again) = tool(
        &e,
        "a",
        "process_logs",
        json!({"process_id": id, "cursor": logs["cursor"]}),
    )
    .await;
    assert!(
        again["entries"].as_array().unwrap().is_empty(),
        "the cursor skips what was read"
    );
    assert_eq!(
        tool(&e, "a", "process_kill", json!({"process_id": id}))
            .await
            .1["signalled"],
        true
    );
    let (_, done) = tool(
        &e,
        "a",
        "process_get",
        json!({"process_id": id, "wait": true}),
    )
    .await;
    assert_eq!(done["state"], "killed", "{done}");
    assert!(
        journal_types(&e, "a")
            .await
            .contains(&"process_exit".to_string())
    );
}

#[tokio::test]
async fn stdin_reaches_the_program_and_only_its_size_is_journalled() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, out) = tool(
        &e,
        "a",
        "exec",
        json!({"program": "cat", "stdin": "secret input"}),
    )
    .await;
    assert_eq!(
        (code, out["stdout"].as_str()),
        (StatusCode::OK, Some("secret input"))
    );
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let calls: Vec<&Value> = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|x| x["type"] == "tool_call")
        .collect();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0]["payload"]["input"]["stdin"], "<12 bytes>",
        "{}",
        calls[0]
    );
    assert!(
        !calls[0].to_string().contains("secret input"),
        "the call's stdin stays out of the journal"
    );
}

#[tokio::test]
async fn a_background_process_reads_its_stdin() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, started) = tool(
        &e,
        "a",
        "process_start",
        json!({"program": "cat", "stdin": "fed\n"}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{started}");
    let id = started["process_id"].as_str().unwrap().to_owned();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (_, _, body) = raw(
        &e,
        "POST",
        &format!("{A}/a/processes/logs"),
        &[],
        json!({"process_id": id}).to_string().into_bytes(),
    )
    .await;
    assert_eq!(stdout_of(&ndjson(&body)), "fed\n");
}

#[tokio::test]
async fn stdin_past_the_cap_is_refused() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let big = "x".repeat(basera_platform::MAX_STDIN + 1);
    for t in ["exec", "process_start"] {
        let (code, out) = tool(&e, "a", t, json!({"program": "cat", "stdin": big})).await;
        assert_eq!(
            (code, out["code"].as_str()),
            (StatusCode::UNPROCESSABLE_ENTITY, Some("validation_failed")),
            "{t}"
        );
    }
}

/// A sandbox takes a command, its arguments and environment in one bounded message: more is
/// refused up front, not failed inside.
#[tokio::test]
async fn a_command_past_the_cap_is_refused() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let half = "x".repeat(basera_platform::MAX_COMMAND / 2 + 1);
    for t in ["exec", "process_start"] {
        let (code, out) = tool(
            &e,
            "a",
            t,
            json!({"program": "echo", "args": [half], "env": [format!("A={half}")]}),
        )
        .await;
        assert_eq!(
            (code, out["code"].as_str()),
            (StatusCode::UNPROCESSABLE_ENTITY, Some("validation_failed")),
            "{t}: {out}"
        );
    }
    let (_, list) = tool(&e, "a", "process_list", json!({})).await;
    assert_eq!(list["processes"], json!([]), "none left listed as running");
}

#[tokio::test]
async fn a_command_killed_for_memory_says_so_and_others_dont() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "oomed"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(
        (out["exit_code"].as_i64(), out["oom_killed"].as_bool()),
        (Some(137), Some(true))
    );
    let (_, out) = tool(&e, "a", "exec", json!({"program": "env"})).await;
    assert!(out.get("oom_killed").is_none(), "absent unless true: {out}");
    assert_eq!(phase(&e, "a").await, "Running", "only the command died");
}

#[tokio::test]
async fn a_background_process_or_stream_killed_for_memory_says_so() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (_, started) = tool(&e, "a", "process_start", json!({"program": "oomed"})).await;
    let id = started["process_id"].as_str().unwrap().to_owned();
    let (_, got) = tool(
        &e,
        "a",
        "process_get",
        json!({"process_id": id, "wait": true}),
    )
    .await;
    assert_eq!(
        (got["exit_code"].as_i64(), got["oom_killed"].as_bool()),
        (Some(137), Some(true)),
        "{got}"
    );
    let (_, list) = tool(&e, "a", "process_list", json!({})).await;
    assert_eq!(list["processes"][0]["oom_killed"], true, "{list}");
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let exit = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["type"] == "process_exit")
        .unwrap()
        .clone();
    assert_eq!(
        exit["payload"]["oom_killed"], true,
        "the journal says why: {exit}"
    );
    let (_, _, logs) = raw(
        &e,
        "POST",
        &format!("{A}/a/processes/logs"),
        &[],
        json!({"process_id": id}).to_string().into_bytes(),
    )
    .await;
    let last = ndjson(&logs).last().unwrap().clone();
    assert_eq!(
        (last["exit"].as_i64(), last["oom_killed"].as_bool()),
        (Some(137), Some(true)),
        "{last}"
    );
    let (_, _, body) = raw(
        &e,
        "POST",
        &format!("{A}/a/exec"),
        &[("content-type", "application/json")],
        json!({"program": "oomed"}).to_string().into_bytes(),
    )
    .await;
    assert_eq!(
        ndjson(&body).last().unwrap(),
        &json!({"exit": 137, "oom_killed": true})
    );
    // Others' records stay as they were.
    let (_, _, body) = raw(
        &e,
        "POST",
        &format!("{A}/a/exec"),
        &[("content-type", "application/json")],
        json!({"program": "echo", "args": ["x"]})
            .to_string()
            .into_bytes(),
    )
    .await;
    assert_eq!(ndjson(&body).last().unwrap(), &json!({"exit": 0}));
}

#[tokio::test]
async fn exec_failures_are_classified() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "forbidden"})).await;
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("policy_denied"))
    );
    let (code, out) = tool(&e, "a", "exec", json!({"program": "missing"})).await;
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::NOT_FOUND, Some("exec_failed"))
    );
    assert!(
        journal_types(&e, "a")
            .await
            .contains(&"policy_denied".to_string())
    );
}

#[tokio::test]
async fn the_interpreter_starts_with_the_agents_environment() {
    let e = env().await;
    agent(
        &e,
        "a",
        json!({"class": "default", "env": [{"name": "FROM_SPEC", "value": "1"}]}),
    )
    .await;
    let (_, exec) = tool(&e, "a", "exec", json!({"program": "env"})).await;
    let (_, cell) = tool(&e, "a", "interpreter_run", json!({"code": "env"})).await;
    let cell = cell["stdout"].as_str().unwrap().trim_end();
    assert!(cell.lines().any(|l| l == "FROM_SPEC=1"), "{cell}");
    assert_eq!(
        cell,
        exec["stdout"].as_str().unwrap(),
        "what a command starts with"
    );
}

#[tokio::test]
async fn interpreter_contexts_and_generation() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (_, out) = tool(&e, "a", "interpreter_run", json!({"code": "1+1"})).await;
    assert_eq!(
        (
            out["stdout"].as_str(),
            out["end_reason"].as_str(),
            out["generation"].as_str()
        ),
        (Some("default:1+1\n"), Some("completed"), Some("1.0"))
    );
    let (_, out) = tool(
        &e,
        "a",
        "interpreter_run",
        json!({"code": "x", "context_id": "ml"}),
    )
    .await;
    assert_eq!(out["stdout"], "ml:x\n");
}

#[tokio::test]
async fn interpreter_results_envs_and_execution_count_come_back() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, out) = tool(&e, "a", "interpreter_run", json!({"code": "show"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["results"][0]["data"]["text/html"], "<b>42</b>");
    assert_eq!(out["results"][0]["main"], true);
    assert_eq!(out["execution_count"], 1);
    let (_, out) = tool(
        &e,
        "a",
        "interpreter_run",
        json!({"code": "envs", "envs": {"A_1": "one"}}),
    )
    .await;
    assert_eq!(out["stdout"], "[(\"A_1\", \"one\")]\n");
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let call_in = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|x| x["type"] == "tool_call")
        .unwrap()["payload"]["input"]
        .clone();
    assert_eq!(
        call_in["envs"],
        json!(["A_1"]),
        "names journalled, values not: {call_in}"
    );
}

#[tokio::test]
async fn an_interrupted_cell_keeps_its_context() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (_, first) = tool(&e, "a", "interpreter_run", json!({"code": "x"})).await;
    let (_, out) = tool(
        &e,
        "a",
        "interpreter_run",
        json!({"code": "slow", "timeout_ms": 1000}),
    )
    .await;
    assert_eq!(out["end_reason"], "timeout");
    assert_eq!(out["error"]["name"], "KeyboardInterrupt");
    assert_eq!(
        out["generation"], first["generation"],
        "an interrupt keeps the state, so the generation stays"
    );
}

#[tokio::test]
async fn interpreter_contexts_are_made_listed_restarted_and_deleted() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let ctxs = format!("{A}/a/interpreters");
    let (code, out) = call(
        &e,
        "POST",
        &ctxs,
        Some(json!({"context_id": "nb", "cwd": "sub"})),
    )
    .await;
    assert_eq!(code, StatusCode::NOT_FOUND, "no such directory yet: {out}");
    let (code, _) = call(
        &e,
        "POST",
        &ctxs,
        Some(json!({"context_id": "nb", "cwd": "../etc"})),
    )
    .await;
    assert_eq!(code, StatusCode::FORBIDDEN);
    tool(
        &e,
        "a",
        "fs_write",
        json!({"path": "sub/x", "content": "x"}),
    )
    .await;
    let (code, out) = call(
        &e,
        "POST",
        &ctxs,
        Some(json!({"context_id": "nb", "cwd": "sub"})),
    )
    .await;
    assert_eq!(code, StatusCode::CREATED, "{out}");
    assert_eq!(
        (out["context_id"].as_str(), out["cwd"].as_str()),
        (Some("nb"), Some("/workspace/sub"))
    );
    let (code, out) = call(&e, "POST", &ctxs, Some(json!({"context_id": "nb"}))).await;
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::CONFLICT, Some("conflict"))
    );
    let (code, _) = call(&e, "POST", &ctxs, Some(json!({"context_id": "a b"}))).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);

    let (_, first) = tool(&e, "a", "interpreter_run", json!({"code": "x"})).await;
    let (_, out) = call(&e, "GET", &ctxs, None).await;
    let ids: Vec<&str> = out["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["context_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["default", "nb"]);

    let (code, out) = call(&e, "POST", &format!("{ctxs}/default/restart"), None).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_ne!(
        out["generation"], first["generation"],
        "a restart loses the state"
    );
    let (_, out) = call(&e, "DELETE", &format!("{ctxs}/default"), None).await;
    assert_eq!(
        out["context_id"], "default",
        "deleting the default restarts it: {out}"
    );
    let (_, out) = call(&e, "DELETE", &format!("{ctxs}/nb"), None).await;
    assert_eq!(out["deleted"], "nb");
    let (code, _) = call(&e, "DELETE", &format!("{ctxs}/nb"), None).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    let types = journal_types(&e, "a").await;
    for t in [
        "interpreter_created",
        "interpreter_restarted",
        "interpreter_deleted",
    ] {
        assert!(types.contains(&t.to_string()), "{t} journalled: {types:?}");
    }

    for i in 0..MAX_CONTEXTS - 1 {
        call(
            &e,
            "POST",
            &ctxs,
            Some(json!({"context_id": format!("c{i}")})),
        )
        .await;
    }
    let (code, out) = tool(
        &e,
        "a",
        "interpreter_run",
        json!({"code": "x", "context_id": "more"}),
    )
    .await;
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::TOO_MANY_REQUESTS, Some("too_many_contexts"))
    );
}

#[tokio::test]
async fn a_busy_context_is_waited_for_by_the_tool_and_refused_when_streamed() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, out) = tool(&e, "a", "interpreter_run", json!({"code": "busy"})).await;
    assert_eq!(code, StatusCode::OK, "the tool waits: {out}");
    let (status, _, body) = raw(
        &e,
        "POST",
        &format!("{A}/a/interpreter/run"),
        &[("content-type", "application/json")],
        json!({"code": "busy"}).to_string().into_bytes(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let events = ndjson(&body);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["error"]["code"], "context_busy", "{events:?}");
}

#[tokio::test]
async fn a_killed_cell_reports_a_new_generation() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (_, first) = tool(&e, "a", "interpreter_run", json!({"code": "x"})).await;
    let (_, out) = tool(&e, "a", "interpreter_run", json!({"code": "hang"})).await;
    assert_eq!(out["end_reason"], "timeout");
    assert_ne!(out["generation"], first["generation"], "{out}");
    let (_, next) = tool(&e, "a", "interpreter_run", json!({"code": "x"})).await;
    assert_eq!(next["generation"], out["generation"]);
}

#[tokio::test]
async fn interpreter_inputs_are_checked() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let many: serde_json::Map<String, Value> =
        (0..65).map(|i| (format!("V{i}"), json!("x"))).collect();
    for bad in [
        json!({"code": "1", "timeout_ms": 0}),
        json!({"code": "1", "timeout_ms": 300_001}),
        json!({"code": "1", "envs": {"1BAD": "x"}}),
        json!({"code": "1", "envs": {"A": 1}}),
        json!({"code": "1", "envs": many}),
    ] {
        let (code, out) = tool(&e, "a", "interpreter_run", bad.clone()).await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{bad} -> {out}");
    }
}

#[tokio::test]
async fn a_streamed_cell_sends_events_as_they_happen_then_its_end() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (status, headers, body) = raw(
        &e,
        "POST",
        &format!("{A}/a/interpreter/run"),
        &[("content-type", "application/json")],
        json!({"code": "show", "context_id": "nb"})
            .to_string()
            .into_bytes(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["content-type"], "application/x-ndjson");
    let events = ndjson(&body);
    assert_eq!(events[0], json!({"stream": "stdout", "text": "nb:show\n"}));
    assert_eq!(events[1]["result"]["text/html"], "<b>42</b>");
    assert_eq!(events[1]["main"], true);
    let end = events.last().unwrap();
    assert_eq!(end["end"], "completed", "{events:?}");
    assert_eq!(end["generation"], "1.0");
    assert_eq!(end["execution_count"], 1);
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    assert!(
        evs["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|x| x["type"] == "tool_call" && x["payload"]["tool"] == "interpreter_run"),
        "journalled like the tool"
    );
}

#[tokio::test]
async fn tool_list_follows_runtime_capabilities() {
    let e = env_with(
        Fake {
            no_exec: true,
            ..Default::default()
        },
        owner("me"),
        Duration::from_secs(600),
    )
    .await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (_, out) = call(&e, "GET", &format!("{A}/a/tools"), None).await;
    let names: Vec<_> = out["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert!(
        names.contains(&"fs_read") && names.contains(&"interpreter_run"),
        "{names:?}"
    );
    assert!(
        !names.contains(&"exec") && !names.contains(&"process_start"),
        "{names:?}"
    );
    let (code, _) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::NOT_IMPLEMENTED);
}

#[tokio::test]
async fn exec_streams_output_then_the_result() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let req = Request::post(format!("{A}/a/tools/exec?stream=true"))
        .body(Body::from(
            json!({"program": "echo", "args": ["streaming", "works"]}).to_string(),
        ))
        .unwrap();
    let resp = e.app.clone().oneshot(req).await.unwrap();
    let text = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    let msgs: Vec<Value> = text
        .lines()
        .filter_map(|l| l.strip_prefix("data:"))
        .map(|d| serde_json::from_str(d.trim()).unwrap())
        .collect();
    let streamed: String = msgs
        .iter()
        .filter(|m| m["type"] == "stdout")
        .map(|m| m["data"].as_str().unwrap())
        .collect();
    assert_eq!(streamed, "streaming works\n");
    assert!(msgs.len() > 2, "arrived in pieces");
    assert_eq!(msgs.last().unwrap()["type"], "result");
    assert_eq!(msgs.last().unwrap()["output"]["exit_code"], 0);
}

#[tokio::test]
async fn restart_marks_running_agents_suspended() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(phase(&e, "a").await, "Running");
    let mut runtimes: HashMap<String, Arc<dyn Isolator>> = HashMap::new();
    runtimes.insert("fake".into(), Arc::new(Fake::default()));
    let fresh = AgentManager::new(
        e.store.clone(),
        AgentsConfig {
            state_dir: e.state.path().into(),
            owner_tenant: None,
            runtimes,
            reap_every: Duration::from_secs(60),
            default_idle: Duration::from_secs(60),
            default_suspend_after: Duration::from_secs(3600),
            default_backup_every: None,
            journal_sync: JournalSync::Always,
            images: Default::default(),
            capacity: None,
            snapshot_sink: None,
            router: None,
            snapshots: None,
            preview_domain: None,
            snapshot_secret: None,
            snapshot_keys: None,
            root_image: None,
            presets: Default::default(),
            warm_concurrency: 2,
            warm_quiet: TEST_WARM_QUIET,
            max_streams: TEST_MAX_STREAMS,
            display_views: TEST_DISPLAY_VIEWS,
            display_view_idle: TEST_VIEW_IDLE,
            devtools_port: crate::agents::DEVTOOLS_PORT,
            display_ocr_cpu: crate::agents::DISPLAY_OCR_CPU,
            root_disk: 0,
            labels: Some(Default::default()),
            accelerators: None,
            max_watches: crate::agents::MAX_WATCHES,
            upstreams: Default::default(),
            watch_timeout: crate::agents::WATCH_TIMEOUT,
            watch_max_depth: crate::agents::WATCH_MAX_DEPTH,
            disk: None,
        },
    );
    fresh.recover().await;
    assert_eq!(phase(&e, "a").await, "Suspended");
}

async fn wait_phase(e: &Env, name: &str, want: &str) {
    for _ in 0..80 {
        if phase(e, name).await == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(phase(e, name).await, want);
}

#[tokio::test]
async fn idle_agents_freeze_then_thaw_without_a_new_sandbox() {
    let fake = Fake {
        can_freeze: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_millis(150)).await;
    agent(&e, "a", json!({"class": "default", "suspendAfter": "1h"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    wait_phase(&e, "a", "Frozen").await;
    assert_eq!(e.fake.frozen.lock().unwrap().len(), 1);
    assert!(
        e.fake.stopped.lock().unwrap().is_empty(),
        "frozen, not stopped"
    );
    let (code, _) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(phase(&e, "a").await, "Running");
    assert!(e.fake.frozen.lock().unwrap().is_empty(), "thawed");
    assert_eq!(
        e.fake.created.lock().unwrap().len(),
        1,
        "the same sandbox, not a new one"
    );
}

#[tokio::test]
async fn frozen_agents_are_suspended_after_suspend_after() {
    let fake = Fake {
        can_freeze: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_millis(100)).await;
    agent(&e, "a", json!({"class": "default", "suspendAfter": "1"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    wait_phase(&e, "a", "Frozen").await;
    for _ in 0..120 {
        if phase(&e, "a").await == "Suspended" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(phase(&e, "a").await, "Suspended");
    assert_eq!(e.fake.stopped.lock().unwrap().len(), 1);
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let phases: Vec<_> = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|x| x["type"] == "status")
        .map(|x| {
            x["payload"]["status"]["phase"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(phases, ["Running", "Frozen", "Suspending", "Suspended"]);
}

#[tokio::test]
async fn restart_marks_frozen_agents_suspended() {
    let fake = Fake {
        can_freeze: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_millis(100)).await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    wait_phase(&e, "a", "Frozen").await;
    let mut runtimes: HashMap<String, Arc<dyn Isolator>> = HashMap::new();
    runtimes.insert("fake".into(), Arc::new(Fake::default()));
    let fresh = AgentManager::new(
        e.store.clone(),
        AgentsConfig {
            state_dir: e.state.path().into(),
            owner_tenant: None,
            runtimes,
            reap_every: Duration::from_secs(60),
            default_idle: Duration::from_secs(60),
            default_suspend_after: Duration::from_secs(3600),
            default_backup_every: None,
            journal_sync: JournalSync::Always,
            images: Default::default(),
            capacity: None,
            snapshot_sink: None,
            router: None,
            snapshots: None,
            preview_domain: None,
            snapshot_secret: None,
            snapshot_keys: None,
            root_image: None,
            presets: Default::default(),
            warm_concurrency: 2,
            warm_quiet: TEST_WARM_QUIET,
            max_streams: TEST_MAX_STREAMS,
            display_views: TEST_DISPLAY_VIEWS,
            display_view_idle: TEST_VIEW_IDLE,
            devtools_port: crate::agents::DEVTOOLS_PORT,
            display_ocr_cpu: crate::agents::DISPLAY_OCR_CPU,
            root_disk: 0,
            labels: Some(Default::default()),
            accelerators: None,
            max_watches: crate::agents::MAX_WATCHES,
            upstreams: Default::default(),
            watch_timeout: crate::agents::WATCH_TIMEOUT,
            watch_max_depth: crate::agents::WATCH_MAX_DEPTH,
            disk: None,
        },
    );
    fresh.recover().await;
    assert_eq!(phase(&e, "a").await, "Suspended");
}

fn freezer() -> Fake {
    Fake {
        can_freeze: true,
        ..Default::default()
    }
}

async fn message(e: &Env, name: &str) -> String {
    call(e, "GET", &format!("{A}/{name}"), None).await.1["status"]["message"]
        .as_str()
        .unwrap_or("")
        .to_string()
}

#[tokio::test]
async fn an_owner_freeze_freezes_at_once_and_refuses_calls() {
    let e = env_with(freezer(), owner("me"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
    agent(&e, "a", json!({"class": "default", "state": "Frozen"})).await;
    wait_phase(&e, "a", "Frozen").await;
    assert_eq!(message(&e, "a").await, "frozen by owner");
    assert_eq!(e.fake.frozen.lock().unwrap().len(), 1);
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::CONFLICT, Some("agent_suspended")),
        "{out}"
    );
    assert_eq!(
        e.fake.frozen.lock().unwrap().len(),
        1,
        "a call never thaws it"
    );
}

#[tokio::test]
async fn an_owner_freeze_ends_streams_and_suspends_instead_while_a_call_runs() {
    let e = env_with(freezer(), owner("me"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
    let base = listen(&e).await;
    let (mut pipe, _) =
        tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?pty=false&command=sleep"))
            .await
            .unwrap();
    wait_piped(&e, 1).await;
    let live = e.mgr.live("me", "a").await.unwrap();
    let running = live.busy();
    agent(&e, "a", json!({"class": "default", "state": "Frozen"})).await;
    let (_, _, _, close) = pipe_output(&mut pipe).await;
    let close = close.unwrap();
    assert_eq!(
        (u16::from(close.code), close.reason.as_str()),
        (1001, "agent frozen by its owner")
    );
    wait_phase(&e, "a", "Suspended").await;
    assert_eq!(message(&e, "a").await, "suspended by owner");
    assert!(
        e.fake.frozen.lock().unwrap().is_empty(),
        "never frozen mid-call"
    );
    drop(running);
}

#[tokio::test]
async fn an_owner_freeze_right_after_a_call_woke_the_agent_suspends_instead() {
    let e = env_with(freezer(), owner("me"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
    let (arrived, go) = e.mgr.pause_after_awake();
    let mgr = e.mgr.clone();
    let call = tokio::spawn(async move { mgr.live_busy("me", "a").await.map(drop) });
    arrived.await.unwrap();
    agent(&e, "a", json!({"class": "default", "state": "Frozen"})).await;
    wait_phase(&e, "a", "Suspended").await;
    assert_eq!(message(&e, "a").await, "suspended by owner");
    assert!(
        e.fake.frozen.lock().unwrap().is_empty(),
        "never frozen under a woken call"
    );
    go.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .expect("the call ends")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn an_owner_freeze_with_only_streams_open_ends_them_and_freezes() {
    let e = env_with(freezer(), owner("me"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
    let base = listen(&e).await;
    let (mut pipe, _) =
        tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?pty=false&command=sleep"))
            .await
            .unwrap();
    wait_piped(&e, 1).await;
    agent(&e, "a", json!({"class": "default", "state": "Frozen"})).await;
    let (_, _, _, close) = pipe_output(&mut pipe).await;
    assert_eq!(close.unwrap().reason.as_str(), "agent frozen by its owner");
    wait_phase(&e, "a", "Frozen").await;
    assert_eq!(e.fake.frozen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn setting_running_thaws_an_owner_frozen_agent_in_place() {
    let e = env_with(freezer(), owner("me"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
    write(&e, "a", "notes.txt", "kept").await;
    agent(&e, "a", json!({"class": "default", "state": "Frozen"})).await;
    wait_phase(&e, "a", "Frozen").await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    wait_phase(&e, "a", "Running").await;
    assert!(
        e.fake.frozen.lock().unwrap().is_empty(),
        "thawed with no call"
    );
    assert_eq!(e.fake.created.lock().unwrap().len(), 1, "the same sandbox");
    assert!(e.fake.restored.lock().unwrap().is_empty(), "no restore");
    assert!(e.fake.stopped.lock().unwrap().is_empty());
    assert_eq!(read(&e, "a", "notes.txt").await, "kept");
}

#[tokio::test]
async fn an_idle_frozen_agent_is_not_thawed_by_a_spec_change() {
    let e = env_with(freezer(), owner("me"), Duration::from_millis(100)).await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    wait_phase(&e, "a", "Frozen").await;
    agent(
        &e,
        "a",
        json!({"class": "default", "state": "Running", "env": [{"name": "X", "value": "1"}]}),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(phase(&e, "a").await, "Frozen");
    // Its owner freezing it takes over the idle freeze: calls are refused from then on.
    agent(&e, "a", json!({"class": "default", "state": "Frozen"})).await;
    for _ in 0..40 {
        if message(&e, "a").await == "frozen by owner" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(message(&e, "a").await, "frozen by owner");
    assert_eq!(
        tool(&e, "a", "exec", json!({"program": "echo"})).await.0,
        StatusCode::CONFLICT
    );
}

#[tokio::test]
async fn an_owner_frozen_agent_is_suspended_after_its_window_and_running_starts_it() {
    let e = env_with(freezer(), owner("me"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
    // The window comes with the freeze, not from when the agent started.
    agent(
        &e,
        "a",
        json!({"class": "default", "state": "Frozen", "suspendAfter": "200ms"}),
    )
    .await;
    wait_phase(&e, "a", "Frozen").await;
    wait_phase(&e, "a", "Suspended").await;
    assert_eq!(message(&e, "a").await, "frozen too long");
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
    assert_eq!(
        e.fake.created.lock().unwrap().len(),
        2,
        "started again with no call"
    );
}

#[tokio::test]
async fn an_owner_freeze_suspends_where_the_runtime_cannot_freeze() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
    agent(&e, "a", json!({"class": "default", "state": "Frozen"})).await;
    wait_phase(&e, "a", "Suspended").await;
    assert!(e.fake.frozen.lock().unwrap().is_empty());
    assert_eq!(
        tool(&e, "a", "exec", json!({"program": "echo"})).await.0,
        StatusCode::CONFLICT
    );
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
}

#[tokio::test]
async fn an_owner_freeze_freezes_an_agent_whose_class_is_gone() {
    let e = env_with(freezer(), owner("me"), Duration::from_secs(600)).await;
    let class = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass",
        "metadata": {"name": "gone"}, "spec": {"runtimeClass": "fake"}});
    let (code, body) = put(&e, "/apis/basera.dev/v1alpha1/agentclasses/gone", class).await;
    assert!(code.is_success(), "{body}");
    agent(&e, "a", json!({"class": "gone", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
    let (code, body) = call(
        &e,
        "DELETE",
        "/apis/basera.dev/v1alpha1/agentclasses/gone",
        None,
    )
    .await;
    assert!(code.is_success(), "{body}");
    agent(&e, "a", json!({"class": "gone", "state": "Frozen"})).await;
    wait_phase(&e, "a", "Frozen").await;
    assert_eq!(e.fake.frozen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn an_agent_created_or_asleep_stays_asleep_when_frozen() {
    let e = env_with(freezer(), owner("me"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default", "state": "Frozen"})).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(phase(&e, "a").await, "Created");
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::CONFLICT, "{out}");
    assert!(
        out["message"]
            .as_str()
            .unwrap()
            .contains("frozen by its owner"),
        "{out}"
    );
    assert!(e.fake.created.lock().unwrap().is_empty());
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
}

#[tokio::test]
async fn a_start_without_room_suspends_the_longest_frozen_agent() {
    let cap = crate::agents::Capacity {
        cpu_millis: 1000,
        memory_bytes: 512 << 20,
        cpu_overcommit: 1.0,
        default_cpu_millis: 500,
        default_memory_bytes: 256 << 20,
    };
    let e = env_full(
        freezer(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        Some(cap),
    )
    .await;
    for n in ["a", "b"] {
        agent(&e, n, json!({"class": "default", "state": "Running"})).await;
        reach(&e, n, "Running").await;
        agent(&e, n, json!({"class": "default", "state": "Frozen"})).await;
        wait_phase(&e, n, "Frozen").await;
    }
    agent(&e, "c", json!({"class": "default"})).await;
    let (code, out) = tool(&e, "c", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(
        (phase(&e, "a").await, message(&e, "a").await),
        ("Suspended".into(), "suspended to make room".into())
    );
    assert_eq!(phase(&e, "b").await, "Frozen", "only as many as it needs");
}

#[tokio::test]
async fn a_start_that_can_never_fit_leaves_frozen_agents_frozen() {
    let cap = crate::agents::Capacity {
        cpu_millis: 1000,
        memory_bytes: 512 << 20,
        cpu_overcommit: 1.0,
        default_cpu_millis: 500,
        default_memory_bytes: 256 << 20,
    };
    let e = env_full(
        freezer(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        Some(cap),
    )
    .await;
    for n in ["a", "b"] {
        agent(&e, n, json!({"class": "default", "state": "Running"})).await;
        reach(&e, n, "Running").await;
        agent(&e, n, json!({"class": "default", "state": "Frozen"})).await;
        wait_phase(&e, n, "Frozen").await;
    }
    agent(
        &e,
        "c",
        json!({"class": "default", "resources": {"memory": "1Gi"}}),
    )
    .await;
    let (code, out) = tool(&e, "c", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::INSUFFICIENT_STORAGE, "{out}");
    assert_eq!(
        (phase(&e, "a").await, phase(&e, "b").await),
        ("Frozen".into(), "Frozen".into())
    );
}

#[tokio::test]
async fn a_tenant_at_its_running_quota_suspends_its_longest_frozen_agent() {
    let e = env_with(freezer(), owner("me"), Duration::from_secs(600)).await;
    let q = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Quota", "metadata": {"name": "default"}, "spec": {"maxRunning": 1}});
    let (code, body) = put(&e, "/apis/basera.dev/v1alpha1/quotas/default", q).await;
    assert!(code.is_success(), "{body}");
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
    agent(&e, "b", json!({"class": "default"})).await;
    let (code, _) = tool(&e, "b", "exec", json!({"program": "echo"})).await;
    assert_eq!(
        code,
        StatusCode::TOO_MANY_REQUESTS,
        "a running agent holds its place"
    );
    agent(&e, "a", json!({"class": "default", "state": "Frozen"})).await;
    wait_phase(&e, "a", "Frozen").await;
    let (code, out) = tool(&e, "b", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(phase(&e, "a").await, "Suspended");
}

#[tokio::test]
async fn an_owner_frozen_agent_marked_suspended_by_a_restart_starts_when_set_running() {
    let e = env_with(freezer(), owner("me"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
    agent(&e, "a", json!({"class": "default", "state": "Frozen"})).await;
    wait_phase(&e, "a", "Frozen").await;
    let fresh_fake = Arc::new(Fake::default());
    let mut runtimes: HashMap<String, Arc<dyn Isolator>> = HashMap::new();
    runtimes.insert("fake".into(), fresh_fake.clone());
    let fresh = AgentManager::new(
        e.store.clone(),
        AgentsConfig {
            state_dir: e.state.path().into(),
            owner_tenant: None,
            runtimes,
            reap_every: Duration::from_secs(60),
            default_idle: Duration::from_secs(60),
            default_suspend_after: Duration::from_secs(3600),
            default_backup_every: None,
            journal_sync: JournalSync::Always,
            images: Default::default(),
            capacity: None,
            snapshot_sink: None,
            router: None,
            snapshots: None,
            preview_domain: None,
            snapshot_secret: None,
            snapshot_keys: None,
            root_image: None,
            presets: Default::default(),
            warm_concurrency: 2,
            warm_quiet: TEST_WARM_QUIET,
            max_streams: TEST_MAX_STREAMS,
            display_views: TEST_DISPLAY_VIEWS,
            display_view_idle: TEST_VIEW_IDLE,
            devtools_port: crate::agents::DEVTOOLS_PORT,
            display_ocr_cpu: crate::agents::DISPLAY_OCR_CPU,
            root_disk: 0,
            labels: Some(Default::default()),
            accelerators: None,
            max_watches: crate::agents::MAX_WATCHES,
            upstreams: Default::default(),
            watch_timeout: crate::agents::WATCH_TIMEOUT,
            watch_max_depth: crate::agents::WATCH_MAX_DEPTH,
            disk: None,
        },
    );
    fresh.recover().await;
    assert_eq!(phase(&e, "a").await, "Suspended");
    fresh.run_background();
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    for _ in 0..80 {
        if !fresh_fake.created.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        fresh_fake.created.lock().unwrap().as_slice(),
        ["a"],
        "the restarted daemon starts it with no call"
    );
}

#[tokio::test]
async fn quotas_cap_agents_and_running_sandboxes() {
    let e = env().await;
    let q = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Quota", "metadata": {"name": "default"}, "spec": {"maxAgents": 2, "maxRunning": 1}});
    let (code, body) = put(&e, "/apis/basera.dev/v1alpha1/quotas/default", q).await;
    assert!(code.is_success(), "{body}");
    agent(&e, "a", json!({"class": "default"})).await;
    agent(&e, "b", json!({"class": "default"})).await;
    let (code, body) = put(&e, &format!("{A}/c"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "c"}, "spec": {"class": "default"}})).await;
    assert_eq!(
        (code, body["code"].as_str()),
        (StatusCode::TOO_MANY_REQUESTS, Some("quota_exceeded")),
        "{body}"
    );
    // Updating an existing agent is never blocked by the count.
    agent(&e, "a", json!({"class": "default", "idleTimeout": "5m"})).await;

    assert_eq!(
        tool(&e, "a", "exec", json!({"program": "echo"})).await.0,
        StatusCode::OK
    );
    let (code, body) = tool(&e, "b", "exec", json!({"program": "echo"})).await;
    assert_eq!(
        (code, body["code"].as_str()),
        (StatusCode::TOO_MANY_REQUESTS, Some("quota_exceeded")),
        "{body}"
    );
}

#[tokio::test]
async fn only_platform_admins_set_quotas() {
    let tenant_user = Principal {
        name: "token:dev".into(),
        tenant: Some(TenantId::new("me").unwrap()),
        platform_admin: false,
        cluster: false,
    };
    let e = env_with(Fake::default(), tenant_user, Duration::from_secs(600)).await;
    let q = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Quota", "metadata": {"name": "default"}, "spec": {"maxAgents": 1000}});
    let (code, body) = put(&e, "/apis/basera.dev/v1alpha1/quotas/default", q).await;
    assert_eq!(
        (code, body["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("forbidden")),
        "{body}"
    );
}

#[tokio::test]
async fn cluster_principal_gets_421_for_unknown_agent() {
    let e = env().await;
    let secret = "k".repeat(40);
    let app = crate::routes_remote(
        e.store.clone(),
        Some(e.mgr.clone()),
        Some(crate::cluster_auth::ClusterTrust::new(secret.clone()).unwrap()),
    )
    .unwrap();
    let req = |agent: &str| {
        Request::builder()
            .method("POST")
            .uri(format!(
                "/apis/basera.dev/v1alpha1/agents/{agent}/tools/exec"
            ))
            .header("x-basera-cluster-secret", &secret)
            .header("x-basera-tenant", "acme")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"command":["true"]}"#))
            .unwrap()
    };
    let resp = tower::ServiceExt::oneshot(app.clone(), req("ghost"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::MISDIRECTED_REQUEST);
    // A wrong secret is refused outright, not treated as "no cluster".
    let bad = Request::builder()
        .uri("/apis/basera.dev/v1alpha1/agents")
        .header("x-basera-cluster-secret", "wrong")
        .body(Body::empty())
        .unwrap();
    let resp = tower::ServiceExt::oneshot(app, bad).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn cluster_principal_gets_421_for_another_copy_of_the_agent() {
    let e = env().await;
    put(
        &e,
        &format!("{A}/a"),
        json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent",
        "metadata": {"name": "a", "labels": {"basera.dev/epoch": "3", "basera.dev/uid": "u-1"}},
        "spec": {"class": "default"}}),
    )
    .await;
    let secret = "k".repeat(40);
    let app = crate::routes_remote(
        e.store.clone(),
        Some(e.mgr.clone()),
        Some(crate::cluster_auth::ClusterTrust::new(secret.clone()).unwrap()),
    )
    .unwrap();
    let call = |method: &str, path: &str, named: &[(&str, &str)]| {
        let mut b = Request::builder()
            .method(method)
            .uri(format!("{A}/a{path}"))
            .header("x-basera-cluster-secret", &secret)
            .header("x-basera-tenant", "me")
            .header("content-type", "application/json");
        for (k, v) in named {
            b = b.header(*k, *v);
        }
        let body = if method == "GET" {
            ""
        } else {
            r#"{"program":"true"}"#
        };
        let app = app.clone();
        let req = b.body(Body::from(body)).unwrap();
        async move { tower::ServiceExt::oneshot(app, req).await.unwrap().status() }
    };
    let (uid, epoch) = ("x-basera-agent-uid", "x-basera-agent-epoch");
    let misdirected = StatusCode::MISDIRECTED_REQUEST;
    assert_ne!(
        call("POST", "/tools/exec", &[(uid, "u-1"), (epoch, "3")]).await,
        misdirected
    );
    assert_eq!(
        call("POST", "/tools/exec", &[(uid, "u-1"), (epoch, "2")]).await,
        misdirected,
        "an older placement"
    );
    assert_eq!(
        call("POST", "/tools/exec", &[(uid, "u-2"), (epoch, "3")]).await,
        misdirected,
        "recreated under the name"
    );
    assert_eq!(call("GET", "", &[(uid, "u-2")]).await, misdirected);
    assert_ne!(
        call("POST", "/tools/exec", &[]).await,
        misdirected,
        "a router naming neither"
    );
    // The cluster's own calls on the agent: a rollback must not land on a stale copy.
    let rollback = |named: &[(&str, &str)]| {
        let mut b = Request::builder()
            .method("POST")
            .uri("/cluster/v1/agents/a/rollback")
            .header("x-basera-cluster-secret", &secret)
            .header("x-basera-tenant", "me")
            .header("content-type", "application/json");
        for (k, v) in named {
            b = b.header(*k, *v);
        }
        let app = app.clone();
        let req = b.body(Body::from("{}")).unwrap();
        async move { tower::ServiceExt::oneshot(app, req).await.unwrap().status() }
    };
    assert_eq!(rollback(&[(uid, "u-1"), (epoch, "2")]).await, misdirected);
    assert_ne!(rollback(&[(uid, "u-1"), (epoch, "3")]).await, misdirected);
}

#[tokio::test]
async fn a_call_to_an_agent_its_owner_suspended_is_marked_not_run() {
    let e = env().await;
    agent(&e, "s", json!({"class": "default", "state": "Suspended"})).await;
    let secret = "k".repeat(40);
    let app = crate::routes_remote(
        e.store.clone(),
        Some(e.mgr.clone()),
        Some(crate::cluster_auth::ClusterTrust::new(secret.clone()).unwrap()),
    )
    .unwrap();
    let req = Request::builder()
        .method("POST")
        .uri(format!("{A}/s/tools/exec"))
        .header("x-basera-cluster-secret", &secret)
        .header("x-basera-tenant", "me")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"program":"true"}"#))
        .unwrap();
    let resp = tower::ServiceExt::oneshot(app, req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    assert_eq!(resp.headers()["x-basera-not-run"], "true");
}

#[tokio::test]
async fn a_fenced_chunk_refuses_routed_calls() {
    let e = env().await;
    let secret = "k".repeat(40);
    let fence = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let trust = crate::cluster_auth::ClusterTrust::new(secret.clone())
        .unwrap()
        .with_fence(fence.clone());
    let app = crate::routes_remote(e.store.clone(), Some(e.mgr.clone()), Some(trust)).unwrap();
    let req = || {
        Request::builder()
            .uri("/apis/basera.dev/v1alpha1/agents")
            .header("x-basera-cluster-secret", &secret)
            .header("x-basera-tenant", "acme")
            .body(Body::empty())
            .unwrap()
    };
    let resp = tower::ServiceExt::oneshot(app.clone(), req())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    fence.store(false, std::sync::atomic::Ordering::SeqCst);
    let resp = tower::ServiceExt::oneshot(app, req()).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn cluster_principal_gets_404_for_a_missing_tool_on_an_agent_it_holds() {
    let e = env().await;
    agent(&e, "held", json!({"class": "default"})).await;
    let secret = "k".repeat(40);
    let app = crate::routes_remote(
        e.store.clone(),
        Some(e.mgr.clone()),
        Some(crate::cluster_auth::ClusterTrust::new(secret.clone()).unwrap()),
    )
    .unwrap();
    let req = Request::builder()
        .method("POST")
        .uri(format!("{A}/held/tools/no_such_tool"))
        .header("x-basera-cluster-secret", &secret)
        .header("x-basera-tenant", "me")
        .header("content-type", "application/json")
        .body(Body::from("{}"))
        .unwrap();
    let resp = tower::ServiceExt::oneshot(app, req).await.unwrap();
    assert_eq!(
        resp.status(),
        StatusCode::NOT_FOUND,
        "a missing tool is not a missing agent"
    );
}

#[derive(Debug, Default)]
struct TestSink(std::sync::Mutex<Vec<crate::agents::SuspendedAgent>>);

impl crate::agents::SnapshotSink for TestSink {
    fn suspended(&self, s: crate::agents::SuspendedAgent) {
        self.0.lock().unwrap().push(s);
    }
}

#[tokio::test]
async fn suspend_reports_the_snapshot_to_the_sink() {
    let sink = Arc::new(TestSink::default());
    let e = env_cluster(Some(sink.clone()), None).await;
    let body = |state: &str| {
        json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent",
        "metadata": {"name": "a", "labels": {"basera.dev/epoch": "3", "basera.dev/uid": "u-1"}},
        "spec": {"class": "default", "state": state}})
    };
    put(&e, &format!("{A}/a"), body("Running")).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    put(&e, &format!("{A}/a"), body("Suspended")).await;
    wait_phase(&e, "a", "Suspended").await;
    // The phase is written first; the sink hears of it just after.
    until("the sink's report", || !sink.0.lock().unwrap().is_empty()).await;
    let got = sink.0.lock().unwrap().clone();
    assert_eq!(got.len(), 1);
    assert_eq!(
        (got[0].tenant.as_str(), got[0].name.as_str(), got[0].epoch),
        ("me", "a", Some(3))
    );
    assert_eq!(got[0].cluster_uid.as_deref(), Some("u-1"));
    assert!(got[0].workspace.is_dir());
}

/// Serves `bytes` at `/snap.tar` over HTTP, as a presigned URL would; the URL.
async fn serve_snapshot(bytes: Vec<u8>) -> String {
    let app = axum::Router::new().route(
        "/snap.tar",
        axum::routing::get(move || {
            let b = bytes.clone();
            async move { b }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/snap.tar", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    url
}

fn cluster_app(e: &Env, secret: &str, tenant: Option<&str>) -> axum::Router {
    let mut trust = crate::cluster_auth::ClusterTrust::new(secret.to_owned()).unwrap();
    if let Some(t) = tenant {
        trust = trust.with_tenant(TenantId::new(t).unwrap());
    }
    crate::routes_remote(e.store.clone(), Some(e.mgr.clone()), Some(trust)).unwrap()
}

fn restore_req(secret: Option<&str>, tenant: &str, body: Value) -> Request<Body> {
    let mut b = Request::builder()
        .method("POST")
        .uri("/cluster/v1/agents/b/restore")
        .header("content-type", "application/json");
    if let Some(s) = secret {
        b = b
            .header("x-basera-cluster-secret", s)
            .header("x-basera-tenant", tenant);
    }
    b.body(Body::from(body.to_string())).unwrap()
}

#[tokio::test]
async fn restore_creates_a_suspended_agent_with_its_files() {
    let e = env_cluster(None, None).await;
    // A snapshot made elsewhere: a workspace with one file, behind a presigned URL.
    let src = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(src.path().join("ws/sub")).unwrap();
    std::fs::write(src.path().join("ws/sub/notes.txt"), "kept").unwrap();
    let tar = src.path().join("snap.tar");
    basera_snapshot::pack(&[("workspace", &src.path().join("ws"))], &tar).unwrap();
    let url = serve_snapshot(std::fs::read(&tar).unwrap()).await;

    agent(&e, "b", json!({"class": "default", "state": "Suspended"})).await;
    let secret = "k".repeat(40);
    let app = cluster_app(&e, &secret, None);
    let body = json!({"snapshot": "s3://b/tenants/me/b/2-1.tar", "url": url});
    let resp = tower::ServiceExt::oneshot(app.clone(), restore_req(None, "me", body.clone()))
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        StatusCode::UNAUTHORIZED,
        "no token, no cluster secret"
    );
    let resp = tower::ServiceExt::oneshot(app, restore_req(Some(&secret), "me", body))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(phase(&e, "b").await, "Suspended");
    let (_, obj) = call(&e, "GET", &format!("{A}/b"), None).await;
    let uid = obj["metadata"]["uid"].as_str().unwrap();
    let file = e
        .state
        .path()
        .join("workspaces/me")
        .join(uid)
        .join("sub/notes.txt");
    assert_eq!(std::fs::read_to_string(file).unwrap(), "kept");
    assert!(
        std::fs::read_dir(e.state.path().join("imports"))
            .map(|d| d.count() == 0)
            .unwrap_or(true),
        "nothing left in imports"
    );
}

#[tokio::test]
async fn a_restore_from_a_lost_chunks_backup_says_how_old_it_was() {
    let e = env_cluster(None, None).await;
    let src = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(src.path().join("ws")).unwrap();
    let tar = src.path().join("snap.tar");
    basera_snapshot::pack(&[("workspace", &src.path().join("ws"))], &tar).unwrap();
    let url = serve_snapshot(std::fs::read(&tar).unwrap()).await;
    agent(&e, "b", json!({"class": "default", "state": "Suspended"})).await;
    let secret = "k".repeat(40);
    let taken = chrono::Utc::now().timestamp_millis() - 600_000;
    let mut req = restore_req(
        Some(&secret),
        "me",
        json!({"snapshot": "s3://b/tenants/me/b/1-7.tar", "url": url}),
    );
    *req.uri_mut() = format!("/cluster/v1/agents/b/restore?backup_taken_ms={taken}")
        .parse()
        .unwrap();
    let resp = tower::ServiceExt::oneshot(cluster_app(&e, &secret, None), req)
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let (_, evs) = call(&e, "GET", &format!("{A}/b/events?limit=1000"), None).await;
    let entry = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["type"] == "restored_from_backup")
        .cloned()
        .unwrap_or_else(|| panic!("no restored_from_backup in {evs}"));
    let age = entry["payload"]["age_seconds"].as_i64().unwrap();
    assert!((600..700).contains(&age), "{entry}");
}

#[tokio::test]
async fn restore_refuses_a_workspace_that_is_a_symlink() {
    let e = env_cluster(None, None).await;
    let mut b = tar::Builder::new(Vec::new());
    let mut h = tar::Header::new_gnu();
    h.set_entry_type(tar::EntryType::Symlink);
    h.set_size(0);
    b.append_link(&mut h, "workspace", "/etc").unwrap();
    let url = serve_snapshot(b.into_inner().unwrap()).await;
    agent(&e, "b", json!({"class": "default", "state": "Suspended"})).await;
    let secret = "k".repeat(40);
    let resp = tower::ServiceExt::oneshot(
        cluster_app(&e, &secret, None),
        restore_req(Some(&secret), "me", json!({"snapshot": "x", "url": url})),
    )
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let (_, obj) = call(&e, "GET", &format!("{A}/b"), None).await;
    let uid = obj["metadata"]["uid"].as_str().unwrap();
    let ws = e.state.path().join("workspaces/me").join(uid);
    assert!(
        !std::fs::symlink_metadata(&ws).is_ok_and(|m| m.file_type().is_symlink()),
        "the workspace never becomes a link"
    );
}

#[tokio::test]
async fn a_dedicated_chunk_refuses_other_tenants() {
    let e = env_cluster(None, None).await;
    let secret = "k".repeat(40);
    let app = cluster_app(&e, &secret, Some("me"));
    let req = |tenant: &str| {
        Request::builder()
            .method("GET")
            .uri("/apis/basera.dev/v1alpha1/agents")
            .header("x-basera-cluster-secret", &secret)
            .header("x-basera-tenant", tenant)
            .body(Body::empty())
            .unwrap()
    };
    let resp = tower::ServiceExt::oneshot(app.clone(), req("other"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    let resp = tower::ServiceExt::oneshot(app, req("me")).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn restore_requires_the_cluster_principal() {
    let e = env_cluster(None, None).await;
    agent(&e, "b", json!({"class": "default", "state": "Suspended"})).await;
    // The local socket's owner is not a cluster router.
    let (code, _) = call(
        &e,
        "POST",
        "/cluster/v1/agents/b/restore",
        Some(json!({"snapshot": "local:x", "url": "http://127.0.0.1:1/x"})),
    )
    .await;
    assert_eq!(code, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn a_returning_chunk_lists_copies_it_no_longer_holds_and_drops_only_when_told() {
    let e = env_cluster(None, None).await;
    let placed = |name: &str, epoch: &str| {
        json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent",
        "metadata": {"name": name, "labels": {"basera.dev/epoch": epoch, "basera.dev/uid": format!("u-{name}")}},
        "spec": {"class": "default"}})
    };
    put(&e, &format!("{A}/kept"), placed("kept", "1")).await;
    put(&e, &format!("{A}/moved"), placed("moved", "4")).await;
    agent(&e, "local", json!({"class": "default"})).await; // not placed by a router
    let assigned = [("me".to_string(), "kept".to_string(), "u-kept".to_string())];
    let got = e.mgr.unassigned(&assigned, Duration::ZERO).await.unwrap();
    assert_eq!(
        got,
        [crate::agents::Unassigned {
            tenant: "me".into(),
            name: "moved".into(),
            uid: "u-moved".into(),
            epoch: 4,
        }]
    );
    // Listing deletes nothing: only the router's verdict does.
    assert_eq!(
        call(&e, "GET", &format!("{A}/moved"), None).await.0,
        StatusCode::OK
    );
    let moved = |epoch| crate::agents::Unassigned {
        tenant: "me".into(),
        name: "moved".into(),
        uid: "u-moved".into(),
        epoch,
    };
    // Placed here again at a newer epoch since the router judged the old copy: kept.
    assert!(!e.mgr.drop_local(&moved(3)).await);
    assert!(e.mgr.drop_local(&moved(4)).await);
    let mut gone = false;
    for _ in 0..40 {
        if call(&e, "GET", &format!("{A}/moved"), None).await.0 == StatusCode::NOT_FOUND {
            gone = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(gone, "the dropped copy is gone from this chunk");
    assert_eq!(
        call(&e, "GET", &format!("{A}/local"), None).await.0,
        StatusCode::OK
    );
    // Same name, another agent (deleted and recreated while this chunk was cut off).
    let assigned = [(
        "me".to_string(),
        "kept".to_string(),
        "u-recreated".to_string(),
    )];
    let got = e.mgr.unassigned(&assigned, Duration::ZERO).await.unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!((got[0].name.as_str(), got[0].epoch), ("kept", 1));
    // Within the grace period nothing is listed: a create's row precedes the chunk's copy.
    put(&e, &format!("{A}/fresh"), placed("fresh", "1")).await;
    let assigned = [("me".to_string(), "kept".to_string(), "u-kept".to_string())];
    assert!(
        e.mgr
            .unassigned(&assigned, Duration::from_secs(10))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_rescue_stops_a_copy_still_running_and_uploads_it() {
    let (url, held) = serve_bucket().await;
    let e = env_cluster(None, None).await;
    let body = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent",
        "metadata": {"name": "a", "labels": {"basera.dev/epoch": "1", "basera.dev/uid": "u-a"}},
        "spec": {"class": "default", "state": "Running"}});
    put(&e, &format!("{A}/a"), body).await;
    tool(
        &e,
        "a",
        "fs_write",
        json!({"path": "work.txt", "content": "newer"}),
    )
    .await;
    let copy = |epoch| crate::agents::Unassigned {
        tenant: "me".into(),
        name: "a".into(),
        uid: "u-a".into(),
        epoch,
    };
    assert!(
        e.mgr.rescue_to(&copy(2), &url, None).await.is_err(),
        "not that copy"
    );
    let out = e.mgr.rescue_to(&copy(1), &url, None).await.unwrap();
    assert!(out["size"].as_u64().unwrap() > 0, "{out}");
    wait_phase(&e, "a", "Suspended").await;
    let tar = held.lock().unwrap().clone();
    assert!(
        tar.windows(b"newer".len()).any(|w| w == b"newer"),
        "the upload holds the copy's files"
    );
}

#[derive(Debug, Default)]
struct BackupSink {
    backups: std::sync::Mutex<Vec<crate::agents::SuspendedAgent>>,
}

impl crate::agents::SnapshotSink for BackupSink {
    fn suspended(&self, _: crate::agents::SuspendedAgent) {}
    fn backup(
        &self,
        a: crate::agents::SuspendedAgent,
        taken_ms: i64,
    ) -> futures_util::future::BoxFuture<'static, crate::agents::BackupOutcome> {
        assert!(taken_ms <= chrono::Utc::now().timestamp_millis());
        self.backups.lock().unwrap().push(a);
        Box::pin(async { crate::agents::BackupOutcome::Recorded })
    }
}

#[tokio::test]
async fn running_agents_are_backed_up_when_their_files_change_and_never_paused() {
    let sink = Arc::new(BackupSink::default());
    let e = env_cluster(Some(sink.clone()), None).await;
    let class = |every: &str| json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass", "metadata": {"name": "backed"}, "spec": {"runtimeClass": "fake", "durability": {"backupEvery": every}}});
    let (code, out) = put(
        &e,
        "/apis/basera.dev/v1alpha1/agentclasses/backed",
        class("15min"),
    )
    .await;
    assert_eq!(
        code,
        StatusCode::UNPROCESSABLE_ENTITY,
        "not a duration: {out}"
    );
    put(
        &e,
        "/apis/basera.dev/v1alpha1/agentclasses/backed",
        class("1s"),
    )
    .await;
    let body = |name: &str, class: &str| {
        json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent",
        "metadata": {"name": name, "labels": {"basera.dev/epoch": "2", "basera.dev/uid": format!("u-{name}")}},
        "spec": {"class": class, "state": "Running"}})
    };
    put(&e, &format!("{A}/a"), body("a", "backed")).await;
    put(&e, &format!("{A}/plain"), body("plain", "default")).await;
    tool(&e, "a", "fs_write", json!({"path": "x", "content": "1"})).await;
    tool(
        &e,
        "plain",
        "fs_write",
        json!({"path": "x", "content": "1"}),
    )
    .await;
    let count = || sink.backups.lock().unwrap().len();
    e.mgr.backup_pass().await;
    assert_eq!(
        count(),
        1,
        "the first round backs up; a class without durability never"
    );
    {
        let got = sink.backups.lock().unwrap();
        assert_eq!(
            (
                got[0].name.as_str(),
                got[0].epoch,
                got[0].cluster_uid.as_deref()
            ),
            ("a", Some(2), Some("u-a"))
        );
        assert!(got[0].checkpoint.is_none(), "files only");
    }
    e.mgr.backup_pass().await;
    assert_eq!(count(), 1, "not due before its interval");
    tokio::time::sleep(Duration::from_millis(1300)).await;
    e.mgr.backup_pass().await;
    assert_eq!(count(), 1, "due, but nothing changed");
    tool(&e, "a", "fs_write", json!({"path": "y", "content": "2"})).await;
    tokio::time::sleep(Duration::from_millis(1300)).await;
    e.mgr.backup_pass().await;
    assert_eq!(count(), 2, "changed files are backed up");
    assert!(e.fake.frozen.lock().unwrap().is_empty());
    assert!(e.fake.stopped.lock().unwrap().is_empty());
    assert_eq!(phase(&e, "a").await, "Running");
}

#[tokio::test]
async fn a_chunk_cut_off_too_long_suspends_its_agents_and_keeps_their_files() {
    let e = env_cluster(None, None).await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    agent(&e, "b", json!({"class": "default", "state": "Running"})).await;
    tool(&e, "a", "fs_write", json!({"path": "x", "content": "kept"})).await;
    tool(&e, "b", "fs_write", json!({"path": "x", "content": "kept"})).await;
    // `b` is known to have no durable copy, so it can't wake elsewhere: it keeps running.
    let keep = [("me".to_string(), "b".to_string())];
    let stopped = e
        .mgr
        .suspend_except("cut off from the cluster", &keep)
        .await;
    assert_eq!(stopped, [("me".to_string(), "a".to_string())]);
    assert_eq!(phase(&e, "b").await, "Running");
    wait_phase(&e, "a", "Suspended").await;
    // Back in touch: it runs again, with its files, without waiting for a call.
    e.mgr.resume_local("me", "a").await;
    wait_phase(&e, "a", "Running").await;
    let (code, out) = tool(&e, "a", "fs_read", json!({"path": "x"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
}

#[tokio::test]
async fn chunks_accept_cluster_fields_on_classes_and_agents() {
    let e = env().await;
    let class = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass",
        "metadata": {"name": "sleepy"},
        "spec": {"runtimeClass": "fake", "wakeOnCall": false,
                 "placement": {"selector": {"accel": "gpu"}}}});
    let (code, body) = put(&e, "/apis/basera.dev/v1alpha1/agentclasses/sleepy", class).await;
    assert!(code.is_success(), "{code} {body}");
    let agent = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent",
        "metadata": {"name": "p"},
        "spec": {"class": "sleepy", "placement": {"selector": {"accel": "gpu"}}}});
    let (code, body) = put(&e, &format!("{A}/p"), agent).await;
    assert!(code.is_success(), "{code} {body}");
}

async fn suspend_and_save(e: &Env, name: &str) {
    suspend_and_save_as(e, name, json!({"class": "default", "state": "Suspended"})).await;
}

/// Suspends with `spec` (which must say `"state": "Suspended"`) and waits for a new snapshot.
async fn suspend_and_save_as(e: &Env, name: &str, spec: Value) {
    let n0 = journal_types(e, name)
        .await
        .iter()
        .filter(|t| *t == "snapshot_saved")
        .count();
    agent(e, name, spec).await;
    wait_phase(e, name, "Suspended").await;
    for _ in 0..200 {
        let n = journal_types(e, name)
            .await
            .iter()
            .filter(|t| *t == "snapshot_saved")
            .count();
        if n > n0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("no new snapshot_saved: {:?}", journal_types(e, name).await);
}

fn lose_local_state(e: &Env, uid: &str) {
    let _ = std::fs::remove_dir_all(e.state.path().join("workspaces/me").join(uid));
    let _ = std::fs::remove_dir_all(e.state.path().join("checkpoints/me").join(uid));
}

#[tokio::test]
async fn a_lost_workspace_and_checkpoint_come_back_from_the_snapshot() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let (e, store, _dir) = env_snapshots(fake).await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(
        &e,
        "a",
        "fs_write",
        json!({"path": "notes.txt", "content": "kept"}),
    )
    .await;
    let uid = uid_of(&e, "a").await;
    suspend_and_save(&e, "a").await;
    assert_eq!(store.list("tenants/me/").await.unwrap().unwrap().len(), 1);
    lose_local_state(&e, &uid);
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    let (code, out) = tool(&e, "a", "fs_read", json!({"path": "notes.txt"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["content"], "kept");
    assert_eq!(
        *e.fake.restored.lock().unwrap(),
        vec!["a".to_string()],
        "memory restored too"
    );
    assert!(
        journal_types(&e, "a")
            .await
            .iter()
            .any(|t| t == "snapshot_restored")
    );
}

#[tokio::test]
async fn only_the_latest_snapshot_is_kept() {
    let (e, store, _dir) = env_snapshots(Fake::default()).await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(
        &e,
        "a",
        "fs_write",
        json!({"path": "v.txt", "content": "1"}),
    )
    .await;
    let uid = uid_of(&e, "a").await;
    suspend_and_save(&e, "a").await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    tool(
        &e,
        "a",
        "fs_write",
        json!({"path": "v.txt", "content": "2"}),
    )
    .await;
    suspend_and_save(&e, "a").await;
    assert_eq!(store.list("tenants/").await.unwrap().unwrap().len(), 1);
    lose_local_state(&e, &uid);
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    let (_, out) = tool(&e, "a", "fs_read", json!({"path": "v.txt"})).await;
    assert_eq!(out["content"], "2");
}

#[tokio::test]
async fn deleting_an_agent_deletes_its_snapshot() {
    let (e, store, _dir) = env_snapshots(Fake::default()).await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "fs_write", json!({"path": "x", "content": "x"})).await;
    suspend_and_save(&e, "a").await;
    call(&e, "DELETE", &format!("{A}/a"), None).await;
    for _ in 0..200 {
        if store.list("tenants/").await.unwrap().unwrap().is_empty() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("snapshot left after delete");
}

#[tokio::test]
async fn a_missing_snapshot_starts_fresh_but_an_unreadable_one_fails_the_start() {
    let (e, store, dir) = env_snapshots(Fake::default()).await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "fs_write", json!({"path": "x", "content": "x"})).await;
    let uid = uid_of(&e, "a").await;
    suspend_and_save(&e, "a").await;
    // Corrupt: the start must fail rather than run empty over a snapshot it can't read.
    let refs = store.list("tenants/").await.unwrap().unwrap();
    let path = dir.path().join(refs[0].0.strip_prefix("local:").unwrap());
    std::fs::write(&path, b"not a tar").unwrap();
    lose_local_state(&e, &uid);
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    let (code, out) = tool(&e, "a", "fs_exists", json!({"path": "x"})).await;
    assert!(
        code.is_server_error() || code == StatusCode::UNPROCESSABLE_ENTITY,
        "{code} {out}"
    );
    assert!(
        !e.state.path().join("workspaces/me").join(&uid).exists(),
        "no empty workspace created"
    );
    // Gone: the agent starts fresh, and says so.
    std::fs::remove_file(&path).unwrap();
    let (code, out) = tool(&e, "a", "fs_exists", json!({"path": "x"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["exists"], false);
    assert!(
        journal_types(&e, "a")
            .await
            .iter()
            .any(|t| t == "snapshot_missing")
    );
}

fn janitor() -> crate::agents::JanitorConfig {
    crate::agents::JanitorConfig {
        image_cache_max_bytes: u64::MAX,
        grace: Duration::ZERO,
        prune_snapshots: false,
        dry_run: false,
    }
}

#[tokio::test]
async fn janitor_removes_orphans_but_never_a_live_agents_files() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "fs_write", json!({"path": "keep", "content": "x"})).await;
    let uid = uid_of(&e, "a").await;
    let root = e.state.path();
    for d in [
        "workspaces/me/ghost",
        "checkpoints/me/ghost",
        "overlays/me/ghost",
    ] {
        std::fs::create_dir_all(root.join(d)).unwrap();
        std::fs::write(root.join(d).join("f"), b"12345").unwrap();
    }
    std::fs::create_dir_all(root.join("egress")).unwrap();
    std::fs::write(root.join("egress/ghost.sock"), b"").unwrap();
    // A dry run reports and removes nothing.
    let dry = e
        .mgr
        .janitor_pass(&crate::agents::JanitorConfig {
            dry_run: true,
            ..janitor()
        })
        .await;
    assert_eq!(dry.removed("orphan"), 4);
    assert!(root.join("workspaces/me/ghost").exists());
    let r = e.mgr.janitor_pass(&janitor()).await;
    assert_eq!(r.removed("orphan"), 4);
    assert!(r.bytes("orphan") >= 15);
    for d in [
        "workspaces/me/ghost",
        "checkpoints/me/ghost",
        "overlays/me/ghost",
        "egress/ghost.sock",
    ] {
        assert!(!root.join(d).exists(), "{d} removed");
    }
    assert!(root.join("workspaces/me").join(&uid).join("keep").exists());
    let (_, out) = tool(&e, "a", "fs_read", json!({"path": "keep"})).await;
    assert_eq!(out["content"], "x");
}

/// A slot is no agent yet, but its files are in use: booting, free or promised.
#[tokio::test]
async fn janitor_spares_warm_slots_files() {
    let e = image_env().await;
    e.fake
        .hold_warm
        .store(true, std::sync::atomic::Ordering::SeqCst);
    class_spec(
        &e,
        "img",
        json!({"runtimeClass": "fake", "warmPool": 2, "image": ROOT_IMAGE}),
    )
    .await;
    until("booting", || warm_slots(&e).len() == 2).await;
    let root = e.state.path();
    let count = |d: &str| std::fs::read_dir(root.join(d)).map_or(0, |r| r.count());
    assert_eq!(
        e.mgr.janitor_pass(&janitor()).await.removed("orphan"),
        0,
        "booting"
    );
    e.fake
        .hold_warm
        .store(false, std::sync::atomic::Ordering::SeqCst);
    agent(&e, "c", json!({"class": "img"})).await;
    let r = e.mgr.janitor_pass(&janitor()).await;
    assert_eq!(r.removed("orphan"), 0, "one free, one promised");
    assert_eq!(count("workspaces/me"), 2);
    assert_eq!(count("overlays/me"), 2);
}

/// A runtime that keeps memory keeps processes: after a resume, one started before the suspend
/// is still listed, its log continues, and it can be stopped.
/// A memory checkpoint comes back only in as much memory as it holds: a smaller limit set
/// meanwhile waits for a fresh start rather than killing the restored agent.
#[tokio::test]
async fn a_shrink_below_what_a_checkpoint_holds_waits() {
    for (used, restored_with, pending) in [
        (400u64 << 20, 1u64 << 30, true),
        (100 << 20, 256 << 20, false),
    ] {
        let fake = Fake {
            can_checkpoint: true,
            ..Default::default()
        };
        fake.memory_used
            .store(used, std::sync::atomic::Ordering::SeqCst);
        let e = env_with(fake, owner("me"), Duration::from_secs(600)).await;
        let big = json!({"class": "default", "resources": {"memory": "1Gi"}});
        agent(&e, "a", big).await;
        tool(&e, "a", "exec", json!({"program": "echo"})).await;
        let small = |state: &str| json!({"class": "default", "state": state, "resources": {"memory": "256Mi"}});
        agent(&e, "a", small("Running")).await;
        agent(&e, "a", small("Suspended")).await;
        wait_phase(&e, "a", "Suspended").await;
        agent(&e, "a", small("Running")).await;
        wait_phase(&e, "a", "Running").await;
        let spec = e
            .fake
            .restored_specs
            .lock()
            .unwrap()
            .last()
            .cloned()
            .unwrap();
        assert_eq!(
            spec.resources.memory_bytes,
            Some(restored_with),
            "using {used}"
        );
        let (_, got) = call(&e, "GET", &format!("{A}/a"), None).await;
        let waiting = got["status"]["resources"]["pending"]
            .as_array()
            .is_some_and(|p| p.iter().any(|x| x == "memory"));
        assert_eq!(waiting, pending, "using {used}: {}", got["status"]);
    }
}

/// What the agent's gateway answers a CONNECT to `host:443` with.
#[cfg(unix)]
async fn gateway_answer(e: &Env, name: &str, host: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let uid = uid_of(e, name).await;
    let sock = crate::agents::egress::socket_path(e.state.path(), &uid);
    let mut s = tokio::net::UnixStream::connect(&sock).await.unwrap();
    s.write_all(format!("CONNECT {host}:443 HTTP/1.1\r\nHost: {host}:443\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut buf = vec![0u8; 256];
    let n = s.read(&mut buf).await.unwrap();
    String::from_utf8_lossy(&buf[..n])
        .lines()
        .next()
        .unwrap_or("")
        .to_owned()
}

/// A running agent's network policy changes at once: hosts added are reachable and hosts
/// taken away are refused from the next connection, without a restart.
#[cfg(unix)]
#[tokio::test]
async fn a_network_policy_change_applies_to_a_running_agent() {
    let fake = Fake {
        can_egress: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_secs(600)).await;
    // A Unix socket path is at most ~100 bytes; macOS temp dirs are longer.
    if e.state.path().as_os_str().len() > 50 {
        return eprintln!("SKIP: state dir too long for a socket path; set TMPDIR=/tmp");
    }
    let spec = |net: Value| json!({"class": "default", "policy": {"net": net}});
    agent(&e, "a", spec(json!([]))).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    let refused = |a: &str| a.contains("403");
    assert!(refused(&gateway_answer(&e, "a", "allowed.invalid").await));
    agent(
        &e,
        "a",
        spec(json!([{"host": "allowed.invalid", "port": 443}])),
    )
    .await;
    let a = answer_becomes(&e, "502").await;
    assert!(a.contains("502"), "allowed, then it doesn't resolve: {a}");
    agent(&e, "a", spec(json!([]))).await;
    let a = answer_becomes(&e, "403").await;
    assert!(refused(&a), "taken away again: {a}");
    // A tenant's policy narrows every one of its agents, running ones included.
    agent(
        &e,
        "a",
        spec(json!([{"host": "allowed.invalid", "port": 443}])),
    )
    .await;
    assert!(answer_becomes(&e, "502").await.contains("502"));
    put(&e, "/apis/basera.dev/v1alpha1/policies/default", json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Policy", "metadata": {"name": "default"}, "spec": {"net": []}})).await;
    let a = answer_becomes(&e, "403").await;
    assert!(refused(&a), "the tenant took it away: {a}");
}

/// The gateway's answer once it shows `code`: a change reaches the running agent shortly after
/// the write is acknowledged.
#[cfg(unix)]
async fn answer_becomes(e: &Env, code: &str) -> String {
    let mut a = String::new();
    for _ in 0..50 {
        a = gateway_answer(e, "a", "allowed.invalid").await;
        if a.contains(code) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    a
}

/// A call its owner's suspend cuts short says so, as a call on a suspended agent does.
#[tokio::test]
async fn a_call_cut_by_a_suspend_answers_agent_suspended() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let ((code, out), ()) =
        tokio::join!(tool(&e, "a", "exec", json!({"program": "serve"})), async {
            until("serving", || e.fake.started_serves() == 1).await;
            agent(&e, "a", json!({"class": "default", "state": "Suspended"})).await;
        });
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::CONFLICT, Some("agent_suspended")),
        "{out}"
    );
}

/// A call a delete cuts short answers as a call on a deleted agent does.
#[tokio::test]
async fn a_call_cut_by_a_delete_answers_not_found() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let ((code, out), _) =
        tokio::join!(tool(&e, "a", "exec", json!({"program": "serve"})), async {
            until("serving", || e.fake.started_serves() == 1).await;
            call(&e, "DELETE", &format!("{A}/a"), None).await
        });
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::NOT_FOUND, Some("not_found")),
        "{out}"
    );
}

#[tokio::test]
async fn a_background_process_survives_suspend_and_resume() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, p) = tool(&e, "a", "process_start", json!({"program": "serve"})).await;
    assert_eq!(code, StatusCode::OK, "{p}");
    let id = p["process_id"].as_str().unwrap().to_owned();
    until("its output", || e.fake.started_serves() == 1).await;

    agent(&e, "a", json!({"class": "default", "state": "Suspended"})).await;
    wait_phase(&e, "a", "Suspended").await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    let (code, got) = tool(&e, "a", "process_get", json!({"process_id": id})).await;
    assert_eq!(code, StatusCode::OK, "{got}");
    assert_eq!(got["state"], "running", "{got}");
    let (_, logs) = tool(
        &e,
        "a",
        "process_logs",
        json!({"process_id": id, "cursor": 0}),
    )
    .await;
    assert!(
        logs.to_string().contains("listening"),
        "the log carries over: {logs}"
    );

    let (code, _) = tool(&e, "a", "process_kill", json!({"process_id": id})).await;
    assert_eq!(code, StatusCode::OK);
    let (_, done) = tool(
        &e,
        "a",
        "process_get",
        json!({"process_id": id, "wait": true}),
    )
    .await;
    assert_eq!(done["state"], "killed", "{done}");
    let (_, list) = tool(&e, "a", "process_list", json!({})).await;
    assert_eq!(
        list["processes"].as_array().unwrap().len(),
        1,
        "one process, not two: {list}"
    );
}

#[tokio::test]
async fn janitor_drops_checkpoints_running_agents_no_longer_need() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_secs(600)).await;
    agent(&e, "run", json!({"class": "default"})).await;
    tool(&e, "run", "exec", json!({"program": "echo"})).await;
    agent(&e, "sleep", json!({"class": "default"})).await;
    tool(&e, "sleep", "exec", json!({"program": "echo"})).await;
    agent(
        &e,
        "sleep",
        json!({"class": "default", "state": "Suspended"}),
    )
    .await;
    wait_phase(&e, "sleep", "Suspended").await;
    let (run, sleep) = (uid_of(&e, "run").await, uid_of(&e, "sleep").await);
    let ck = e.state.path().join("checkpoints/me");
    std::fs::create_dir_all(ck.join(&run)).unwrap();
    std::fs::write(ck.join(&run).join("memory"), b"old").unwrap();
    assert!(ck.join(&sleep).join("memory").exists());
    let r = e.mgr.janitor_pass(&janitor()).await;
    assert_eq!(r.removed("checkpoint"), 1);
    assert!(
        !ck.join(&run).exists(),
        "a running agent's stale checkpoint goes"
    );
    assert!(
        ck.join(&sleep).join("memory").exists(),
        "a suspended agent's checkpoint stays"
    );
}

#[tokio::test]
async fn janitor_prunes_snapshots_with_no_agent_only_when_asked() {
    let (e, store, dir) = env_snapshots(Fake::default()).await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "fs_write", json!({"path": "x", "content": "x"})).await;
    suspend_and_save(&e, "a").await;
    let tar = dir.path().join("ghost.tar");
    std::fs::write(&tar, b"x").unwrap();
    let ghost = basera_snapshot::SnapshotKey {
        tenant: "me".into(),
        name: "no-such-uid".into(),
        epoch: 0,
        seq: 0,
        named: None,
    };
    store.put(&ghost, &tar).await.unwrap();
    let r = e.mgr.janitor_pass(&janitor()).await;
    assert_eq!(r.removed("snapshot"), 0);
    assert_eq!(store.list("tenants/").await.unwrap().unwrap().len(), 2);
    let r = e
        .mgr
        .janitor_pass(&crate::agents::JanitorConfig {
            prune_snapshots: true,
            ..janitor()
        })
        .await;
    assert_eq!(r.removed("snapshot"), 1);
    let left = store.list("tenants/").await.unwrap().unwrap();
    assert_eq!(left.len(), 1);
    assert!(left[0].0.contains(&uid_of(&e, "a").await));
}

#[tokio::test]
async fn janitor_caps_the_image_cache_but_keeps_images_agents_name() {
    let e = env().await;
    let images = e.state.path().join("images");
    let fake_image = |reference: &str, digest: &str| cache_image(&images, reference, digest);
    fake_image("docker.io/library/used:1", "sha256:aa");
    fake_image("docker.io/library/unused:1", "sha256:bb");
    // An agent that names an image keeps it, running or not.
    put(&e, &format!("{A}/img"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "img"}, "spec": {"class": "default", "image": "docker.io/library/used:1", "state": "Suspended"}})).await;
    let r = e
        .mgr
        .janitor_pass(&crate::agents::JanitorConfig {
            image_cache_max_bytes: 0,
            ..janitor()
        })
        .await;
    assert_eq!(r.removed("image"), 1);
    assert!(images.join("sha256-aa").exists());
    assert!(!images.join("sha256-bb").exists());
}

#[tokio::test]
async fn janitor_keeps_prefetched_images() {
    let e = env().await;
    let images = e.state.path().join("images");
    cache_image(&images, "docker.io/library/template:1", "sha256:aa");
    cache_image(&images, "docker.io/library/other:1", "sha256:bb");
    e.mgr.prefetch(vec!["docker.io/library/template:1".into()]);
    let r = e
        .mgr
        .janitor_pass(&crate::agents::JanitorConfig {
            image_cache_max_bytes: 0,
            ..janitor()
        })
        .await;
    assert_eq!(r.removed("image"), 1);
    assert!(images.join("sha256-aa").exists());
    assert!(!images.join("sha256-bb").exists());
}

/// A daemon with a fresh database and state directory over an existing snapshot store: what a
/// host that lost `basera.db` (and its disk) starts with.
async fn env_over(fake: Fake, store: &basera_snapshot::LocalStore) -> Env {
    env_build(
        fake,
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        None,
        Keeping {
            snapshots: Some(Arc::new(store.clone())),
            ..Default::default()
        },
    )
    .await
}

async fn saved(e: &Env, name: &str, class: &str) {
    agent(e, name, json!({"class": class, "state": "Suspended"})).await;
    wait_phase(e, name, "Suspended").await;
    for _ in 0..200 {
        if journal_types(e, name)
            .await
            .iter()
            .any(|t| t == "snapshot_saved")
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{name} was never saved");
}

#[tokio::test]
async fn a_lost_database_is_rebuilt_from_snapshot_records() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let (old, store, _dir) = env_snapshots(fake).await;
    put(&old, "/apis/basera.dev/v1alpha1/agentclasses/big", json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass", "metadata": {"name": "big"}, "spec": {"runtimeClass": "fake"}})).await;
    put(&old, "/apis/basera.dev/v1alpha1/policies/default", json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Policy", "metadata": {"name": "default"}, "spec": {}})).await;
    agent(&old, "a", json!({"class": "big"})).await;
    tool(
        &old,
        "a",
        "fs_write",
        json!({"path": "notes.txt", "content": "kept"}),
    )
    .await;
    let uid = uid_of(&old, "a").await;
    saved(&old, "a", "big").await;
    agent(&old, "b", json!({"class": "default"})).await;
    tool(&old, "b", "fs_write", json!({"path": "x", "content": "x"})).await;
    saved(&old, "b", "default").await;
    drop(old);

    let new = env_over(
        Fake {
            can_checkpoint: true,
            ..Default::default()
        },
        &store,
    )
    .await;
    let (code, dry) = call(
        &new,
        "POST",
        "/snapshots/restore",
        Some(json!({"all": true, "dry_run": true})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{dry}");
    assert_eq!(dry["restored"].as_array().unwrap().len(), 2, "{dry}");
    assert_eq!(
        call(&new, "GET", &format!("{A}/a"), None).await.0,
        StatusCode::NOT_FOUND,
        "a dry run creates nothing"
    );

    let (code, out) = call(
        &new,
        "POST",
        "/snapshots/restore",
        Some(json!({"agents": ["a"]})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["restored"], json!(["me/a"]), "{out}");
    assert_eq!(
        call(&new, "GET", &format!("{A}/b"), None).await.0,
        StatusCode::NOT_FOUND,
        "only the agent asked for"
    );
    let (_, a) = call(&new, "GET", &format!("{A}/a"), None).await;
    assert_eq!(
        a["metadata"]["uid"],
        uid.as_str(),
        "same uid, so the same snapshot"
    );
    assert_eq!(a["status"]["phase"], "Suspended");
    assert_eq!(
        call(
            &new,
            "GET",
            "/apis/basera.dev/v1alpha1/agentclasses/big",
            None
        )
        .await
        .0,
        StatusCode::OK,
        "its class came back with it"
    );

    // It wakes from its snapshot on the next call, files and memory. (It was suspended by
    // hand, so it is asked to run first, as it would be after any manual suspend.)
    agent(&new, "a", json!({"class": "big", "state": "Running"})).await;
    let (code, read) = tool(&new, "a", "fs_read", json!({"path": "notes.txt"})).await;
    assert_eq!(code, StatusCode::OK, "{read}");
    assert_eq!(read["content"], "kept");
    assert_eq!(*new.fake.restored.lock().unwrap(), vec!["a".to_string()]);

    // Never over an agent that exists.
    let (_, again) = call(
        &new,
        "POST",
        "/snapshots/restore",
        Some(json!({"all": true})),
    )
    .await;
    assert_eq!(again["restored"], json!(["me/b"]), "{again}");
    assert!(
        again["skipped"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["agent"] == "me/a" && s["reason"].as_str().unwrap().contains("exists")),
        "{again}"
    );
}

#[tokio::test]
async fn restore_reports_snapshots_without_a_record_and_needs_an_admin() {
    let (e, store, _dir) = env_snapshots(Fake::default()).await;
    let src = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(src.path().join("ws")).unwrap();
    let tar = src.path().join("old.tar");
    basera_snapshot::pack(&[("workspace", &src.path().join("ws"))], &tar).unwrap();
    use basera_snapshot::SnapshotStore;
    store
        .put(&crate::agents::snapshot_key("me", "old-uid"), &tar)
        .await
        .unwrap();
    let (code, out) = call(&e, "POST", "/snapshots/restore", Some(json!({"all": true}))).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["restored"], json!([]));
    assert!(
        out["skipped"][0]["reason"]
            .as_str()
            .unwrap()
            .contains("no record"),
        "{out}"
    );
    let (code, _) = call(&e, "POST", "/snapshots/restore", Some(json!({}))).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "nothing named");

    let tenant = env_build(
        Fake::default(),
        Principal {
            name: "tok".into(),
            tenant: Some(TenantId::new("me").unwrap()),
            platform_admin: false,
            cluster: false,
        },
        Duration::from_secs(600),
        JournalSync::Always,
        None,
        Keeping {
            snapshots: Some(Arc::new(store.clone())),
            ..Default::default()
        },
    )
    .await;
    let (code, _) = call(
        &tenant,
        "POST",
        "/snapshots/restore",
        Some(json!({"all": true})),
    )
    .await;
    assert_eq!(code, StatusCode::FORBIDDEN);
}

async fn wait_for(mut cond: impl AsyncFnMut() -> bool) {
    for _ in 0..80 {
        if cond().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("condition not met in time");
}

#[tokio::test]
async fn agent_env_reaches_commands_and_changes_take_effect_for_new_ones() {
    let e = env().await;
    put(&e, "/apis/basera.dev/v1alpha1/agentclasses/default", json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass", "metadata": {"name": "default"},
        "spec": {"runtimeClass": "fake", "env": ["MODE=class", "SHARED=class"]}})).await;
    agent(&e, "a", json!({"class": "default", "env": [{"name": "SHARED", "value": "agent"}, {"name": "TOKEN", "value": "t1"}]})).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "env"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    let lines: Vec<&str> = out["stdout"].as_str().unwrap().lines().collect();
    // The agent's own come after the class's, so they win where both set a name.
    let pos = |v: &str| lines.iter().position(|l| *l == v).unwrap();
    assert!(pos("SHARED=agent") > pos("SHARED=class"), "{lines:?}");
    assert!(lines.contains(&"MODE=class") && lines.contains(&"TOKEN=t1"));
    // The spec's value never reaches the journal (a command that prints it is the caller's).
    let (_, events) = call(&e, "GET", &format!("{A}/a/events"), None).await;
    for ev in events["items"].as_array().unwrap() {
        if ev["type"] == "applied" || ev["type"] == "status" {
            assert!(!ev.to_string().contains("t1"), "{ev}");
        }
    }
    agent(
        &e,
        "a",
        json!({"class": "default", "env": [{"name": "TOKEN", "value": "t2"}]}),
    )
    .await;
    wait_for(async || {
        let (_, out) = tool(&e, "a", "exec", json!({"program": "env"})).await;
        out["stdout"]
            .as_str()
            .unwrap_or_default()
            .lines()
            .any(|l| l == "TOKEN=t2")
    })
    .await;
}

#[tokio::test]
async fn a_live_resize_applies_what_the_runtime_can_and_reports_the_rest() {
    let cap = crate::agents::Capacity {
        cpu_millis: 2000,
        memory_bytes: 2 << 30,
        cpu_overcommit: 1.0,
        default_cpu_millis: 500,
        default_memory_bytes: 256 << 20,
    };
    let e = env_full(
        Fake {
            resizes: Resized {
                cpu: true,
                memory: false,
            },
            ..Default::default()
        },
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        Some(cap),
    )
    .await;
    agent(
        &e,
        "a",
        json!({"class": "default", "resources": {"cpu": "500m", "memory": "256Mi"}}),
    )
    .await;
    assert_eq!(
        tool(&e, "a", "exec", json!({"program": "echo"})).await.0,
        StatusCode::OK
    );
    agent(
        &e,
        "a",
        json!({"class": "default", "resources": {"cpu": "1", "memory": "512Mi"}}),
    )
    .await;
    wait_for(async || !e.fake.resized.lock().unwrap().is_empty()).await;
    let (_, a) = call(&e, "GET", &format!("{A}/a"), None).await;
    assert_eq!(
        a["status"]["resources"]["applied"],
        json!({"cpu": "1", "memory": "256Mi"})
    );
    assert_eq!(a["status"]["resources"]["pending"], json!(["memory"]));
    // The node holds the larger of old and new until the next start.
    let r = e.mgr.capacity("n1");
    assert_eq!(
        (r.reserved_cpu_millis, r.reserved_memory_bytes),
        (1000, 512 << 20)
    );
}

#[tokio::test]
async fn a_resize_the_node_has_no_room_for_waits_for_the_next_start() {
    let cap = crate::agents::Capacity {
        cpu_millis: 1000,
        memory_bytes: 1 << 30,
        cpu_overcommit: 1.0,
        default_cpu_millis: 500,
        default_memory_bytes: 256 << 20,
    };
    let e = env_full(
        Fake {
            resizes: Resized {
                cpu: true,
                memory: true,
            },
            ..Default::default()
        },
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        Some(cap),
    )
    .await;
    agent(
        &e,
        "a",
        json!({"class": "default", "resources": {"cpu": "500m"}}),
    )
    .await;
    assert_eq!(
        tool(&e, "a", "exec", json!({"program": "echo"})).await.0,
        StatusCode::OK
    );
    agent(
        &e,
        "a",
        json!({"class": "default", "resources": {"cpu": "2"}}),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(e.fake.resized.lock().unwrap().is_empty());
    let (_, a) = call(&e, "GET", &format!("{A}/a"), None).await;
    assert_eq!(a["status"]["resources"]["pending"], json!(["cpu"]));
    assert_eq!(e.mgr.capacity("n1").reserved_cpu_millis, 500);
}

#[tokio::test]
async fn image_pull_secrets_must_exist_and_match_the_registry() {
    let e = env_with(
        Fake {
            can_image: true,
            ..Default::default()
        },
        owner("me"),
        Duration::from_secs(600),
    )
    .await;
    let image = "r.example.com/team/app:1";
    agent(
        &e,
        "a",
        json!({"class": "default", "image": image, "imagePullSecret": "missing"}),
    )
    .await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "true"})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");
    put(&e, "/apis/basera.dev/v1alpha1/registrycredentials/other", json!({"apiVersion": "basera.dev/v1alpha1", "kind": "RegistryCredential", "metadata": {"name": "other"},
        "spec": {"registry": "ghcr.io", "username": "u", "password": "p"}})).await;
    agent(
        &e,
        "b",
        json!({"class": "default", "image": image, "imagePullSecret": "other"}),
    )
    .await;
    let (code, out) = tool(&e, "b", "exec", json!({"program": "true"})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");
    assert!(
        out["message"].as_str().unwrap().contains("is for ghcr.io"),
        "{out}"
    );
    // A matching credential gets as far as the allowlist, which refuses with 403.
    put(&e, "/apis/basera.dev/v1alpha1/registrycredentials/mine", json!({"apiVersion": "basera.dev/v1alpha1", "kind": "RegistryCredential", "metadata": {"name": "mine"},
        "spec": {"registry": "r.example.com", "username": "u", "password": "p"}})).await;
    agent(
        &e,
        "c",
        json!({"class": "default", "image": image, "imagePullSecret": "mine"}),
    )
    .await;
    let (code, out) = tool(&e, "c", "exec", json!({"program": "true"})).await;
    assert_eq!(code, StatusCode::FORBIDDEN, "{out}");
    assert_eq!(out["code"], "registry_not_allowed");
}

#[tokio::test]
async fn disk_sizes_are_refused_where_they_cannot_be_enforced() {
    #[cfg(target_os = "linux")]
    if crate::agents::disk_supported() {
        return;
    }
    let e = env().await;
    agent(
        &e,
        "a",
        json!({"class": "default", "resources": {"disk": "1Gi"}}),
    )
    .await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");
    assert_eq!(out["code"], "disk_unsupported");
}

// ---- exec, attach and file transfer ----

async fn raw(
    e: &Env,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
    let mut req = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let resp = e
        .app
        .clone()
        .oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let (status, headers) = (resp.status(), resp.headers().clone());
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, headers, bytes.to_vec())
}

fn ndjson(body: &[u8]) -> Vec<Value> {
    body.split(|b| *b == b'\n')
        .filter(|l| !l.is_empty())
        .map(|l| serde_json::from_slice(l).unwrap())
        .collect()
}

/// stdout events, decoded and joined.
fn stdout_of(events: &[Value]) -> String {
    use base64::Engine;
    events
        .iter()
        .filter_map(|e| e["stdout"].as_str())
        .map(|s| {
            String::from_utf8(base64::engine::general_purpose::STANDARD.decode(s).unwrap()).unwrap()
        })
        .collect()
}

#[tokio::test]
async fn exec_streams_ndjson_chunks_then_the_exit() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (status, headers, body) = raw(
        &e,
        "POST",
        &format!("{A}/a/exec"),
        &[("content-type", "application/json")],
        json!({"program": "echo", "args": ["hello", "world"]})
            .to_string()
            .into_bytes(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["content-type"], "application/x-ndjson");
    let events = ndjson(&body);
    assert!(events.len() > 2, "chunks arrive as they come: {events:?}");
    assert_eq!(stdout_of(&events), "hello world\n");
    assert_eq!(events.last().unwrap(), &json!({"exit": 0}));
}

#[tokio::test]
async fn streamed_exec_takes_stdin_and_journals_only_its_size() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (status, _, body) = raw(
        &e,
        "POST",
        &format!("{A}/a/exec"),
        &[("content-type", "application/json")],
        json!({"program": "cat", "stdin": "streamed secret"})
            .to_string()
            .into_bytes(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stdout_of(&ndjson(&body)), "streamed secret");
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let call = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["type"] == "tool_call")
        .unwrap()
        .clone();
    assert_eq!(call["payload"]["input"]["stdin"], "<15 bytes>", "{call}");
}

#[tokio::test]
async fn exec_reports_a_program_that_never_started_as_an_error_event() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (_, _, body) = raw(
        &e,
        "POST",
        &format!("{A}/a/exec"),
        &[],
        json!({"program": "nope"}).to_string().into_bytes(),
    )
    .await;
    let events = ndjson(&body);
    assert_eq!(events.last().unwrap()["error"]["code"], "exec_failed");
}

#[tokio::test]
async fn exec_rejects_an_unknown_agent_before_streaming() {
    let e = env().await;
    let (status, _, body) = raw(
        &e,
        "POST",
        &format!("{A}/ghost/exec"),
        &[],
        json!({"program": "echo"}).to_string().into_bytes(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let v: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["code"], "not_found");
}

/// Reads the first line of a streamed response, then hangs up.
async fn first_line_then_hang_up(e: &Env, uri: &str, body: Value) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = e.app.clone().oneshot(req).await.unwrap();
    let mut body = resp.into_body();
    let frame = body.frame().await.unwrap().unwrap();
    assert!(frame.is_data());
    drop(body);
}

#[tokio::test]
async fn a_client_that_hangs_up_kills_its_exec() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    first_line_then_hang_up(&e, &format!("{A}/a/exec"), json!({"program": "serve"})).await;
    for _ in 0..100 {
        if e.fake.killed.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the exec outlived its client");
}

#[tokio::test]
async fn a_detached_exec_outlives_its_client() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    first_line_then_hang_up(
        &e,
        &format!("{A}/a/exec"),
        json!({"program": "serve", "detach": true, "timeout_ms": 300}),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!e.fake.killed.load(std::sync::atomic::Ordering::SeqCst));
}

/// Opens a watch on agent `name` in the background: its status and its lines (or its error)
/// once it ends.
fn open_watch(
    e: &Env,
    name: &str,
    body: Value,
) -> tokio::task::JoinHandle<(StatusCode, Vec<Value>)> {
    let app = e.app.clone();
    let req = Request::builder()
        .method("POST")
        .uri(format!("{A}/{name}/files/watch"))
        .body(Body::from(body.to_string()))
        .unwrap();
    tokio::spawn(async move {
        let resp = app.oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        if status == StatusCode::OK {
            return (status, ndjson(&bytes));
        }
        (status, vec![serde_json::from_slice(&bytes).unwrap()])
    })
}

/// The watches the fake holds open, once there are `n`.
async fn watching(e: &Env, n: usize) -> Watching {
    let open = || {
        e.fake
            .watches
            .lock()
            .unwrap()
            .values()
            .flatten()
            .cloned()
            .collect::<Watching>()
    };
    until("the watches", || open().len() == n).await;
    open()
}

#[tokio::test]
async fn a_watch_streams_changes_and_ends_with_its_timeout() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(
        &e,
        "a",
        "fs_write",
        json!({"path": "src/a.txt", "content": "x"}),
    )
    .await;
    let w = open_watch(
        &e,
        "a",
        json!({"path": "/workspace/src", "recursive": true, "timeout_ms": 1000}),
    );
    let open = watching(&e, 1).await;
    assert_eq!(open[0].0, std::path::PathBuf::from("src"));
    let change = WatchChange {
        path: "src/b.txt".into(),
        is_dir: false,
    };
    open[0].1.send(WatchEvent::Create(change)).await.unwrap();
    let (status, lines) = w.await.unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        lines,
        [
            json!({"type": "create", "path": "src/b.txt", "is_dir": false}),
            json!({"type": "end", "reason": "timeout"}),
        ]
    );
    assert!(open[0].1.is_closed(), "the watch ends with its stream");
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let watched = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["payload"]["tool"] == "fs_watch");
    assert_eq!(
        watched.unwrap()["payload"]["input"],
        json!({"path": "/workspace/src", "recursive": true})
    );
}

#[tokio::test]
async fn a_watch_is_refused_before_it_streams() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(
        &e,
        "a",
        "fs_write",
        json!({"path": "f.txt", "content": "x"}),
    )
    .await;
    #[cfg(unix)]
    {
        let ws = e
            .state
            .path()
            .join("workspaces/me")
            .join(uid_of(&e, "a").await);
        std::os::unix::fs::symlink("/", ws.join("root-link")).unwrap();
    }
    let mut refused = vec![
        (
            json!({"path": "missing"}),
            StatusCode::NOT_FOUND,
            "not_found",
        ),
        (
            json!({"path": "f.txt"}),
            StatusCode::BAD_REQUEST,
            "invalid_request",
        ),
        (
            json!({"path": "/etc"}),
            StatusCode::BAD_REQUEST,
            "outside_workspace",
        ),
        (
            json!({"path": "a/../.."}),
            StatusCode::BAD_REQUEST,
            "outside_workspace",
        ),
        (
            json!({"path": "", "follow": true}),
            StatusCode::UNPROCESSABLE_ENTITY,
            "validation_failed",
        ),
    ];
    if cfg!(unix) {
        refused.push((
            json!({"path": "root-link/etc"}),
            StatusCode::BAD_REQUEST,
            "outside_workspace",
        ));
    }
    for (body, status, code) in refused {
        let (got, lines) = open_watch(&e, "a", body.clone()).await.unwrap();
        assert_eq!(
            (got, lines[0]["code"].as_str()),
            (status, Some(code)),
            "{body}"
        );
    }
    let (got, lines) = open_watch(&e, "ghost", json!({})).await.unwrap();
    assert_eq!(
        (got, lines[0]["code"].as_str()),
        (StatusCode::NOT_FOUND, Some("not_found"))
    );
    assert!(e.fake.watches.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_agent_has_at_most_32_watches_open() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let streams: Vec<_> = (0..32).map(|_| open_watch(&e, "a", json!({}))).collect();
    let held = watching(&e, 32).await;
    let (status, lines) = open_watch(&e, "a", json!({})).await.unwrap();
    assert_eq!(
        (status, lines[0]["code"].as_str()),
        (StatusCode::TOO_MANY_REQUESTS, Some("too_many_watches"))
    );

    // One the runtime ends frees its place.
    let overflow = WatchEvent::End {
        reason: WatchEnd::Overflow,
    };
    held[0].1.send(overflow).await.unwrap();
    let mut again = StatusCode::TOO_MANY_REQUESTS;
    for _ in 0..50 {
        again = open_watch(&e, "a", json!({"timeout_ms": 1}))
            .await
            .unwrap()
            .0;
        if again == StatusCode::OK {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(again, StatusCode::OK);

    // A sandbox gone with no word of why: stopped.
    e.fake.watches.lock().unwrap().clear();
    drop(held);
    let mut ends = vec![];
    for s in streams {
        let (_, lines) = s.await.unwrap();
        ends.push(lines.last().unwrap()["reason"].as_str().unwrap().to_owned());
    }
    ends.sort();
    assert_eq!(
        ends.iter().filter(|r| *r == "stopped").count(),
        31,
        "{ends:?}"
    );
    assert_eq!(ends[0], "overflow");
}

#[tokio::test]
async fn watches_end_with_their_agent_suspended_or_deleted() {
    // Stopped by its suspend, as on Light, or checkpointed, as on gVisor.
    for can_checkpoint in [false, true] {
        let fake = Fake {
            can_checkpoint,
            ..Default::default()
        };
        let e = env_with(fake, owner("me"), Duration::from_secs(600)).await;
        agent(&e, "a", json!({"class": "default"})).await;
        let w = open_watch(&e, "a", json!({}));
        watching(&e, 1).await;
        agent(&e, "a", json!({"class": "default", "state": "Suspended"})).await;
        let (_, lines) = w.await.unwrap();
        assert_eq!(
            lines,
            [json!({"type": "end", "reason": "suspended"})],
            "checkpoint: {can_checkpoint}"
        );
    }

    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let w = open_watch(&e, "a", json!({}));
    watching(&e, 1).await;
    call(&e, "DELETE", &format!("{A}/a"), None).await;
    let (_, lines) = w.await.unwrap();
    assert_eq!(lines, [json!({"type": "end", "reason": "stopped"})]);
}

#[tokio::test]
async fn a_client_that_stops_reading_is_ended_at_its_timeout_and_gives_its_place_back() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let req = Request::builder()
        .method("POST")
        .uri(format!("{A}/a/files/watch"))
        .body(Body::from(json!({"timeout_ms": 300}).to_string()))
        .unwrap();
    // Held, never read.
    let _resp = e.app.clone().oneshot(req).await.unwrap();
    let open = watching(&e, 1).await;
    let tx = open[0].1.clone();
    tokio::spawn(async move {
        for i in 0.. {
            let change = WatchChange {
                path: format!("f{i}"),
                is_dir: false,
            };
            if tx.send(WatchEvent::Create(change)).await.is_err() {
                return;
            }
        }
    });
    let live = e.mgr.live("me", "a").await.unwrap();
    until("the slot to come back", || {
        live.watches.load(std::sync::atomic::Ordering::SeqCst) == 0
    })
    .await;
    until("the runtime's watch to end", || open[0].1.is_closed()).await;
}

#[tokio::test]
async fn a_watch_whose_directory_goes_or_that_has_no_room_says_so() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let w = open_watch(&e, "a", json!({}));
    let open = watching(&e, 1).await;
    let gone = WatchChange {
        path: String::new(),
        is_dir: true,
    };
    open[0].1.send(WatchEvent::Remove(gone)).await.unwrap();
    let stopped = WatchEvent::End {
        reason: WatchEnd::Stopped,
    };
    open[0].1.send(stopped).await.unwrap();
    assert_eq!(
        w.await.unwrap().1,
        [
            json!({"type": "remove", "path": "", "is_dir": true}),
            json!({"type": "end", "reason": "stopped"}),
        ]
    );

    e.fake
        .no_watch_room
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (status, lines) = open_watch(&e, "a", json!({})).await.unwrap();
    assert_eq!(
        (status, lines[0]["code"].as_str()),
        (StatusCode::TOO_MANY_REQUESTS, Some("too_many_watches"))
    );
}

#[tokio::test]
async fn a_client_that_hangs_up_ends_its_watch() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let req = Request::builder()
        .method("POST")
        .uri(format!("{A}/a/files/watch"))
        .body(Body::from("{}"))
        .unwrap();
    let resp = e.app.clone().oneshot(req).await.unwrap();
    let open = watching(&e, 1).await;
    let change = WatchChange {
        path: "x".into(),
        is_dir: false,
    };
    open[0].1.send(WatchEvent::Write(change)).await.unwrap();
    let mut body = resp.into_body();
    let frame = body.frame().await.unwrap().unwrap();
    assert_eq!(
        frame.into_data().unwrap(),
        "{\"type\":\"write\",\"path\":\"x\",\"is_dir\":false}\n"
    );
    drop(body);
    until("the runtime's watch to end", || open[0].1.is_closed()).await;
}

#[tokio::test]
async fn process_kill_sends_the_signal_asked_for() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    for (n, want) in [
        (1, Signal::Hup),
        (2, Signal::Int),
        (3, Signal::Quit),
        (9, Signal::Kill),
        (15, Signal::Term),
    ] {
        let (_, started) = tool(&e, "a", "process_start", json!({"program": "serve"})).await;
        let id = started["process_id"].as_str().unwrap().to_owned();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (code, out) = tool(
            &e,
            "a",
            "process_kill",
            json!({"process_id": id, "signal": n}),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "{out}");
        until("the signal arrived", || {
            e.fake.signalled.lock().unwrap().last() == Some(&want)
        })
        .await;
    }
}

#[tokio::test]
async fn process_logs_stream_and_follow_to_the_end() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (_, started) = tool(&e, "a", "process_start", json!({"program": "serve"})).await;
    let id = started["process_id"].as_str().unwrap().to_owned();
    // Let the background program write its first line.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (_, _, body) = raw(
        &e,
        "POST",
        &format!("{A}/a/processes/logs"),
        &[],
        json!({"process_id": id}).to_string().into_bytes(),
    )
    .await;
    let events = ndjson(&body);
    assert_eq!(stdout_of(&events), "listening\n");
    assert_eq!(events.last().unwrap()["state"], "running");
    let follow = {
        let app = e.app.clone();
        let id = id.clone();
        tokio::spawn(async move {
            let req = Request::builder()
                .method("POST")
                .uri(format!("{A}/a/processes/logs"))
                .body(Body::from(
                    json!({"process_id": id, "follow": true}).to_string(),
                ))
                .unwrap();
            let resp = app.oneshot(req).await.unwrap();
            resp.into_body().collect().await.unwrap().to_bytes()
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    tool(&e, "a", "process_kill", json!({"process_id": id})).await;
    let body = tokio::time::timeout(Duration::from_secs(5), follow)
        .await
        .expect("follow ends when the process does")
        .unwrap();
    let events = ndjson(&body);
    assert_eq!(stdout_of(&events), "listening\n");
    assert_eq!(events.last().unwrap()["state"], "killed");
}

/// The same calls against a runtime that leaves workspace changes to the daemon and one that
/// makes them inside the sandbox.
async fn both() -> [Env; 2] {
    let inside = Fake {
        sandbox_files: true,
        ..Default::default()
    };
    [
        env().await,
        env_with(inside, owner("me"), Duration::from_secs(600)).await,
    ]
}

/// Every change went where the runtime said: inside the sandbox when it makes them there.
fn changed_where_said(e: &Env) {
    let made = e.fake.changes.lock().unwrap();
    assert_eq!(!made.is_empty(), e.fake.sandbox_files, "{made:?}");
}

#[tokio::test]
async fn file_tools_make_their_changes_where_the_runtime_says() {
    for e in both().await {
        agent(&e, "a", json!({"class": "default"})).await;
        let (s, v) = tool(
            &e,
            "a",
            "fs_write",
            json!({"path": "d/f.txt", "content": "hello"}),
        )
        .await;
        assert_eq!((s, &v["bytes_written"]), (StatusCode::OK, &json!(5)), "{v}");
        let (s, v) = tool(
            &e,
            "a",
            "fs_write",
            json!({"path": "d/f.txt", "content": "Sg==", "encoding": "base64", "offset": 0}),
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{v}");
        let (_, v) = tool(&e, "a", "fs_read", json!({"path": "d/f.txt"})).await;
        assert_eq!(v["content"], "Jello", "read on the host right after");
        let (s, v) = tool(
            &e,
            "a",
            "fs_move",
            json!({"source": "d/f.txt", "destination": "e/g.txt"}),
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{v}");
        assert_eq!(
            (&v["entry"]["path"], &v["entry"]["size"]),
            (&json!("e/g.txt"), &json!(5))
        );
        let (s, v) = tool(
            &e,
            "a",
            "fs_remove",
            json!({"path": "e", "recursive": true}),
        )
        .await;
        assert_eq!((s, &v["removed"]), (StatusCode::OK, &json!(true)), "{v}");
        let (_, v) = tool(&e, "a", "fs_remove", json!({"path": "e"})).await;
        assert_eq!(v["removed"], false);
        let (s, _) = tool(&e, "a", "fs_remove", json!({"path": "/workspace"})).await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "the root stays");
        let (s, _) = tool(
            &e,
            "a",
            "fs_move",
            json!({"source": ".", "destination": "x"}),
        )
        .await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
        changed_where_said(&e);
    }
    let [_, e] = both().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (s, v) = tool(
        &e,
        "a",
        "fs_write",
        json!({"path": "out/x", "content": "x"}),
    )
    .await;
    assert_eq!(
        (s, &v["code"]),
        (StatusCode::FORBIDDEN, &json!("outside_workspace")),
        "{v}"
    );
    assert!(
        journal_types(&e, "a")
            .await
            .contains(&"policy_denied".to_string())
    );
}

#[tokio::test]
async fn raw_files_stream_both_ways() {
    for e in both().await {
        agent(&e, "a", json!({"class": "default"})).await;
        let data: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
        let (s, _, body) = raw(
            &e,
            "PUT",
            &format!("{A}/a/files/raw?path=bin/blob"),
            &[],
            data.clone(),
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        let v: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["size"], data.len());
        let (s, h, back) = raw(
            &e,
            "GET",
            &format!("{A}/a/files/raw?path=bin/blob"),
            &[],
            vec![],
        )
        .await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(h["content-length"], data.len().to_string());
        assert_eq!(back, data);
        let (s, _, _) = raw(
            &e,
            "GET",
            &format!("{A}/a/files/raw?path=missing"),
            &[],
            vec![],
        )
        .await;
        assert_eq!(s, StatusCode::NOT_FOUND);
        changed_where_said(&e);
    }
}

/// The app on a real listener, for clients that need a socket (WebSockets).
async fn listen(e: &Env) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let app = e.app.clone();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("ws://{addr}")
}

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn next_ws(ws: &mut Ws) -> tokio_tungstenite::tungstenite::Message {
    use futures_util::StreamExt;
    tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .expect("a frame")
        .expect("open")
        .expect("valid")
}

/// Collects binary output until it contains `want`.
async fn read_until(ws: &mut Ws, want: &str) -> String {
    use tokio_tungstenite::tungstenite::Message;
    let mut got = String::new();
    while !got.contains(want) {
        match next_ws(ws).await {
            Message::Binary(b) => got.push_str(&String::from_utf8_lossy(&b)),
            Message::Text(t) => got.push_str(&t),
            _ => {}
        }
    }
    got
}

#[tokio::test]
async fn raw_reads_honour_a_range() {
    for e in both().await {
        agent(&e, "a", json!({"class": "default"})).await;
        let u = format!("{A}/a/files/raw?path=r.txt");
        raw(&e, "PUT", &u, &[], b"0123456789".to_vec()).await;
        let (s, h, body) = raw(&e, "GET", &u, &[("range", "bytes=2-5")], vec![]).await;
        assert_eq!(s, StatusCode::PARTIAL_CONTENT);
        assert_eq!(h["content-range"], "bytes 2-5/10");
        assert_eq!(h["content-length"], "4");
        assert_eq!(body, b"2345");
        let (s, _, body) = raw(&e, "GET", &u, &[("range", "bytes=-3")], vec![]).await;
        assert_eq!(s, StatusCode::PARTIAL_CONTENT);
        assert_eq!(body, b"789");
        let (s, h, _) = raw(&e, "GET", &u, &[("range", "bytes=10-")], vec![]).await;
        assert_eq!(s, StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(h["content-range"], "bytes */10");
        let (s, h, body) = raw(&e, "GET", &u, &[("range", "bytes=0-1,3-4")], vec![]).await;
        assert_eq!(s, StatusCode::OK, "several ranges get the whole file");
        assert_eq!(h["accept-ranges"], "bytes");
        assert_eq!(body, b"0123456789");
        changed_where_said(&e);
    }
}

#[tokio::test]
async fn an_interrupted_raw_upload_resumes_with_content_range() {
    for e in both().await {
        agent(&e, "a", json!({"class": "default"})).await;
        let u = format!("{A}/a/files/raw?path=up/big.bin");
        // An older, longer file at the path: a range from 0 starts afresh.
        raw(&e, "PUT", &u, &[], vec![b'x'; 64]).await;
        let (s, _, body) = raw(
            &e,
            "PUT",
            &u,
            &[("content-range", "bytes 0-3/10")],
            b"abcd".to_vec(),
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        assert_eq!(serde_json::from_slice::<Value>(&body).unwrap()["size"], 4);
        // The client lost its connection and asks how much arrived.
        let (s, h, _) = raw(&e, "HEAD", &u, &[], vec![]).await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(h["content-length"], "4");
        assert!(h.contains_key("last-modified"));
        let (s, _, body) = raw(
            &e,
            "PUT",
            &u,
            &[("content-range", "bytes 6-9/10")],
            b"ghij".to_vec(),
        )
        .await;
        assert_eq!(s, StatusCode::CONFLICT, "a gap is refused");
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["code"],
            "offset_mismatch"
        );
        let (s, _, _) = raw(
            &e,
            "PUT",
            &u,
            &[("content-range", "bytes 4-9/10")],
            b"ef".to_vec(),
        )
        .await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "a short body is refused");
        let (_, h, _) = raw(&e, "HEAD", &u, &[], vec![]).await;
        assert_eq!(h["content-length"], "6", "what did arrive is kept");
        let (s, _, body) = raw(
            &e,
            "PUT",
            &u,
            &[("content-range", "bytes 6-9/10")],
            b"ghij".to_vec(),
        )
        .await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(serde_json::from_slice::<Value>(&body).unwrap()["size"], 10);
        let (_, _, back) = raw(&e, "GET", &u, &[], vec![]).await;
        assert_eq!(back, b"abcdefghij");
        let (s, _, _) = raw(
            &e,
            "PUT",
            &format!("{A}/a/files/raw?path=new"),
            &[("content-range", "bytes 5-9/10")],
            b"12345".to_vec(),
        )
        .await;
        assert_eq!(s, StatusCode::NOT_FOUND, "nothing to resume");
        let (s, _, _) = raw(&e, "PUT", &u, &[("content-range", "bytes 9-3/10")], vec![]).await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        let (s, _, _) = raw(&e, "HEAD", &format!("{A}/a/files/raw?path=up"), &[], vec![]).await;
        assert_eq!(
            s,
            StatusCode::UNPROCESSABLE_ENTITY,
            "a directory has no bytes"
        );
        let (s, _, _) = raw(
            &e,
            "PUT",
            &format!("{A}/a/files/raw?path=../x"),
            &[],
            vec![],
        )
        .await;
        assert_eq!(s, StatusCode::FORBIDDEN, "paths stay in the workspace");
        changed_where_said(&e);
    }
}

#[tokio::test]
async fn raw_writes_refuse_what_cannot_fit_and_end_at_the_total() {
    for e in both().await {
        agent(&e, "a", json!({"class": "default"})).await;
        let u = format!("{A}/a/files/raw?path=t.bin");
        raw(&e, "PUT", &u, &[], vec![b'x'; 64]).await;
        let (s, _, _) = raw(&e, "PUT", &u, &[("content-length", "5000000000")], vec![]).await;
        assert_eq!(s, StatusCode::PAYLOAD_TOO_LARGE);
        let (_, h, _) = raw(&e, "HEAD", &u, &[], vec![]).await;
        assert_eq!(
            h["content-length"], "64",
            "refused before the file was touched"
        );
        let (s, _, _) = raw(
            &e,
            "PUT",
            &u,
            &[("content-range", "bytes 0-1/4")],
            b"abcd".to_vec(),
        )
        .await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "a body longer than its range");
        raw(&e, "PUT", &u, &[], vec![b'x'; 64]).await;
        // A resume into a longer file: the last piece ends it at TOTAL.
        let (s, _, body) = raw(
            &e,
            "PUT",
            &u,
            &[("content-range", "bytes 2-3/4")],
            b"cd".to_vec(),
        )
        .await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(serde_json::from_slice::<Value>(&body).unwrap()["size"], 4);
        let (_, _, back) = raw(&e, "GET", &u, &[], vec![]).await;
        assert_eq!(back, b"xxcd");
        raw(&e, "PUT", &u, &[], vec![b'x'; 64]).await;
        let (s, _, _) = raw(
            &e,
            "PUT",
            &u,
            &[("content-range", "bytes 2-3/4")],
            b"c".to_vec(),
        )
        .await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        let (_, h, _) = raw(&e, "HEAD", &u, &[], vec![]).await;
        assert_eq!(
            h["content-length"], "64",
            "a short last piece doesn't end the file"
        );
        changed_where_said(&e);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_fifo_in_the_workspace_is_refused_without_blocking() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    // A call waits for the agent, so its workspace exists.
    tool(&e, "a", "fs_write", json!({"path": "x", "content": ""})).await;
    let uid = call(&e, "GET", &format!("{A}/a"), None).await.1["metadata"]["uid"]
        .as_str()
        .unwrap()
        .to_string();
    let fifo = e.state.path().join("workspaces/me").join(uid).join("pipe");
    let made = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap();
    assert!(made.success());
    let u = format!("{A}/a/files/raw?path=pipe");
    for method in ["HEAD", "GET", "PUT"] {
        let (s, _, _) =
            tokio::time::timeout(Duration::from_secs(5), raw(&e, method, &u, &[], vec![]))
                .await
                .expect("answered, not blocked on the FIFO");
        // A write open of a FIFO with no reader fails (ENXIO) before the regular-file check.
        assert!(s.is_client_error(), "{method}: {s}");
    }
}

#[tokio::test]
async fn a_head_over_http_keeps_the_size() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    raw(
        &e,
        "PUT",
        &format!("{A}/a/files/raw?path=h.bin"),
        &[],
        vec![7; 1234],
    )
    .await;
    let base = listen(&e).await;
    let addr = base.trim_start_matches("ws://");
    let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
    c.write_all(
        format!("HEAD {A}/a/files/raw?path=h.bin HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .as_bytes(),
    )
    .await
    .unwrap();
    let mut answer = String::new();
    c.read_to_string(&mut answer).await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(
        answer
            .to_ascii_lowercase()
            .contains("content-length: 1234\r\n"),
        "{answer}"
    );
}

#[tokio::test]
async fn a_terminal_session_echoes_resizes_and_reports_its_exit() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let base = listen(&e).await;
    let (mut ws, _) =
        tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?cols=100&rows=30"))
            .await
            .unwrap();
    let Message::Text(hello) = next_ws(&mut ws).await else {
        panic!("session frame first")
    };
    let hello: Value = serde_json::from_str(&hello).unwrap();
    assert_eq!(hello["type"], "session");
    assert!(hello["id"].as_str().is_some_and(|s| !s.is_empty()));
    read_until(&mut ws, "100x30$ ").await;
    ws.send(Message::Binary(b"ping".to_vec().into()))
        .await
        .unwrap();
    read_until(&mut ws, "ping").await;
    ws.send(Message::Text(
        json!({"type": "resize", "cols": 120, "rows": 40})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    read_until(&mut ws, "[120x40]").await;
    // INT and QUIT are typed as the terminal's keys, so they reach the foreground command
    // (the program is usually a shell, which ignores them) as Ctrl-C and Ctrl-\ would.
    for (name, key) in [("INT", "\u{3}"), ("QUIT", "\u{1c}")] {
        ws.send(Message::Text(
            json!({"type": "signal", "name": name}).to_string().into(),
        ))
        .await
        .unwrap();
        read_until(&mut ws, key).await;
    }
    ws.send(Message::Binary(b"exit".to_vec().into()))
        .await
        .unwrap();
    let got = read_until(&mut ws, "\"exit\"").await;
    assert!(
        got.contains(&json!({"type": "exit", "code": 0}).to_string()),
        "{got}"
    );
}

#[tokio::test]
async fn a_terminal_that_ended_unwatched_reports_its_exit_on_reattach() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let base = listen(&e).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/attach"))
        .await
        .unwrap();
    let Message::Text(hello) = next_ws(&mut ws).await else {
        panic!()
    };
    let id = serde_json::from_str::<Value>(&hello).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    ws.send(Message::Text(
        json!({"type": "signal", "name": "TERM"}).to_string().into(),
    ))
    .await
    .unwrap();
    drop(ws);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?session={id}"))
        .await
        .unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), read_until(&mut ws, "\"exit\""))
        .await
        .expect("the exit frame, not a hang");
    assert!(
        got.contains(&json!({"type": "exit", "code": 143}).to_string()),
        "{got}"
    );
}

#[tokio::test]
async fn a_dropped_terminal_is_reattached_with_its_recent_output() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let base = listen(&e).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/attach"))
        .await
        .unwrap();
    let Message::Text(hello) = next_ws(&mut ws).await else {
        panic!()
    };
    let id = serde_json::from_str::<Value>(&hello).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    ws.send(Message::Binary(b"remember-me".to_vec().into()))
        .await
        .unwrap();
    read_until(&mut ws, "remember-me").await;
    drop(ws);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?session={id}"))
        .await
        .unwrap();
    let Message::Text(hello) = next_ws(&mut ws).await else {
        panic!()
    };
    assert_eq!(serde_json::from_str::<Value>(&hello).unwrap()["id"], id);
    read_until(&mut ws, "remember-me").await;
    ws.send(Message::Binary(b"exit".to_vec().into()))
        .await
        .unwrap();
    read_until(&mut ws, "\"exit\"").await;
    let (s, _) = call(&e, "GET", &format!("{A}/a/events"), None).await;
    assert_eq!(s, StatusCode::OK);
}

#[tokio::test]
async fn a_terminal_without_a_command_opens_the_default_shell() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let base = listen(&e).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?arg=-l"))
        .await
        .unwrap();
    next_ws(&mut ws).await;
    let spec = e.fake.ptys.lock().unwrap().last().cloned().unwrap();
    let (program, args) = basera_platform::default_shell(&["-l".to_owned()]);
    assert_eq!((spec.program, spec.args), (program, args));
}

#[tokio::test]
async fn reattaching_takes_a_session_over_from_its_client() {
    use tokio_tungstenite::tungstenite::Message;
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let base = listen(&e).await;
    let (mut old, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/attach"))
        .await
        .unwrap();
    let Message::Text(hello) = next_ws(&mut old).await else {
        panic!()
    };
    let id = serde_json::from_str::<Value>(&hello).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    // A client whose network changed: its socket is still open as far as the server knows.
    let (mut new, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?session={id}"))
        .await
        .unwrap();
    let Message::Text(hello) = next_ws(&mut new).await else {
        panic!("the new client gets the session")
    };
    assert_eq!(serde_json::from_str::<Value>(&hello).unwrap()["id"], id);
    let closed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match futures_util::StreamExt::next(&mut old).await {
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                Some(Ok(_)) => {}
            }
        }
    })
    .await;
    assert!(closed.is_ok(), "the old client is let go");
}

#[tokio::test]
async fn an_unknown_session_is_refused_before_the_upgrade() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let base = listen(&e).await;
    let err =
        tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?session=feedfacefeedface"))
            .await
            .unwrap_err();
    let tokio_tungstenite::tungstenite::Error::Http(resp) = err else {
        panic!("an HTTP answer, not an upgrade: {err}")
    };
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_terminal_for_a_missing_program_is_refused() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let base = listen(&e).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?command=nope"))
        .await
        .unwrap();
    let got = read_until(&mut ws, "\"error\"").await;
    assert!(got.contains("not_found"), "{got}");
}

#[tokio::test]
async fn the_gateway_serves_only_the_tool_protocol() {
    let e = env_with(Fake::default(), owner("gateway"), Duration::from_secs(600)).await;
    agent(&e, "box", json!({"class": "default"})).await;
    let app = crate::gateway::router(
        e.mgr.clone(),
        crate::gateway::GatewayConfig {
            tenant: "gateway".into(),
            agent_header: "x-sandbox-id".into(),
        },
    );
    for (method, uri) in [
        ("POST", "/v1/exec"),
        ("GET", "/v1/files/raw?path=x"),
        ("GET", "/v1/attach"),
        ("POST", "/v1/processes/logs"),
    ] {
        let req = Request::builder()
            .method(method)
            .uri(uri)
            .header("x-sandbox-id", "box")
            .body(Body::from("{}"))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{method} {uri}");
    }
}

// ---- pipe attach and port tunnels ----

/// An app on a real listener, for clients that need a socket.
async fn listen_app(app: Router) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("ws://{addr}")
}

/// A pipe attach's output until its exit frame: stdout, stderr, the exit frame and the close.
async fn pipe_output(
    ws: &mut Ws,
) -> (
    Vec<u8>,
    Vec<u8>,
    Value,
    Option<tokio_tungstenite::tungstenite::protocol::CloseFrame>,
) {
    use tokio_tungstenite::tungstenite::Message;
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let exit = loop {
        match next_ws(ws).await {
            Message::Binary(b) => match b[0] {
                1 => out.extend_from_slice(&b[1..]),
                2 => err.extend_from_slice(&b[1..]),
                other => panic!("stream {other}"),
            },
            Message::Text(t) => break serde_json::from_str::<Value>(&t).unwrap(),
            other => panic!("{other:?} before the exit"),
        }
    };
    let close = match next_ws(ws).await {
        Message::Close(c) => c,
        other => panic!("{other:?} after the exit"),
    };
    (out, err, exit, close)
}

/// The status a WebSocket request was refused with, and its body.
async fn refused(url: String) -> (u16, Value) {
    match tokio_tungstenite::connect_async(url).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(r)) => (
            r.status().as_u16(),
            r.body()
                .as_deref()
                .and_then(|b| serde_json::from_slice(b).ok())
                .unwrap_or(Value::Null),
        ),
        Err(other) => panic!("{other}"),
        Ok(_) => panic!("upgraded"),
    }
}

async fn wait_piped(e: &Env, want: usize) {
    for _ in 0..200 {
        if e.fake.piped.load(std::sync::atomic::Ordering::SeqCst) == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "{} pipe programs running, not {want}",
        e.fake.piped.load(std::sync::atomic::Ordering::SeqCst)
    );
}

#[tokio::test]
async fn a_pipe_attach_carries_binary_input_and_output_and_reports_the_exit() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let e = env().await;
    agent(
        &e,
        "a",
        json!({"class": "default", "env": [{"name": "FROM_SPEC", "value": "1"}]}),
    )
    .await;
    let base = listen(&e).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!(
        "{base}{A}/a/attach?pty=false&command=cat&arg=-u&cwd=src&env=A%3D1"
    ))
    .await
    .unwrap();
    // Every byte value, in more than the program's pipe holds, so input and output overlap.
    let data: Vec<u8> = (0..600_000u32).map(|i| (i * 7 % 256) as u8).collect();
    let (mut sink, mut stream) = futures_util::StreamExt::split(ws);
    let sent = data.clone();
    let writer = tokio::spawn(async move {
        for part in sent.chunks(50_000) {
            sink.send(Message::Binary(part.to_vec().into()))
                .await
                .unwrap();
        }
        sink.send(Message::Text(json!({"type": "eof"}).to_string().into()))
            .await
            .unwrap();
        sink
    });
    let mut got = Vec::new();
    let exit = loop {
        let m = tokio::time::timeout(
            Duration::from_secs(10),
            futures_util::StreamExt::next(&mut stream),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        match m {
            Message::Binary(b) => {
                assert_eq!(b[0], 1, "stdout");
                got.extend_from_slice(&b[1..]);
            }
            Message::Text(t) => break serde_json::from_str::<Value>(&t).unwrap(),
            other => panic!("{other:?}"),
        }
    };
    assert!(got == data, "{} bytes back of {}", got.len(), data.len());
    assert_eq!(exit, json!({"type": "exit", "code": 0}));
    ws = writer.await.unwrap().reunite(stream).unwrap();
    match next_ws(&mut ws).await {
        Message::Close(Some(c)) => assert_eq!(u16::from(c.code), 1000),
        other => panic!("{other:?}"),
    }
    let spec = e.fake.pipe_specs.lock().unwrap()[0].clone();
    assert_eq!(
        (spec.program.as_str(), spec.args.as_slice()),
        ("cat", &["-u".to_owned()][..])
    );
    assert_eq!(spec.cwd, Some("src".into()));
    assert!(
        spec.env.contains(&"FROM_SPEC=1".to_owned()) && spec.env.last().unwrap() == "A=1",
        "the agent's environment, then the call's: {:?}",
        spec.env
    );
    let types = journal_types(&e, "a").await;
    assert!(
        types.contains(&"pipe_open".to_owned()) && types.contains(&"pipe_close".to_owned()),
        "{types:?}"
    );
}

#[tokio::test]
async fn a_pipe_attach_keeps_stderr_apart_and_reports_codes_and_signals() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let base = listen(&e).await;
    let (mut ws, _) =
        tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?pty=false&command=split"))
            .await
            .unwrap();
    let (out, err, exit, _) = pipe_output(&mut ws).await;
    assert_eq!((out.as_slice(), err.as_slice()), (&b"out"[..], &b"err"[..]));
    assert_eq!(exit, json!({"type": "exit", "code": 3}));
    let (mut ws, _) =
        tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?pty=false&command=sleep"))
            .await
            .unwrap();
    // Unknown names are ignored; the program runs on.
    for name in ["WINCH", "TERM"] {
        ws.send(Message::Text(
            json!({"type": "signal", "name": name}).to_string().into(),
        ))
        .await
        .unwrap();
    }
    let (_, _, exit, close) = pipe_output(&mut ws).await;
    assert_eq!(exit, json!({"type": "exit", "signal": "TERM"}));
    assert_eq!(u16::from(close.unwrap().code), 1000);
}

#[tokio::test]
async fn a_client_that_goes_away_kills_its_pipe_program() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let base = listen(&e).await;
    let (ws, _) =
        tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?pty=false&command=sleep"))
            .await
            .unwrap();
    wait_piped(&e, 1).await;
    drop(ws);
    wait_piped(&e, 0).await;
}

#[tokio::test]
async fn a_pipe_attach_is_refused_before_the_upgrade() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let base = listen(&e).await;
    for (q, status, code) in [
        ("pty=false", 400, "invalid_request"),
        ("pty=false&command=cat&cols=80", 400, "invalid_request"),
        ("pty=false&command=cat&session=x", 400, "invalid_request"),
        ("pty=maybe&command=cat", 400, "invalid_request"),
        ("pty=false&command=nope", 404, "not_found"),
    ] {
        let (got, body) = refused(format!("{base}{A}/a/attach?{q}")).await;
        assert_eq!(
            (got, body["code"].as_str()),
            (status, Some(code)),
            "{q}: {body}"
        );
    }
    let (got, _) = refused(format!("{base}{A}/nobody/attach?pty=false&command=cat")).await;
    assert_eq!(got, 404);
}

/// A server inside the agent on `port`: echoes each connection, closing once its client has.
async fn echo_port(e: &Env, port: u16) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    e.fake
        .ports
        .lock()
        .unwrap()
        .insert(port, l.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut c, _)) = l.accept().await {
            tokio::spawn(async move {
                let (mut r, mut w) = c.split();
                let _ = tokio::io::copy(&mut r, &mut w).await;
                use tokio::io::AsyncWriteExt;
                let _ = w.shutdown().await;
            });
        }
    });
}

#[tokio::test]
async fn a_port_tunnel_carries_bytes_both_ways_to_any_port_the_agent_listens_on() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let e = env().await;
    // No spec.ports: a tunnel is the owner's own access, like exec.
    agent(&e, "a", json!({"class": "default"})).await;
    echo_port(&e, 5432).await;
    let base = listen(&e).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/ports/5432/connect"))
        .await
        .unwrap();
    let data: Vec<u8> = (0..=255u8).cycle().take(200_000).collect();
    // In messages of at most 64 KiB, as a stream's client sends.
    for c in data.chunks(64 << 10) {
        ws.send(Message::Binary(c.to_vec().into())).await.unwrap();
    }
    // Half-closed: the server sees the end of what was sent, answers it all, then closes.
    ws.send(Message::Text(json!({"type": "eof"}).to_string().into()))
        .await
        .unwrap();
    let mut got = Vec::new();
    loop {
        match next_ws(&mut ws).await {
            Message::Binary(b) => got.extend_from_slice(&b),
            Message::Text(t) => {
                assert_eq!(t.as_str(), json!({"type": "eof"}).to_string());
                break;
            }
            other => panic!("{other:?}"),
        }
    }
    assert!(got == data, "{} bytes back of {}", got.len(), data.len());
    match next_ws(&mut ws).await {
        Message::Close(Some(c)) => assert_eq!(u16::from(c.code), 1000, "both sides are done"),
        other => panic!("{other:?}"),
    }
    let (status, body) = refused(format!("{base}{A}/a/ports/9/connect")).await;
    assert_eq!((status, body["code"].as_str()), (502, Some("port_closed")));
    let (status, _) = refused(format!("{base}{A}/a/ports/0/connect")).await;
    assert_eq!(status, 400);
    let types = journal_types(&e, "a").await;
    assert!(types.contains(&"port_opened".to_owned()), "{types:?}");
}

#[tokio::test]
async fn a_tunnel_passes_half_closes_on_in_both_directions() {
    use futures_util::SinkExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_tungstenite::tungstenite::Message;
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    // A server inside that answers only once its client is done: how many bytes came.
    let counter = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    e.fake
        .ports
        .lock()
        .unwrap()
        .insert(7000, counter.local_addr().unwrap());
    tokio::spawn(async move {
        let (mut c, _) = counter.accept().await.unwrap();
        let mut all = Vec::new();
        c.read_to_end(&mut all).await.unwrap();
        c.write_all(format!("{} bytes", all.len()).as_bytes())
            .await
            .unwrap();
        c.shutdown().await.unwrap();
    });
    // And one that says its piece and stops sending, then reads what still comes.
    let greeter = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    e.fake
        .ports
        .lock()
        .unwrap()
        .insert(7001, greeter.local_addr().unwrap());
    let (heard_tx, heard) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let (mut c, _) = greeter.accept().await.unwrap();
        c.write_all(b"hello").await.unwrap();
        c.shutdown().await.unwrap();
        let mut all = Vec::new();
        c.read_to_end(&mut all).await.unwrap();
        let _ = heard_tx.send(all);
    });
    let base = listen(&e).await;
    let eof = || Message::Text(json!({"type": "eof"}).to_string().into());

    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/ports/7000/connect"))
        .await
        .unwrap();
    for n in [64 << 10, 70_000 - (64 << 10)] {
        ws.send(Message::Binary(vec![1u8; n].into())).await.unwrap();
    }
    ws.send(eof()).await.unwrap();
    assert_eq!(
        next_ws(&mut ws).await,
        Message::Binary(b"70000 bytes".to_vec().into())
    );
    assert_eq!(next_ws(&mut ws).await, eof());
    assert!(matches!(next_ws(&mut ws).await, Message::Close(Some(c)) if u16::from(c.code) == 1000));

    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/ports/7001/connect"))
        .await
        .unwrap();
    assert_eq!(
        next_ws(&mut ws).await,
        Message::Binary(b"hello".to_vec().into())
    );
    assert_eq!(next_ws(&mut ws).await, eof(), "the server's half-close");
    ws.send(Message::Binary(b"still here".to_vec().into()))
        .await
        .unwrap();
    ws.send(eof()).await.unwrap();
    assert!(matches!(next_ws(&mut ws).await, Message::Close(Some(c)) if u16::from(c.code) == 1000));
    let heard = tokio::time::timeout(Duration::from_secs(5), heard)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        heard, b"still here",
        "what the client sent after the server's half-close arrived"
    );
}

#[tokio::test]
async fn pipe_attaches_and_tunnels_are_limited_per_agent() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    echo_port(&e, 8000).await;
    let base = listen(&e).await;
    let mut open = Vec::new();
    for _ in 0..TEST_MAX_STREAMS - 1 {
        let (ws, _) =
            tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?pty=false&command=sleep"))
                .await
                .unwrap();
        open.push(ws);
    }
    let (ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/ports/8000/connect"))
        .await
        .unwrap();
    open.push(ws);
    for url in [
        format!("{base}{A}/a/attach?pty=false&command=sleep"),
        format!("{base}{A}/a/ports/8000/connect"),
    ] {
        let (status, body) = refused(url).await;
        assert_eq!(
            (status, body["code"].as_str()),
            (429, Some("too_many_streams"))
        );
    }
    // A terminal isn't counted.
    let (_t, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/attach"))
        .await
        .unwrap();
    open.pop();
    let mut opened = false;
    for _ in 0..100 {
        if let Ok((ws, _)) =
            tokio_tungstenite::connect_async(format!("{base}{A}/a/ports/8000/connect")).await
        {
            open.push(ws);
            opened = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(opened, "a closed one frees its slot");
}

#[tokio::test]
async fn a_suspend_ends_pipe_attaches_and_tunnels_and_a_call_wakes_the_agent_again() {
    use tokio_tungstenite::tungstenite::Message;
    let e = env_with(
        Fake {
            can_checkpoint: true,
            ..Default::default()
        },
        owner("me"),
        Duration::from_secs(600),
    )
    .await;
    agent(&e, "a", json!({"class": "default"})).await;
    echo_port(&e, 8000).await;
    let base = listen(&e).await;
    let (mut pipe, _) =
        tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?pty=false&command=sleep"))
            .await
            .unwrap();
    let (mut tunnel, _) =
        tokio_tungstenite::connect_async(format!("{base}{A}/a/ports/8000/connect"))
            .await
            .unwrap();
    wait_piped(&e, 1).await;
    agent(&e, "a", json!({"class": "default", "state": "Suspended"})).await;
    let (_, _, exit, close) = pipe_output(&mut pipe).await;
    assert_eq!(exit, json!({"type": "exit", "signal": "KILL"}));
    let close = close.unwrap();
    assert_eq!(
        (u16::from(close.code), close.reason.as_str()),
        (1001, "agent suspended")
    );
    match next_ws(&mut tunnel).await {
        Message::Close(Some(c)) => {
            assert_eq!(
                (u16::from(c.code), c.reason.as_str()),
                (1001, "agent suspended")
            )
        }
        other => panic!("{other:?}"),
    }
    wait_phase(&e, "a", "Suspended").await;
    assert_eq!(e.fake.piped.load(std::sync::atomic::Ordering::SeqCst), 0);
    // Back to Running, the next attach wakes it and works.
    agent(&e, "a", json!({"class": "default"})).await;
    let (mut ws, _) =
        tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?pty=false&command=split"))
            .await
            .unwrap();
    let (out, _, exit, _) = pipe_output(&mut ws).await;
    assert_eq!(
        (out.as_slice(), exit["code"].as_i64()),
        (&b"out"[..], Some(3))
    );
    assert_eq!(phase(&e, "a").await, "Running");
}

/// A server inside on `port` that writes to each connection for ever; how many are open.
async fn flood_port(e: &Env, port: u16) -> Arc<std::sync::atomic::AtomicUsize> {
    use tokio::io::AsyncWriteExt;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    e.fake
        .ports
        .lock()
        .unwrap()
        .insert(port, l.local_addr().unwrap());
    let open = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = open.clone();
    tokio::spawn(async move {
        while let Ok((mut c, _)) = l.accept().await {
            let counted = counted.clone();
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::spawn(async move {
                let block = vec![b'y'; 1 << 16];
                while c.write_all(&block).await.is_ok() {}
                counted.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            });
        }
    });
    open
}

/// Reads until the server ends the stream; panics if it is still sending after `within`.
async fn ends_within(ws: &mut Ws, within: Duration) {
    use futures_util::StreamExt;
    tokio::time::timeout(within, async {
        while let Some(Ok(m)) = ws.next().await {
            if matches!(m, tokio_tungstenite::tungstenite::Message::Close(_)) {
                break;
            }
        }
    })
    .await
    .expect("the server ended the stream");
}

#[tokio::test]
async fn clients_that_stop_reading_hold_up_no_suspend_or_delete() {
    for delete in [false, true] {
        let e = env().await;
        agent(&e, "a", json!({"class": "default"})).await;
        let tunnels = flood_port(&e, 9000).await;
        let base = listen(&e).await;
        // Both flood their clients, which read nothing: every buffer on the way fills.
        let (mut pipe, _) =
            tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?pty=false&command=flood"))
                .await
                .unwrap();
        let (mut tunnel, _) =
            tokio_tungstenite::connect_async(format!("{base}{A}/a/ports/9000/connect"))
                .await
                .unwrap();
        wait_piped(&e, 1).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        let started = std::time::Instant::now();
        if delete {
            let (code, body) = call(&e, "DELETE", &format!("{A}/a"), None).await;
            assert!(code.is_success(), "{body}");
            for _ in 0..200 {
                if call(&e, "GET", &format!("{A}/a"), None).await.0 == StatusCode::NOT_FOUND {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert_eq!(
                call(&e, "GET", &format!("{A}/a"), None).await.0,
                StatusCode::NOT_FOUND
            );
        } else {
            agent(&e, "a", json!({"class": "default", "state": "Suspended"})).await;
            wait_phase(&e, "a", "Suspended").await;
        }
        assert!(
            started.elapsed() < Duration::from_secs(6),
            "delete={delete} took {:?}",
            started.elapsed()
        );
        wait_piped(&e, 0).await;
        // The streams' tasks are gone too: reading now reaches their end, not more output.
        ends_within(&mut pipe, Duration::from_secs(10)).await;
        ends_within(&mut tunnel, Duration::from_secs(10)).await;
        for _ in 0..200 {
            if tunnels.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(
            tunnels.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "delete={delete}: the connection to the agent closed"
        );
    }
}

#[tokio::test]
async fn a_stream_message_over_64_kib_is_refused_and_ends_the_stream() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let base = listen(&e).await;
    let (mut ws, _) =
        tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?pty=false&command=cat"))
            .await
            .unwrap();
    ws.send(Message::Binary(vec![1u8; 64 << 10].into()))
        .await
        .unwrap();
    let mut back = 0;
    while back < 64 << 10 {
        match next_ws(&mut ws).await {
            Message::Binary(b) => back += b.len() - 1,
            other => panic!("{other:?}"),
        }
    }
    let _ = ws
        .send(Message::Binary(vec![1u8; (64 << 10) + 1].into()))
        .await;
    ends_within(&mut ws, Duration::from_secs(5)).await;
    wait_piped(&e, 0).await;
}

#[tokio::test]
async fn another_tenant_can_neither_attach_nor_tunnel() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    echo_port(&e, 8000).await;
    let stranger = Principal {
        name: "token:other".into(),
        tenant: Some(TenantId::new("other").unwrap()),
        platform_admin: false,
        cluster: false,
    };
    let base =
        listen_app(routes_with_agents(e.store.clone(), stranger, Some(e.mgr.clone())).unwrap())
            .await;
    for path in ["attach?pty=false&command=cat", "ports/8000/connect"] {
        let (status, _) = refused(format!("{base}{A}/a/{path}")).await;
        assert_eq!(status, 404, "{path}");
    }
    assert_eq!(e.fake.piped.load(std::sync::atomic::Ordering::SeqCst), 0);
}

// ---- preview ports ----

/// A server "inside" the agent: echoes what reached it as JSON, and echoes WebSocket frames
/// at `/ws`. Returns its address.
async fn upstream() -> std::net::SocketAddr {
    use axum::extract::ws::{Message, WebSocketUpgrade};
    async fn echo(req: axum::extract::Request) -> axum::Json<Value> {
        let h = |k: &str| {
            req.headers()
                .get(k)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        axum::Json(json!({
            "method": req.method().as_str(),
            "uri": req.uri().to_string(),
            "host": h("host"),
            "forwarded_host": h("x-forwarded-host"),
            "authorization": h("authorization"),
        }))
    }
    let app = axum::Router::new()
        .route(
            "/tick",
            axum::routing::get(|ws: WebSocketUpgrade| async move {
                ws.on_upgrade(|mut s| async move {
                    while s.send(Message::Text("t".into())).await.is_ok() {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                })
            }),
        )
        .route(
            "/ws",
            axum::routing::get(|ws: WebSocketUpgrade| async move {
                ws.on_upgrade(|mut s| async move {
                    while let Some(Ok(m)) = s.recv().await {
                        if let Message::Text(t) = m
                            && s.send(Message::Text(format!("echo {t}").into()))
                                .await
                                .is_err()
                        {
                            return;
                        }
                    }
                })
            }),
        )
        .fallback(echo);
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    addr
}

async fn send(app: &Router, req: Request<Body>) -> (StatusCode, Value) {
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn host_get(host: &str, path: &str) -> Request<Body> {
    Request::builder()
        .uri(path)
        .header("host", host)
        .body(Body::empty())
        .unwrap()
}

/// Writes `name` with these `spec.ports`, the one way to expose ports.
async fn with_ports(e: &Env, name: &str, ports: Value) -> (StatusCode, Value) {
    put(e, &format!("{A}/{name}"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": name}, "spec": {"class": "default", "ports": ports}})).await
}

#[tokio::test]
async fn ports_are_exposed_through_the_spec_with_unique_slugs() {
    let e = env().await;
    let (code, obj) = with_ports(
        &e,
        "web",
        json!([{"port": 8000}, {"port": 3000, "slug": "docs", "public": true}]),
    )
    .await;
    assert!(code.is_success(), "{obj}");
    let slug = obj["spec"]["ports"][0]["slug"].as_str().unwrap().to_owned();
    assert!(
        slug.starts_with("web-8000-"),
        "the write fills in a slug: {obj}"
    );
    let (_, read) = call(&e, "GET", &format!("{A}/web"), None).await;
    assert_eq!(
        read["status"]["ports"],
        json!([
            {"port": 8000, "slug": slug, "public": false, "url": format!("https://{slug}.preview.test")},
            {"port": 3000, "slug": "docs", "public": true, "url": "https://docs.preview.test"},
        ]),
        "{read}"
    );
    let (code, list) = call(&e, "GET", &format!("{A}/web/ports"), None).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(list["items"], read["status"]["ports"]);
    let (code, taken) = with_ports(&e, "other", json!([{"port": 80, "slug": "docs"}])).await;
    assert_eq!(code, StatusCode::CONFLICT, "{taken}");
    let (code, bad) = with_ports(&e, "other", json!([{"port": 3128}])).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{bad}");
    let (code, bad) = with_ports(&e, "other", json!([{"port": 81, "slug": "No"}])).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{bad}");
    let (code, _) = with_ports(&e, "web", json!([{"port": 8000, "slug": slug}])).await;
    assert!(code.is_success());
    let (code, p) = with_ports(&e, "other", json!([{"port": 80, "slug": "docs"}])).await;
    assert!(code.is_success(), "a revoked slug is free again: {p}");
    let types = journal_types(&e, "web").await;
    assert_eq!(
        types.iter().filter(|t| *t == "port_exposed").count(),
        2,
        "{types:?}"
    );
    assert_eq!(
        types.iter().filter(|t| *t == "port_revoked").count(),
        1,
        "{types:?}"
    );
    assert!(
        e.fake.created.lock().unwrap().is_empty(),
        "exposing never starts the agent"
    );
}

#[tokio::test]
async fn a_slug_or_a_path_reaches_the_server_inside_and_wakes_the_agent() {
    let e = env().await;
    let up = upstream().await;
    e.fake.ports.lock().unwrap().insert(8000, up);
    with_ports(
        &e,
        "web",
        json!([{"port": 8000, "slug": "docs"}, {"port": 9000, "slug": "quiet"}]),
    )
    .await;
    let (code, v) = send(&e.app, host_get("docs.preview.test", "/a/b?x=1")).await;
    assert_eq!(code, StatusCode::OK, "{v}");
    assert_eq!(v["uri"], "/a/b?x=1");
    assert_eq!(v["method"], "GET");
    assert_eq!(v["forwarded_host"], "docs.preview.test");
    assert_eq!(
        e.fake.created.lock().unwrap().len(),
        1,
        "the request started the agent"
    );
    let (code, v) = send(
        &e.app,
        host_get("localhost", &format!("{A}/web/ports/8000/proxy/x?y=2")),
    )
    .await;
    assert_eq!(
        (code, v["uri"].as_str()),
        (StatusCode::OK, Some("/x?y=2")),
        "{v}"
    );
    let (code, v) = send(
        &e.app,
        host_get("localhost", &format!("{A}/web/ports/8000/proxy")),
    )
    .await;
    assert_eq!(
        (code, v["uri"].as_str()),
        (StatusCode::OK, Some("/")),
        "{v}"
    );
    // Exposed with nothing listening, not exposed, unknown slug, a path that climbs.
    let (code, v) = send(&e.app, host_get("quiet.preview.test", "/")).await;
    assert_eq!(
        (code, v["code"].as_str()),
        (StatusCode::BAD_GATEWAY, Some("port_closed")),
        "{v}"
    );
    let (code, _) = send(
        &e.app,
        host_get("localhost", &format!("{A}/web/ports/7000/proxy/")),
    )
    .await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    let (code, _) = send(&e.app, host_get("nope.preview.test", "/")).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    let (code, _) = send(&e.app, host_get("docs.preview.test", "/a/%2e%2e/b")).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    // Other hosts are the API as before.
    let (code, _) = send(&e.app, host_get("preview.test", A)).await;
    assert_eq!(code, StatusCode::OK);
    let types = journal_types(&e, "web").await;
    assert!(types.contains(&"port_opened".to_owned()), "{types:?}");
    for _ in 0..50 {
        if journal_types(&e, "web")
            .await
            .contains(&"port_closed".to_owned())
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("no port_closed entry: {:?}", journal_types(&e, "web").await);
}

#[tokio::test]
async fn slugs_need_a_token_of_the_agents_tenant_unless_public() {
    let e = env().await;
    let up = upstream().await;
    e.fake.ports.lock().unwrap().insert(8000, up);
    with_ports(
        &e,
        "web",
        json!([{"port": 8000, "slug": "private"}, {"port": 8001, "slug": "open", "public": true}]),
    )
    .await;
    let up = upstream().await;
    e.fake.ports.lock().unwrap().insert(8001, up);
    let app = crate::routes_remote(e.store.clone(), Some(e.mgr.clone()), None).unwrap();
    let token = |tenant: &str| {
        let t = format!("bsr_{tenant}id_{}", "s".repeat(40));
        crate::auth::register_admin(&e.store, &t, tenant).unwrap();
        t
    };
    let (mine, theirs) = (token("me"), token("globex"));
    let with = |host: &str, token: Option<&str>| {
        let mut b = Request::builder().uri("/").header("host", host);
        if let Some(t) = token {
            b = b.header("authorization", format!("Bearer {t}"));
        }
        b.body(Body::empty()).unwrap()
    };
    let (code, _) = send(&app, with("private.preview.test", None)).await;
    assert_eq!(code, StatusCode::UNAUTHORIZED);
    let (code, _) = send(&app, with("private.preview.test", Some(&theirs))).await;
    assert_eq!(
        code,
        StatusCode::NOT_FOUND,
        "another tenant's slug does not exist for it"
    );
    let (code, v) = send(&app, with("private.preview.test", Some(&mine))).await;
    assert_eq!(code, StatusCode::OK, "{v}");
    assert_eq!(
        v["authorization"],
        Value::Null,
        "the Basera token never reaches the agent"
    );
    let (code, v) = send(&app, with("open.preview.test", Some("app-token"))).await;
    assert_eq!(code, StatusCode::OK, "{v}");
    assert_eq!(
        v["authorization"], "Bearer app-token",
        "a public port gets its own auth"
    );
    let (code, v) = send(&app, with("open.preview.test", Some(&mine))).await;
    assert_eq!(code, StatusCode::OK, "{v}");
    assert_eq!(
        v["authorization"],
        Value::Null,
        "not even a public port gets a Basera token"
    );
    let by_path = Request::builder()
        .uri(format!("{A}/web/ports/8001/proxy/?next=%2Fhome"))
        .header("authorization", format!("Bearer {mine}"))
        .body(Body::empty())
        .unwrap();
    let (code, v) = send(&app, by_path).await;
    assert_eq!(
        (code, v["uri"].as_str()),
        (StatusCode::OK, Some("/?next=%2Fhome")),
        "{v}"
    );
    assert_eq!(
        v["authorization"],
        Value::Null,
        "the token that authenticated the call stays here"
    );
}

#[tokio::test]
async fn websockets_reach_the_server_inside_by_slug() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};
    let e = env().await;
    let up = upstream().await;
    e.fake.ports.lock().unwrap().insert(8000, up);
    with_ports(&e, "web", json!([{"port": 8000, "slug": "live"}])).await;
    let base = listen(&e).await;
    let mut req = format!("{base}/ws").into_client_request().unwrap();
    req.headers_mut()
        .insert("host", "live.preview.test".parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    ws.send(Message::Text("hi".into())).await.unwrap();
    assert_eq!(
        ws.next().await.unwrap().unwrap(),
        Message::Text("echo hi".into())
    );
}

#[tokio::test]
async fn stats_report_usage_and_activity_without_starting_the_agent() {
    let e = env().await;
    agent(&e, "st", json!({"class": "default"})).await;
    let (code, st) = call(&e, "GET", &format!("{A}/st/stats"), None).await;
    assert_eq!(code, StatusCode::OK, "{st}");
    assert_eq!(st["running"], false);
    assert!(st["last_activity"].is_null(), "{st}");
    assert_eq!(
        phase(&e, "st").await,
        "Created",
        "stats never start an agent"
    );

    let (code, _) = tool(&e, "st", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK);
    let (_, st) = call(&e, "GET", &format!("{A}/st/stats"), None).await;
    assert_eq!(st["running"], true, "{st}");
    assert_eq!(st["cpu_seconds"], 1.5);
    assert_eq!(st["memory_bytes"], 4096);
    assert!(st["last_activity"].is_string(), "{st}");
    assert!(st["sampled_at"].is_string(), "{st}");
    let active = st["last_activity"].clone();

    agent(&e, "st", json!({"class": "default", "state": "Suspended"})).await;
    wait_phase(&e, "st", "Suspended").await;
    let (_, st) = call(&e, "GET", &format!("{A}/st/stats"), None).await;
    assert_eq!(st["running"], false, "{st}");
    assert_eq!(st["memory_bytes"], 0, "no memory while suspended");
    assert_eq!(st["cpu_seconds"], 1.5, "usage kept");
    assert_eq!(st["last_activity"], active, "last activity kept");
    assert_eq!(phase(&e, "st").await, "Suspended");

    let (code, _) = call(&e, "GET", &format!("{A}/nope/stats"), None).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn activity_is_a_call_an_open_session_or_a_touch_and_never_starts_an_agent() {
    let e = env().await;
    agent(&e, "act", json!({"class": "default"})).await;
    e.mgr.touch("me", "act");
    let (_, st) = call(&e, "GET", &format!("{A}/act/stats"), None).await;
    assert!(st["last_activity"].is_null(), "{st}");
    assert_eq!(phase(&e, "act").await, "Created", "a touch never starts");

    let active_ms = |st: &Value| {
        chrono::DateTime::parse_from_rfc3339(st["last_activity"].as_str().unwrap())
            .unwrap()
            .timestamp_millis()
    };
    tool(&e, "act", "exec", json!({"program": "echo"})).await;
    let (_, st) = call(&e, "GET", &format!("{A}/act/stats"), None).await;
    let after_call = active_ms(&st);

    // A call in flight counts while it lasts, not just when it began.
    let live = e.mgr.live("me", "act").await.unwrap();
    let session = live.busy();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let (_, st) = call(&e, "GET", &format!("{A}/act/stats"), None).await;
    let during = active_ms(&st);
    assert!(during >= after_call + 30, "{during} vs {after_call}");
    drop(session);

    tokio::time::sleep(Duration::from_millis(30)).await;
    e.mgr.touch("me", "act");
    let (_, st) = call(&e, "GET", &format!("{A}/act/stats"), None).await;
    assert!(active_ms(&st) >= during + 30, "{st}");
}

/// When `GET .../stats` says the agent was last active, in Unix milliseconds.
async fn last_active(e: &Env, name: &str) -> i64 {
    let (_, st) = call(e, "GET", &format!("{A}/{name}/stats"), None).await;
    chrono::DateTime::parse_from_rfc3339(st["last_activity"].as_str().unwrap())
        .unwrap()
        .timestamp_millis()
}

/// Longer than the shortest window a sample judges CPU over.
const SAMPLE_GAP: Duration = Duration::from_millis(1100);

#[tokio::test]
async fn cpu_above_the_floor_is_activity_and_a_quiet_process_is_not() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, p) = tool(&e, "a", "process_start", json!({"program": "serve"})).await;
    assert_eq!(code, StatusCode::OK, "{p}");
    // The first sample only sets the baseline: 1.5 s of CPU since start is no spike.
    let started = last_active(&e, "a").await;
    tokio::time::sleep(SAMPLE_GAP).await;
    assert_eq!(last_active(&e, "a").await, started, "a quiet process");

    e.fake
        .cpu_used
        .store(1_500_000 + 500_000, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        last_active(&e, "a").await,
        started,
        "too soon after the last sample to judge"
    );
    tokio::time::sleep(SAMPLE_GAP).await;
    let busy = last_active(&e, "a").await;
    assert!(busy >= started + 1000, "{busy} vs {started}");

    tokio::time::sleep(SAMPLE_GAP).await;
    assert_eq!(last_active(&e, "a").await, busy, "quiet again");
}

#[tokio::test]
async fn without_a_cpu_reading_a_running_process_counts() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default"})).await;
    agent(&e, "b", json!({"class": "default"})).await;
    let (code, p) = tool(&e, "a", "process_start", json!({"program": "serve"})).await;
    assert_eq!(code, StatusCode::OK, "{p}");
    let (code, p) = tool(&e, "b", "process_list", json!({})).await;
    assert_eq!(code, StatusCode::OK, "{p}");
    let (a0, b0) = (last_active(&e, "a").await, last_active(&e, "b").await);
    e.fake
        .stats_fail
        .store(true, std::sync::atomic::Ordering::SeqCst);
    tokio::time::sleep(SAMPLE_GAP).await;
    tokio::time::sleep(SAMPLE_GAP).await;
    assert!(
        last_active(&e, "a").await > a0,
        "a process with no CPU reading"
    );
    assert_eq!(last_active(&e, "b").await, b0, "nothing running");
}

#[tokio::test]
async fn a_quiet_process_lets_an_agent_that_keeps_its_memory_freeze() {
    let fake = Fake {
        can_freeze: true,
        can_checkpoint: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_millis(150)).await;
    agent(&e, "a", json!({"class": "default", "suspendAfter": "1h"})).await;
    let (code, p) = tool(&e, "a", "process_start", json!({"program": "serve"})).await;
    assert_eq!(code, StatusCode::OK, "{p}");
    wait_phase(&e, "a", "Frozen").await;
    let (_, list) = tool(&e, "a", "process_list", json!({})).await;
    assert_eq!(list["processes"][0]["state"], "running", "{list}");
}

#[tokio::test]
async fn a_quiet_process_stays_active_where_a_suspend_would_end_it() {
    let fake = Fake {
        can_freeze: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_millis(150)).await;
    agent(&e, "a", json!({"class": "default", "suspendAfter": "1h"})).await;
    tool(&e, "a", "process_start", json!({"program": "serve"})).await;
    let started = last_active(&e, "a").await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(last_active(&e, "a").await > started, "reported active");
    assert_eq!(phase(&e, "a").await, "Running");
    assert!(e.fake.frozen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_quiet_process_on_an_agent_holding_devices_is_reported_active() {
    let (e, _inv) = env_devices(accelerated(), 1).await;
    agent(&e, "a", with_devices(1)).await;
    let (code, p) = tool(&e, "a", "process_start", json!({"program": "serve"})).await;
    assert_eq!(code, StatusCode::OK, "{p}");
    let started = last_active(&e, "a").await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    // Its suspend can't keep the devices' memory, so it would end the process.
    assert!(last_active(&e, "a").await > started);
}

#[tokio::test]
async fn a_quiet_terminal_or_pipe_holds_off_parking_where_a_suspend_would_end_it() {
    for path in ["attach", "attach?pty=false&command=sleep"] {
        let fake = Fake {
            can_freeze: true,
            ..Default::default()
        };
        let e = env_with(fake, owner("me"), Duration::from_millis(150)).await;
        agent(&e, "a", json!({"class": "default", "suspendAfter": "1h"})).await;
        let base = listen(&e).await;
        let (_ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/{path}"))
            .await
            .unwrap();
        let opened = last_active(&e, "a").await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(phase(&e, "a").await, "Running", "{path}");
        assert!(e.fake.frozen.lock().unwrap().is_empty(), "{path}");
        assert!(
            last_active(&e, "a").await > opened,
            "reported active: {path}"
        );
    }
}

#[tokio::test]
async fn a_busy_process_is_not_frozen_before_a_sample_sees_its_cpu() {
    let fake = Fake {
        can_freeze: true,
        can_checkpoint: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_millis(150)).await;
    agent(&e, "a", json!({"class": "default", "suspendAfter": "1h"})).await;
    let spinning = e.fake.clone();
    // Two cores' worth, all the time, far shorter than the sample interval apart.
    let spin = tokio::spawn(async move {
        loop {
            spinning
                .cpu_used
                .fetch_add(100_000, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    tool(&e, "a", "process_start", json!({"program": "serve"})).await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(phase(&e, "a").await, "Running");
    assert!(e.fake.frozen.lock().unwrap().is_empty());
    spin.abort();
    wait_phase(&e, "a", "Frozen").await;
}

#[tokio::test]
async fn a_silent_tunnel_lets_the_agent_freeze_and_its_bytes_thaw_it() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let fake = Fake {
        can_freeze: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_millis(300)).await;
    agent(&e, "a", json!({"class": "default", "suspendAfter": "1h"})).await;
    echo_port(&e, 5432).await;
    let base = listen(&e).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/ports/5432/connect"))
        .await
        .unwrap();
    let opened = last_active(&e, "a").await;
    wait_phase(&e, "a", "Frozen").await;
    assert_eq!(last_active(&e, "a").await, opened, "no bytes, no activity");

    ws.send(Message::Binary(b"ping".to_vec().into()))
        .await
        .unwrap();
    assert_eq!(
        next_ws(&mut ws).await,
        Message::Binary(b"ping".to_vec().into())
    );
    wait_phase(&e, "a", "Running").await;
    assert!(e.fake.frozen.lock().unwrap().is_empty(), "thawed");
    assert!(last_active(&e, "a").await > opened);
}

#[tokio::test]
async fn a_silent_terminal_lets_the_agent_freeze_and_typing_thaws_it() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let fake = Fake {
        can_freeze: true,
        can_checkpoint: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_millis(300)).await;
    agent(&e, "a", json!({"class": "default", "suspendAfter": "1h"})).await;
    let base = listen(&e).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/attach"))
        .await
        .unwrap();
    read_until(&mut ws, "$ ").await;
    wait_phase(&e, "a", "Frozen").await;
    ws.send(Message::Binary(b"ping".to_vec().into()))
        .await
        .unwrap();
    read_until(&mut ws, "ping").await;
    wait_phase(&e, "a", "Running").await;
    assert!(e.fake.frozen.lock().unwrap().is_empty(), "thawed");
}

#[tokio::test]
async fn typing_into_an_agent_its_owner_froze_never_thaws_it() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let e = env_with(freezer(), owner("me"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default"})).await;
    let base = listen(&e).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/attach"))
        .await
        .unwrap();
    read_until(&mut ws, "$ ").await;
    agent(&e, "a", json!({"class": "default", "state": "Frozen"})).await;
    wait_phase(&e, "a", "Frozen").await;
    ws.send(Message::Binary(b"ping".to_vec().into()))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(phase(&e, "a").await, "Frozen");
    assert_eq!(e.fake.frozen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_snapshot_of_an_agent_its_owner_froze_leaves_it_frozen() {
    let fake = Fake {
        can_freeze: true,
        can_checkpoint: true,
        keeps: true,
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    reach(&e, "a", "Running").await;
    agent(&e, "a", json!({"class": "default", "state": "Frozen"})).await;
    wait_phase(&e, "a", "Frozen").await;
    let (code, snap) = snapshot(&e, "a", "s1").await;
    assert_eq!(code, StatusCode::CREATED, "{snap}");
    // Frozen again once the snapshot lets go of the agent.
    let mut code = StatusCode::OK;
    for _ in 0..40 {
        code = tool(&e, "a", "exec", json!({"program": "echo"})).await.0;
        if code == StatusCode::CONFLICT {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(code, StatusCode::CONFLICT);
    assert_eq!(phase(&e, "a").await, "Frozen");
}

#[tokio::test]
async fn a_call_queued_behind_a_snapshot_of_an_agent_its_owner_froze_is_refused() {
    // Both ways a snapshot keeps memory: the sandbox kept running, or restored in place.
    for keeps in [true, false] {
        let fake = Fake {
            can_freeze: true,
            can_checkpoint: true,
            keeps,
            ..Default::default()
        };
        *fake.checkpoint_delay.lock().unwrap() = Duration::from_millis(300);
        let (e, _store, _dir) = env_snapshots(fake).await;
        agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
        reach(&e, "a", "Running").await;
        agent(&e, "a", json!({"class": "default", "state": "Frozen"})).await;
        wait_phase(&e, "a", "Frozen").await;
        let ((code, snap), (called, out)) = tokio::join!(snapshot(&e, "a", "s1"), async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            tool(&e, "a", "exec", json!({"program": "echo"})).await
        });
        assert_eq!(code, StatusCode::CREATED, "{snap}");
        assert_eq!(
            (called, out["code"].as_str()),
            (StatusCode::CONFLICT, Some("agent_suspended")),
            "keeps {keeps}: {out}"
        );
        assert_eq!(phase(&e, "a").await, "Frozen");
        assert!(!e.fake.frozen.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_signal_to_a_quiet_piped_program_thaws_its_frozen_agent() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let fake = Fake {
        can_freeze: true,
        can_checkpoint: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_millis(300)).await;
    agent(&e, "a", json!({"class": "default", "suspendAfter": "1h"})).await;
    let base = listen(&e).await;
    let (mut ws, _) =
        tokio_tungstenite::connect_async(format!("{base}{A}/a/attach?pty=false&command=sleep"))
            .await
            .unwrap();
    wait_piped(&e, 1).await;
    wait_phase(&e, "a", "Frozen").await;
    ws.send(Message::Text(
        json!({"type": "signal", "name": "TERM"}).to_string().into(),
    ))
    .await
    .unwrap();
    wait_phase(&e, "a", "Running").await;
    assert!(e.fake.frozen.lock().unwrap().is_empty(), "thawed");
}

/// A server inside on `port` that writes a byte to each connection every 50 ms.
async fn tick_port(e: &Env, port: u16) {
    use tokio::io::AsyncWriteExt;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    e.fake
        .ports
        .lock()
        .unwrap()
        .insert(port, l.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut c, _)) = l.accept().await {
            tokio::spawn(async move {
                while c.write_all(b"t").await.is_ok() {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            });
        }
    });
}

/// Whether the agent's journal ever recorded it frozen.
async fn ever_frozen(e: &Env, name: &str) -> bool {
    let (_, evs) = call(e, "GET", &format!("{A}/{name}/events?limit=1000"), None).await;
    evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|x| x["type"] == "status" && x["payload"]["status"]["phase"] == "Frozen")
}

/// An agent that would freeze after 300 ms idle, on a runtime that keeps memory.
async fn steady_env() -> Env {
    let fake = Fake {
        can_freeze: true,
        can_checkpoint: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_millis(300)).await;
    agent(&e, "a", json!({"class": "default", "suspendAfter": "1h"})).await;
    e
}

/// Reads `ws` for four idle periods, sending `input` every 50 ms if given.
async fn keep_reading(ws: &mut Ws, input: Option<tokio_tungstenite::tungstenite::Message>) {
    use futures_util::{SinkExt, StreamExt};
    let until = tokio::time::Instant::now() + Duration::from_millis(1200);
    let mut tick = tokio::time::interval(Duration::from_millis(50));
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(until) => return,
            _ = tick.tick() => if let Some(m) = &input {
                ws.send(m.clone()).await.unwrap();
            },
            m = ws.next() => assert!(matches!(m, Some(Ok(_))), "{m:?}"),
        }
    }
}

#[tokio::test]
async fn steady_output_keeps_the_agent_awake_on_every_kind_of_stream() {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    for kind in ["terminal", "pipe", "tunnel", "proxy"] {
        let e = steady_env().await;
        let base = listen(&e).await;
        let req = match kind {
            "terminal" => format!("{base}{A}/a/attach?command=tick").into_client_request(),
            "pipe" => format!("{base}{A}/a/attach?pty=false&command=tick").into_client_request(),
            "tunnel" => {
                tick_port(&e, 7000).await;
                format!("{base}{A}/a/ports/7000/connect").into_client_request()
            }
            _ => {
                let up = upstream().await;
                e.fake.ports.lock().unwrap().insert(8000, up);
                agent(
                    &e,
                    "a",
                    json!({"class": "default", "suspendAfter": "1h", "ports": [{"port": 8000, "slug": "steady"}]}),
                )
                .await;
                let mut r = format!("{base}/tick").into_client_request().unwrap();
                r.headers_mut()
                    .insert("host", "steady.preview.test".parse().unwrap());
                Ok(r)
            }
        }
        .unwrap();
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        keep_reading(&mut ws, None).await;
        assert!(!ever_frozen(&e, "a").await, "{kind}");
    }
}

#[tokio::test]
async fn steady_input_keeps_the_agent_awake() {
    use tokio_tungstenite::tungstenite::Message;
    for kind in ["terminal", "tunnel"] {
        let e = steady_env().await;
        let base = listen(&e).await;
        let url = match kind {
            "terminal" => format!("{base}{A}/a/attach"),
            _ => {
                echo_port(&e, 5432).await;
                format!("{base}{A}/a/ports/5432/connect")
            }
        };
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        keep_reading(&mut ws, Some(Message::Binary(b"k".to_vec().into()))).await;
        assert!(!ever_frozen(&e, "a").await, "{kind}");
    }
}

#[tokio::test]
async fn a_stale_sandbox_is_never_thawed_for_its_stream() {
    let e = steady_env().await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    let old = e.mgr.live("me", "a").await.unwrap();
    wait_phase(&e, "a", "Frozen").await;
    agent(&e, "a", json!({"class": "default", "state": "Suspended"})).await;
    wait_phase(&e, "a", "Suspended").await;
    agent(&e, "a", json!({"class": "default", "suspendAfter": "1h"})).await;
    e.mgr.live("me", "a").await.unwrap();
    let frozen = e.fake.frozen.lock().unwrap().clone();
    assert!(frozen.contains(&old.worker.0), "{frozen:?}");
    e.mgr.stream_input(&old);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        e.fake.frozen.lock().unwrap().contains(&old.worker.0),
        "the stopped sandbox isn't thawed"
    );
    assert_eq!(phase(&e, "a").await, "Running");
}

#[tokio::test]
async fn a_silent_proxied_websocket_lets_the_agent_freeze_and_its_messages_thaw_it() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};
    let fake = Fake {
        can_freeze: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_millis(300)).await;
    let up = upstream().await;
    e.fake.ports.lock().unwrap().insert(8000, up);
    let (code, body) = put(&e, &format!("{A}/web"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "web"}, "spec": {"class": "default", "suspendAfter": "1h", "ports": [{"port": 8000, "slug": "quiet"}]}})).await;
    assert!(code.is_success(), "{body}");
    let base = listen(&e).await;
    let mut req = format!("{base}/ws").into_client_request().unwrap();
    req.headers_mut()
        .insert("host", "quiet.preview.test".parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    wait_phase(&e, "web", "Frozen").await;
    ws.send(Message::Text("hi".into())).await.unwrap();
    assert_eq!(
        ws.next().await.unwrap().unwrap(),
        Message::Text("echo hi".into())
    );
    wait_phase(&e, "web", "Running").await;
    assert!(e.fake.frozen.lock().unwrap().is_empty(), "thawed");
}

#[tokio::test]
async fn an_idle_suspend_ends_a_silent_tunnel_on_a_runtime_that_cannot_freeze() {
    use tokio_tungstenite::tungstenite::Message;
    let e = env_with(Fake::default(), owner("me"), Duration::from_millis(300)).await;
    agent(&e, "a", json!({"class": "default"})).await;
    echo_port(&e, 5432).await;
    let base = listen(&e).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/ports/5432/connect"))
        .await
        .unwrap();
    match next_ws(&mut ws).await {
        Message::Close(Some(c)) => assert_eq!(
            (u16::from(c.code), c.reason.as_str()),
            (1001, "agent suspended")
        ),
        other => panic!("{other:?}"),
    }
    wait_phase(&e, "a", "Suspended").await;
}

#[tokio::test]
async fn a_tenant_sees_only_its_own_agent_series() {
    let metrics = |app: Router| async move {
        let req = Request::builder()
            .uri("/metrics")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        String::from_utf8(
            resp.into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap()
    };
    let other = env_with(Fake::default(), owner("other"), Duration::from_secs(600)).await;
    agent(&other, "theirs", json!({"class": "default"})).await;
    tool(&other, "theirs", "exec", json!({"program": "echo"})).await;
    call(&other, "GET", &format!("{A}/theirs/stats"), None).await;
    let e = env().await;
    agent(&e, "mine", json!({"class": "default"})).await;
    tool(&e, "mine", "exec", json!({"program": "echo"})).await;
    call(&e, "GET", &format!("{A}/mine/stats"), None).await;

    let tenant = Principal {
        name: "token:dev".into(),
        tenant: Some(TenantId::new("me").unwrap()),
        platform_admin: false,
        cluster: false,
    };
    let text =
        metrics(routes_with_agents(e.store.clone(), tenant, Some(e.mgr.clone())).unwrap()).await;
    let agent_lines: Vec<&str> = text
        .lines()
        .filter(|l| l.starts_with("basera_agent_") && l.contains("tenant="))
        .collect();
    assert!(
        agent_lines.iter().any(|l| l.contains(r#"agent="mine""#)),
        "{text}"
    );
    assert!(
        agent_lines.iter().all(|l| l.contains(r#"tenant="me""#)),
        "{agent_lines:?}"
    );
    assert!(text.contains("basera_tool_calls_total"), "the rest stays");
    let all = metrics(e.app.clone()).await;
    assert!(
        all.contains(r#"tenant="other",agent="theirs""#),
        "an admin sees every tenant's"
    );
}

#[tokio::test]
async fn a_named_principal_is_journalled_for_admins_only() {
    let e = env().await;
    agent(&e, "pr", json!({"class": "default"})).await;
    let (code, _) = call_h(
        &e,
        "POST",
        &format!("{A}/pr/tools/exec"),
        Some(json!({"program": "echo"})),
        &[("x-basera-principal", "user:alice")],
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let (_, evs) = call(&e, "GET", &format!("{A}/pr/events?limit=1000"), None).await;
    let call_by: Vec<&str> = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|x| x["type"] == "tool_call")
        .map(|x| x["principal"].as_str().unwrap())
        .collect();
    assert_eq!(call_by, ["user:alice"]);
    let long = "x".repeat(300);
    let (code, body) = call_h(
        &e,
        "POST",
        &format!("{A}/pr/tools/exec"),
        Some(json!({"program": "echo"})),
        &[("x-basera-principal", long.as_str())],
    )
    .await;
    assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");

    let tenant = env_with(
        Fake::default(),
        Principal {
            name: "token:dev".into(),
            tenant: Some(TenantId::new("me").unwrap()),
            platform_admin: false,
            cluster: false,
        },
        Duration::from_secs(600),
    )
    .await;
    let (code, body) = call_h(
        &tenant,
        "GET",
        &format!("{A}/pr/stats"),
        None,
        &[("x-basera-principal", "user:mallory")],
    )
    .await;
    assert_eq!(code, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["code"], "principal_not_allowed");
}

#[tokio::test]
async fn the_gateway_serves_stats_and_records_the_named_principal() {
    let e = env().await;
    agent(&e, "sb-2", json!({"class": "default"})).await;
    let gw = crate::gateway::router(
        e.mgr.clone(),
        crate::gateway::GatewayConfig {
            tenant: "me".into(),
            agent_header: "x-sandbox-id".into(),
        },
    );
    let send = |method: &'static str,
                uri: &'static str,
                headers: Vec<(&'static str, &'static str)>,
                body: Option<Value>| {
        let gw = gw.clone();
        async move {
            let mut req = Request::builder().method(method).uri(uri);
            for (k, v) in headers {
                req = req.header(k, v);
            }
            let body = body
                .map(|b| Body::from(b.to_string()))
                .unwrap_or_else(Body::empty);
            let resp = gw.oneshot(req.body(body).unwrap()).await.unwrap();
            let status = resp.status();
            let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
                .await
                .unwrap();
            (
                status,
                serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null),
            )
        }
    };
    let (code, out) = send(
        "POST",
        "/v1/tools/call",
        vec![("x-sandbox-id", "sb-2"), ("x-basera-principal", "user:bob")],
        Some(json!({"tool": "exec", "args": {"program": "echo"}})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    let (code, st) = send("GET", "/v1/stats", vec![("x-sandbox-id", "sb-2")], None).await;
    assert_eq!(code, StatusCode::OK, "{st}");
    assert_eq!(st["running"], true);
    assert_eq!(st["cpu_seconds"], 1.5);
    let (code, _) = send("GET", "/v1/stats", vec![("x-sandbox-id", "nope")], None).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    let (_, evs) = call(&e, "GET", &format!("{A}/sb-2/events?limit=1000"), None).await;
    assert!(
        evs["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|x| x["type"] == "tool_call" && x["principal"] == "user:bob"),
        "{evs}"
    );
}

#[tokio::test]
async fn the_audit_trail_reads_as_cloud_events_in_a_page_or_a_live_stream() {
    let e = env().await;
    agent(&e, "jr", json!({"class": "default"})).await;
    let (code, _) = call_h(
        &e,
        "POST",
        &format!("{A}/jr/tools/exec"),
        Some(json!({"program": "echo"})),
        &[(
            "x-basera-principal",
            r#"{"id":"user:7","kind":"user","extra":{"team":"red"}}"#,
        )],
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let (code, page) = call(&e, "GET", "/audit?after=0", None).await;
    assert_eq!(code, StatusCode::OK, "{page}");
    let events = page["events"].as_array().unwrap();
    let call_ev = events
        .iter()
        .find(|x| x["type"] == "dev.basera.agent.tool_call")
        .unwrap_or_else(|| panic!("{page}"));
    assert_eq!(call_ev["specversion"], "1.0");
    assert_eq!(call_ev["subject"], "jr");
    assert_eq!(
        call_ev["id"],
        format!(
            "{}:{}",
            call_ev["data"]["uid"].as_str().unwrap(),
            call_ev["data"]["seq"]
        )
    );
    assert_eq!(call_ev["source"], "basera://basera/me/jr");
    assert_eq!(call_ev["data"]["principal"]["id"], "user:7");
    assert_eq!(call_ev["data"]["principal"]["extra"]["team"], "red");
    let cursor = page["cursor"].as_i64().unwrap();
    assert!(cursor > 0);

    // A live stream from the cursor delivers what happens next.
    let req = Request::builder()
        .uri(format!("/audit?after={cursor}&watch=true"))
        .body(Body::empty())
        .unwrap();
    let resp = e.app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mut body = resp.into_body().into_data_stream();
    let (code, _) = tool(
        &e,
        "jr",
        "fs_write",
        json!({"path": "x.txt", "content": "hi"}),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let mut seen = String::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !seen.contains("tool_call") && tokio::time::Instant::now() < deadline {
        use futures_util::StreamExt;
        if let Ok(Some(Ok(chunk))) = tokio::time::timeout(Duration::from_secs(5), body.next()).await
        {
            seen.push_str(&String::from_utf8_lossy(&chunk));
        }
    }
    assert!(seen.contains("\"fs_write\""), "{seen}");

    let tenant = env_with(
        Fake::default(),
        Principal {
            name: "token:dev".into(),
            tenant: Some(TenantId::new("me").unwrap()),
            platform_admin: false,
            cluster: false,
        },
        Duration::from_secs(600),
    )
    .await;
    let (code, _) = call(&tenant, "GET", "/audit?tenant=other", None).await;
    assert_eq!(code, StatusCode::FORBIDDEN);
    let (code, _) = call(&tenant, "GET", "/audit", None).await;
    assert_eq!(code, StatusCode::OK);
}

#[tokio::test]
async fn a_runtime_trace_lands_in_the_journal() {
    let fake = Fake::default();
    // What the sandbox runs is its own choice: a huge command line must not become a huge entry.
    let mut args = vec![
        "curl".to_owned(),
        "https://example.com".to_owned(),
        "é".repeat(5000),
    ];
    args.extend(std::iter::repeat_n("-v".to_owned(), 100));
    *fake.trace.lock().unwrap() = vec![
        TraceEvent::Exec {
            pid: 5,
            program: "/usr/bin/curl".into(),
            args,
        },
        TraceEvent::Connect {
            pid: 5,
            program: "curl".into(),
            dst: "93.184.216.34:443".into(),
            result: -111,
        },
        TraceEvent::Exit {
            pid: 5,
            exit_code: 7,
        },
        TraceEvent::Dropped { count: 2 },
    ];
    let e = env_with(fake, owner("me"), Duration::from_secs(600)).await;
    agent(&e, "tr", json!({"class": "default"})).await;
    let (code, _) = tool(&e, "tr", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK);
    let mut seen = vec![];
    for _ in 0..100 {
        let (_, evs) = call(&e, "GET", &format!("{A}/tr/events?limit=1000"), None).await;
        seen = evs["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|x| x["type"].as_str().unwrap().starts_with("trace_"))
            .cloned()
            .collect();
        if seen.len() == 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let types: Vec<&str> = seen.iter().map(|x| x["type"].as_str().unwrap()).collect();
    assert_eq!(
        types,
        ["trace_exec", "trace_connect", "trace_exit", "trace_dropped"]
    );
    assert!(seen.iter().all(|x| x["principal"] == "runtime"));
    assert_eq!(seen[0]["payload"]["program"], "/usr/bin/curl");
    let kept = seen[0]["payload"]["args"].as_array().unwrap();
    assert_eq!(
        (kept[0].as_str(), kept[1].as_str()),
        (Some("curl"), Some("https://example.com"))
    );
    assert!(kept.len() <= 16, "{}", kept.len());
    assert!(kept.iter().all(|a| a.as_str().unwrap().len() <= 256));
    assert_eq!(seen[1]["payload"]["dst"], "93.184.216.34:443");
    assert_eq!(seen[2]["payload"]["exit_code"], 7);
}

// ---- Named snapshots, rollback and fork. ----

async fn snapshot(e: &Env, name: &str, snap: &str) -> (StatusCode, Value) {
    call(
        e,
        "POST",
        &format!("{A}/{name}/snapshots"),
        Some(json!({"name": snap})),
    )
    .await
}

async fn read(e: &Env, name: &str, path: &str) -> String {
    let (code, out) = tool(e, name, "fs_read", json!({"path": path})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    out["content"].as_str().unwrap().to_owned()
}

async fn write(e: &Env, name: &str, path: &str, content: &str) {
    let (code, out) = tool(
        e,
        name,
        "fs_write",
        json!({"path": path, "content": content}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
}

#[tokio::test]
async fn a_named_snapshot_rolls_back_in_place_and_forks_a_new_agent() {
    let (e, store, _dir) = env_snapshots(Fake::default()).await;
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "notes.txt", "v1").await;
    let started = std::time::Instant::now();
    let (code, snap) = snapshot(&e, "a", "s1").await;
    assert_eq!(code, StatusCode::CREATED, "{snap}");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "a small workspace snapshots in under 1 s"
    );
    assert_eq!(snap["snapshot"], "s1");
    assert_eq!(snap["memory"], false);
    assert!(snap["size"].as_u64().unwrap() > 0);
    assert!(snap["created_at"].is_string());
    let uid = uid_of(&e, "a").await;
    assert_eq!(
        store
            .list(&format!("named/me/{uid}/"))
            .await
            .unwrap()
            .unwrap()
            .len(),
        1
    );
    let (_, list) = call(&e, "GET", &format!("{A}/a/snapshots"), None).await;
    assert_eq!(list["items"][0]["snapshot"], "s1");

    write(&e, "a", "notes.txt", "v2").await;
    write(&e, "a", "later.txt", "gone after rollback").await;
    let (code, out) = call(
        &e,
        "POST",
        &format!("{A}/a/rollback"),
        Some(json!({"snapshot": "s1"})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["phase"], "Running");
    assert_eq!(uid_of(&e, "a").await, uid, "the agent keeps its identity");
    assert_eq!(phase(&e, "a").await, "Running");
    assert_eq!(read(&e, "a", "notes.txt").await, "v1");
    let (code, _) = tool(&e, "a", "fs_read", json!({"path": "later.txt"})).await;
    assert_ne!(
        code,
        StatusCode::OK,
        "files written after the snapshot are gone"
    );
    let journal = journal_types(&e, "a").await;
    assert!(
        journal.contains(&"snapshot_created".to_string()),
        "{journal:?}"
    );
    assert!(journal.contains(&"rolled_back".to_string()), "{journal:?}");

    agent(
        &e,
        "b",
        json!({"class": "default", "from": {"agent": "a", "snapshot": "s1"}}),
    )
    .await;
    assert_eq!(phase(&e, "b").await, "Suspended");
    assert_ne!(uid_of(&e, "b").await, uid);
    assert_eq!(read(&e, "b", "notes.txt").await, "v1");
    assert!(journal_types(&e, "b").await.contains(&"forked".to_string()));
    // The fork is its own agent: its writes never reach the source.
    write(&e, "b", "notes.txt", "fork").await;
    assert_eq!(read(&e, "a", "notes.txt").await, "v1");

    let (code, _) = call(&e, "DELETE", &format!("{A}/a/snapshots/s1"), None).await;
    assert_eq!(code, StatusCode::OK);
    let (_, list) = call(&e, "GET", &format!("{A}/a/snapshots"), None).await;
    assert_eq!(list["items"], json!([]));
    assert!(
        store
            .list(&format!("named/me/{uid}/"))
            .await
            .unwrap()
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn named_snapshots_refuse_what_they_cannot_do() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, out) = snapshot(&e, "a", "s1").await;
    assert_eq!(code, StatusCode::NOT_IMPLEMENTED, "no store: {out}");
    assert_eq!(out["code"], "snapshots_unavailable");

    let (e, _store, _dir) = env_snapshots(Fake::default()).await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, _) = snapshot(&e, "nobody", "s1").await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    let (code, _) = snapshot(&e, "a", "Bad_Name").await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(snapshot(&e, "a", "s1").await.0, StatusCode::CREATED);
    let (code, out) = snapshot(&e, "a", "s1").await;
    assert_eq!(code, StatusCode::CONFLICT, "{out}");
    assert_eq!(out["code"], "snapshot_exists");
    let (code, _) = call(
        &e,
        "POST",
        &format!("{A}/a/rollback"),
        Some(json!({"snapshot": "nope"})),
    )
    .await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    let (code, _) = call(&e, "DELETE", &format!("{A}/a/snapshots/nope"), None).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    // A fork from a snapshot that doesn't exist creates nothing.
    let (code, _) = put(&e, &format!("{A}/b"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "b"}, "spec": {"class": "default", "from": {"agent": "a", "snapshot": "nope"}}})).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    assert_eq!(
        call(&e, "GET", &format!("{A}/b"), None).await.0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn on_a_checkpointing_runtime_snapshots_keep_memory_and_the_agent_runs_on() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "notes.txt", "v1").await;
    let (code, snap) = snapshot(&e, "a", "warm").await;
    assert_eq!(code, StatusCode::CREATED, "{snap}");
    assert_eq!(snap["memory"], true);
    assert_eq!(
        *e.fake.restored.lock().unwrap(),
        vec!["a".to_string()],
        "restored in place"
    );
    // The checkpoint stopped the old sandbox; that is no death.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(phase(&e, "a").await, "Running");
    assert!(
        !journal_types(&e, "a")
            .await
            .contains(&"sandbox_exited".to_string())
    );
    assert_eq!(read(&e, "a", "notes.txt").await, "v1");
    // A death after the snapshot is still seen.
    let uid = uid_of(&e, "a").await;
    e.fake.kill(&uid, false);
    wait_phase(&e, "a", "Failed").await;

    // The fork resumes from that memory on its first call.
    agent(
        &e,
        "b",
        json!({"class": "default", "from": {"agent": "a", "snapshot": "warm"}}),
    )
    .await;
    assert_eq!(read(&e, "b", "notes.txt").await, "v1");
    assert!(e.fake.restored.lock().unwrap().contains(&"b".to_string()));

    // Rolling back a running agent restores its memory too.
    write(&e, "b", "notes.txt", "v2").await;
    assert_eq!(snapshot(&e, "b", "b1").await.0, StatusCode::CREATED);
    e.fake.restored.lock().unwrap().clear();
    let (code, out) = call(
        &e,
        "POST",
        &format!("{A}/b/rollback"),
        Some(json!({"snapshot": "b1"})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["memory"], true);
    assert_eq!(*e.fake.restored.lock().unwrap(), vec!["b".to_string()]);
}

#[tokio::test]
async fn a_checkpoint_that_keeps_the_sandbox_neither_restores_it_nor_loses_its_processes() {
    let fake = Fake {
        can_checkpoint: true,
        keeps: true,
        ..Default::default()
    };
    *fake.checkpoint_delay.lock().unwrap() = Duration::from_millis(600);
    let (e, _store, _dir) = env_snapshots(fake).await;
    agent(&e, "a", json!({"class": "default"})).await;
    let uid = uid_of(&e, "a").await;
    // Ends while the snapshot is being taken.
    let (code, started) = tool(
        &e,
        "a",
        "process_start",
        json!({"program": "serve", "max_lifetime_ms": 300}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{started}");
    let id = started["process_id"].as_str().unwrap().to_owned();
    let (code, snap) = snapshot(&e, "a", "warm").await;
    assert_eq!(code, StatusCode::CREATED, "{snap}");
    assert_eq!(snap["memory"], true);
    assert!(
        e.fake.restored.lock().unwrap().is_empty(),
        "kept, not restored"
    );
    assert_eq!(*e.fake.kept_resumed.lock().unwrap(), vec![uid]);
    let (_, done) = tokio::time::timeout(
        Duration::from_secs(5),
        tool(
            &e,
            "a",
            "process_get",
            json!({"process_id": id, "wait": true}),
        ),
    )
    .await
    .expect("the process that ended meanwhile is seen to end");
    assert_ne!(done["state"], "running", "{done}");
    assert_eq!(phase(&e, "a").await, "Running");
    agent(
        &e,
        "b",
        json!({"class": "default", "from": {"agent": "a", "snapshot": "warm"}}),
    )
    .await;
    assert_eq!(
        tool(&e, "b", "exec", json!({"program": "echo"})).await.0,
        StatusCode::OK
    );
    assert!(e.fake.restored.lock().unwrap().contains(&"b".to_string()));
}

#[tokio::test]
async fn a_snapshot_whose_caller_goes_away_still_resumes_the_sandbox() {
    let fake = Fake {
        can_checkpoint: true,
        keeps: true,
        ..Default::default()
    };
    *fake.checkpoint_delay.lock().unwrap() = Duration::from_millis(300);
    let (e, _store, _dir) = env_snapshots(fake).await;
    agent(&e, "a", json!({"class": "default"})).await;
    let uid = uid_of(&e, "a").await;
    // Started: only a running sandbox is checkpointed.
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    let gone = tokio::time::timeout(Duration::from_millis(100), snapshot(&e, "a", "warm")).await;
    assert!(gone.is_err(), "the caller left mid-checkpoint: {gone:?}");
    until("the sandbox resumed", || {
        e.fake.kept_resumed.lock().unwrap().contains(&uid)
    })
    .await;
    assert_eq!(
        tool(&e, "a", "exec", json!({"program": "echo"})).await.0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn a_files_only_snapshot_keeps_no_memory_and_its_rollback_starts_fresh() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "notes.txt", "v1").await;
    let files_only = |snap: &str| Some(json!({"name": snap, "memory": false}));
    let (code, snap) = call(&e, "POST", &format!("{A}/a/snapshots"), files_only("files")).await;
    assert_eq!(code, StatusCode::CREATED, "{snap}");
    assert_eq!(snap["memory"], false);
    assert!(
        e.fake.restored.lock().unwrap().is_empty(),
        "the running agent was not checkpointed"
    );
    assert_eq!(phase(&e, "a").await, "Running");

    write(&e, "a", "notes.txt", "v2").await;
    let (code, out) = call(
        &e,
        "POST",
        &format!("{A}/a/rollback"),
        Some(json!({"snapshot": "files"})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["memory"], false);
    assert!(
        e.fake.restored.lock().unwrap().is_empty(),
        "started fresh: nothing of its old processes comes back"
    );
    assert_eq!(read(&e, "a", "notes.txt").await, "v1");

    // Suspended with a checkpoint: the checkpoint stays out.
    suspend_and_save(&e, "a").await;
    let (code, snap) = call(
        &e,
        "POST",
        &format!("{A}/a/snapshots"),
        files_only("asleep"),
    )
    .await;
    assert_eq!(code, StatusCode::CREATED, "{snap}");
    assert_eq!(snap["memory"], false);
}

#[tokio::test]
async fn a_frozen_light_agent_is_snapshotted_and_thawed() {
    let fake = Fake {
        can_freeze: true,
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "f", "x").await;
    assert_eq!(snapshot(&e, "a", "s").await.0, StatusCode::CREATED);
    assert!(
        e.fake.frozen.lock().unwrap().is_empty(),
        "thawed after the snapshot"
    );
    assert_eq!(phase(&e, "a").await, "Running");
}

#[tokio::test]
async fn a_suspended_agent_snapshots_its_checkpoint_and_rollback_leaves_it_suspended() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "f", "one").await;
    suspend_and_save(&e, "a").await;
    let (_, snap) = snapshot(&e, "a", "asleep").await;
    assert_eq!(snap["memory"], true);
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "f", "two").await;
    suspend_and_save(&e, "a").await;
    let (code, out) = call(
        &e,
        "POST",
        &format!("{A}/a/rollback"),
        Some(json!({"snapshot": "asleep"})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(phase(&e, "a").await, "Suspended");
    agent(&e, "a", json!({"class": "default"})).await;
    assert_eq!(read(&e, "a", "f").await, "one");
}

#[tokio::test]
async fn snapshots_keep_only_the_newest_when_asked_and_the_janitor_prunes_deleted_agents() {
    let (e, store, _dir) = env_snapshots(Fake::default()).await;
    agent(
        &e,
        "a",
        json!({"class": "default", "snapshots": {"keep": 2}}),
    )
    .await;
    write(&e, "a", "f", "x").await;
    for s in ["s1", "s2", "s3"] {
        assert_eq!(snapshot(&e, "a", s).await.0, StatusCode::CREATED);
    }
    let (_, list) = call(&e, "GET", &format!("{A}/a/snapshots"), None).await;
    let names: Vec<_> = list["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["snapshot"].clone())
        .collect();
    assert_eq!(names, vec![json!("s2"), json!("s3")]);
    let uid = uid_of(&e, "a").await;
    assert_eq!(
        store
            .list(&format!("named/me/{uid}/"))
            .await
            .unwrap()
            .unwrap()
            .len(),
        2
    );

    call(&e, "DELETE", &format!("{A}/a"), None).await;
    for _ in 0..80 {
        if !e.state.path().join("workspaces/me").join(&uid).exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let r = e.mgr.janitor_pass(&janitor()).await;
    assert_eq!(r.removed("snapshot"), 0, "kept unless prune_snapshots");
    let r = e
        .mgr
        .janitor_pass(&crate::agents::JanitorConfig {
            prune_snapshots: true,
            ..janitor()
        })
        .await;
    assert_eq!(r.removed("snapshot"), 2);
    assert!(store.list("named/").await.unwrap().unwrap().is_empty());
}

#[test]
fn fork_snapshot_names_fit_a_name() {
    assert_eq!(crate::agents::fork_snapshot_name("b"), "fork-b");
    let long = "a".repeat(58) + "-bbbb";
    let n = crate::agents::fork_snapshot_name(&long);
    assert!(n.len() <= 63 && !n.ends_with('-'), "{n}");
}

#[tokio::test]
async fn a_fork_without_a_snapshot_name_snapshots_its_source_first() {
    let (e, _store, _dir) = env_snapshots(Fake::default()).await;
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "f", "now").await;
    agent(&e, "b", json!({"class": "default", "from": {"agent": "a"}})).await;
    assert_eq!(read(&e, "b", "f").await, "now");
    let (_, list) = call(&e, "GET", &format!("{A}/a/snapshots"), None).await;
    assert_eq!(
        list["items"],
        json!([]),
        "the snapshot taken for the fork is gone"
    );
    // So forking under the same name again works.
    call(&e, "DELETE", &format!("{A}/b"), None).await;
    for _ in 0..80 {
        if call(&e, "GET", &format!("{A}/b"), None).await.0 == StatusCode::NOT_FOUND {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    agent(&e, "b", json!({"class": "default", "from": {"agent": "a"}})).await;
}

/// A bucket of one object behind `/obj`, as presigned PUT and GET URLs reach it; its URL.
async fn serve_bucket() -> (String, Arc<Mutex<Vec<u8>>>) {
    let held = Arc::new(Mutex::new(Vec::new()));
    let (put_to, get_from) = (held.clone(), held.clone());
    let app = axum::Router::new().route(
        "/obj",
        axum::routing::put(move |b: axum::body::Bytes| {
            let h = put_to.clone();
            async move {
                *h.lock().unwrap() = b.to_vec();
                StatusCode::OK
            }
        })
        .get(move || {
            let h = get_from.clone();
            async move { h.lock().unwrap().clone() }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/obj", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (url, held)
}

fn routed(secret: &str, path: &str, body: Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json")
        .header("x-basera-cluster-secret", secret)
        .header("x-basera-tenant", "me")
        .body(Body::from(body.to_string()))
        .unwrap()
}

#[tokio::test]
async fn a_chunk_snapshots_and_rolls_back_through_presigned_urls() {
    let e = env_cluster(None, None).await;
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "notes.txt", "v1").await;
    let (url, held) = serve_bucket().await;
    let secret = "k".repeat(40);
    let app = cluster_app(&e, &secret, None);
    let body = json!({"snapshot": "s1", "url": url});
    let resp = tower::ServiceExt::oneshot(
        app.clone(),
        routed(&secret, "/cluster/v1/agents/a/snapshots", body.clone()),
    )
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let out: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(out["memory"], false);
    assert_eq!(out["sealed"], false, "no snapshot key");
    assert_eq!(
        out["size"].as_u64().unwrap(),
        held.lock().unwrap().len() as u64
    );

    write(&e, "a", "notes.txt", "v2").await;
    let resp = tower::ServiceExt::oneshot(
        app.clone(),
        routed(&secret, "/cluster/v1/agents/a/rollback", body.clone()),
    )
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read(&e, "a", "notes.txt").await, "v1");

    // A fork is a restore that names its origin.
    agent(&e, "b", json!({"class": "default", "state": "Suspended"})).await;
    let fork = json!({"snapshot": "named/me/u/s1.tar", "url": url, "forked_from": "a/s1"});
    let resp = tower::ServiceExt::oneshot(
        app.clone(),
        routed(&secret, "/cluster/v1/agents/b/restore", fork),
    )
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(journal_types(&e, "b").await.contains(&"forked".to_string()));

    // Only a router may ask.
    let resp =
        tower::ServiceExt::oneshot(app, routed("wrong", "/cluster/v1/agents/a/snapshots", body))
            .await
            .unwrap();
    assert!(resp.status().is_client_error());
}

#[tokio::test]
async fn an_unreadable_snapshot_changes_nothing() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let (e, _store, dir) = env_snapshots(fake).await;
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "f", "kept").await;
    assert_eq!(snapshot(&e, "a", "s").await.0, StatusCode::CREATED);
    let uid = uid_of(&e, "a").await;
    std::fs::write(
        dir.path().join(format!("named/me/{uid}/s.tar")),
        b"not a tar",
    )
    .unwrap();
    suspend_and_save(&e, "a").await;
    let before = call(&e, "GET", &format!("{A}/a"), None).await.1["status"]["snapshot"].clone();
    assert!(before.is_string(), "suspended with its memory");
    let (code, _) = call(
        &e,
        "POST",
        &format!("{A}/a/rollback"),
        Some(json!({"snapshot": "s"})),
    )
    .await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
    let after = call(&e, "GET", &format!("{A}/a"), None).await.1["status"]["snapshot"].clone();
    assert_eq!(after, before, "its memory is still the one it resumes from");
    let fork = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "b"}, "spec": {"class": "default", "from": {"agent": "a", "snapshot": "s"}}});
    let (code, _) = put(&e, &format!("{A}/b"), fork).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        call(&e, "GET", &format!("{A}/b"), None).await.0,
        StatusCode::NOT_FOUND,
        "no half-made fork"
    );
    agent(&e, "a", json!({"class": "default"})).await;
    assert_eq!(read(&e, "a", "f").await, "kept");
}

// Snapshots only unpack links on Unix.
#[cfg(unix)]
#[tokio::test]
async fn a_snapshot_with_a_linked_part_leaves_the_agents_disk_images() {
    use std::os::unix::fs::MetadataExt;
    let (e, _store, dir) = env_snapshots(Fake::default()).await;
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "f", "kept").await;
    assert_eq!(snapshot(&e, "a", "s").await.0, StatusCode::CREATED);
    let uid = uid_of(&e, "a").await;
    // The layer part is given its recorded owner: this user's, so the test needn't run as root.
    let me = std::fs::metadata(e.state.path()).unwrap();
    let mut b = tar::Builder::new(Vec::new());
    for part in ["workspace", basera_snapshot::LAYER] {
        let mut h = tar::Header::new_gnu();
        h.set_entry_type(tar::EntryType::Symlink);
        h.set_size(0);
        h.set_mode(0o777);
        h.set_uid(u64::from(me.uid()));
        h.set_gid(u64::from(me.gid()));
        b.append_link(&mut h, part, e.state.path()).unwrap();
    }
    std::fs::write(
        dir.path().join(format!("named/me/{uid}/s.tar")),
        b.into_inner().unwrap(),
    )
    .unwrap();
    let disks = e.state.path().join("disks/me");
    std::fs::create_dir_all(&disks).unwrap();
    let images = [
        disks.join(format!("{uid}.ext4")),
        disks.join(format!("{uid}.root.ext4")),
    ];
    for i in &images {
        std::fs::write(i, "image").unwrap();
    }
    let (code, out) = call(
        &e,
        "POST",
        &format!("{A}/a/rollback"),
        Some(json!({"snapshot": "s"})),
    )
    .await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");
    assert_eq!(out["code"], "bad_snapshot");
    assert!(
        out["message"]
            .as_str()
            .unwrap()
            .contains("is not a directory"),
        "{out}"
    );
    for i in &images {
        assert!(i.exists(), "{} removed by a refused rollback", i.display());
    }
    agent(&e, "a", json!({"class": "default"})).await;
    assert_eq!(read(&e, "a", "f").await, "kept");
}

#[tokio::test]
async fn a_fork_keeps_env_values_its_spec_leaves_out() {
    let (e, _store, _dir) = env_snapshots(Fake::default()).await;
    agent(
        &e,
        "a",
        json!({"class": "default", "env": [{"name": "TOKEN", "value": "s3cret"}]}),
    )
    .await;
    assert_eq!(snapshot(&e, "a", "s").await.0, StatusCode::CREATED);
    // As a reader who can't see values copies the spec.
    agent(&e, "b", json!({"class": "default", "env": [{"name": "TOKEN"}], "from": {"agent": "a", "snapshot": "s"}})).await;
    let (_, b) = call(&e, "GET", &format!("{A}/b"), None).await;
    assert_eq!(b["spec"]["env"][0]["value"], "s3cret");
}

#[tokio::test]
async fn a_fork_without_a_snapshot_never_evicts_one_under_keep() {
    let (e, store, _dir) = env_snapshots(Fake::default()).await;
    agent(
        &e,
        "a",
        json!({"class": "default", "snapshots": {"keep": 1}}),
    )
    .await;
    assert_eq!(snapshot(&e, "a", "s1").await.0, StatusCode::CREATED);
    agent(&e, "b", json!({"class": "default", "from": {"agent": "a"}})).await;
    let (_, list) = call(&e, "GET", &format!("{A}/a/snapshots"), None).await;
    assert_eq!(list["items"].as_array().unwrap().len(), 1, "{list}");
    assert_eq!(list["items"][0]["snapshot"], "s1");
    let uid = uid_of(&e, "a").await;
    let objects = store
        .list(&format!("named/me/{uid}/"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        objects.len(),
        1,
        "the fork's own snapshot is gone: {objects:?}"
    );
}

/// A snapshot store whose downloads take a second.
#[derive(Debug)]
struct SlowGet(basera_snapshot::LocalStore);

#[async_trait::async_trait]
impl basera_snapshot::SnapshotStore for SlowGet {
    async fn put(
        &self,
        key: &basera_snapshot::SnapshotKey,
        file: &std::path::Path,
    ) -> Result<basera_snapshot::SnapshotRef, basera_snapshot::SnapshotError> {
        self.0.put(key, file).await
    }
    async fn get(
        &self,
        r: &basera_snapshot::SnapshotRef,
        into: &std::path::Path,
    ) -> Result<(), basera_snapshot::SnapshotError> {
        tokio::time::sleep(Duration::from_secs(1)).await;
        self.0.get(r, into).await
    }
    async fn delete(
        &self,
        r: &basera_snapshot::SnapshotRef,
    ) -> Result<(), basera_snapshot::SnapshotError> {
        self.0.delete(r).await
    }
    fn ref_for(&self, key: &basera_snapshot::SnapshotKey) -> basera_snapshot::SnapshotRef {
        self.0.ref_for(key)
    }
    fn presign_put(
        &self,
        key: &basera_snapshot::SnapshotKey,
        ttl: Duration,
    ) -> Result<String, basera_snapshot::SnapshotError> {
        self.0.presign_put(key, ttl)
    }
    fn presign_get(
        &self,
        r: &basera_snapshot::SnapshotRef,
        ttl: Duration,
    ) -> Result<String, basera_snapshot::SnapshotError> {
        self.0.presign_get(r, ttl)
    }
}

#[tokio::test]
async fn a_caller_hanging_up_mid_fork_leaves_no_snapshot_behind() {
    let dir = tempfile::tempdir().unwrap();
    let local = basera_snapshot::LocalStore::new(dir.path());
    let e = env_build(
        Fake::default(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        None,
        Keeping {
            snapshots: Some(Arc::new(SlowGet(local.clone()))),
            ..Default::default()
        },
    )
    .await;
    agent(&e, "a", json!({"class": "default"})).await;
    let uid = uid_of(&e, "a").await;
    let fork = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "b"}, "spec": {"class": "default", "from": {"agent": "a"}}});
    let hung =
        tokio::time::timeout(Duration::from_millis(300), put(&e, &format!("{A}/b"), fork)).await;
    assert!(hung.is_err(), "the caller gave up first");
    for _ in 0..100 {
        let left = local
            .list(&format!("named/me/{uid}/"))
            .await
            .unwrap()
            .unwrap();
        let (_, list) = call(&e, "GET", &format!("{A}/a/snapshots"), None).await;
        if left.is_empty() && list["items"] == json!([]) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the fork's snapshot of a outlived its caller");
}

#[tokio::test]
async fn an_owner_suspend_during_a_start_wins_once_it_boots() {
    let fake = Fake {
        start_delay: Mutex::new(Duration::from_millis(500)),
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    agent(&e, "a", json!({"class": "default"})).await;
    // A call boots it; while it boots there is nothing running yet for the suspend to stop.
    let ((code, _), ()) = tokio::join!(tool(&e, "a", "fs_exists", json!({"path": "x"})), async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        agent(&e, "a", json!({"class": "default", "state": "Suspended"})).await;
    });
    assert_eq!(
        code,
        StatusCode::CONFLICT,
        "the call that booted it is refused: its owner suspended it"
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while phase(&e, "a").await != "Suspended" {
        assert!(
            std::time::Instant::now() < deadline,
            "still {} after its owner suspended it",
            phase(&e, "a").await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        phase(&e, "a").await,
        "Suspended",
        "the start does not undo it"
    );
}

#[tokio::test]
async fn deleting_an_agent_mid_snapshot_holds_up_no_other_agent() {
    let fake = Fake {
        can_checkpoint: true,
        checkpoint_delay: Mutex::new(Duration::from_millis(1500)),
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    agent(&e, "a", json!({"class": "default"})).await;
    agent(&e, "b", json!({"class": "default"})).await;
    write(&e, "a", "notes.txt", "a").await;
    write(&e, "b", "notes.txt", "b").await;
    assert_eq!(phase(&e, "b").await, "Running");
    let started = std::time::Instant::now();
    let others = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        // a's checkpoint is under way; b's own is quick.
        *e.fake.checkpoint_delay.lock().unwrap() = Duration::ZERO;
        call(&e, "DELETE", &format!("{A}/a"), None).await;
        let b = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "b"}, "spec": {"class": "default", "state": "Suspended"}});
        put(&e, &format!("{A}/b"), b).await;
        while phase(&e, "b").await != "Suspended" {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        started.elapsed()
    };
    let (_, b_after) = tokio::join!(snapshot(&e, "a", "s1"), others);
    assert!(
        b_after < Duration::from_millis(1200),
        "b waited on a's snapshot: {b_after:?}"
    );
}

#[tokio::test]
async fn a_start_waiting_behind_a_snapshot_rereads_the_agent() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let uid = uid_of(&e, "a").await;
    let gate = e.mgr.start_gate(&uid);
    let held = gate.lock().await;
    let mgr = e.mgr.clone();
    let waiting = tokio::spawn(async move { mgr.live("me", "a").await.map(drop) });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        call(&e, "DELETE", &format!("{A}/a"), None).await.0,
        StatusCode::OK
    );
    drop(held);
    let got = waiting.await.unwrap();
    assert_eq!(got.err().map(|e| e.0), Some(StatusCode::NOT_FOUND));
    assert!(
        !e.fake.created.lock().unwrap().contains(&"a".to_string()),
        "no sandbox for a deleted agent"
    );
}

#[tokio::test]
async fn janitor_reclaims_disk_images_of_gone_agents_only() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "fs_write", json!({"path": "keep", "content": "x"})).await;
    let uid = uid_of(&e, "a").await;
    let disks = e.state.path().join("disks/me");
    std::fs::create_dir_all(disks.join("ghost.mnt")).unwrap();
    std::fs::write(disks.join("ghost.ext4"), b"12345").unwrap();
    std::fs::write(disks.join(format!("{uid}.ext4")), b"live").unwrap();
    std::fs::write(disks.join("notes.txt"), b"not ours").unwrap();
    let dry = e
        .mgr
        .janitor_pass(&crate::agents::JanitorConfig {
            dry_run: true,
            ..janitor()
        })
        .await;
    assert_eq!(dry.removed("orphan"), 2);
    assert!(disks.join("ghost.ext4").exists());
    let r = e.mgr.janitor_pass(&janitor()).await;
    assert_eq!(r.removed("orphan"), 2);
    assert!(!disks.join("ghost.ext4").exists() && !disks.join("ghost.mnt").exists());
    assert!(
        disks.join(format!("{uid}.ext4")).exists(),
        "a live agent's disk stays"
    );
    assert!(
        disks.join("notes.txt").exists(),
        "only images and their moves"
    );
}

#[tokio::test]
async fn a_restore_discards_a_disk_image_that_outlived_the_workspace() {
    let (e, _store, _dir) = env_snapshots(Fake::default()).await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(
        &e,
        "a",
        "fs_write",
        json!({"path": "notes.txt", "content": "kept"}),
    )
    .await;
    let uid = uid_of(&e, "a").await;
    suspend_and_save(&e, "a").await;
    lose_local_state(&e, &uid);
    let image = e.state.path().join("disks/me").join(format!("{uid}.ext4"));
    std::fs::create_dir_all(image.parent().unwrap()).unwrap();
    std::fs::write(&image, b"stale").unwrap();
    agent(&e, "a", json!({"class": "default", "state": "Running"})).await;
    let (code, out) = tool(&e, "a", "fs_read", json!({"path": "notes.txt"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["content"], "kept");
    assert!(!image.exists(), "the stale image is gone");
}

/// Mounts a disk image on a fresh directory for `f`, as root.
#[cfg(target_os = "linux")]
fn with_mounted(image: &std::path::Path, f: impl FnOnce(&std::path::Path)) {
    let dir = tempfile::tempdir().unwrap();
    let ok = std::process::Command::new("mount")
        .args(["-o", "loop"])
        .arg(image)
        .arg(dir.path())
        .status()
        .unwrap()
        .success();
    assert!(ok, "mount {}", image.display());
    f(dir.path());
    std::process::Command::new("umount")
        .arg(dir.path())
        .status()
        .unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_lost_workspace_on_a_disk_comes_back_on_a_fresh_disk_of_the_spec_size() {
    if !crate::agents::disk_supported() {
        return eprintln!("skipped: needs root with CAP_SYS_ADMIN, e2fsprogs and util-linux");
    }
    let (e, _store, _dir) = env_snapshots(Fake::default()).await;
    let spec = |state: &str, disk: &str| json!({"class": "default", "state": state, "resources": {"disk": disk}});
    agent(&e, "a", spec("Running", "64Mi")).await;
    let (code, out) = tool(
        &e,
        "a",
        "fs_write",
        json!({"path": "notes.txt", "content": "kept"}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    let uid = uid_of(&e, "a").await;
    suspend_and_save_as(&e, "a", spec("Suspended", "64Mi")).await;
    // The workspace goes, but its image stays behind, and changes after the snapshot.
    let ws = e.state.path().join("workspaces/me").join(&uid);
    let image = e.state.path().join("disks/me").join(format!("{uid}.ext4"));
    assert!(
        std::process::Command::new("umount")
            .arg(&ws)
            .status()
            .unwrap()
            .success()
    );
    lose_local_state(&e, &uid);
    with_mounted(&image, |m| {
        std::fs::write(m.join("stale.txt"), "old").unwrap()
    });
    agent(&e, "a", spec("Running", "128Mi")).await;
    let (code, out) = tool(&e, "a", "fs_read", json!({"path": "notes.txt"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["content"], "kept");
    let (_, out) = tool(&e, "a", "fs_exists", json!({"path": "stale.txt"})).await;
    assert_eq!(out["exists"], false, "nothing of the stale image");
    assert_eq!(std::fs::metadata(&image).unwrap().len(), 128 << 20);
    call(&e, "DELETE", &format!("{A}/a"), None).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_rollback_replaces_a_workspace_on_a_disk() {
    if !crate::agents::disk_supported() {
        return eprintln!("skipped: needs root with CAP_SYS_ADMIN, e2fsprogs and util-linux");
    }
    let (e, _store, _dir) = env_snapshots(Fake::default()).await;
    let spec = json!({"class": "default", "state": "Running", "resources": {"disk": "64Mi"}});
    agent(&e, "a", spec).await;
    write(&e, "a", "notes.txt", "v1").await;
    let (code, snap) = snapshot(&e, "a", "s1").await;
    assert_eq!(code, StatusCode::CREATED, "{snap}");
    write(&e, "a", "notes.txt", "v2").await;
    write(&e, "a", "later.txt", "gone after rollback").await;
    let (code, out) = call(
        &e,
        "POST",
        &format!("{A}/a/rollback"),
        Some(json!({"snapshot": "s1"})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(read(&e, "a", "notes.txt").await, "v1");
    let (_, out) = tool(&e, "a", "fs_exists", json!({"path": "later.txt"})).await;
    assert_eq!(out["exists"], false, "nothing written after the snapshot");
    let uid = uid_of(&e, "a").await;
    let image = e.state.path().join("disks/me").join(format!("{uid}.ext4"));
    assert_eq!(
        std::fs::metadata(&image).unwrap().len(),
        64 << 20,
        "a disk of the spec size"
    );
    call(&e, "DELETE", &format!("{A}/a"), None).await;
}

/// A daemon over `store`, with `secret` sealing env values in records.
async fn env_sealing(
    store: &basera_snapshot::LocalStore,
    secret: Option<crate::agents::sealed::SnapshotSecret>,
) -> Env {
    env_build(
        Fake::default(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        None,
        Keeping {
            snapshots: Some(Arc::new(store.clone())),
            snapshot_secret: secret,
            ..Default::default()
        },
    )
    .await
}

fn secret(byte: u8) -> crate::agents::sealed::SnapshotSecret {
    crate::agents::sealed::SnapshotSecret::from_file_contents(&[byte; 32]).unwrap()
}

/// Saves agent `a` with `TOKEN=s3cret` in its env; the raw snapshot must never hold the value.
async fn saved_with_a_secret(
    store: &basera_snapshot::LocalStore,
    dir: &std::path::Path,
    key: Option<u8>,
) {
    let old = env_sealing(store, key.map(secret)).await;
    let env = json!([{"name": "TOKEN", "value": "s3cret"}, {"name": "MODE", "value": "x"}]);
    agent(&old, "a", json!({"class": "default", "env": env})).await;
    tool(&old, "a", "fs_write", json!({"path": "f", "content": "x"})).await;
    // Written back without values, as `basera suspend` does: the stored ones are kept.
    suspend_and_save_as(
        &old,
        "a",
        json!({"class": "default", "state": "Suspended", "env": [{"name": "TOKEN"}, {"name": "MODE"}]}),
    )
    .await;
    for r in store.list("tenants/").await.unwrap().unwrap() {
        let raw = std::fs::read(dir.join(r.0.strip_prefix("local:").unwrap())).unwrap();
        assert!(
            !raw.windows(6).any(|w| w == b"s3cret"),
            "the store never holds an env value in the clear"
        );
    }
}

/// Restores agent `a` and runs `env` in it. Without values to keep, the names can't be
/// written back (a variable needs a value), so it is set running without them.
async fn restored_env(e: &Env, values_back: bool) -> (Value, Vec<String>) {
    let (code, out) = call(e, "POST", "/snapshots/restore", Some(json!({"all": true}))).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["restored"], json!(["me/a"]), "{out}");
    let env = if values_back {
        json!([{"name": "TOKEN"}, {"name": "MODE"}])
    } else {
        json!([])
    };
    agent(
        e,
        "a",
        json!({"class": "default", "state": "Running", "env": env}),
    )
    .await;
    let (_, run) = tool(e, "a", "exec", json!({"program": "env"})).await;
    let lines = run["stdout"]
        .as_str()
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect();
    (out["warnings"].clone(), lines)
}

#[tokio::test]
async fn snapshot_records_seal_env_values_and_restore_them_with_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let store = basera_snapshot::LocalStore::new(dir.path());
    saved_with_a_secret(&store, dir.path(), Some(7)).await;
    let (warnings, lines) = restored_env(&env_sealing(&store, Some(secret(7))).await, true).await;
    assert_eq!(warnings, json!([]));
    assert!(lines.contains(&"TOKEN=s3cret".to_string()), "{lines:?}");
    assert!(lines.contains(&"MODE=x".to_string()), "{lines:?}");
}

#[tokio::test]
async fn sealed_env_values_need_the_same_key_to_come_back() {
    let dir = tempfile::tempdir().unwrap();
    let store = basera_snapshot::LocalStore::new(dir.path());
    saved_with_a_secret(&store, dir.path(), Some(7)).await;
    let (warnings, lines) = restored_env(&env_sealing(&store, None).await, false).await;
    assert!(
        warnings[0]["message"]
            .as_str()
            .unwrap()
            .contains("secret_key_file"),
        "{warnings}"
    );
    assert!(!lines.iter().any(|l| l.starts_with("TOKEN=")), "{lines:?}");

    let dir = tempfile::tempdir().unwrap();
    let store = basera_snapshot::LocalStore::new(dir.path());
    saved_with_a_secret(&store, dir.path(), Some(7)).await;
    let (warnings, _) = restored_env(&env_sealing(&store, Some(secret(8))).await, false).await;
    assert!(
        warnings[0]["message"]
            .as_str()
            .unwrap()
            .contains("could not be decrypted"),
        "{warnings}"
    );
}

#[tokio::test]
async fn without_a_key_records_keep_env_names_only() {
    let dir = tempfile::tempdir().unwrap();
    let store = basera_snapshot::LocalStore::new(dir.path());
    saved_with_a_secret(&store, dir.path(), None).await;
    let e = env_sealing(&store, None).await;
    let (warnings, lines) = restored_env(&e, false).await;
    assert_eq!(
        warnings,
        json!([{"agent": "me/a", "message": "env values not stored; re-apply them"}])
    );
    assert!(!lines.iter().any(|l| l.starts_with("TOKEN=")), "{lines:?}");
    // Re-applying the values brings them back.
    agent(&e, "a", json!({"class": "default", "env": [{"name": "TOKEN", "value": "s3cret"}, {"name": "MODE", "value": "x"}]})).await;
    wait_for(async || {
        let (_, run) = tool(&e, "a", "exec", json!({"program": "env"})).await;
        run["stdout"]
            .as_str()
            .unwrap_or_default()
            .contains("TOKEN=s3cret")
    })
    .await;
}

#[tokio::test]
async fn named_snapshots_never_hold_env_values_in_the_clear() {
    for key in [Some(secret(7)), None] {
        let dir = tempfile::tempdir().unwrap();
        let store = basera_snapshot::LocalStore::new(dir.path());
        let e = env_sealing(&store, key).await;
        agent(
            &e,
            "a",
            json!({"class": "default", "env": [{"name": "TOKEN", "value": "s3cret-value"}]}),
        )
        .await;
        let (code, out) = snapshot(&e, "a", "s1").await;
        assert_eq!(code, StatusCode::CREATED, "{out}");
        let uid = uid_of(&e, "a").await;
        let refs = store
            .list(&format!("named/me/{uid}/"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(refs.len(), 1);
        let tar = dir.path().join("got.tar");
        store.get(&refs[0], &tar).await.unwrap();
        let bytes = std::fs::read(&tar).unwrap();
        assert!(
            !bytes.windows(12).any(|w| w == b"s3cret-value"),
            "the value is sealed or left out"
        );
    }
}

const ROOT_IMAGE: &str = "docker.io/library/basera-root:test";

/// An image already in the node's cache, as if pulled: no registry is needed.
fn cache_image(images: &std::path::Path, reference: &str, digest: &str) -> std::path::PathBuf {
    let root = images.join(digest.replace(':', "-"));
    std::fs::create_dir_all(root.join("rootfs")).unwrap();
    std::fs::write(root.join("rootfs/blob"), vec![0u8; 4096]).unwrap();
    let img = json!({"digest": digest, "rootfs": root.join("rootfs"), "env": []});
    std::fs::write(root.join("image.json"), img.to_string()).unwrap();
    std::fs::write(root.join("last_used"), "1").unwrap();
    use sha2::Digest;
    let h = sha2::Sha256::digest(reference.as_bytes());
    let name: String = h.iter().map(|b| format!("{b:02x}")).collect();
    std::fs::create_dir_all(images.join("refs")).unwrap();
    std::fs::write(images.join("refs").join(name), digest).unwrap();
    root.join("rootfs")
}

#[tokio::test]
async fn root_needs_a_runtime_that_runs_images() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default", "root": true})).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "true"})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");
    assert!(out["message"].as_str().unwrap().contains("gvisor"), "{out}");
}

#[tokio::test]
async fn a_root_disk_this_host_cannot_mount_refuses_the_agent() {
    if crate::agents::disk_supported_here() {
        return;
    }
    let e = env_with(
        Fake {
            can_image: true,
            ..Default::default()
        },
        owner("me"),
        Duration::from_secs(600),
    )
    .await;
    cache_image(&e.state.path().join("images"), ROOT_IMAGE, "sha256:root");
    agent(
        &e,
        "a",
        json!({"class": "default", "root": true, "resources": {"rootDisk": "1Gi"}}),
    )
    .await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "true"})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");
    assert_eq!(out["code"], "disk_unsupported", "{out}");
}

#[tokio::test]
async fn root_agents_without_an_image_run_on_the_root_image() {
    let e = env_with(
        Fake {
            can_image: true,
            ..Default::default()
        },
        owner("me"),
        Duration::from_secs(600),
    )
    .await;
    let rootfs = cache_image(&e.state.path().join("images"), ROOT_IMAGE, "sha256:root");
    agent(&e, "a", json!({"class": "default", "root": true})).await;
    // The fake runs nothing from an image; the sandbox it was asked for is what counts.
    tool(&e, "a", "exec", json!({"program": "true"})).await;
    let specs = e.fake.specs.lock().unwrap().clone();
    let (_, spec) = specs.iter().find(|(n, _)| n == "a").unwrap();
    assert!(spec.root, "root mode reaches the runtime");
    let image = spec
        .image
        .as_ref()
        .expect("the root image is the lower layer");
    assert_eq!(image.rootfs, rootfs);
    assert!(
        image.overlay.is_dir(),
        "its own directory for the upper layer"
    );
    // An agent without root keeps the old behaviour.
    agent(&e, "b", json!({"class": "default"})).await;
    tool(&e, "b", "exec", json!({"program": "true"})).await;
    let specs = e.fake.specs.lock().unwrap().clone();
    let (_, spec) = specs.iter().find(|(n, _)| n == "b").unwrap();
    assert!(!spec.root && spec.image.is_none());
    // The janitor never evicts the root image while agents may need it.
    let r = e
        .mgr
        .janitor_pass(&crate::agents::JanitorConfig {
            image_cache_max_bytes: 0,
            ..janitor()
        })
        .await;
    assert_eq!(r.removed("image"), 0);
    assert!(rootfs.exists());
}

#[tokio::test]
async fn a_root_agents_layer_goes_with_its_snapshots_and_forks() {
    let (e, _store, _dir) = env_snapshots(Fake {
        can_image: true,
        ..Default::default()
    })
    .await;
    cache_image(&e.state.path().join("images"), ROOT_IMAGE, "sha256:root");
    agent(&e, "a", json!({"class": "default", "root": true})).await;
    tool(&e, "a", "exec", json!({"program": "true"})).await;
    let uid = uid_of(&e, "a").await;
    // What the agent installed, as the runtime leaves it in the upper layer.
    let upper = e.state.path().join("overlays/me").join(&uid).join("upper");
    std::fs::create_dir_all(upper.join("usr/local/bin")).unwrap();
    std::fs::write(upper.join("usr/local/bin/tool"), "tool-v1").unwrap();
    let (code, out) = snapshot(&e, "a", "s1").await;
    assert_eq!(code, StatusCode::CREATED, "{out}");
    agent(
        &e,
        "b",
        json!({"class": "default", "root": true, "from": {"agent": "a", "snapshot": "s1"}}),
    )
    .await;
    let b = uid_of(&e, "b").await;
    let got = e
        .state
        .path()
        .join("overlays/me")
        .join(&b)
        .join("upper/usr/local/bin/tool");
    assert_eq!(std::fs::read_to_string(got).unwrap(), "tool-v1");
}

#[tokio::test]
async fn a_call_during_a_suspend_waits_for_it_and_restores() {
    let fake = Fake {
        can_checkpoint: true,
        checkpoint_delay: Mutex::new(Duration::from_millis(600)),
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "notes.txt", "v1").await;
    let suspended = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "a"}, "spec": {"class": "default", "state": "Suspended"}});
    put(&e, &format!("{A}/a"), suspended).await;
    // Running again before the checkpoint is done, as an owner flipping it back would.
    tokio::time::sleep(Duration::from_millis(100)).await;
    agent(&e, "a", json!({"class": "default"})).await;
    assert_eq!(read(&e, "a", "notes.txt").await, "v1");
    assert_eq!(
        e.fake.created.lock().unwrap().len(),
        1,
        "no second sandbox started beside the one being checkpointed"
    );
    assert_eq!(
        *e.fake.restored.lock().unwrap(),
        vec!["a".to_string()],
        "woken from the checkpoint"
    );
}

#[tokio::test]
async fn reads_say_which_image_a_running_agent_runs_on() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (_, before) = call(&e, "GET", &format!("{A}/a"), None).await;
    assert!(
        before["status"].get("image").is_none(),
        "not running: {before}"
    );
    write(&e, "a", "notes.txt", "x").await;
    let (_, after) = call(&e, "GET", &format!("{A}/a"), None).await;
    assert_eq!(
        after["status"]["image"], "host",
        "no image: the host's directories"
    );
}

async fn warm_class(e: &Env, name: &str, size: u32) {
    let (code, body) = put(e, &format!("/apis/basera.dev/v1alpha1/agentclasses/{name}"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass", "metadata": {"name": name}, "spec": {"runtimeClass": "fake", "warmPool": size}})).await;
    assert!(code.is_success(), "{body}");
}

fn warm_slots(e: &Env) -> Vec<String> {
    e.fake
        .created
        .lock()
        .unwrap()
        .iter()
        .filter(|n| n.starts_with("warm-"))
        .cloned()
        .collect()
}

async fn until(what: &str, mut ok: impl FnMut() -> bool) {
    for _ in 0..300 {
        if ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for {what}");
}

#[tokio::test]
async fn a_warm_pool_hands_new_agents_a_booted_sandbox_and_refills() {
    let e = env().await;
    warm_class(&e, "warm", 2).await;
    until("two slots", || warm_slots(&e).len() == 2).await;

    agent(&e, "a", json!({"class": "warm", "state": "Running"})).await;
    wait_phase(&e, "a", "Running").await;
    let uid = uid_of(&e, "a").await;
    assert!(
        !e.fake.created.lock().unwrap().contains(&"a".to_string()),
        "the agent was not booted: it took a slot"
    );
    assert!(
        e.fake.deaths.lock().unwrap().contains_key(&uid),
        "it runs the slot's sandbox, under its uid"
    );
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo", "args": ["hi"]})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["stdout"], "hi\n");

    until("the pool refilled", || warm_slots(&e).len() == 3).await;
}

/// Free warm slots this daemon reports to routers, summed over its pools.
fn reported_free(e: &Env) -> u64 {
    e.mgr
        .warm_counts()
        .as_object()
        .unwrap()
        .values()
        .map(|n| n.as_u64().unwrap())
        .sum()
}

#[tokio::test]
async fn an_unclaimed_pool_idles_and_a_create_that_misses_it_refills_it() {
    let e = env().await;
    let (code, body) = class_with(
        &e,
        "warm",
        json!({"runtimeClass": "fake", "warmPool": 2, "warmIdleAfter": "300ms"}),
    )
    .await;
    assert!(code.is_success(), "{body}");
    until("two slots", || warm_slots(&e).len() == 2).await;
    until("the idle pool stopped its slots", || {
        reported_free(&e) == 0 && e.fake.stopped.lock().unwrap().len() == 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(warm_slots(&e).len(), 2, "no refill while idle");

    agent(&e, "a", json!({"class": "warm", "state": "Running"})).await;
    wait_phase(&e, "a", "Running").await;
    assert!(
        e.fake.created.lock().unwrap().contains(&"a".to_string()),
        "the create that found none free booted its own"
    );
    until("refilled", || reported_free(&e) == 2).await;
}

#[tokio::test]
async fn updating_an_agent_neither_keeps_nor_rearms_an_idle_pool() {
    let e = env().await;
    let (code, body) = class_with(
        &e,
        "warm",
        json!({"runtimeClass": "fake", "warmPool": 1, "warmIdleAfter": "300ms"}),
    )
    .await;
    assert!(code.is_success(), "{body}");
    until("one slot", || reported_free(&e) == 1).await;
    agent(&e, "x", json!({"class": "warm", "state": "Running"})).await;
    wait_phase(&e, "x", "Running").await;
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert_eq!(reported_free(&e), 0, "idle after the claim");
    let booted = warm_slots(&e).len();
    for _ in 0..4 {
        agent(&e, "x", json!({"class": "warm", "state": "Running"})).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert_eq!(reported_free(&e), 0, "still idle");
    assert_eq!(warm_slots(&e).len(), booted, "no refill");
}

#[tokio::test]
async fn creates_that_claim_slots_keep_the_pool_past_its_window() {
    let e = env().await;
    let (code, body) = class_with(
        &e,
        "warm",
        json!({"runtimeClass": "fake", "warmPool": 4, "warmIdleAfter": "1s"}),
    )
    .await;
    assert!(code.is_success(), "{body}");
    until("four slots", || reported_free(&e) == 4).await;
    for name in ["a", "b", "c"] {
        tokio::time::sleep(Duration::from_millis(300)).await;
        agent(&e, name, json!({"class": "warm", "state": "Running"})).await;
        wait_phase(&e, name, "Running").await;
        assert!(
            !e.fake.created.lock().unwrap().contains(&name.to_string()),
            "{name} took a slot"
        );
    }
    // Past the window from the first slot, inside it from the last claim, after a refill pass.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(
        e.fake.stopped.lock().unwrap().is_empty(),
        "no slot stopped: each claim restarted the window"
    );
    assert!(reported_free(&e) > 0);
}

#[tokio::test]
async fn an_edit_to_an_idle_class_brings_its_pool_back() {
    let e = env().await;
    let spec =
        |size: u32| json!({"runtimeClass": "fake", "warmPool": size, "warmIdleAfter": "300ms"});
    let (code, body) = class_with(&e, "warm", spec(1)).await;
    assert!(code.is_success(), "{body}");
    until("one slot", || reported_free(&e) == 1).await;
    until("idle", || {
        reported_free(&e) == 0 && !e.fake.stopped.lock().unwrap().is_empty()
    })
    .await;
    let (code, body) = class_with(&e, "warm", spec(2)).await;
    assert!(code.is_success(), "{body}");
    until("a new window refills it", || reported_free(&e) == 2).await;
}

#[tokio::test]
async fn a_pool_without_warm_idle_after_is_kept() {
    let e = env().await;
    warm_class(&e, "warm", 1).await;
    until("one slot", || reported_free(&e) == 1).await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(reported_free(&e), 1);
    assert!(e.fake.stopped.lock().unwrap().is_empty());
}

#[tokio::test]
async fn warm_idle_after_must_be_a_positive_duration() {
    let e = env().await;
    for bad in ["0", "0s", "off", "-1m", "1d", "10 m"] {
        let (code, body) = class_with(
            &e,
            "warm",
            json!({"runtimeClass": "fake", "warmPool": 1, "warmIdleAfter": bad}),
        )
        .await;
        assert!(code.is_client_error(), "{bad}: {body}");
    }
    for good in ["500ms", "30s", "10m", "2h", "90"] {
        let (code, body) = class_with(
            &e,
            "warm",
            json!({"runtimeClass": "fake", "warmPool": 1, "warmIdleAfter": good}),
        )
        .await;
        assert!(code.is_success(), "{good}: {body}");
    }
}

/// A hostname is fixed for life: a claimed slot's random id, a fork's own, a cold start's name.
#[tokio::test]
async fn a_hostname_is_kept_for_life_and_a_fork_names_itself() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    warm_class(&e, "warm", 1).await;
    until("one slot", || warm_slots(&e).len() == 1).await;
    let booted = e
        .fake
        .specs
        .lock()
        .unwrap()
        .iter()
        .find(|(n, _)| n.starts_with("warm-"))
        .and_then(|(_, s)| s.hostname.clone())
        .unwrap();
    assert!(
        booted.len() == 12 && booted.bytes().all(|b| b.is_ascii_hexdigit()),
        "{booted}"
    );

    agent(&e, "a", json!({"class": "warm", "state": "Running"})).await;
    wait_phase(&e, "a", "Running").await;
    assert!(uid_of(&e, "a").await.ends_with(&booted), "it took the slot");
    agent(&e, "a", json!({"class": "warm", "state": "Suspended"})).await;
    wait_phase(&e, "a", "Suspended").await;
    agent(&e, "a", json!({"class": "warm", "state": "Running"})).await;
    wait_phase(&e, "a", "Running").await;
    let last_restored = || {
        e.fake
            .restored_specs
            .lock()
            .unwrap()
            .last()
            .and_then(|s| s.hostname.clone())
    };
    assert_eq!(
        last_restored(),
        Some(booted.clone()),
        "kept through a suspend"
    );

    let (code, snap) = snapshot(&e, "a", "s1").await;
    assert_eq!(code, StatusCode::CREATED, "{snap}");
    assert_eq!(last_restored(), Some(booted), "and a snapshot in place");
    agent(
        &e,
        "b",
        json!({"class": "warm", "from": {"agent": "a", "snapshot": "s1"}}),
    )
    .await;
    let (code, out) = tool(&e, "b", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(last_restored().as_deref(), Some("b"), "a fork names itself");

    agent(&e, "c", json!({"class": "default", "state": "Running"})).await;
    wait_phase(&e, "c", "Running").await;
    let specs = e.fake.specs.lock().unwrap().clone();
    let (_, cold) = specs.iter().find(|(n, _)| n == "c").unwrap();
    assert_eq!(cold.hostname.as_deref(), Some("c"));

    let id = "0190f3a2-7b1c-7d4e-8f00-123456789abc";
    agent(&e, id, json!({"class": "default", "state": "Running"})).await;
    wait_phase(&e, id, "Running").await;
    let specs = e.fake.specs.lock().unwrap().clone();
    let (_, named) = specs.iter().find(|(n, _)| n == id).unwrap();
    assert_eq!(
        named.hostname.as_deref(),
        Some("123456789abc"),
        "an id, shortened"
    );
}

/// Boots started mid-burst would take the CPU the new agents' first commands need.
/// A refill must not take the CPU the agents that just claimed slots need.
#[tokio::test]
async fn slots_boot_in_the_background_and_a_claim_brings_its_slot_forward() {
    let e = env().await;
    warm_class(&e, "warm", 1).await;
    until("one slot", || warm_slots(&e).len() == 1).await;
    let specs = e.fake.specs.lock().unwrap().clone();
    assert!(
        specs
            .iter()
            .all(|(n, s)| !n.starts_with("warm-") || s.background)
    );

    agent(&e, "a", json!({"class": "warm", "state": "Running"})).await;
    wait_phase(&e, "a", "Running").await;
    let uid = uid_of(&e, "a").await;
    assert_eq!(*e.fake.foregrounded.lock().unwrap(), vec![uid]);

    agent(&e, "b", json!({"class": "default", "state": "Running"})).await;
    wait_phase(&e, "b", "Running").await;
    let specs = e.fake.specs.lock().unwrap().clone();
    assert!(
        !specs.iter().find(|(n, _)| n == "b").unwrap().1.background,
        "an agent's own boot"
    );
}

#[tokio::test]
async fn a_burst_refills_its_pool_once_its_claims_pause() {
    let e = env().await;
    warm_class(&e, "warm", 3).await;
    until("three slots", || warm_slots(&e).len() == 3).await;

    agent(&e, "a", json!({"class": "warm", "state": "Running"})).await;
    agent(&e, "b", json!({"class": "warm", "state": "Running"})).await;
    tokio::time::sleep(TEST_WARM_QUIET / 2).await;
    assert_eq!(warm_slots(&e).len(), 3, "no boot while claims arrive");
    until("the pool refilled", || warm_slots(&e).len() == 5).await;
}

#[tokio::test]
async fn claims_that_never_pause_still_refill_their_pool() {
    let e = env().await;
    warm_class(&e, "warm", 16).await;
    until("sixteen slots", || warm_slots(&e).len() == 16).await;

    // A claim every half quiet period for seven quiet periods: past the four a refill waits.
    let mut refilled = false;
    for i in 0..15 {
        agent(
            &e,
            &format!("a{i}"),
            json!({"class": "warm", "state": "Running"}),
        )
        .await;
        refilled |= warm_slots(&e).len() > 16;
        tokio::time::sleep(TEST_WARM_QUIET / 2).await;
    }
    assert!(refilled, "a refill boots before the claims stop");
}

#[tokio::test]
async fn agents_that_set_boot_time_settings_boot_their_own_sandbox() {
    let e = env().await;
    warm_class(&e, "warm", 1).await;
    until("one slot", || warm_slots(&e).len() == 1).await;
    agent(
        &e,
        "b",
        json!({"class": "warm", "state": "Running", "resources": {"cpu": "1"}}),
    )
    .await;
    wait_phase(&e, "b", "Running").await;
    assert!(e.fake.created.lock().unwrap().contains(&"b".to_string()));
    assert_eq!(warm_slots(&e).len(), 1, "the slot is still there");
}

#[tokio::test]
async fn shrinking_a_pool_stops_its_extra_slots() {
    let e = env().await;
    warm_class(&e, "warm", 2).await;
    until("two slots", || warm_slots(&e).len() == 2).await;
    warm_class(&e, "warm", 0).await;
    until("both stopped", || e.fake.stopped.lock().unwrap().len() == 2).await;
}

#[tokio::test]
async fn a_slot_promised_to_an_agent_deleted_before_it_started_is_stopped() {
    let e = env().await;
    warm_class(&e, "warm", 1).await;
    until("one slot", || warm_slots(&e).len() == 1).await;
    // No state: the agent waits for its first call, holding the slot.
    agent(&e, "c", json!({"class": "warm"})).await;
    let uid = uid_of(&e, "c").await;
    assert!(
        e.fake.deaths.lock().unwrap().contains_key(&uid),
        "the agent was given the slot's uid"
    );
    let (code, _) = call(&e, "DELETE", &format!("{A}/c"), None).await;
    assert!(code.is_success());
    until("its slot stopped", || {
        e.fake.stopped.lock().unwrap().contains(&uid)
    })
    .await;
    until("the pool refilled", || warm_slots(&e).len() == 2).await;
}

#[tokio::test]
async fn an_agent_created_suspended_never_takes_a_slot() {
    // A fork or restore is created asleep and given its snapshot: it must restore, not claim.
    let e = env().await;
    warm_class(&e, "warm", 1).await;
    until("one slot", || warm_slots(&e).len() == 1).await;
    agent(&e, "s", json!({"class": "warm", "state": "Suspended"})).await;
    let uid = uid_of(&e, "s").await;
    assert!(
        !e.fake.deaths.lock().unwrap().contains_key(&uid),
        "no slot's uid"
    );
    assert_eq!(warm_slots(&e).len(), 1, "the slot is still free");
}

#[tokio::test]
async fn suspending_an_agent_before_it_started_frees_its_slot() {
    let e = env().await;
    warm_class(&e, "warm", 1).await;
    until("one slot", || warm_slots(&e).len() == 1).await;
    agent(&e, "p", json!({"class": "warm"})).await;
    let uid = uid_of(&e, "p").await;
    assert!(
        e.fake.deaths.lock().unwrap().contains_key(&uid),
        "promised a slot"
    );
    agent(&e, "p", json!({"class": "warm", "state": "Suspended"})).await;
    until("its slot stopped", || {
        e.fake.stopped.lock().unwrap().contains(&uid)
    })
    .await;
    until("the pool refilled", || warm_slots(&e).len() == 2).await;
}

#[tokio::test]
async fn a_slot_whose_sandbox_died_is_not_handed_out() {
    let e = env().await;
    warm_class(&e, "warm", 1).await;
    until("one slot", || warm_slots(&e).len() == 1).await;
    let slot_uid = e
        .fake
        .deaths
        .lock()
        .unwrap()
        .keys()
        .next()
        .cloned()
        .unwrap();
    e.fake.kill(&slot_uid, false);
    agent(&e, "d", json!({"class": "warm", "state": "Running"})).await;
    wait_phase(&e, "d", "Running").await;
    assert!(
        e.fake.created.lock().unwrap().contains(&"d".to_string()),
        "the agent booted its own sandbox instead of a dead slot"
    );
}

async fn image_env() -> Env {
    let e = env_with(
        Fake {
            can_image: true,
            ..Default::default()
        },
        owner("me"),
        Duration::from_secs(600),
    )
    .await;
    cache_image(&e.state.path().join("images"), ROOT_IMAGE, "sha256:root");
    e
}

async fn class_spec(e: &Env, name: &str, spec: Value) {
    let (code, body) = put(e, &format!("/apis/basera.dev/v1alpha1/agentclasses/{name}"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass", "metadata": {"name": name}, "spec": spec})).await;
    assert!(code.is_success(), "{body}");
}

/// A node whose images come from a registry that never answers, `app:1` already cached.
async fn offline_registry_env(fake: Fake) -> Env {
    let images = basera_image::ImagePolicy {
        registries: vec!["unresolvable.invalid".into()],
        ..Default::default()
    };
    let keep = Keeping {
        images: Some(images),
        ..Default::default()
    };
    let e = env_build(
        fake,
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        None,
        keep,
    )
    .await;
    cache_image(&e.state.path().join("images"), OFFLINE_IMAGE, "sha256:app");
    e
}

const OFFLINE_IMAGE: &str = "unresolvable.invalid/app:1";

#[tokio::test]
async fn the_pull_policy_comes_from_the_agent_else_its_class() {
    let e = offline_registry_env(Fake {
        can_image: true,
        ..Default::default()
    })
    .await;
    class_spec(
        &e,
        "always",
        json!({"runtimeClass": "fake", "image": OFFLINE_IMAGE, "imagePullPolicy": "Always"}),
    )
    .await;
    agent(&e, "a", json!({"class": "always"})).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::BAD_GATEWAY, "{out}");
    assert_eq!(out["code"], "image_pull_failed", "{out}");
    agent(
        &e,
        "b",
        json!({"class": "always", "imagePullPolicy": "Never"}),
    )
    .await;
    let (code, out) = tool(&e, "b", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "the cache serves Never: {out}");

    agent(
        &e,
        "c",
        json!({"class": "default", "image": "unresolvable.invalid/other:1", "imagePullPolicy": "Never"}),
    )
    .await;
    let (code, out) = tool(&e, "c", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::CONFLICT, "{out}");
    assert_eq!(out["code"], "image_not_present", "{out}");
    assert!(out["message"].as_str().unwrap().contains("Never"), "{out}");

    let (code, out) = put(&e, &format!("{A}/d"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "d"}, "spec": {"class": "default", "imagePullPolicy": "Sometimes"}})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");
}

/// A memory checkpoint comes back on the image it was taken over, without the registry; only a
/// fresh start after a failed restore asks it.
#[tokio::test]
async fn a_memory_resume_under_always_keeps_the_cached_image() {
    let e = offline_registry_env(Fake {
        can_image: true,
        can_checkpoint: true,
        ..Default::default()
    })
    .await;
    let spec = |state: &str, policy: &str| json!({"class": "default", "image": OFFLINE_IMAGE, "state": state, "imagePullPolicy": policy});
    agent(&e, "a", spec("Running", "IfNotPresent")).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    for (restore_fails, phase_after) in [(false, "Running"), (true, "Failed")] {
        agent(&e, "a", spec("Suspended", "Always")).await;
        wait_phase(&e, "a", "Suspended").await;
        e.fake
            .fail_restore
            .store(restore_fails, std::sync::atomic::Ordering::SeqCst);
        agent(&e, "a", spec("Running", "Always")).await;
        let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
        wait_phase(&e, "a", phase_after).await;
        if restore_fails {
            assert_eq!(code, StatusCode::BAD_GATEWAY, "{out}");
            assert_eq!(out["code"], "image_pull_failed", "{out}");
        } else {
            assert_eq!(code, StatusCode::OK, "{out}");
            assert_eq!(e.fake.restored.lock().unwrap().as_slice(), ["a"]);
        }
    }
}

#[tokio::test]
async fn an_agent_pulling_unlike_its_class_boots_its_own() {
    let e = image_env().await;
    class_spec(
        &e,
        "img",
        json!({"runtimeClass": "fake", "warmPool": 1, "image": ROOT_IMAGE}),
    )
    .await;
    until("one slot", || warm_slots(&e).len() == 1).await;
    agent(
        &e,
        "own",
        json!({"class": "img", "imagePullPolicy": "Never"}),
    )
    .await;
    let (code, out) = tool(&e, "own", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert!(
        e.fake.created.lock().unwrap().contains(&"own".to_string()),
        "booted its own"
    );
    agent(
        &e,
        "slot",
        json!({"class": "img", "imagePullPolicy": "IfNotPresent"}),
    )
    .await;
    let (code, out) = tool(&e, "slot", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert!(
        !e.fake.created.lock().unwrap().contains(&"slot".to_string()),
        "the class's own policy takes the slot"
    );
}

/// A platform that creates every agent with the full spec its class already says.
#[tokio::test]
async fn a_root_class_keeps_a_pool_that_agents_repeating_it_claim() {
    let e = image_env().await;
    let shape = json!({"image": ROOT_IMAGE, "root": true, "policy": {"net": []}, "resources": {"memory": "512Mi"}});
    let mut spec = shape.clone();
    spec["runtimeClass"] = json!("fake");
    spec["warmPool"] = json!(1);
    class_spec(&e, "box", spec).await;
    until("one slot", || warm_slots(&e).len() == 1).await;

    let mut a = shape;
    a["class"] = json!("box");
    a["state"] = json!("Running");
    a["idleTimeout"] = json!("off");
    agent(&e, "a", a).await;
    wait_phase(&e, "a", "Running").await;
    let uid = uid_of(&e, "a").await;
    assert!(
        !e.fake.created.lock().unwrap().contains(&"a".to_string()),
        "the agent took the slot"
    );
    assert!(e.fake.deaths.lock().unwrap().contains_key(&uid));
}

#[tokio::test]
async fn a_pool_placed_off_this_node_boots_no_slot() {
    let e = env().await;
    class_spec(
        &e,
        "gpu",
        json!({"runtimeClass": "fake", "warmPool": 1, "placement": {"selector": {"accel": "gpu"}}}),
    )
    .await;
    warm_class(&e, "here", 1).await;
    until("the placeable pool's slot", || warm_slots(&e).len() == 1).await;
    tokio::time::sleep(TEST_WARM_QUIET * 4).await;
    assert_eq!(
        warm_slots(&e).len(),
        1,
        "none for the class placed elsewhere"
    );
}

#[tokio::test]
async fn a_stopped_slot_leaves_nothing_on_disk() {
    let e = image_env().await;
    class_spec(
        &e,
        "img",
        json!({"runtimeClass": "fake", "warmPool": 1, "image": ROOT_IMAGE}),
    )
    .await;
    until("one slot", || warm_slots(&e).len() == 1).await;
    let overlays = e.state.path().join("overlays/me");
    assert_eq!(std::fs::read_dir(&overlays).unwrap().count(), 1);
    warm_class(&e, "img", 0).await;
    until("stopped", || e.fake.stopped.lock().unwrap().len() == 1).await;
    until("its overlay gone", || {
        std::fs::read_dir(&overlays).unwrap().count() == 0
    })
    .await;
}

#[tokio::test]
async fn a_full_node_gives_up_as_many_warm_slots_as_an_agent_needs() {
    // 1 GiB, of which six idle slots hold 768 MiB: an agent of its own size needs two of them.
    let cap = crate::agents::Capacity {
        cpu_millis: 4000,
        memory_bytes: 1 << 30,
        cpu_overcommit: 1.0,
        default_cpu_millis: 100,
        default_memory_bytes: 128 << 20,
    };
    let e = env_full(
        Fake::default(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        Some(cap),
    )
    .await;
    warm_class(&e, "warm", 6).await;
    until("six slots", || warm_slots(&e).len() == 6).await;
    agent(
        &e,
        "big",
        json!({"class": "warm", "state": "Running", "resources": {"memory": "512Mi"}}),
    )
    .await;
    wait_phase(&e, "big", "Running").await;
    assert!(e.fake.created.lock().unwrap().contains(&"big".to_string()));
    assert!(
        e.fake.stopped.lock().unwrap().len() >= 2,
        "two slots made room"
    );
}

#[tokio::test]
async fn an_agent_waits_for_a_booting_warm_slot_instead_of_failing() {
    // 512 MiB holds four 128 MiB agents: two claimed slots and two refills still booting.
    let cap = crate::agents::Capacity {
        cpu_millis: 4000,
        memory_bytes: 512 << 20,
        cpu_overcommit: 1.0,
        default_cpu_millis: 100,
        default_memory_bytes: 128 << 20,
    };
    let e = env_full(
        Fake::default(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        Some(cap),
    )
    .await;
    warm_class(&e, "warm", 2).await;
    until("two slots", || warm_slots(&e).len() == 2).await;
    e.fake
        .hold_warm
        .store(true, std::sync::atomic::Ordering::SeqCst);
    for n in ["a", "b"] {
        agent(&e, n, json!({"class": "warm", "state": "Running"})).await;
        wait_phase(&e, n, "Running").await;
    }
    until("two refills booting", || warm_slots(&e).len() == 4).await;

    agent(&e, "x", json!({"class": "warm", "state": "Running"})).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    e.fake
        .hold_warm
        .store(false, std::sync::atomic::Ordering::SeqCst);
    wait_phase(&e, "x", "Running").await;
    assert!(e.fake.created.lock().unwrap().contains(&"x".to_string()));
}

#[tokio::test]
async fn a_checkpoint_that_wont_restore_starts_over_its_files_and_says_so() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "notes.txt", "v1").await;
    let suspended = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "a"}, "spec": {"class": "default", "state": "Suspended"}});
    put(&e, &format!("{A}/a"), suspended).await;
    wait_phase(&e, "a", "Suspended").await;
    e.fake
        .fail_restore
        .store(true, std::sync::atomic::Ordering::SeqCst);
    agent(&e, "a", json!({"class": "default"})).await;

    assert_eq!(
        read(&e, "a", "notes.txt").await,
        "v1",
        "its files came back"
    );
    assert_eq!(
        e.fake.created.lock().unwrap().len(),
        2,
        "a fresh sandbox, not the checkpoint"
    );
    assert!(
        journal_types(&e, "a")
            .await
            .contains(&"restore_failed".to_string()),
        "the loss of its processes is on record"
    );
}

// ---- Encrypted snapshots (RFC-0008). ----

fn keys(byte: u8) -> basera_snapshot::Keyring {
    basera_snapshot::Keyring {
        current: Some(basera_snapshot::Key::from_file_contents(&[byte; 32]).unwrap()),
        ..Default::default()
    }
}

async fn env_encrypting(
    store: &basera_snapshot::LocalStore,
    keys: Option<basera_snapshot::Keyring>,
) -> Env {
    env_build(
        Fake::default(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        None,
        Keeping {
            snapshots: Some(Arc::new(store.clone())),
            snapshot_keys: keys,
            ..Default::default()
        },
    )
    .await
}

/// Every object in a local store under `prefix`, as stored.
async fn stored(
    store: &basera_snapshot::LocalStore,
    dir: &std::path::Path,
    prefix: &str,
) -> Vec<Vec<u8>> {
    store
        .list(prefix)
        .await
        .unwrap()
        .unwrap()
        .iter()
        .map(|r| std::fs::read(dir.join(r.0.strip_prefix("local:").unwrap())).unwrap())
        .collect()
}

#[tokio::test]
async fn suspend_snapshots_are_encrypted_and_restore_only_with_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let store = basera_snapshot::LocalStore::new(dir.path());
    let old = env_encrypting(&store, Some(keys(7))).await;
    agent(&old, "a", json!({"class": "default"})).await;
    write(&old, "a", "notes.txt", "kept-in-the-dark").await;
    saved(&old, "a", "default").await;
    drop(old);
    let objects = stored(&store, dir.path(), "tenants/").await;
    assert_eq!(objects.len(), 1);
    assert_eq!(&objects[0][..4], b"BSN1");
    assert!(!objects[0].windows(16).any(|w| w == b"kept-in-the-dark"));

    let keyless = env_encrypting(&store, None).await;
    let (code, out) = call(
        &keyless,
        "POST",
        "/snapshots/restore",
        Some(json!({"all": true})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["restored"], json!([]), "{out}");
    assert!(
        out["skipped"][0]["reason"]
            .as_str()
            .unwrap()
            .contains("secret_key_file"),
        "{out}"
    );

    let new = env_encrypting(&store, Some(keys(7))).await;
    let (code, out) = call(
        &new,
        "POST",
        "/snapshots/restore",
        Some(json!({"all": true})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["restored"], json!(["me/a"]), "{out}");
    agent(&new, "a", json!({"class": "default", "state": "Running"})).await;
    assert_eq!(read(&new, "a", "notes.txt").await, "kept-in-the-dark");
}

#[tokio::test]
async fn encrypted_named_snapshots_roll_back_and_fork() {
    let dir = tempfile::tempdir().unwrap();
    let store = basera_snapshot::LocalStore::new(dir.path());
    let e = env_encrypting(&store, Some(keys(7))).await;
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "notes.txt", "v1").await;
    let (code, out) = snapshot(&e, "a", "s1").await;
    assert_eq!(code, StatusCode::CREATED, "{out}");
    let uid = uid_of(&e, "a").await;
    let objects = stored(&store, dir.path(), &format!("named/me/{uid}/")).await;
    assert_eq!(&objects[0][..4], b"BSN1");

    write(&e, "a", "notes.txt", "v2").await;
    let (code, out) = call(
        &e,
        "POST",
        &format!("{A}/a/rollback"),
        Some(json!({"snapshot": "s1"})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(read(&e, "a", "notes.txt").await, "v1");

    // A fork opens its source's snapshot, which is encrypted for the source.
    agent(
        &e,
        "b",
        json!({"class": "default", "from": {"agent": "a", "snapshot": "s1"}}),
    )
    .await;
    assert_eq!(phase(&e, "b").await, "Suspended");
    assert_eq!(read(&e, "b", "notes.txt").await, "v1");
}

#[tokio::test]
async fn a_chunk_opens_a_snapshot_as_its_cluster_agent_or_a_forks_source() {
    let e = env_build(
        Fake::default(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        None,
        Keeping {
            router: Some("http://127.0.0.1:9".into()),
            snapshot_keys: Some(keys(7)),
            ..Default::default()
        },
    )
    .await;
    let (code, out) = put(&e, &format!("{A}/b"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "b", "labels": {crate::agents::UID_LABEL: "cluster-b"}}, "spec": {"class": "default", "state": "Suspended"}})).await;
    assert!(code.is_success(), "{out}");
    let src = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(src.path().join("ws")).unwrap();
    std::fs::write(src.path().join("ws/notes.txt"), "sealed").unwrap();
    let sealed_for = |bound_to: &str| {
        let tar = src.path().join("snap.tar");
        basera_snapshot::pack_sealed(
            &[("workspace", &src.path().join("ws"))],
            &tar,
            Some((&keys(7), bound_to)),
        )
        .unwrap();
        std::fs::read(&tar).unwrap()
    };
    let secret = "k".repeat(40);
    let restore = async |body: Value| {
        tower::ServiceExt::oneshot(
            cluster_app(&e, &secret, None),
            restore_req(Some(&secret), "me", body),
        )
        .await
        .unwrap()
        .status()
    };

    let own = serve_snapshot(sealed_for("me/cluster-b")).await;
    assert_eq!(
        restore(json!({"snapshot": "s", "url": own})).await,
        StatusCode::OK,
        "opened as the cluster agent, not the chunk's local uid"
    );
    let fork = serve_snapshot(sealed_for("me/cluster-src")).await;
    assert_eq!(
        restore(json!({"snapshot": "s", "url": fork})).await,
        StatusCode::UNPROCESSABLE_ENTITY,
        "another agent's snapshot"
    );
    assert_eq!(
        restore(json!({"snapshot": "s", "url": fork, "forked_from": "src/s1", "forked_from_uid": "cluster-src"})).await,
        StatusCode::OK
    );
    let uid = uid_of(&e, "b").await;
    let file = e
        .state
        .path()
        .join("workspaces/me")
        .join(uid)
        .join("notes.txt");
    assert_eq!(std::fs::read_to_string(file).unwrap(), "sealed");

    // The router records that b's snapshot is sealed, so a fork of it sends b's uid.
    let (url, held) = serve_bucket().await;
    let resp = tower::ServiceExt::oneshot(
        cluster_app(&e, &secret, None),
        routed(
            &secret,
            "/cluster/v1/agents/b/snapshots",
            json!({"snapshot": "s2", "url": url}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let out: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(out["sealed"], true);
    assert_eq!(&held.lock().unwrap()[..4], b"BSN1");
}

/// `n` devices of `example.com/accel`, each attached as one environment variable.
#[derive(Debug)]
struct FakeAccelerator(usize);

impl Accelerator for FakeAccelerator {
    fn class(&self) -> &str {
        ACCEL
    }
    fn discover(&self) -> Result<Vec<Device>, String> {
        Ok((0..self.0)
            .map(|i| Device {
                id: i.to_string(),
                model: Some("Model-X".into()),
                edits: basera_platform::cdi::ContainerEdits {
                    env: vec![format!("ACCEL_{i}=1")],
                    ..Default::default()
                },
                ..Default::default()
            })
            .collect())
    }
    fn driver_version(&self) -> Result<String, String> {
        Ok("1.0".into())
    }
    fn supports(&self, _: &std::path::Path, _: &str) -> Result<(), String> {
        Ok(())
    }
    fn attach(&self, _: &[Device], _: &mut Value, _: &mut Vec<String>) -> Result<(), String> {
        Ok(())
    }
    fn stamp(&self, _: &[Device]) -> basera_platform::accelerator::Stamp {
        basera_platform::accelerator::Stamp {
            driver: "1.0".into(),
            model: "Model-X".into(),
        }
    }
}

const ACCEL: &str = "example.com/accel";

/// A daemon with `n` devices, on a runtime that attaches them unless `fake` says otherwise.
async fn env_devices(fake: Fake, n: usize) -> (Env, Arc<Inventory>) {
    let inv = Arc::new(Inventory::probe(
        vec![Arc::new(FakeAccelerator(n))],
        &["runsc".into()],
        None,
    ));
    let e = env_build(
        fake,
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        None,
        Keeping {
            accelerators: Some(inv.clone()),
            ..Default::default()
        },
    )
    .await;
    (e, inv)
}

fn accelerated() -> Fake {
    Fake {
        can_accelerate: true,
        can_checkpoint: true,
        ..Default::default()
    }
}

fn with_devices(n: u32) -> Value {
    json!({"class": "default", "resources": {"accelerators": {ACCEL: n}}})
}

fn used(inv: &Inventory) -> usize {
    inv.status().first().map_or(0, |c| c.used)
}

#[tokio::test]
async fn an_agent_gets_the_devices_it_asks_for_and_holds_them_alone() {
    let (e, inv) = env_devices(accelerated(), 1).await;
    agent(&e, "a", with_devices(1)).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    let spec = e
        .fake
        .specs
        .lock()
        .unwrap()
        .iter()
        .find(|(n, _)| n == "a")
        .map(|(_, s)| s.clone())
        .unwrap();
    assert_eq!(
        spec.accelerators[ACCEL],
        ["0"],
        "the sandbox is given its device"
    );
    let (_, got) = call(&e, "GET", &format!("{A}/a"), None).await;
    assert_eq!(got["status"]["accelerators"], json!({ACCEL: ["0"]}));
    assert_eq!(
        got["status"]["resources"]["applied"]["accelerators"],
        json!({ACCEL: 1})
    );
    assert_eq!(used(&inv), 1);
    let cap = e.mgr.capacity("n1");
    assert_eq!((cap.accelerators[0].free, cap.accelerators[0].used), (0, 1));

    let (code, out) = put(
        &e,
        &format!("{A}/b"),
        json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "b"}, "spec": with_devices(1)}),
    )
    .await;
    assert_eq!(code, StatusCode::CONFLICT, "{out}");
    assert_eq!(out["code"], "accelerators_unavailable");
    assert!(
        out["message"]
            .as_str()
            .unwrap()
            .contains("0 of this host's 1"),
        "{out}"
    );
    assert_eq!(
        call(&e, "GET", &format!("{A}/b"), None).await.0,
        StatusCode::NOT_FOUND,
        "nothing created"
    );

    call(&e, "DELETE", &format!("{A}/a"), None).await;
    until("a's device is released", || used(&inv) == 0).await;
    agent(&e, "b", with_devices(1)).await;
    let (code, out) = tool(&e, "b", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(inv.held(&uid_of(&e, "b").await)[ACCEL], ["0"]);
}

#[tokio::test]
async fn devices_no_one_here_can_give_are_refused_with_the_reason() {
    let (e, _) = env_devices(accelerated(), 2).await;
    let create = |spec: Value| {
        let e = &e;
        async move {
            put(e, &format!("{A}/x"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "x"}, "spec": spec})).await
        }
    };
    let (code, out) = create(with_devices(3)).await;
    assert_eq!(code, StatusCode::CONFLICT, "{out}");
    assert!(out["message"].as_str().unwrap().contains("has 2"), "{out}");
    let (code, out) =
        create(json!({"class": "default", "resources": {"accelerators": {"other.com/tpu": 1}}}))
            .await;
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::CONFLICT, Some("accelerators_unavailable"))
    );
    assert!(
        out["message"]
            .as_str()
            .unwrap()
            .contains("no other.com/tpu"),
        "{out}"
    );
    let (code, out) =
        create(json!({"class": "default", "resources": {"accelerators": {ACCEL: 0}}})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");
    let (code, out) =
        create(json!({"class": "default", "resources": {"accelerators": {"gpu": 1}}})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");

    let (plain, _) = env_devices(Fake::default(), 2).await;
    let (code, out) = put(&plain, &format!("{A}/x"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "x"}, "spec": with_devices(1)})).await;
    assert_eq!(code, StatusCode::CONFLICT, "{out}");
    assert!(
        out["message"]
            .as_str()
            .unwrap()
            .contains("can't attach accelerators"),
        "{out}"
    );
}

#[tokio::test]
async fn an_agent_of_a_class_with_devices_gets_them_and_never_a_warm_slot() {
    let (e, inv) = env_devices(accelerated(), 1).await;
    class_spec(
        &e,
        "gpu",
        json!({"runtimeClass": "fake", "warmPool": 2, "resources": {"accelerators": {ACCEL: 1}}}),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(
        warm_slots(&e).is_empty(),
        "a slot can't be given devices later"
    );
    agent(&e, "a", json!({"class": "gpu"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(used(&inv), 1);
}

#[tokio::test]
async fn suspending_keeps_only_files_and_frees_the_devices() {
    let (e, inv) = env_devices(accelerated(), 1).await;
    agent(&e, "a", with_devices(1)).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(used(&inv), 1);
    agent(&e, "a", json!({"class": "default", "state": "Suspended", "resources": {"accelerators": {ACCEL: 1}}})).await;
    wait_phase(&e, "a", "Suspended").await;
    assert_eq!(used(&inv), 0, "suspend releases them");
    let (_, got) = call(&e, "GET", &format!("{A}/a"), None).await;
    assert!(
        got["status"]["snapshot"].is_null(),
        "no memory checkpoint: {got}"
    );
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let suspended = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|x| x["type"] == "lifecycle" && x["payload"]["phase"] == "Suspended")
        .cloned()
        .unwrap();
    assert_eq!(suspended["payload"]["kept"], "files");
    assert!(
        suspended["payload"]["note"]
            .as_str()
            .unwrap()
            .contains("files only"),
        "{suspended}"
    );
    agent(&e, "a", with_devices(1)).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(used(&inv), 1, "a resume takes a device again");
    assert!(e.fake.restored.lock().unwrap().is_empty(), "started cold");
}

#[tokio::test]
async fn a_dead_sandbox_gives_its_devices_back() {
    let (e, inv) = env_devices(accelerated(), 1).await;
    agent(&e, "a", with_devices(1)).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    let uid = uid_of(&e, "a").await;
    e.fake.kill(&uid, false);
    wait_phase(&e, "a", "Failed").await;
    until("released", || used(&inv) == 0).await;
    let (code, _) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "restarted on demand, with its device");
    assert_eq!(used(&inv), 1);
}

#[tokio::test]
async fn a_memory_checkpoint_is_not_restored_onto_devices() {
    let (e, inv) = env_devices(accelerated(), 1).await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    agent(&e, "a", json!({"class": "default", "state": "Suspended"})).await;
    wait_phase(&e, "a", "Suspended").await;
    let (_, got) = call(&e, "GET", &format!("{A}/a"), None).await;
    assert!(
        got["status"]["snapshot"].is_string(),
        "suspended with memory: {got}"
    );
    agent(&e, "a", with_devices(1)).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert!(
        e.fake.restored.lock().unwrap().is_empty(),
        "started fresh over its files"
    );
    assert!(
        journal_types(&e, "a")
            .await
            .iter()
            .any(|t| t == "restore_failed")
    );
    assert_eq!(used(&inv), 1);
}

#[tokio::test]
async fn devices_are_metrics_by_class_and_state() {
    let (e, _) = env_devices(accelerated(), 2).await;
    agent(&e, "a", with_devices(1)).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    let req = Request::builder()
        .uri("/metrics")
        .body(Body::empty())
        .unwrap();
    let resp = e.app.clone().oneshot(req).await.unwrap();
    let text = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    for want in [
        r#"basera_accelerators{class="example.com/accel",state="free"} 1"#,
        r#"basera_accelerators{class="example.com/accel",state="used"} 1"#,
        r#"basera_accelerators{class="example.com/accel",state="unavailable"} 0"#,
    ] {
        assert!(text.contains(want), "{want} in {text}");
    }
}

#[tokio::test]
async fn devices_stay_held_while_a_sandbox_may_still_run() {
    use std::sync::atomic::Ordering::SeqCst;
    let (e, inv) = env_devices(accelerated(), 1).await;
    agent(&e, "a", with_devices(1)).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    let uid = uid_of(&e, "a").await;
    e.fake.fail_stop.store(true, SeqCst);
    agent(&e, "a", json!({"class": "default", "state": "Suspended", "resources": {"accelerators": {ACCEL: 1}}})).await;
    wait_phase(&e, "a", "Suspended").await;
    assert_eq!(
        inv.held(&uid)[ACCEL],
        ["0"],
        "its sandbox may still have the device"
    );
    let (code, out) = put(&e, &format!("{A}/b"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "b"}, "spec": with_devices(1)})).await;
    assert_eq!(code, StatusCode::CONFLICT, "{out}");

    e.fake.fail_create.store(true, SeqCst);
    agent(&e, "a", with_devices(1)).await;
    let (code, _) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_ne!(code, StatusCode::OK, "the start fails");
    assert_eq!(
        inv.held(&uid)[ACCEL],
        ["0"],
        "a failed start keeps the earlier hold"
    );

    e.fake.fail_create.store(false, SeqCst);
    e.fake.fail_stop.store(false, SeqCst);
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    call(&e, "DELETE", &format!("{A}/a"), None).await;
    until("released once stopped", || used(&inv) == 0).await;
}

#[tokio::test]
async fn a_tenant_quota_caps_the_devices_its_agents_hold() {
    let (e, inv) = env_devices(accelerated(), 2).await;
    let q = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Quota", "metadata": {"name": "default"}, "spec": {"maxAccelerators": {ACCEL: 1}}});
    let (code, out) = put(&e, "/apis/basera.dev/v1alpha1/quotas/default", q).await;
    assert!(code.is_success(), "{out}");
    agent(&e, "a", with_devices(1)).await;
    assert_eq!(
        tool(&e, "a", "exec", json!({"program": "echo"})).await.0,
        StatusCode::OK
    );
    agent(&e, "b", with_devices(1)).await;
    let (code, out) = tool(&e, "b", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::TOO_MANY_REQUESTS, "{out}");
    assert_eq!(out["code"], "quota_exceeded");
    assert_eq!(used(&inv), 1, "the second device stays free");
}

// ---- displays ----

fn display_fake() -> Fake {
    Fake {
        can_display: true,
        ..Default::default()
    }
}

async fn class_with(e: &Env, name: &str, spec: Value) -> (StatusCode, Value) {
    put(e, &format!("/apis/basera.dev/v1alpha1/agentclasses/{name}"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass", "metadata": {"name": name}, "spec": spec})).await
}

/// The response's status, content type and raw body.
async fn call_raw(e: &Env, uri: &str) -> (StatusCode, String, Vec<u8>) {
    let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
    let resp = e.app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let ctype = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, ctype, bytes.to_vec())
}

#[tokio::test]
async fn an_agent_with_a_display_is_seen_and_driven() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    let (code, body) = class_with(
        &e,
        "desk",
        json!({"runtimeClass": "fake", "display": {"width": 1024, "height": 768}}),
    )
    .await;
    assert!(code.is_success(), "{body}");
    agent(
        &e,
        "a",
        json!({"class": "desk", "env": [{"name": "DISPLAY", "value": ":7"}]}),
    )
    .await;

    let (code, s) = call(&e, "GET", &format!("{A}/a/display"), None).await;
    assert_eq!(code, StatusCode::OK, "{s}");
    assert_eq!(
        (s["enabled"].clone(), s["ready"].clone(), s["width"].clone()),
        (json!(true), json!(true), json!(1024))
    );
    let spec = e.fake.specs.lock().unwrap().last().unwrap().1.clone();
    assert_eq!(
        spec.display.map(|d| d.height),
        Some(768),
        "the class's display"
    );

    // `DISPLAY=:1` comes first, so the agent's own value wins.
    let (_, out) = tool(&e, "a", "exec", json!({"program": "env"})).await;
    let env = out["stdout"].as_str().unwrap();
    let (one, seven) = (
        env.find("DISPLAY=:1").unwrap(),
        env.find("DISPLAY=:7").unwrap(),
    );
    assert!(one < seven, "{env}");

    let (code, ctype, png) = call_raw(&e, &format!("{A}/a/display/screenshot")).await;
    assert_eq!((code, ctype.as_str()), (StatusCode::OK, "image/png"));
    assert!(png.starts_with(b"\x89PNG"));
    let (_, ctype, _) = call_raw(
        &e,
        &format!("{A}/a/display/screenshot?format=jpeg&quality=60"),
    )
    .await;
    assert_eq!(ctype, "image/jpeg");
    assert!(matches!(
        e.fake.display_ops.lock().unwrap().last(),
        Some(basera_api::display::Op::Screenshot {
            quality: Some(60),
            ..
        })
    ));

    let (code, r) = call(
        &e,
        "POST",
        &format!("{A}/a/display/actions"),
        Some(json!({"actions": [
            {"type": "click", "x": 10, "y": 20},
            {"type": "type", "text": "hunter2"},
            {"type": "key", "keys": "Return"},
            {"type": "screenshot"},
        ]})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{r}");
    assert_eq!(r["results"].as_array().unwrap().len(), 4);
    assert_eq!(r["image"]["width"], 1024);

    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let entry = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|ev| ev["type"] == "display_actions")
        .cloned()
        .unwrap();
    assert_eq!(
        entry["payload"]["actions"],
        json!({"click": 1, "type": 1, "key": 1, "screenshot": 1})
    );
    let text = evs.to_string();
    assert!(
        !text.contains("hunter2") && !text.contains("Return"),
        "{text}"
    );
}

/// A PNG's width and height, from its header.
fn screen_token(t: &str) -> bool {
    t.len() == 16
        && t.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn png_size(b: &[u8]) -> (u32, u32) {
    let n = |r: std::ops::Range<usize>| u32::from_be_bytes(b[r].try_into().unwrap());
    (n(16..20), n(20..24))
}

#[tokio::test]
async fn screenshots_are_shaped_for_a_model_and_clicks_mapped_back() {
    use base64::Engine;
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default", "display": {}})).await;
    let shot = |q: &str| format!("{A}/a/display/screenshot{q}");
    let get = |uri: String, tag: Option<&str>| {
        let mut b = Request::builder().uri(uri);
        if let Some(t) = tag {
            b = b.header("if-none-match", t);
        }
        b.body(Body::empty()).unwrap()
    };

    // Scaled to fit XGA, with the scale and the screen's token beside it.
    let resp = e
        .app
        .clone()
        .oneshot(get(shot("?scale_to=xga"), None))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let h = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(png_size(&bytes), (1024, 576));
    assert_eq!(h["basera-display-scale"], "1.25");
    let etag = h["etag"].to_str().unwrap().to_owned();
    assert!(screen_token(etag.trim_matches('"')), "{etag}");

    assert!(!h.contains_key("basera-display-region"), "the whole screen");
    let resp = e
        .app
        .clone()
        .oneshot(get(shot("?region=10,20,100,50"), None))
        .await
        .unwrap();
    assert_eq!(resp.headers()["basera-display-region"], "10,20,100,50");
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(png_size(&bytes), (100, 50));
    for bad in ["?region=1200,0,100,10", "?region=4294967295,0,2,1"] {
        let (code, _, body) = call_raw(&e, &shot(bad)).await;
        let body = String::from_utf8_lossy(&body);
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{bad}: {body}");
    }

    // A screen that hasn't changed since its token is 304, with no image; a token from another
    // sandbox (a fork, a rollback) names no screen here.
    let resp = e
        .app
        .clone()
        .oneshot(get(shot(""), Some(&etag)))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_MODIFIED);
    for foreign in ["\"AAAAAAAAAAAAAAAA\"", "\"0.t1\"", "\"t1\""] {
        let resp = e
            .app
            .clone()
            .oneshot(get(shot(""), Some(foreign)))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{foreign}");
    }
    agent(&e, "b", json!({"class": "default", "display": {}})).await;
    let theirs = format!("{A}/b/display/screenshot");
    let resp = e.app.clone().oneshot(get(theirs, None)).await.unwrap();
    let theirs = resp.headers()["etag"].to_str().unwrap().to_owned();
    assert_ne!(theirs, etag, "the same controller token, another agent");
    let resp = e
        .app
        .clone()
        .oneshot(get(shot(""), Some(&theirs)))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // A click in the scaled image's pixels lands on the display's, and comes back as sent.
    let actions_uri = format!("{A}/a/display/actions");
    let act = |body: Value| call(&e, "POST", &actions_uri, Some(body));
    for (sx, sy, dx, dy) in [(512, 288, 640, 360), (5, 5, 6, 6), (1, 1, 1, 1)] {
        let (code, r) = act(json!({
            "actions": [{"type": "click", "x": sx, "y": sy}],
            "scale_to": "xga",
            "coordinate_space": "scaled",
        }))
        .await;
        assert_eq!(code, StatusCode::OK, "{r}");
        assert_eq!(
            (r["results"][0]["x"].clone(), r["results"][0]["y"].clone()),
            (json!(sx), json!(sy))
        );
        let sent = e.fake.display_ops.lock().unwrap().last().cloned();
        let Some(basera_api::display::Op::Act { actions, .. }) = sent else {
            panic!("no act sent: {sent:?}");
        };
        let basera_api::display::Action::Click { x, y, .. } = &actions[0] else {
            panic!("{actions:?}");
        };
        assert_eq!((*x, *y), (Some(dx), Some(dy)));
    }
    let (code, err) = act(json!({
        "actions": [{"type": "cursor"}, {"type": "move", "x": 1024, "y": 0}],
        "scale_to": "xga",
        "coordinate_space": "scaled",
    }))
    .await;
    assert_eq!(
        (code, err["code"].as_str(), err["index"].clone()),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            Some("out_of_bounds"),
            json!(1)
        )
    );
    let (code, _) = act(json!({"actions": [{"type": "cursor"}], "scale_to": 1})).await;
    assert_eq!(
        code,
        StatusCode::UNPROCESSABLE_ENTITY,
        "a longest edge below 64"
    );

    // Screenshots anywhere in a list, each scaled and in the format asked for.
    let (code, r) = act(json!({
        "actions": [{"type": "screenshot", "format": "jpeg"}, {"type": "cursor"}, {"type": "screenshot"}],
        "scale_to": 640,
    }))
    .await;
    assert_eq!(code, StatusCode::OK, "{r}");
    let first = &r["results"][0]["image"];
    assert_eq!(
        (first["format"].clone(), first["width"].clone()),
        (json!("jpeg"), json!(640))
    );
    let jpeg = base64::engine::general_purpose::STANDARD
        .decode(first["data"].as_str().unwrap())
        .unwrap();
    assert!(jpeg.starts_with(&[0xff, 0xd8, 0xff]));
    assert!(r["results"][1]["image"].is_null());
    assert_eq!(r["image"], r["results"][2]["image"]);

    // Window titles are the agent's programs' text: control characters go. In scaled
    // coordinates the windows are scaled too.
    let (code, w) = call(&e, "GET", &format!("{A}/a/display/windows"), None).await;
    assert_eq!(code, StatusCode::OK, "{w}");
    assert_eq!(w["windows"][0]["title"], "Doc [31m");
    let (_, r) = act(
        json!({"actions": [{"type": "windows"}], "scale_to": "xga", "coordinate_space": "scaled"}),
    )
    .await;
    assert_eq!(r["results"][0]["windows"][0]["width"], 512);

    // A changed area the controller puts outside its image is refused, not cut out.
    *e.fake.display_reply.lock().unwrap() = Some(basera_api::display::Reply {
        image: Some(basera_api::display::Image {
            format: basera_api::display::ImageFormat::Png,
            width: 1280,
            height: 720,
            data: "iVBORw0KGgoAAAANSUhEUgAABQAAAALQCAIAAADe".into(),
            token: Some("t2".into()),
            changed: Some(basera_api::display::Rect {
                x: u32::MAX,
                y: 0,
                width: 2,
                height: 1,
            }),
            scale: None,
            region: None,
            marks: None,
        }),
        ..Default::default()
    });
    let (code, _, _) = call_raw(&e, &shot("?scale_to=xga")).await;
    assert_eq!(code, StatusCode::BAD_GATEWAY);

    // Cropped to what changed: the region says where that is, the changed area is all of it.
    let png = crate::agents::display_shape::encode(
        &crate::agents::display_shape::Rgb {
            width: 1280,
            height: 720,
            px: vec![200; 1280 * 720 * 3],
        },
        basera_api::display::ImageFormat::Png,
        None,
    )
    .unwrap();
    *e.fake.display_reply.lock().unwrap() = Some(basera_api::display::Reply {
        image: Some(basera_api::display::Image {
            format: basera_api::display::ImageFormat::Png,
            width: 1280,
            height: 720,
            data: base64::engine::general_purpose::STANDARD.encode(png),
            token: Some("t2".into()),
            changed: Some(basera_api::display::Rect {
                x: 100,
                y: 50,
                width: 20,
                height: 10,
            }),
            scale: None,
            region: None,
            marks: None,
        }),
        ..Default::default()
    });
    let resp = e
        .app
        .clone()
        .oneshot(get(shot("?crop=changed"), Some(&etag)))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let h = resp.headers().clone();
    assert_eq!(h["basera-display-region"], "100,50,20,10");
    assert_eq!(h["basera-display-changed"], "0,0,20,10");
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(png_size(&bytes), (20, 10));

    // A display started by 0.6.0: a conditional screenshot is answered whole, its one
    // screenshot in `image` lands in its action's result, and protocol-2 actions say why not.
    e.fake
        .display_v1
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let resp = e
        .app
        .clone()
        .oneshot(get(shot(""), Some(&etag)))
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "a condition it can't test is dropped"
    );
    let (code, r) = act(json!({
        "actions": [{"type": "cursor"}, {"type": "screenshot", "format": "jpeg"}],
        "scale_to": "xga",
    }))
    .await;
    assert_eq!(code, StatusCode::OK, "{r}");
    assert_eq!(r["results"][1]["image"]["width"], 1024);
    assert_eq!(r["image"], r["results"][1]["image"]);
    *e.fake.display_reply.lock().unwrap() = Some(basera_api::display::Reply {
        error: Some(basera_api::display::ControllerError {
            code: "not_supported".into(),
            message: "restart the agent to update it".into(),
        }),
        ..Default::default()
    });
    let (code, err) = call(&e, "GET", &format!("{A}/a/display/windows"), None).await;
    assert_eq!(
        (code, err["code"].as_str()),
        (StatusCode::CONFLICT, Some("display_outdated"))
    );
}

#[tokio::test]
async fn display_calls_fail_with_the_reason() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    agent(&e, "plain", json!({"class": "default"})).await;
    let (code, s) = call(&e, "GET", &format!("{A}/plain/display"), None).await;
    assert_eq!((code, s["enabled"].clone()), (StatusCode::OK, json!(false)));
    let (code, err) = call(
        &e,
        "POST",
        &format!("{A}/plain/display/actions"),
        Some(json!({"actions": [{"type": "cursor"}]})),
    )
    .await;
    assert_eq!(
        (code, err["code"].as_str()),
        (StatusCode::CONFLICT, Some("display_not_enabled"))
    );
    let (code, _, _) = call_raw(&e, &format!("{A}/plain/display/screenshot")).await;
    assert_eq!(code, StatusCode::CONFLICT);

    agent(&e, "a", json!({"class": "default", "display": {}})).await;
    let actions = |v: Value| Some(json!({"actions": v}));
    let (code, err) = call(
        &e,
        "POST",
        &format!("{A}/a/display/actions"),
        actions(json!([{"type": "cursor"}, {"type": "wait_stable", "quiet_ms": 0}])),
    )
    .await;
    assert_eq!(
        (code, err["code"].as_str(), err["index"].clone()),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            Some("invalid_action"),
            json!(1)
        )
    );
    let (code, err) = call(
        &e,
        "POST",
        &format!("{A}/a/display/actions"),
        actions(json!([{"type": "cursor"}, {"type": "fly"}])),
    )
    .await;
    assert_eq!(
        (code, err["index"].clone()),
        (StatusCode::UNPROCESSABLE_ENTITY, json!(1))
    );
    let (code, _, _) = call_raw(&e, &format!("{A}/a/display/screenshot?format=gif")).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);

    // Past the deadline: the results so far come with the error.
    let (code, err) = call(
        &e,
        "POST",
        &format!("{A}/a/display/actions"),
        actions(json!([{"type": "cursor"}, {"type": "wait", "ms": 9000}])),
    )
    .await;
    assert_eq!(
        (code, err["code"].as_str()),
        (StatusCode::GATEWAY_TIMEOUT, Some("display_timeout"))
    );
    assert_eq!(err["results"].as_array().map(Vec::len), Some(1), "{err}");
    assert_eq!(err["failed_at"], 1);

    use basera_api::display::{ControllerError, Image, ImageFormat, Reply};
    *e.fake.display_reply.lock().unwrap() = Some(Reply {
        error: Some(ControllerError {
            code: "not_ready".into(),
            message: "X is starting".into(),
        }),
        ..Default::default()
    });
    let (code, err) = call(&e, "GET", &format!("{A}/a/display"), None).await;
    assert_eq!(
        (code, err["code"].as_str()),
        (StatusCode::SERVICE_UNAVAILABLE, Some("display_not_ready"))
    );

    // What the sandbox writes is checked: an image that isn't one is refused.
    *e.fake.display_reply.lock().unwrap() = Some(Reply {
        image: Some(Image {
            format: ImageFormat::Png,
            width: 1280,
            height: 720,
            data: "PGh0bWw+".into(),
            token: None,
            changed: None,
            scale: None,
            region: None,
            marks: None,
        }),
        ..Default::default()
    });
    let (code, _, body) = call_raw(&e, &format!("{A}/a/display/screenshot")).await;
    assert_eq!(
        code,
        StatusCode::BAD_GATEWAY,
        "{}",
        String::from_utf8_lossy(&body)
    );
    *e.fake.display_reply.lock().unwrap() = Some(Reply {
        act: Some(basera_api::display::ActResult {
            results: vec![Default::default(); 5],
            ..Default::default()
        }),
        ..Default::default()
    });
    let (code, err) = call(
        &e,
        "POST",
        &format!("{A}/a/display/actions"),
        actions(json!([{"type": "cursor"}])),
    )
    .await;
    assert_eq!(
        (code, err["code"].as_str()),
        (StatusCode::BAD_GATEWAY, Some("display_error")),
        "more results than actions"
    );
}

#[tokio::test]
async fn a_display_is_refused_where_it_cant_run() {
    let e = env().await;
    let spec = |name: &str, s: Value| json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": name}, "spec": s});
    let (code, err) = put(
        &e,
        &format!("{A}/a"),
        spec("a", json!({"class": "default", "display": {}})),
    )
    .await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{err}");
    assert!(
        err["message"].as_str().unwrap().contains("runtime fake"),
        "{err}"
    );
    let (code, err) = class_with(&e, "desk", json!({"runtimeClass": "fake", "display": {}})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "a class too: {err}");

    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    let (code, err) = put(
        &e,
        &format!("{A}/a"),
        spec("a", json!({"class": "default", "display": {"width": 100}})),
    )
    .await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{err}");
    let (code, err) = put(
        &e,
        &format!("{A}/a"),
        spec(
            "a",
            json!({"class": "default", "display": {}, "resources": {"memory": "256Mi"}}),
        ),
    )
    .await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{err}");
    assert!(
        err["message"].as_str().unwrap().contains("512 MiB"),
        "{err}"
    );
    let (code, err) = class_with(
        &e,
        "small",
        json!({"runtimeClass": "fake", "display": {}, "resources": {"memory": "256Mi"}}),
    )
    .await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{err}");
    let (code, err) = put(
        &e,
        &format!("{A}/a"),
        spec(
            "a",
            json!({"class": "default", "display": {}, "resources": {"memory": "1Gi"}}),
        ),
    )
    .await;
    assert!(code.is_success(), "{err}");
}

#[tokio::test]
async fn the_display_tools_are_listed_for_agents_with_one_and_journal_no_text() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    agent(&e, "plain", json!({"class": "default"})).await;
    agent(&e, "a", json!({"class": "default", "display": {}})).await;
    let names = |v: &Value| -> Vec<String> {
        v["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_owned())
            .collect()
    };
    let (_, plain) = call(&e, "GET", &format!("{A}/plain/tools"), None).await;
    assert!(!names(&plain).contains(&"display_act".to_owned()));
    let (_, with) = call(&e, "GET", &format!("{A}/a/tools"), None).await;
    assert_eq!(names(&with).len(), 20, "{with}");

    let (code, shot) = tool(&e, "a", "display_screenshot", json!({"format": "jpeg"})).await;
    assert_eq!(code, StatusCode::OK, "{shot}");
    assert_eq!(
        (shot["format"].as_str(), shot["width"].clone()),
        (Some("jpeg"), json!(1280))
    );
    let (code, r) = tool(
        &e,
        "a",
        "display_act",
        json!({"actions": [
            {"type": "screenshot", "format": "jpeg"},
            {"type": "key_down", "keys": "s3cretkey"},
            {"type": "type", "text": "s3cret"},
            {"type": "screenshot"}
        ]}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{r}");
    assert!(r["image"]["data"].as_str().is_some_and(|d| !d.is_empty()));
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let text = evs.to_string();
    assert!(!text.contains("s3cret"), "{text}");
    let result = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|ev| ev["type"] == "tool_result")
        .cloned()
        .unwrap();
    assert!(
        !result.to_string().contains("\"data\""),
        "no screenshot is journalled, in any result: {result}"
    );
    assert!(!text.contains("s3cretkey"), "held keys aren't either");
    let (code, err) = tool(&e, "plain", "display_screenshot", json!({})).await;
    assert_eq!(
        (code, err["code"].as_str()),
        (StatusCode::CONFLICT, Some("display_not_enabled"))
    );
}

#[tokio::test]
async fn a_class_with_a_display_boots_its_warm_slots_with_it() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    let (code, body) = class_with(
        &e,
        "desk",
        json!({"runtimeClass": "fake", "warmPool": 1, "display": {"width": 800, "height": 600}}),
    )
    .await;
    assert!(code.is_success(), "{body}");
    until("a slot", || warm_slots(&e).len() == 1).await;
    let slot = e
        .fake
        .specs
        .lock()
        .unwrap()
        .iter()
        .find(|(n, _)| n.starts_with("warm-"))
        .cloned()
        .unwrap();
    assert_eq!(
        slot.1.display.map(|d| d.width),
        Some(800),
        "booted with the display up"
    );

    agent(&e, "a", json!({"class": "desk", "state": "Running"})).await;
    wait_phase(&e, "a", "Running").await;
    assert!(
        !e.fake.created.lock().unwrap().contains(&"a".to_string()),
        "it took the slot"
    );
    let (_, s) = call(&e, "GET", &format!("{A}/a/display"), None).await;
    assert_eq!(s["width"], 800);

    agent(
        &e,
        "b",
        json!({"class": "desk", "display": {"width": 640, "height": 480}}),
    )
    .await;
    let (_, s) = call(&e, "GET", &format!("{A}/b/display"), None).await;
    assert_eq!(s["width"], 640, "its own size boots its own sandbox");
    assert!(e.fake.created.lock().unwrap().contains(&"b".to_string()));

    // The class's display changes while a slot booted with the old one waits.
    until("a refill", || warm_slots(&e).len() == 2).await;
    let (code, body) = class_with(
        &e,
        "desk",
        json!({"runtimeClass": "fake", "warmPool": 1, "display": {"width": 1024, "height": 768}}),
    )
    .await;
    assert!(code.is_success(), "{body}");
    agent(&e, "c", json!({"class": "desk", "state": "Running"})).await;
    wait_phase(&e, "c", "Running").await;
    let (_, s) = call(&e, "GET", &format!("{A}/c/display"), None).await;
    assert_eq!(s["width"], 1024, "never a slot booted with the old display");
}

#[tokio::test]
async fn an_agent_undoes_through_its_own_snapshot_tools() {
    let (e, _store, _dir) = env_snapshots(Fake::default()).await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (_, tools) = call(&e, "GET", &format!("{A}/a/tools"), None).await;
    let listed = tools.to_string();
    for t in ["snapshot_save", "snapshot_rollback", "snapshot_list"] {
        assert!(listed.contains(t), "{t} where a store is configured");
    }
    write(&e, "a", "notes.txt", "v1").await;
    let (code, saved) = tool(&e, "a", "snapshot_save", json!({"name": "before"})).await;
    assert_eq!(code, StatusCode::OK, "{saved}");
    assert_eq!(saved["snapshot"], "before");
    write(&e, "a", "notes.txt", "a mistake").await;
    let (_, list) = tool(&e, "a", "snapshot_list", json!({})).await;
    assert_eq!(list["items"][0]["snapshot"], "before");
    let (code, out) = tool(&e, "a", "snapshot_rollback", json!({"name": "before"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(read(&e, "a", "notes.txt").await, "v1");
    let (code, _) = tool(&e, "a", "snapshot_save", json!({"name": "Bad Name"})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
    let (code, _) = tool(&e, "a", "snapshot_save", json!({"name": "x", "extra": 1})).await;
    assert!(code.is_client_error(), "unknown input fields are refused");

    // Saving a suspended agent doesn't start it.
    suspend_and_save(&e, "a").await;
    let (code, out) = tool(&e, "a", "snapshot_save", json!({"name": "asleep"})).await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(phase(&e, "a").await, "Suspended");

    // Without a store the tools aren't listed, and a call says why.
    let e = env().await;
    agent(&e, "b", json!({"class": "default"})).await;
    let (_, tools) = call(&e, "GET", &format!("{A}/b/tools"), None).await;
    assert!(!tools.to_string().contains("snapshot_save"));
    let (code, err) = tool(&e, "b", "snapshot_save", json!({"name": "x"})).await;
    assert_eq!(
        (code, err["code"].as_str()),
        (StatusCode::NOT_IMPLEMENTED, Some("snapshots_unavailable"))
    );
}

#[tokio::test]
async fn forks_make_copies_from_one_snapshot() {
    let (e, _store, _dir) = env_snapshots(Fake::default()).await;
    agent(&e, "a", json!({"class": "default"})).await;
    write(&e, "a", "notes.txt", "v1").await;
    let uri = format!("{A}/a/forks");
    let forks = |body: Value| call(&e, "POST", &uri, Some(body));
    let (code, out) = forks(json!({"count": 3})).await;
    assert_eq!(code, StatusCode::CREATED, "{out}");
    let names: Vec<_> = out["agents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a["name"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(names, ["a-1", "a-2", "a-3"]);
    assert!(
        out["agents"]
            .as_array()
            .unwrap()
            .iter()
            .all(|a| a["error"].is_null()),
        "{out}"
    );
    for n in &names {
        assert_eq!(read(&e, n, "notes.txt").await, "v1");
        assert_eq!(phase(&e, n).await, "Running", "started at once");
    }
    // Each copy is its own agent.
    write(&e, "a-1", "notes.txt", "one").await;
    assert_eq!(read(&e, "a-2", "notes.txt").await, "v1");
    // The snapshot it took for them is gone once they have it.
    assert!(out["snapshot"].is_null());
    let (_, list) = call(&e, "GET", &format!("{A}/a/snapshots"), None).await;
    assert_eq!(list["items"], json!([]));

    // An existing name changes nothing; a count out of range is refused.
    let (code, err) = forks(json!({"count": 2})).await;
    assert_eq!(
        (code, err["code"].as_str()),
        (StatusCode::CONFLICT, Some("already_exists"))
    );
    let (code, _) = forks(json!({"count": 0})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
    let (code, _) = forks(json!({"count": 33, "prefix": "z"})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);

    // From a named snapshot, kept afterwards, under a prefix, started on first call.
    snapshot(&e, "a", "s1").await;
    let (code, out) =
        forks(json!({"count": 2, "snapshot": "s1", "prefix": "try", "running": false})).await;
    assert_eq!(code, StatusCode::CREATED, "{out}");
    assert_eq!(out["snapshot"], "s1");
    assert_eq!(phase(&e, "try-2").await, "Suspended");
    assert_eq!(read(&e, "try-2", "notes.txt").await, "v1");
    let (_, list) = call(&e, "GET", &format!("{A}/a/snapshots"), None).await;
    assert_eq!(list["items"][0]["snapshot"], "s1");
}

#[tokio::test]
async fn a_class_keeps_warm_slots_restored_from_a_snapshot() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    agent(&e, "src", json!({"class": "default", "state": "Running"})).await;
    write(&e, "src", "session", "logged-in").await;
    let (code, snap) = snapshot(&e, "src", "login").await;
    assert_eq!(
        (code, snap["memory"].clone()),
        (StatusCode::CREATED, json!(true)),
        "{snap}"
    );

    // warmFrom names a saved state, never the agent as it is.
    let (code, _) = class_with(
        &e,
        "bad",
        json!({"runtimeClass": "fake", "warmPool": 1, "warmFrom": {"agent": "src"}}),
    )
    .await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);

    let from = json!({"agent": "src", "snapshot": "login"});
    let (code, body) = class_with(
        &e,
        "desk",
        json!({"runtimeClass": "fake", "warmPool": 1, "warmFrom": from}),
    )
    .await;
    assert!(code.is_success(), "{body}");
    let restored_slots = |e: &Env| {
        e.fake
            .restored
            .lock()
            .unwrap()
            .iter()
            .filter(|n| n.starts_with("warm-"))
            .count()
    };
    until("a slot restored from the snapshot", || {
        restored_slots(&e) == 1
    })
    .await;
    assert!(warm_slots(&e).is_empty(), "restored, not booted fresh");

    // An agent asking for that state takes the slot: no sandbox of its own, the saved files.
    agent(
        &e,
        "a",
        json!({"class": "desk", "from": from, "state": "Running"}),
    )
    .await;
    wait_phase(&e, "a", "Running").await;
    assert!(!e.fake.created.lock().unwrap().contains(&"a".to_string()));
    assert!(!e.fake.restored.lock().unwrap().contains(&"a".to_string()));
    assert_eq!(read(&e, "a", "session").await, "logged-in");
    assert!(journal_types(&e, "a").await.contains(&"forked".to_string()));

    // One that doesn't ask for it boots fresh, and never takes a restored slot.
    until("a refill", || restored_slots(&e) == 2).await;
    agent(&e, "fresh", json!({"class": "desk", "state": "Running"})).await;
    wait_phase(&e, "fresh", "Running").await;
    assert!(
        e.fake
            .created
            .lock()
            .unwrap()
            .contains(&"fresh".to_string())
    );
    let (code, _) = tool(&e, "fresh", "fs_read", json!({"path": "session"})).await;
    assert_ne!(code, StatusCode::OK, "nothing of the saved state");

    // The snapshot saved again: the waiting slot from the old one is never handed out.
    write(&e, "src", "session", "logged-in-again").await;
    call(&e, "DELETE", &format!("{A}/src/snapshots/login"), None).await;
    snapshot(&e, "src", "login").await;
    until("a slot from the new snapshot", || restored_slots(&e) == 3).await;
    agent(
        &e,
        "b",
        json!({"class": "desk", "from": from, "state": "Running"}),
    )
    .await;
    wait_phase(&e, "b", "Running").await;
    assert_eq!(read(&e, "b", "session").await, "logged-in-again");

    // The class restores no more: its restored slot goes and a fresh one boots.
    until("a refill", || restored_slots(&e) == 4).await;
    let booted = warm_slots(&e).len();
    let (code, body) = class_with(&e, "desk", json!({"runtimeClass": "fake", "warmPool": 1})).await;
    assert!(code.is_success(), "{body}");
    until("a fresh slot", || warm_slots(&e).len() > booted).await;
}

#[derive(Debug)]
struct CountingStore {
    inner: basera_snapshot::LocalStore,
    gets: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl basera_snapshot::SnapshotStore for CountingStore {
    async fn put(
        &self,
        key: &basera_snapshot::SnapshotKey,
        file: &std::path::Path,
    ) -> Result<basera_snapshot::SnapshotRef, basera_snapshot::SnapshotError> {
        self.inner.put(key, file).await
    }
    async fn get(
        &self,
        r: &basera_snapshot::SnapshotRef,
        into: &std::path::Path,
    ) -> Result<(), basera_snapshot::SnapshotError> {
        self.gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.get(r, into).await
    }
    async fn delete(
        &self,
        r: &basera_snapshot::SnapshotRef,
    ) -> Result<(), basera_snapshot::SnapshotError> {
        self.inner.delete(r).await
    }
    fn ref_for(&self, key: &basera_snapshot::SnapshotKey) -> basera_snapshot::SnapshotRef {
        self.inner.ref_for(key)
    }
    fn presign_put(
        &self,
        key: &basera_snapshot::SnapshotKey,
        ttl: Duration,
    ) -> Result<String, basera_snapshot::SnapshotError> {
        self.inner.presign_put(key, ttl)
    }
    fn presign_get(
        &self,
        r: &basera_snapshot::SnapshotRef,
        ttl: Duration,
    ) -> Result<String, basera_snapshot::SnapshotError> {
        self.inner.presign_get(r, ttl)
    }
}

#[tokio::test]
async fn warm_slots_of_one_save_share_one_download() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(CountingStore {
        inner: basera_snapshot::LocalStore::new(dir.path()),
        gets: Default::default(),
    });
    let e = env_build(
        Fake {
            can_checkpoint: true,
            ..Default::default()
        },
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        None,
        Keeping {
            snapshots: Some(store.clone()),
            ..Default::default()
        },
    )
    .await;
    let gets = || store.gets.load(std::sync::atomic::Ordering::SeqCst);
    let cached = |e: &Env| {
        std::fs::read_dir(e.state.path().join("imports"))
            .map(|d| {
                d.flatten()
                    .filter(|f| f.file_name().to_string_lossy().starts_with("warm-"))
                    .count()
            })
            .unwrap_or(0)
    };
    let restored_slots = |e: &Env| {
        e.fake
            .restored
            .lock()
            .unwrap()
            .iter()
            .filter(|n| n.starts_with("warm-"))
            .count()
    };
    agent(&e, "src", json!({"class": "default", "state": "Running"})).await;
    write(&e, "src", "session", "v1").await;
    snapshot(&e, "src", "login").await;
    let from = json!({"agent": "src", "snapshot": "login"});
    let (code, body) = class_with(
        &e,
        "desk",
        json!({"runtimeClass": "fake", "warmPool": 3, "warmFrom": from}),
    )
    .await;
    assert!(code.is_success(), "{body}");

    until("three restored slots", || restored_slots(&e) == 3).await;
    assert_eq!(gets(), 1, "the slots of one save share its download");
    assert_eq!(cached(&e), 1, "the download is kept for the next slot");

    // Saved again: the stale slots go and the new save is downloaded once.
    write(&e, "src", "session", "v2").await;
    call(&e, "DELETE", &format!("{A}/src/snapshots/login"), None).await;
    snapshot(&e, "src", "login").await;
    until("three slots of the new save", || restored_slots(&e) == 6).await;
    assert_eq!(gets(), 2);
    assert_eq!(cached(&e), 1, "the old save's download is gone");

    // A claim and the refill after it download nothing new.
    agent(
        &e,
        "a",
        json!({"class": "desk", "from": from, "state": "Running"}),
    )
    .await;
    wait_phase(&e, "a", "Running").await;
    assert_eq!(read(&e, "a", "session").await, "v2");
    assert_eq!(gets(), 2);

    // The class restores no more: its download is let go.
    let (code, body) = class_with(&e, "desk", json!({"runtimeClass": "fake", "warmPool": 1})).await;
    assert!(code.is_success(), "{body}");
    until("the download let go", || cached(&e) == 0).await;
}

#[tokio::test]
async fn with_no_warm_slot_an_agent_is_forked_from_its_classs_snapshot() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    agent(&e, "src", json!({"class": "default", "state": "Running"})).await;
    write(&e, "src", "session", "logged-in").await;
    snapshot(&e, "src", "login").await;
    let from = json!({"agent": "src", "snapshot": "login"});
    let (code, body) = class_with(
        &e,
        "cold",
        json!({"runtimeClass": "fake", "warmFrom": from}),
    )
    .await;
    assert!(code.is_success(), "{body}");
    agent(
        &e,
        "a",
        json!({"class": "cold", "from": from, "state": "Running"}),
    )
    .await;
    wait_phase(&e, "a", "Running").await;
    assert!(
        e.fake.restored.lock().unwrap().contains(&"a".to_string()),
        "restored from it"
    );
    assert_eq!(read(&e, "a", "session").await, "logged-in");
}

async fn display_act(e: &Env, actions: Value) -> (StatusCode, Value) {
    let uri = format!("{A}/a/display/actions");
    call(e, "POST", &uri, Some(json!({"actions": actions}))).await
}

/// The recording's steps, once `n` are journalled (they are written after each reply).
async fn steps(e: &Env, name: &str, query: &str, n: usize) -> Vec<Value> {
    for _ in 0..500 {
        let (code, body) = call(e, "GET", &format!("{A}/{name}/recording{query}"), None).await;
        assert_eq!(code, StatusCode::OK, "{body}");
        let items = body["items"].as_array().cloned().unwrap_or_default();
        if items.len() >= n {
            return items;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {n} recorded steps");
}

#[tokio::test]
async fn a_recorded_agent_keeps_each_display_call_as_a_step_with_frames() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    let (code, body) = class_with(
        &e,
        "desk",
        json!({"runtimeClass": "fake", "display": {"width": 1024, "height": 768},
               "recording": {"display": true, "frameSize": 320}}),
    )
    .await;
    assert!(code.is_success(), "{body}");
    agent(&e, "a", json!({"class": "desk"})).await;

    // What the caller looked at is the first step's before frame.
    let (code, _, _) = call_raw(&e, &format!("{A}/a/display/screenshot")).await;
    assert_eq!(code, StatusCode::OK);
    let (code, r) = display_act(
        &e,
        json!([
            {"type": "click", "x": 10, "y": 20},
            {"type": "type", "text": "hunter2"},
            {"type": "key", "keys": "Return"},
        ]),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{r}");
    let (code, r) = display_act(
        &e,
        json!([{"type": "click", "x": 1, "y": 1}, {"type": "screenshot"}]),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{r}");
    let (code, out) = tool(
        &e,
        "a",
        "display_act",
        json!({"actions": [{"type": "type", "text": "ab"}]}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");

    let s = steps(&e, "a", "", 3).await;
    assert_eq!(s.len(), 3);
    assert_eq!(
        s.iter().map(|s| s["via"].clone()).collect::<Vec<_>>(),
        [json!("api"), json!("api"), json!("tool")]
    );
    assert_eq!(
        (s[0]["typed_chars"].clone(), s[0]["key_presses"].clone()),
        (json!(7), json!(1))
    );
    assert_eq!(s[0]["actions"], json!({"click": 1, "type": 1, "key": 1}));
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1"), None).await;
    assert_eq!(
        s[0]["principal"], evs["items"][0]["principal"],
        "who made the call"
    );
    for step in &s {
        assert!(step["before"]["id"].is_string(), "{step}");
        assert!(step["after"]["id"].is_string(), "{step}");
        assert_eq!(step["after"]["width"], 320, "scaled to frameSize");
    }
    // A step's before frame is the screen the last one left.
    assert_eq!(s[1]["before"]["id"], s[0]["after"]["id"]);

    let id = s[0]["after"]["id"].as_str().unwrap();
    let (code, ctype, jpeg) = call_raw(&e, &format!("{A}/a/recording/frames/{id}")).await;
    assert_eq!((code, ctype.as_str()), (StatusCode::OK, "image/jpeg"));
    assert!(jpeg.starts_with(&[0xff, 0xd8]));
    let (code, _, _) = call_raw(&e, &format!("{A}/a/recording/frames/..%2F..%2Fx")).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);

    // Typed text and key names are kept nowhere: not the steps, not the journal, not the export.
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let (_, _, tar) = call_raw(&e, &format!("{A}/a/recording/export")).await;
    let mut archive = tar::Archive::new(tar.as_slice());
    let mut names = Vec::new();
    let mut lines = String::new();
    for f in archive.entries().unwrap() {
        let mut f = f.unwrap();
        let path = f.path().unwrap().to_string_lossy().into_owned();
        if path == "steps.jsonl" {
            std::io::Read::read_to_string(&mut f, &mut lines).unwrap();
        }
        names.push(path);
    }
    assert_eq!(lines.lines().count(), 3, "{lines}");
    assert!(names.contains(&format!("frames/{id}.jpg")), "{names:?}");
    for text in [evs.to_string(), lines.clone(), json!(s).to_string()] {
        assert!(
            !text.contains("hunter2") && !text.contains("Return"),
            "{text}"
        );
    }
    assert!(
        !evs.to_string().contains("\"display_actions\""),
        "a recorded call is journalled once, as its step"
    );

    let (_, stats) = call(&e, "GET", &format!("{A}/a/stats"), None).await;
    assert!(stats["recording_bytes"].as_u64().unwrap() > 0, "{stats}");

    // The recording outlives the agent until it expires.
    let (_, obj) = call(&e, "GET", &format!("{A}/a"), None).await;
    let uid = obj["metadata"]["uid"].as_str().unwrap().to_owned();
    let (code, _) = call(&e, "DELETE", &format!("{A}/a"), None).await;
    assert!(code.is_success());
    let gone = steps(&e, "a", &format!("?uid={uid}"), 3).await;
    assert_eq!(gone.len(), 3);
    let (code, _, _) = call_raw(&e, &format!("{A}/a/recording/frames/{id}?uid={uid}")).await;
    assert_eq!(code, StatusCode::OK);
}

#[tokio::test]
async fn recording_is_opt_in_and_checked() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    let (code, _) = class_with(
        &e,
        "bad",
        json!({"runtimeClass": "fake", "recording": {"display": true, "frameSize": 50}}),
    )
    .await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
    let (code, body) = class_with(
        &e,
        "desk",
        json!({"runtimeClass": "fake", "display": {"width": 800, "height": 600}}),
    )
    .await;
    assert!(code.is_success(), "{body}");
    agent(&e, "a", json!({"class": "desk"})).await;
    let (code, r) = call(
        &e,
        "POST",
        &format!("{A}/a/display/actions"),
        Some(json!({"actions": [{"type": "click", "x": 1, "y": 1}]})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{r}");
    let (_, list) = call(&e, "GET", &format!("{A}/a/recording"), None).await;
    assert_eq!(list["items"], json!([]), "not recorded");
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    assert!(evs.to_string().contains("\"display_actions\""));

    // Turned on by a spec change, for the next call, without a restart.
    agent(
        &e,
        "a",
        json!({"class": "desk", "recording": {"display": true}}),
    )
    .await;
    let (code, r) = call(
        &e,
        "POST",
        &format!("{A}/a/display/actions"),
        Some(json!({"actions": [{"type": "click", "x": 1, "y": 1}]})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{r}");
    let s = steps(&e, "a", "", 1).await;
    assert_eq!(s.len(), 1);
    assert!(s[0]["before"].is_null(), "nothing was seen before it");
    assert_eq!(s[0]["after"]["width"], 640, "the default frame size");
}

#[tokio::test]
async fn the_janitor_deletes_recorded_frames_once_their_day_has_passed() {
    let e = env().await;
    let dir = e.state.path().join("recordings/me/u1");
    let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
    for day in ["2020-01-01", today.as_str()] {
        std::fs::create_dir_all(dir.join(day)).unwrap();
        std::fs::write(dir.join(day).join("f.jpg"), b"jpeg").unwrap();
    }
    let r = e.mgr.janitor_pass(&janitor()).await;
    assert_eq!(r.removed("recording"), 1);
    assert!(!dir.join("2020-01-01").exists());
    assert!(dir.join(&today).exists(), "kept to the end of its day");
}

/// One upload: agent, cluster uid, epoch, frame ids, and whether every file was there.
type Uploaded = (String, String, i64, Vec<String>, bool);

/// Records the frames a chunk uploads.
#[derive(Debug, Default)]
struct FrameSink(std::sync::Mutex<Vec<Uploaded>>);

impl crate::agents::SnapshotSink for FrameSink {
    fn suspended(&self, _: crate::agents::SuspendedAgent) {}
    fn upload_frames(
        &self,
        _tenant: &str,
        name: &str,
        uid: &str,
        epoch: i64,
        frames: Vec<(String, std::path::PathBuf)>,
    ) -> futures_util::future::BoxFuture<'static, Result<(), String>> {
        let there = frames.iter().all(|(_, f)| f.is_file());
        let ids = frames.into_iter().map(|(id, _)| id).collect();
        self.0
            .lock()
            .unwrap()
            .push((name.into(), uid.into(), epoch, ids, there));
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn a_cluster_chunk_uploads_each_recorded_frame_once() {
    let sink = Arc::new(FrameSink::default());
    let e = env_build(
        display_fake(),
        owner("me"),
        Duration::from_secs(600),
        JournalSync::Always,
        None,
        Keeping {
            sink: Some(sink.clone()),
            ..Default::default()
        },
    )
    .await;
    let (code, body) = class_with(
        &e,
        "desk",
        json!({"runtimeClass": "fake", "display": {"width": 800, "height": 600},
               "recording": {"display": true}}),
    )
    .await;
    assert!(code.is_success(), "{body}");
    let (code, body) = put(&e, &format!("{A}/a"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent",
        "metadata": {"name": "a", "labels": {crate::agents::EPOCH_LABEL: "3", crate::agents::UID_LABEL: "u-1"}},
        "spec": {"class": "desk", "state": "Running"}})).await;
    assert!(code.is_success(), "{body}");
    call_raw(&e, &format!("{A}/a/display/screenshot")).await;
    for actions in [
        json!([{"type": "click", "x": 1, "y": 1}]),
        json!([{"type": "click", "x": 1, "y": 1}, {"type": "screenshot"}]),
    ] {
        let (code, r) = display_act(&e, actions).await;
        assert_eq!(code, StatusCode::OK, "{r}");
    }
    steps(&e, "a", "", 2).await;
    until("an upload", || !sink.0.lock().unwrap().is_empty()).await;
    let got = sink.0.lock().unwrap().clone();
    for (name, uid, epoch, _, there) in &got {
        assert_eq!((name.as_str(), uid.as_str(), *epoch), ("a", "u-1", 3));
        assert!(there, "uploaded from the frames kept here");
    }
    let ids: Vec<&String> = got.iter().flat_map(|g| &g.3).collect();
    let unique: std::collections::BTreeSet<_> = ids.iter().collect();
    assert_eq!(ids.len(), unique.len(), "each frame once: {ids:?}");
}

async fn desk_agent(e: &Env) {
    let (code, body) = class_with(
        e,
        "desk",
        json!({"runtimeClass": "fake", "display": {"width": 800, "height": 600}}),
    )
    .await;
    assert!(code.is_success(), "{body}");
    agent(e, "a", json!({"class": "desk"})).await;
}

#[tokio::test]
async fn an_agent_hands_its_display_to_a_person_and_gets_it_back() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    desk_agent(&e).await;
    let act = |actions: Value| {
        let uri = format!("{A}/a/display/actions");
        let e = &e;
        async move { call(e, "POST", &uri, Some(json!({"actions": actions}))).await }
    };
    let (code, c) = tool(
        &e,
        "a",
        "display_handoff",
        json!({"message": "log in to the bank", "timeout_s": 120}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{c}");
    assert_eq!(c["holder"], "human");
    assert!(c["until"].is_string());

    let (code, err) = act(json!([{"type": "click", "x": 1, "y": 1}])).await;
    assert_eq!(code, StatusCode::CONFLICT, "{err}");
    assert_eq!(err["code"], "human_in_control");
    assert!(
        err["message"]
            .as_str()
            .unwrap()
            .contains("log in to the bank")
    );
    let (code, err) = tool(
        &e,
        "a",
        "display_act",
        json!({"actions": [{"type": "type", "text": "x"}]}),
    )
    .await;
    assert_eq!(
        (code, err["code"].clone()),
        (StatusCode::CONFLICT, json!("human_in_control"))
    );
    // Looking still works, so the agent can watch for the person to finish.
    let (code, r) = act(json!([{"type": "wait", "ms": 1}, {"type": "screenshot"}])).await;
    assert_eq!(code, StatusCode::OK, "{r}");
    let (_, s) = call(&e, "GET", &format!("{A}/a/display"), None).await;
    assert_eq!(s["control"]["holder"], "human");

    let (code, c) = call(
        &e,
        "POST",
        &format!("{A}/a/display/control"),
        Some(json!({"holder": "agent"})),
    )
    .await;
    assert_eq!(
        (code, c["holder"].clone()),
        (StatusCode::OK, json!("agent"))
    );
    let (code, r) = act(json!([{"type": "click", "x": 1, "y": 1}])).await;
    assert_eq!(code, StatusCode::OK, "{r}");

    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let changes: Vec<Value> = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|ev| ev["type"] == "display_control")
        .map(|ev| ev["payload"].clone())
        .collect();
    assert_eq!(changes.len(), 2, "{changes:?}");
    assert_eq!(
        (changes[0]["from"].clone(), changes[0]["to"].clone()),
        (json!("agent"), json!("human"))
    );
    assert_eq!(changes[1]["to"], "agent");
    assert!(
        changes[1]["held_ms"].is_u64(),
        "how long the person held it"
    );

    for bad in [
        json!({"holder": "human", "timeout_s": 1}),
        json!({"holder": "agent", "timeout_s": 60}),
        json!({"holder": "nobody"}),
        json!({"holder": "human", "message": "x".repeat(501)}),
    ] {
        let (code, _) = call(
            &e,
            "POST",
            &format!("{A}/a/display/control"),
            Some(bad.clone()),
        )
        .await;
        assert!(code.is_client_error(), "{bad}");
    }
}

/// A stand-in VNC server on the agent's display port: everything a viewer's bytes become.
async fn fake_vnc(e: &Env) -> Arc<std::sync::Mutex<Vec<u8>>> {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    e.fake
        .ports
        .lock()
        .unwrap()
        .insert(basera_api::display::VNC_PORT, l.local_addr().unwrap());
    let got = Arc::new(std::sync::Mutex::new(Vec::new()));
    let g = got.clone();
    tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            let g = g.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                while let Ok(n) = s.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    g.lock().unwrap().extend_from_slice(&buf[..n]);
                }
            });
        }
    });
    got
}

#[tokio::test]
async fn live_views_are_capped_follow_the_holder_and_close_when_idle() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message as M;
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    desk_agent(&e).await;
    let got = fake_vnc(&e).await;
    let base = listen(&e).await;
    let open = || tokio_tungstenite::connect_async(format!("{base}{A}/a/display/vnc"));
    let (mut v1, _) = open().await.unwrap();
    let (_v2, _) = open().await.unwrap();
    let third = open().await;
    assert!(third.is_err(), "a third view is refused");

    const KEY: [u8; 8] = [4, 1, 0, 0, 0, 0, 0, 0x61];
    const UPDATE: [u8; 10] = [3, 1, 0, 0, 0, 0, 3, 0x20, 2, 0x58];
    let hello = b"RFB 003.008\n\x01\x01".to_vec();
    v1.send(M::Binary(hello.clone().into())).await.unwrap();
    // The agent holds it: the person's key is dropped, the update request isn't.
    let (code, _) = call(
        &e,
        "POST",
        &format!("{A}/a/display/control"),
        Some(json!({"holder": "agent"})),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    v1.send(M::Binary([KEY.as_slice(), &UPDATE].concat().into()))
        .await
        .unwrap();
    let reached = |n: usize| {
        let got = got.clone();
        async move {
            for _ in 0..300 {
                if got.lock().unwrap().len() >= n {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    };
    // Relayed before the holder changes again.
    reached(hello.len() + UPDATE.len()).await;
    let (code, _) = call(
        &e,
        "POST",
        &format!("{A}/a/display/control"),
        Some(json!({"holder": "shared"})),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    v1.send(M::Binary(KEY.to_vec().into())).await.unwrap();
    let want = [hello.as_slice(), &UPDATE, &KEY].concat();
    reached(want.len()).await;
    assert_eq!(*got.lock().unwrap(), want);

    // With no input for the idle time, a view closes with 4000.
    loop {
        match next_ws(&mut v1).await {
            M::Close(Some(f)) => {
                assert_eq!(u16::from(f.code), 4000);
                break;
            }
            M::Close(None) => panic!("closed without a code"),
            _ => {}
        }
    }
}

#[tokio::test]
async fn an_open_view_alone_lets_the_agent_go_idle() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    desk_agent(&e).await;
    fake_vnc(&e).await;
    let base = listen(&e).await;
    let live = e.mgr.live("me", "a").await.unwrap();
    let before = live.busy_count();
    let (_view, _) = tokio_tungstenite::connect_async(format!("{base}{A}/a/display/vnc"))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        live.busy_count(),
        before,
        "a view holds the agent busy no more"
    );
}

/// A stand-in for a browser's DevTools on the agent's port 9222: answers `/json/version` and
/// remembers the Host and Authorization it was sent.
async fn fake_devtools(e: &Env) -> Arc<std::sync::Mutex<Vec<(String, Option<String>)>>> {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let s = seen.clone();
    let app = axum::Router::new().route(
        "/json/version",
        axum::routing::get(move |h: axum::http::HeaderMap| {
            let s = s.clone();
            async move {
                let get = |k: &str| h.get(k).and_then(|v| v.to_str().ok()).map(str::to_owned);
                s.lock()
                    .unwrap()
                    .push((get("host").unwrap_or_default(), get("authorization")));
                axum::Json(json!({"Browser": "Chrome/140",
                    "webSocketDebuggerUrl": "ws://localhost:9222/devtools/browser/B1"}))
            }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    e.fake
        .ports
        .lock()
        .unwrap()
        .insert(crate::agents::DEVTOOLS_PORT, l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    seen
}

#[tokio::test]
async fn devtools_are_reached_through_the_api_and_never_from_a_page() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    desk_agent(&e).await;
    let seen = fake_devtools(&e).await;
    let get = |headers: Vec<(&'static str, &'static str)>| {
        let mut b = Request::builder()
            .uri(format!("{A}/a/devtools/json/version"))
            .header("host", "api.example");
        for (k, v) in headers {
            b = b.header(k, v);
        }
        let app = e.app.clone();
        async move {
            let resp = app.oneshot(b.body(Body::empty()).unwrap()).await.unwrap();
            let code = resp.status();
            let bytes = resp.into_body().collect().await.unwrap().to_bytes();
            (
                code,
                serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null),
            )
        }
    };
    let (code, v) = get(vec![("x-forwarded-proto", "https")]).await;
    assert_eq!(code, StatusCode::OK, "{v}");
    assert_eq!(
        v["webSocketDebuggerUrl"],
        format!("wss://api.example{A}/a/devtools/browser/B1")
    );
    let (host, auth) = seen.lock().unwrap()[0].clone();
    assert_eq!((host.as_str(), auth), ("localhost:9222", None));

    let (code, v) = get(vec![("origin", "https://evil.example")]).await;
    assert_eq!(
        (code, v["code"].clone()),
        (StatusCode::FORBIDDEN, json!("origin_refused"))
    );
    assert_eq!(seen.lock().unwrap().len(), 1, "never reached the browser");

    let (code, _) = call(
        &e,
        "POST",
        &format!("{A}/a/display/control"),
        Some(json!({"holder": "human"})),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let (code, v) = get(vec![]).await;
    assert_eq!(
        (code, v["code"].clone()),
        (StatusCode::CONFLICT, json!("human_in_control"))
    );
    assert_eq!(
        seen.lock().unwrap().len(),
        1,
        "a person's turn is never driven"
    );

    let (code, v) = put(
        &e,
        &format!("{A}/b"),
        json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "b"},
               "spec": {"class": "default", "ports": [{"port": 9222, "public": true}]}}),
    )
    .await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
}

#[tokio::test]
async fn marked_screenshots_number_what_to_act_on_and_clicks_hit_them() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    desk_agent(&e).await;
    let act = |actions: Value| {
        let uri = format!("{A}/a/display/actions");
        let e = &e;
        async move { call(e, "POST", &uri, Some(json!({"actions": actions}))).await }
    };
    let (code, err) = act(json!([{"type": "click", "mark": 1}])).await;
    assert_eq!(
        (code, err["code"].clone()),
        (StatusCode::CONFLICT, json!("no_marks"))
    );

    let (code, img) = call(
        &e,
        "GET",
        &format!("{A}/a/display/marks?scale_to=400"),
        None,
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{img}");
    assert_eq!(
        (img["width"].clone(), img["height"].clone()),
        (json!(400), json!(300))
    );
    let token = img["token"].as_str().unwrap();
    assert!(screen_token(token), "{token}");
    let (code, _, _) = call_raw(
        &e,
        &format!("{A}/a/display/screenshot?if_changed_since={token}"),
    )
    .await;
    assert_eq!(code, StatusCode::NOT_MODIFIED, "stamped once: {token}");
    let marks = img["marks"].as_array().unwrap();
    assert_eq!(
        marks.len(),
        2,
        "the button's own label isn't marked twice: {marks:?}"
    );
    assert_eq!(
        (
            marks[0]["id"].clone(),
            marks[0]["source"].clone(),
            marks[0]["label"].clone()
        ),
        (json!(1), json!("a11y"), json!("Pay now"))
    );
    assert_eq!(
        marks[0]["rect"],
        json!({"x": 50, "y": 25, "width": 40, "height": 15}),
        "in the scaled image's pixels"
    );
    assert_eq!(
        (marks[1]["source"].clone(), marks[1]["label"].clone()),
        (json!("ocr"), json!("Terms"))
    );

    let (code, r) = act(json!([{"type": "click", "mark": 1}])).await;
    assert_eq!(code, StatusCode::OK, "{r}");
    let sent = e.fake.display_ops.lock().unwrap().last().cloned();
    let Some(basera_api::display::Op::Act { actions, .. }) = sent else {
        panic!("{sent:?}");
    };
    assert!(
        matches!(
            actions[0],
            basera_api::display::Action::Click {
                x: Some(140),
                y: Some(65),
                mark: None,
                ..
            }
        ),
        "the mark's centre on the display: {actions:?}"
    );
    let (code, err) = act(json!([{"type": "wait", "ms": 1}, {"type": "click", "mark": 9}])).await;
    assert_eq!(
        (code, err["code"].clone(), err["index"].clone()),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!("invalid_action"),
            json!(1)
        )
    );
    let (code, _) = act(json!([{"type": "click", "mark": 1, "x": 1, "y": 1}])).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn find_and_read_text_answer_and_ocr_keeps_to_its_budget() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    desk_agent(&e).await;
    let (code, t) = call(
        &e,
        "GET",
        &format!("{A}/a/display/a11y?role=button&interactive=true"),
        None,
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{t}");
    assert_eq!(t["nodes"][0]["name"], "Pay now");
    let sent = e.fake.display_ops.lock().unwrap().last().cloned();
    assert!(
        matches!(&sent, Some(basera_api::display::Op::A11y { query, .. })
            if query.role.as_deref() == Some("button") && query.interactive),
        "{sent:?}"
    );
    for bad in ["max=0", "max=99999", "colour=red", "visible=maybe"] {
        let (code, _) = call(&e, "GET", &format!("{A}/a/display/a11y?{bad}"), None).await;
        assert!(code.is_client_error(), "{bad}: {code}");
    }

    let text = |q: &'static str| {
        let e = &e;
        async move { call(e, "GET", &format!("{A}/a/display/text{q}"), None).await }
    };
    let (code, o) = text("?find=Terms").await;
    assert_eq!(code, StatusCode::OK, "{o}");
    assert_eq!(o["matches"].as_array().unwrap().len(), 1);
    assert_eq!(o["cpu_ms"], 4000);
    let (code, _) = text("?region=0,0,900,10").await;
    assert!(
        code.is_client_error(),
        "outside the 800x600 display: {code}"
    );
    // 4 s of CPU a call against 15 s a minute: the fifth is refused.
    for _ in 0..3 {
        assert_eq!(text("").await.0, StatusCode::OK);
    }
    let (code, err) = text("").await;
    assert_eq!(
        (code, err["code"].clone()),
        (StatusCode::TOO_MANY_REQUESTS, json!("ocr_budget_exceeded"))
    );
    assert!(
        err["retry_after_s"]
            .as_u64()
            .is_some_and(|s| (1..=60).contains(&s))
    );
    // Marks from the tree still work without OCR.
    let (code, img) = call(&e, "GET", &format!("{A}/a/display/marks?from=a11y"), None).await;
    assert_eq!(code, StatusCode::OK, "{img}");
    assert_eq!(img["marks"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn a_display_started_before_protocol_3_says_it_is_outdated() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    e.fake
        .display_v1
        .store(true, std::sync::atomic::Ordering::SeqCst);
    desk_agent(&e).await;
    for path in ["a11y", "text", "marks"] {
        let (code, err) = call(&e, "GET", &format!("{A}/a/display/{path}"), None).await;
        assert_eq!(
            (code, err["code"].clone()),
            (StatusCode::CONFLICT, json!("display_outdated")),
            "{path}"
        );
    }
}

#[tokio::test]
async fn the_tools_find_read_and_mark_and_the_journal_keeps_no_screen_text() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    desk_agent(&e).await;
    let (code, t) = tool(&e, "a", "display_find", json!({"name": "pay"})).await;
    assert_eq!(code, StatusCode::OK, "{t}");
    assert_eq!(t["nodes"][0]["id"], ":1.2|/org/a11y/atspi/accessible/7");
    let (code, o) = tool(&e, "a", "display_read_text", json!({"find": "terms"})).await;
    assert_eq!(
        (code, o["matches"][0]["text"].clone()),
        (StatusCode::OK, json!("Terms"))
    );
    let (code, img) = tool(&e, "a", "display_screenshot", json!({"marks": "all"})).await;
    assert_eq!(code, StatusCode::OK, "{img}");
    assert_eq!(img["marks"].as_array().unwrap().len(), 2);
    let (code, _) = tool(&e, "a", "display_screenshot", json!({"marks": "pixels"})).await;
    assert!(code.is_client_error());

    let (code, _) = call(
        &e,
        "POST",
        &format!("{A}/a/display/control"),
        Some(json!({"holder": "human"})),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let (code, err) = tool(
        &e,
        "a",
        "display_act",
        json!({"actions": [{"type": "a11y_invoke", "node": ":1.2|/org/a11y/atspi/accessible/7"}]}),
    )
    .await;
    assert_eq!(
        (code, err["code"].clone()),
        (StatusCode::CONFLICT, json!("human_in_control")),
        "pressing a button is input"
    );

    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let journal = evs.to_string();
    for secret in ["Pay now", "Terms"] {
        assert!(!journal.contains(secret), "{secret} in the journal");
    }
}

/// A request for a handoff's page or its routes: no API token, only the link.
async fn link_call(
    e: &Env,
    method: &str,
    path: &str,
) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
    let resp = e
        .app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (code, headers) = (resp.status(), resp.headers().clone());
    let bytes = resp
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    (code, headers, bytes)
}

async fn hand_off(e: &Env, message: &str) -> (Value, String) {
    let (code, c) = call(
        e,
        "POST",
        &format!("{A}/a/display/control"),
        Some(json!({"holder": "human", "message": message})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{c}");
    let link = c["link"].as_str().unwrap().to_owned();
    let path = link[link.find("/handoffs/").unwrap()..].to_owned();
    (c, path)
}

#[tokio::test]
async fn a_handoff_link_opens_a_page_for_one_person_and_done_hands_back() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    desk_agent(&e).await;
    let got = fake_vnc(&e).await;
    let (c, path) = hand_off(&e, "log in to the bank").await;
    assert_eq!(c["holder"], "human");
    assert!(c["link"].as_str().unwrap().starts_with("http://"), "{c}");
    let secret = path.rsplit('/').next().unwrap().to_owned();
    assert!(secret.len() >= 43, "{secret}");

    let (code, h, body) = link_call(&e, "GET", &path).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(h["referrer-policy"], "no-referrer");
    assert_eq!(h["cache-control"], "no-store");
    assert!(String::from_utf8(body).unwrap().contains("page.js"));
    let (code, _, body) = link_call(&e, "GET", "/handoffs/_assets/novnc/core/rfb.js").await;
    assert_eq!(code, StatusCode::OK);
    assert!(!body.is_empty());
    let (code, _, info) = link_call(&e, "GET", &format!("{path}/info")).await;
    assert_eq!(code, StatusCode::OK);
    let info: Value = serde_json::from_slice(&info).unwrap();
    assert_eq!(info["message"], "log in to the bank");

    let wrong = format!("{}x", &path[..path.len() - 1]);
    for p in [wrong.as_str(), "/handoffs/me/a", "/handoffs/me/nobody/s"] {
        let (code, _, b) = link_call(&e, "GET", p).await;
        assert_eq!(code, StatusCode::NOT_FOUND, "{p}");
        assert!(String::from_utf8_lossy(&b).contains("handoff_over"), "{p}");
    }

    // Owners see the open link; the journal never does.
    let (_, now) = call(&e, "GET", &format!("{A}/a/display/control"), None).await;
    assert_eq!(now["link"], c["link"]);

    let base = listen(&e).await;
    let (mut person, _) = tokio_tungstenite::connect_async(format!("{base}{path}/vnc"))
        .await
        .unwrap();
    assert!(
        tokio_tungstenite::connect_async(format!("{base}{path}/vnc"))
            .await
            .is_err(),
        "one person at a time"
    );
    {
        use futures_util::SinkExt;
        use tokio_tungstenite::tungstenite::Message as M;
        const KEY: [u8; 8] = [4, 1, 0, 0, 0, 0, 0, 0x61];
        let hello = b"RFB 003.008\n\x01\x01".to_vec();
        person
            .send(M::Binary([hello.as_slice(), &KEY].concat().into()))
            .await
            .unwrap();
        let want = hello.len() + KEY.len();
        for _ in 0..300 {
            if got.lock().unwrap().len() >= want {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            got.lock().unwrap().ends_with(&KEY),
            "the person's key reached the display"
        );
    }

    let (code, _, done) = link_call(&e, "POST", &format!("{path}/done")).await;
    assert_eq!(code, StatusCode::OK);
    let done: Value = serde_json::from_slice(&done).unwrap();
    assert_eq!(
        (done["holder"].clone(), done["end"].clone()),
        (json!("agent"), json!("done"))
    );
    let (code, _, _) = link_call(&e, "GET", &path).await;
    assert_eq!(
        code,
        StatusCode::NOT_FOUND,
        "the link dies with the handoff"
    );
    let (_, w) = call(
        &e,
        "GET",
        &format!("{A}/a/display/control/wait?timeout_s=1"),
        None,
    )
    .await;
    assert_eq!(
        (w["holder"].clone(), w["end"].clone()),
        (json!("agent"), json!("done"))
    );

    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    assert!(
        !evs.to_string().contains(&secret),
        "no secret in the journal"
    );
    let ends: Vec<Value> = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|ev| ev["type"] == "display_control")
        .map(|ev| ev["payload"]["end"].clone())
        .collect();
    assert_eq!(ends, [Value::Null, json!("done")]);
}

#[tokio::test]
async fn a_waiting_agent_hears_a_cancel_and_live_views_are_view_only_by_default() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    desk_agent(&e).await;
    let (_, s) = call(&e, "GET", &format!("{A}/a/display/control"), None).await;
    assert_eq!(
        s["holder"], "agent",
        "the agent holds its display by default"
    );
    let (_, path) = hand_off(&e, "approve the payment").await;
    let waiting = {
        let e2 = e.app.clone();
        tokio::spawn(async move {
            let resp = e2
                .oneshot(
                    Request::builder()
                        .uri(format!("{A}/a/display/control/wait?timeout_s=30"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let b = resp.into_body().collect().await.unwrap().to_bytes();
            serde_json::from_slice::<Value>(&b).unwrap()
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!waiting.is_finished(), "still a person's");
    let (code, _) = call(
        &e,
        "POST",
        &format!("{A}/a/display/control"),
        Some(json!({"holder": "agent"})),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let w = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (w["holder"].clone(), w["end"].clone()),
        (json!("agent"), json!("cancelled"))
    );
    let (code, _, _) = link_call(&e, "GET", &path).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    for bad in ["0", "301"] {
        let (code, _) = call(
            &e,
            "GET",
            &format!("{A}/a/display/control/wait?timeout_s={bad}"),
            None,
        )
        .await;
        assert!(code.is_client_error(), "{bad}");
    }
}

#[tokio::test]
async fn a_handoff_outlives_a_suspend_and_its_link_wakes_the_agent() {
    let e = env_with(display_fake(), owner("me"), Duration::from_secs(600)).await;
    desk_agent(&e).await;
    let (_, path) = hand_off(&e, "solve the captcha").await;
    let uid = uid_of(&e, "a").await;
    e.mgr.suspend(&uid, "idle").await;
    reach(&e, "a", "Suspended").await;

    // Waiting reads the kept handoff and leaves the agent asleep.
    let (_, w) = call(
        &e,
        "GET",
        &format!("{A}/a/display/control/wait?timeout_s=1"),
        None,
    )
    .await;
    assert_eq!(
        (w["holder"].clone(), w["message"].clone()),
        (json!("human"), json!("solve the captcha"))
    );
    let (code, _, _) = link_call(&e, "GET", &format!("{}x", &path[..path.len() - 1])).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    assert_eq!(
        phase(&e, "a").await,
        "Suspended",
        "a wrong link wakes nothing"
    );

    let (code, _, info) = link_call(&e, "GET", &format!("{path}/info")).await;
    assert_eq!(code, StatusCode::OK);
    let info: Value = serde_json::from_slice(&info).unwrap();
    assert_eq!(info["holder"], "human");
    assert_eq!(
        phase(&e, "a").await,
        "Suspended",
        "a page polling its info wakes nothing"
    );
    // Done wakes the agent, which takes the handoff back from disk before ending it.
    let (code, _, _) = link_call(&e, "POST", &format!("{path}/done")).await;
    assert_eq!(code, StatusCode::OK);
    assert!(
        !e.state
            .path()
            .join("handoffs")
            .join("me")
            .join(format!("{uid}.json"))
            .exists()
    );
}

// ---- An agent's command. ----

async fn processes(e: &Env, name: &str) -> Vec<Value> {
    let (code, list) = tool(e, name, "process_list", json!({})).await;
    assert_eq!(code, StatusCode::OK, "{list}");
    list["processes"].as_array().unwrap().clone()
}

#[tokio::test]
async fn a_new_agent_starts_its_command_with_its_env() {
    let e = env().await;
    agent(
        &e,
        "a",
        json!({"class": "default", "command": ["serve", "--port", "8080"], "env": [{"name": "TOKEN", "value": "t1"}]}),
    )
    .await;
    let list = processes(&e, "a").await;
    assert_eq!(list.len(), 1, "{list:?}");
    assert_eq!(list[0]["name"], "serve", "{list:?}");
    assert_eq!(list[0]["args"], json!(["--port", "8080"]));
    assert_eq!(list[0]["state"], "running");
    assert_eq!(list[0]["command"], true, "{list:?}");
    until("it started", || e.fake.started_serves() == 1).await;
    assert!(e.fake.serve_env.lock().unwrap()[0].contains(&"TOKEN=t1".to_string()));
    assert!(
        e.fake.serve_timeouts.lock().unwrap()[0] > crate::agents::tools::MAX_LIFETIME,
        "a startup command outlives a background process's cap"
    );
    let id = list[0]["process_id"].as_str().unwrap();
    wait_for(async || {
        let (_, logs) = tool(&e, "a", "process_logs", json!({"process_id": id})).await;
        logs["entries"][0]["data"] == "listening\n"
    })
    .await;
    assert!(
        journal_types(&e, "a")
            .await
            .contains(&"process_start".to_string())
    );
}

#[tokio::test]
async fn a_command_that_cant_start_leaves_the_agent_running() {
    let e = env().await;
    let (code, body) = class_with(
        &e,
        "big",
        json!({"runtimeClass": "fake", "env": [format!("BIG={}", "x".repeat(basera_platform::MAX_COMMAND))]}),
    )
    .await;
    assert!(code.is_success(), "{body}");
    agent(&e, "a", json!({"class": "big", "command": ["serve"]})).await;
    assert!(processes(&e, "a").await.is_empty());
    assert_eq!(phase(&e, "a").await, "Running");
    assert!(
        journal_types(&e, "a")
            .await
            .contains(&"command_failed".to_string())
    );

    agent(&e, "b", json!({"class": "default", "command": ["missing"]})).await;
    wait_for(async || processes(&e, "b").await[0]["state"] == "failed").await;
    assert_eq!(phase(&e, "b").await, "Running");
}

#[tokio::test]
async fn a_memory_resume_keeps_the_command_and_a_fresh_start_runs_it_again() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    let spec = json!({"class": "default", "command": ["serve"]});
    agent(&e, "a", spec.clone()).await;
    write(&e, "a", "notes.txt", "v1").await;
    until("it started", || e.fake.started_serves() == 1).await;

    suspend_and_save(&e, "a").await;
    agent(&e, "a", spec.clone()).await;
    let list = processes(&e, "a").await;
    assert_eq!(list.len(), 1, "the one it had, not a second: {list:?}");
    assert_eq!(list[0]["state"], "running");
    assert_eq!(list[0]["command"], true, "still marked after a restore");
    assert_eq!(e.fake.started_serves(), 1);

    let (code, snap) = call(
        &e,
        "POST",
        &format!("{A}/a/snapshots"),
        Some(json!({"name": "files", "memory": false})),
    )
    .await;
    assert_eq!(code, StatusCode::CREATED, "{snap}");
    let (code, out) = call(
        &e,
        "POST",
        &format!("{A}/a/rollback"),
        Some(json!({"snapshot": "files"})),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(out["memory"], false);
    until("started again", || e.fake.started_serves() == 2).await;
    assert_eq!(processes(&e, "a").await.len(), 1);
}

#[tokio::test]
async fn a_checkpoint_that_wont_restore_starts_the_command_again() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    let spec = json!({"class": "default", "command": ["serve"]});
    agent(&e, "a", spec.clone()).await;
    processes(&e, "a").await;
    until("it started", || e.fake.started_serves() == 1).await;
    suspend_and_save(&e, "a").await;
    e.fake
        .fail_restore
        .store(true, std::sync::atomic::Ordering::SeqCst);
    agent(&e, "a", spec).await;
    let list = processes(&e, "a").await;
    assert_eq!(list.len(), 1, "{list:?}");
    assert_eq!(list[0]["state"], "running");
    assert_eq!(e.fake.started_serves(), 2);
}

#[tokio::test]
async fn a_crashed_agent_restarted_on_demand_starts_its_command_again() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default", "command": ["serve"]})).await;
    processes(&e, "a").await;
    until("it started", || e.fake.started_serves() == 1).await;
    let uid = uid_of(&e, "a").await;
    e.fake.kill(&uid, false);
    wait_phase(&e, "a", "Failed").await;
    let list = processes(&e, "a").await;
    assert_eq!(list.len(), 1, "the new sandbox's only: {list:?}");
    assert_eq!(list[0]["state"], "running");
    assert_eq!(e.fake.started_serves(), 2);
}

#[tokio::test]
async fn a_changed_command_applies_at_the_next_fresh_start() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default", "command": ["serve"]})).await;
    processes(&e, "a").await;
    until("it started", || e.fake.started_serves() == 1).await;
    agent(
        &e,
        "a",
        json!({"class": "default", "command": ["serve", "--v2"]}),
    )
    .await;
    let list = processes(&e, "a").await;
    assert_eq!(list.len(), 1, "nothing restarted: {list:?}");
    assert_eq!(list[0]["args"], json!([]));

    let uid = uid_of(&e, "a").await;
    e.fake.kill(&uid, false);
    wait_phase(&e, "a", "Failed").await;
    assert_eq!(processes(&e, "a").await[0]["args"], json!(["--v2"]));
}

#[tokio::test]
async fn the_command_alone_lets_the_agent_go_idle_another_process_does_not() {
    let e = env_with(Fake::default(), owner("me"), Duration::from_millis(200)).await;
    agent(&e, "a", json!({"class": "default", "command": ["serve"]})).await;
    assert_eq!(processes(&e, "a").await[0]["state"], "running");
    agent(&e, "b", json!({"class": "default"})).await;
    let (code, p) = tool(&e, "b", "process_start", json!({"program": "serve"})).await;
    assert_eq!(code, StatusCode::OK, "{p}");
    let (_, got) = tool(
        &e,
        "b",
        "process_get",
        json!({"process_id": p["process_id"]}),
    )
    .await;
    assert_eq!(got["command"], false, "{got}");
    wait_phase(&e, "a", "Suspended").await;
    // Well past b's idle time since its last call, with the idle loop run several times.
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(
        phase(&e, "b").await,
        "Running",
        "a background process keeps it awake"
    );
}

#[tokio::test]
async fn a_fresh_warm_slot_starts_the_command_of_the_agent_that_claims_it() {
    let e = env().await;
    warm_class(&e, "warm", 1).await;
    until("one slot", || warm_slots(&e).len() == 1).await;
    agent(
        &e,
        "a",
        json!({"class": "warm", "state": "Running", "command": ["serve"]}),
    )
    .await;
    wait_phase(&e, "a", "Running").await;
    assert!(
        !e.fake.created.lock().unwrap().contains(&"a".to_string()),
        "it took the slot"
    );
    let list = processes(&e, "a").await;
    assert_eq!(list.len(), 1, "{list:?}");
    assert_eq!(list[0]["name"], "serve");
    until("it started", || e.fake.started_serves() == 1).await;
}

#[tokio::test]
async fn a_warm_slot_restored_from_a_snapshot_starts_no_second_command() {
    let fake = Fake {
        can_checkpoint: true,
        ..Default::default()
    };
    let (e, _store, _dir) = env_snapshots(fake).await;
    agent(
        &e,
        "src",
        json!({"class": "default", "state": "Running", "command": ["serve"]}),
    )
    .await;
    until("it started", || e.fake.started_serves() == 1).await;
    let (code, snap) = snapshot(&e, "src", "up").await;
    assert_eq!(code, StatusCode::CREATED, "{snap}");
    let from = json!({"agent": "src", "snapshot": "up"});
    let (code, body) = class_with(
        &e,
        "desk",
        json!({"runtimeClass": "fake", "warmPool": 1, "warmFrom": from}),
    )
    .await;
    assert!(code.is_success(), "{body}");
    until("a slot restored from the snapshot", || {
        e.fake
            .restored
            .lock()
            .unwrap()
            .iter()
            .any(|n| n.starts_with("warm-"))
    })
    .await;

    agent(
        &e,
        "a",
        json!({"class": "desk", "from": from, "state": "Running", "command": ["serve"]}),
    )
    .await;
    wait_phase(&e, "a", "Running").await;
    assert!(!e.fake.created.lock().unwrap().contains(&"a".to_string()));
    let list = processes(&e, "a").await;
    assert_eq!(list.len(), 1, "the snapshot's own: {list:?}");
    assert_eq!(list[0]["state"], "running");
    assert_eq!(e.fake.started_serves(), 1);
}

#[tokio::test]
async fn admission_refuses_a_command_without_a_program_or_past_the_cap() {
    let e = env().await;
    let half = "x".repeat(basera_platform::MAX_COMMAND / 2 + 1);
    let whole = "x".repeat(basera_platform::MAX_COMMAND);
    for (why, spec) in [
        ("no program", json!({"class": "default", "command": [""]})),
        (
            "env alone",
            json!({"class": "default", "command": [], "env": [{"name": "A", "value": whole}]}),
        ),
        (
            "past the cap",
            json!({"class": "default", "command": ["echo", whole]}),
        ),
        (
            "past the cap with its env",
            json!({"class": "default", "command": ["echo", half], "env": [{"name": "A", "value": half}]}),
        ),
    ] {
        let (code, out) = put(
            &e,
            &format!("{A}/a"),
            json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "a"}, "spec": spec}),
        )
        .await;
        if why == "env alone" {
            assert!(code.is_success(), "checked per call, not here: {out}");
            continue;
        }
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{why}: {out}");
        assert!(out.to_string().contains("command"), "{why}: {out}");
    }
}

#[tokio::test]
async fn a_grant_host_with_a_bad_network_is_refused_when_written() {
    let e = env().await;
    let net = |host: &str| json!({"net": [{"proto": "tcp", "port": 443, "host": host}]});
    for (uri, kind, spec) in [
        ("policies/default", "Policy", net("1.2.3.0/33")),
        (
            "agentclasses/c",
            "AgentClass",
            json!({"runtimeClass": "fake", "policy": net("example.com/24")}),
        ),
        (
            "agents/a",
            "Agent",
            json!({"class": "default", "policy": net("2001:db8::/129")}),
        ),
    ] {
        let name = uri.rsplit('/').next().unwrap();
        let (code, body) = put(&e, &format!("/apis/basera.dev/v1alpha1/{uri}"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": kind, "metadata": {"name": name}, "spec": spec})).await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{kind}: {body}");
        assert!(
            body.to_string()
                .contains("not a valid IP address or network"),
            "{kind}: {body}"
        );
    }
    let (code, body) = put(&e, "/apis/basera.dev/v1alpha1/policies/default", json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Policy", "metadata": {"name": "default"}, "spec": net("1.1.1.0/24")})).await;
    assert!(code.is_success(), "{body}");
}

#[tokio::test]
async fn a_chunk_takes_a_stored_bad_network_from_its_router() {
    let e = env().await;
    let secret = "k".repeat(40);
    let app = crate::routes_remote(
        e.store.clone(),
        Some(e.mgr.clone()),
        Some(crate::cluster_auth::ClusterTrust::new(secret.clone()).unwrap()),
    )
    .unwrap();
    let body = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Policy", "metadata": {"name": "default"},
        "spec": {"net": [{"proto": "tcp", "port": 443, "host": "1.2.3.0/33"}]}});
    let req = Request::builder()
        .method("PUT")
        .uri("/apis/basera.dev/v1alpha1/policies/default")
        .header("x-basera-cluster-secret", &secret)
        .header("x-basera-tenant", "acme")
        .header("x-basera-principal", "router")
        .header("x-basera-admin", "true")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = tower::ServiceExt::oneshot(app, req).await.unwrap();
    assert!(
        resp.status().is_success(),
        "the router checked the write; a replay never blocks a chunk: {}",
        resp.status()
    );
}

/// Posts `path` three times on one connection, each body written after its headers as a pooling
/// client does, and fails unless every reply arrives whole on that same connection.
async fn keeps_its_connection(addr: std::net::SocketAddr, path: &str) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "POST {path} HTTP/1.1\r\nhost: t\r\nx-protocol-version: 3\r\n\
         content-type: application/json\r\ncontent-length: 2\r\n\r\n"
    );
    for i in 0..3 {
        s.write_all(head.as_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        s.write_all(b"{}").await.unwrap();
        let mut buf = Vec::new();
        let (head_end, len) = loop {
            let mut chunk = [0u8; 4096];
            let n = s.read(&mut chunk).await.unwrap();
            assert!(n > 0, "{path} request {i}: the connection closed");
            buf.extend_from_slice(&chunk[..n]);
            if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&buf[..end]).to_lowercase();
                let len: usize = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .map(|v| v.trim().parse().unwrap())
                    .unwrap();
                break (end + 4, len);
            }
        };
        while buf.len() < head_end + len {
            let mut chunk = [0u8; 4096];
            let n = s.read(&mut chunk).await.unwrap();
            assert!(n > 0, "{path} request {i}: the reply was cut short");
            buf.extend_from_slice(&chunk[..n]);
        }
    }
}

#[tokio::test]
async fn a_post_whose_body_arrives_late_keeps_its_connection() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let gateway = crate::gateway::router(
        e.mgr.clone(),
        crate::gateway::GatewayConfig {
            tenant: "me".into(),
            agent_header: "x-agent".into(),
        },
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, gateway).await.unwrap() });
    keeps_its_connection(addr, "/v1/tools/list").await;
    let api = listen(&e).await;
    let addr = api.trim_start_matches("ws://").parse().unwrap();
    keeps_its_connection(addr, &format!("{A}/a/interpreters/none/restart")).await;
}
