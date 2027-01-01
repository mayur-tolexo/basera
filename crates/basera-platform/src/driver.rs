use async_trait::async_trait;
use basera_core::{AgentName, Checkpoint, Isolation, PolicyLayers, TenantId, Tier};
use basera_policy::Layers;
use basera_policy::wire::WatchEvent;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug, thiserror::Error)]
pub enum PlatformError {
    #[error("{what} is not supported on {platform}: {hint}")]
    Unsupported {
        what: &'static str,
        platform: &'static str,
        hint: &'static str,
    },
    #[error("policy denied {action} on {target}")]
    PolicyDenied {
        action: &'static str,
        target: String,
    },
    #[error("sandbox {0} not found")]
    NotFound(String),
    #[error("{0}")]
    Timeout(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Driver(String),
    /// Nothing accepted the connection: no program listens on the agent's port.
    #[error("{0}")]
    Refused(String),
    /// What was asked for is in use: an interpreter context running a cell.
    #[error("{0}")]
    Busy(String),
    /// What was asked for already exists: an interpreter context of that name.
    #[error("{0}")]
    Exists(String),
    /// A limit was reached: the interpreter contexts an agent may have.
    #[error("{0}")]
    Exhausted(String),
    /// A workspace path resolved out of the workspace (a symlink, say).
    #[error("{0}")]
    OutsideWorkspace(String),
}

/// The agent a call acts on. `uid` separates an agent from a deleted one that had the same name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRef {
    pub tenant: TenantId,
    pub name: AgentName,
    pub uid: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WorkerId(pub String);

/// Mirrors the `exec` tool's input in the MCP catalogue.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecSpec {
    pub program: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<PathBuf>,
    /// Fed to the program's standard input, which is then closed; none reads as empty input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stdin: Option<String>,
}

/// The most `stdin` an `exec` or `process_start` takes: half the 1 MiB request body, so the
/// call's JSON (escapes included) still fits. Larger input goes to a file with `files/raw`.
pub const MAX_STDIN: usize = 512 << 10;

/// The most bytes of program, arguments and environment a command takes: the sandbox reads
/// them in one message, which JSON escapes may double.
pub const MAX_COMMAND: usize = basera_policy::wire::MAX_MESSAGE;

/// Picks bash where the image has one, else sh, inside the sandbox: no need to know the image.
const DEFAULT_SHELL: &str = r#"for b in /bin/bash /usr/bin/bash; do [ -x "$b" ] && exec "$b" "$@"; done; exec /bin/sh "$@""#;

/// The program and arguments of a terminal that names no program: bash if the image has it at
/// /bin or /usr/bin, else sh, given `args`.
pub fn default_shell(args: &[String]) -> (String, Vec<String>) {
    let mut a = vec!["-c".to_owned(), DEFAULT_SHELL.to_owned(), "sh".to_owned()];
    a.extend(args.iter().cloned());
    ("/bin/sh".to_owned(), a)
}

/// Mirrors the `exec` tool's output in the MCP catalogue, plus what Basera observed itself.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecOutput {
    pub stdout: String,
    pub stderr: String,
    pub exit_code: i32,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub timed_out: bool,
    /// The program never started: the sandbox refused or could not set it up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup_failure: Option<SetupFailure>,
    /// Killed for the sandbox's memory, inside it: only its own process died.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub oom_killed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetupFailure {
    pub stage: String,
    pub errno: i32,
    pub message: String,
}

impl SetupFailure {
    /// Refused by policy, as opposed to missing or broken.
    pub fn is_denial(&self) -> bool {
        self.errno == 13 || self.errno == 1
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Chunk {
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
}

/// Signals a running program can be sent while `exec` is in flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Signal {
    Term,
    Int,
    Kill,
    Hup,
    Quit,
}

impl Signal {
    /// The Linux signal number.
    pub fn number(self) -> i32 {
        match self {
            Signal::Hup => 1,
            Signal::Int => 2,
            Signal::Quit => 3,
            Signal::Kill => 9,
            Signal::Term => 15,
        }
    }

    /// From its name without `SIG`, as clients send it: `INT`, `TERM`, `KILL`, `HUP`, `QUIT`.
    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "HUP" => Signal::Hup,
            "INT" => Signal::Int,
            "QUIT" => Signal::Quit,
            "KILL" => Signal::Kill,
            "TERM" => Signal::Term,
            _ => return None,
        })
    }
}

/// A Linux signal's name without `SIG`, for the common ones a program dies of.
pub fn signal_name(number: i32) -> Option<&'static str> {
    Some(match number {
        1 => "HUP",
        2 => "INT",
        3 => "QUIT",
        4 => "ILL",
        5 => "TRAP",
        6 => "ABRT",
        7 => "BUS",
        8 => "FPE",
        9 => "KILL",
        10 => "USR1",
        11 => "SEGV",
        12 => "USR2",
        13 => "PIPE",
        14 => "ALRM",
        15 => "TERM",
        24 => "XCPU",
        25 => "XFSZ",
        _ => return None,
    })
}

/// How a program ended: its exit code, or the signal that killed it (`code` is then 128 + it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExitStatus {
    pub code: i32,
    pub signal: Option<i32>,
}

impl ExitStatus {
    pub fn killed(signal: i32) -> Self {
        Self {
            code: 128 + signal,
            signal: Some(signal),
        }
    }
}

/// A program whose standard streams are byte pipes to the caller, with no terminal between.
/// Dropping `stdin` ends its input. Dropping `signals` kills it; `exit` then says how it ended.
pub struct PipeHandle {
    pub stdin: Box<dyn tokio::io::AsyncWrite + Send + Unpin>,
    pub stdout: Box<dyn tokio::io::AsyncRead + Send + Unpin>,
    pub stderr: Box<dyn tokio::io::AsyncRead + Send + Unpin>,
    pub signals: tokio::sync::mpsc::Sender<Signal>,
    pub exit: tokio::sync::oneshot::Receiver<ExitStatus>,
}

impl std::fmt::Debug for PipeHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipeHandle").finish_non_exhaustive()
    }
}

/// A terminal's window size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PtySize {
    pub cols: u16,
    pub rows: u16,
}

/// What a client sends a running terminal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PtyInput {
    Data(Vec<u8>),
    Resize(PtySize),
    Signal(Signal),
}

/// A program running on a terminal. `output` ends when the program and everything holding the
/// terminal has gone; `exit` then carries the exit code (128 + signal when killed).
#[derive(Debug)]
pub struct PtyHandle {
    pub output: tokio::sync::mpsc::Receiver<Vec<u8>>,
    pub input: tokio::sync::mpsc::Sender<PtyInput>,
    pub exit: tokio::sync::oneshot::Receiver<i32>,
}

/// Where output goes and how to signal the program while it runs.
#[derive(Debug, Default)]
pub struct ExecIo {
    pub sink: Option<tokio::sync::mpsc::Sender<Chunk>>,
    pub signals: Option<tokio::sync::mpsc::Receiver<Signal>>,
    /// Told the command's id once it runs, for [`Isolator::reattach`] after a checkpoint.
    pub started: Option<tokio::sync::oneshot::Sender<u64>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecLimits {
    pub timeout: Duration,
    /// Per stream; output beyond it is dropped and `truncated` is set.
    pub max_output: usize,
}

impl Default for ExecLimits {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(300),
            max_output: 1 << 20,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InterpreterOutput {
    pub stdout: String,
    pub stderr: String,
    /// The exception the cell raised, if any.
    #[serde(default)]
    pub error: Option<InterpreterError>,
    /// What the cell showed: its last expression's value and anything passed to `display()`.
    #[serde(default)]
    pub results: Vec<InterpreterResult>,
    /// The cell's number in its context, as a notebook counts them.
    #[serde(default)]
    pub execution_count: Option<u64>,
    /// Output past the cap was dropped.
    #[serde(default)]
    pub truncated: bool,
    /// The cell ran past its timeout and was interrupted; the context's state was kept.
    #[serde(default)]
    pub timed_out: bool,
    /// The interpreter's resident memory when the cell ended, where it can tell.
    #[serde(default)]
    pub memory_bytes: Option<u64>,
    /// The context's [`InterpreterContext::generation`] after the cell.
    #[serde(default)]
    pub generation: Option<String>,
}

/// One value a cell showed, as MIME type → data: `text/plain` always, and `text/html`,
/// `image/png` (base64), `application/json`, ... where the object offers them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InterpreterResult {
    pub data: serde_json::Map<String, serde_json::Value>,
    /// The cell's last expression, rather than something it passed to `display()`.
    pub main: bool,
}

/// What a running cell produces, as it happens.
#[derive(Debug, Clone, PartialEq)]
pub enum InterpreterEvent {
    Stdout(String),
    Stderr(String),
    Result(InterpreterResult),
    Error(InterpreterError),
}

/// Where a running cell's events go.
pub type InterpreterSink = tokio::sync::mpsc::Sender<InterpreterEvent>;

/// One cell to run in a context.
#[derive(Debug, Clone, Default)]
pub struct InterpreterRequest {
    pub context: String,
    pub code: String,
    /// `KEY=VALUE` the interpreter starts with, as a command would: the image's `PATH` finds its Python.
    pub env: Vec<String>,
    /// Environment for this cell and the processes it starts.
    pub envs: Vec<(String, String)>,
    /// Interrupted at this, then killed with its state if it hasn't stopped [`INTERRUPT_GRACE`]
    /// later.
    pub timeout: Duration,
    /// Wait for a context that is running another cell, rather than fail with `Busy`.
    pub wait: bool,
}

/// One interpreter context of an agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InterpreterContext {
    pub id: String,
    /// Running a cell now.
    pub busy: bool,
    /// Its working directory.
    pub cwd: PathBuf,
    /// The interpreter's resident memory after its last cell; `None` before its first, or where
    /// the runtime can't tell.
    pub memory_bytes: Option<u64>,
    /// Changes whenever the context loses its state (its interpreter killed, restarted or
    /// gone with the agent), so a caller can tell its variables are gone.
    pub generation: String,
}

/// The most interpreter contexts an agent may have at once.
pub const MAX_CONTEXTS: usize = 16;

/// How long an interrupted cell has to stop before its kernel is killed.
pub const INTERRUPT_GRACE: Duration = Duration::from_secs(5);
/// The most output one cell keeps, streamed or not.
pub const MAX_CELL_OUTPUT: usize = 1 << 20;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InterpreterError {
    pub name: String,
    pub value: String,
    pub traceback: String,
}

/// A UUID's last group (its random bits), else `name`: short enough for a prompt.
pub fn short_hostname(name: &str) -> String {
    let b = name.as_bytes();
    let uuid = b.len() == 36
        && b.iter().enumerate().all(|(i, c)| match i {
            8 | 13 | 18 | 23 => *c == b'-',
            _ => c.is_ascii_hexdigit(),
        });
    if uuid {
        name[24..].to_ascii_lowercase()
    } else {
        name.to_owned()
    }
}

/// An agent's transparent egress link: its address and the gateway ports its TCP and UDP go to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransparentNet {
    pub address: std::net::Ipv4Addr,
    pub tcp_port: u16,
    pub udp_port: u16,
}

impl TransparentNet {
    /// Every agent's address on its link: the same for all, so a fork or a restore elsewhere
    /// finds the one its checkpoint holds; the chunk tells links apart by interface.
    pub const ADDRESS: std::net::Ipv4Addr = std::net::Ipv4Addr::new(10, 64, 0, 2);
    /// Bits of the packet mark that name a link; clear of the low bits kube-proxy and CNIs use.
    pub const MARK_MASK: u32 = 0xffff_0000;

    /// The mark on the link's traffic, from its gateway's TCP port (unique on a chunk).
    pub fn mark(tcp_port: u16) -> u32 {
        u32::from(tcp_port) << 16
    }

    /// The chunk-side interface of agent `uid`'s link: at most 15 bytes, as the kernel allows.
    pub fn link_name(uid: &str) -> String {
        // The tail: a UUIDv7's head is its timestamp, shared by agents made in the same millisecond.
        let alnum: Vec<char> = uid.chars().filter(char::is_ascii_alphanumeric).collect();
        let short: String = alnum[alnum.len().saturating_sub(12)..].iter().collect();
        format!("bx{short}")
    }

    /// The name 0.10.1 and earlier gave agent `uid`'s link, so its leftovers can be found.
    pub fn legacy_link_name(uid: &str) -> String {
        let short: String = uid
            .chars()
            .filter(char::is_ascii_alphanumeric)
            .take(12)
            .collect();
        format!("bx{short}")
    }
}

/// A pulled image, ready to be a sandbox's root.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxImage {
    /// The shared, read-only unpacked image.
    pub rootfs: PathBuf,
    /// This agent's own directory on local disk for writes outside the workspace (runsc keeps
    /// an unlinked filestore there). Kept across suspend, removed with the agent.
    pub overlay: PathBuf,
}

/// Limits from `spec.resources`, already parsed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLimits {
    pub cpu_millis: Option<u64>,
    pub memory_bytes: Option<u64>,
    pub pids: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxSpec {
    pub layers: Layers,
    pub resources: ResourceLimits,
    pub min_landlock_abi: u32,
    /// Host path of this agent's egress gateway socket, mounted into the sandbox.
    #[serde(default)]
    pub egress_socket: Option<PathBuf>,
    /// A network of the agent's own whose every packet the host redirects to its gateway
    /// (RFC-0017); without it the agent has no network but the gateway socket.
    #[serde(default)]
    pub transparent: Option<TransparentNet>,
    /// Host path for this agent's ports socket, through which the daemon reaches its local
    /// ports. Runtimes that keep their own per-agent directory may place it there instead.
    #[serde(default)]
    pub ports_socket: Option<PathBuf>,
    /// An unpacked OCI image to use as the root filesystem instead of the host's.
    #[serde(default)]
    pub image: Option<SandboxImage>,
    /// Commands run as root, and the image is the lower layer of a root filesystem whose
    /// writes go to `image.overlay` as plain files (`upper/`), kept across stops.
    #[serde(default)]
    pub root: bool,
    /// Runs at the lowest CPU priority until [`Isolator::foreground`]: a warm slot booting
    /// doesn't take CPU from running agents.
    #[serde(default)]
    pub background: bool,
    /// Devices reserved for this sandbox, by class, attached when it starts. Only given to a
    /// runtime whose `capabilities().accelerators` is true.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub accelerators: crate::accelerator::Held,
    /// A display to start once the sandbox is up. Only given to a runtime whose
    /// `capabilities().display` is true; a restore brings back the display its checkpoint has.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display: Option<basera_api::display::DisplaySpec>,
    /// The hostname inside the sandbox; the agent's name when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxStats {
    pub cpu_usage_usec: u64,
    pub memory_bytes: u64,
    pub pids: u32,
}

/// Something a runtime saw a sandbox do, from outside it: programs it ran (including ones its
/// own processes started), their exits, and the connections they tried.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TraceEvent {
    Exec {
        pid: i32,
        program: String,
        args: Vec<String>,
    },
    Exit {
        pid: i32,
        exit_code: i32,
    },
    Connect {
        pid: i32,
        program: String,
        /// `ip:port`, `[ip]:port` or a Unix socket path.
        dst: String,
        /// 0, or the negated errno the connect failed with.
        result: i64,
    },
    /// The runtime dropped this many points it couldn't deliver.
    Dropped {
        count: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRef {
    pub tenant: TenantId,
    pub agent_uid: String,
    pub snapshot_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeCapabilities {
    pub tier: Tier,
    pub isolation: Isolation,
    /// Arbitrary programs (`exec`).
    pub exec: bool,
    pub processes: bool,
    /// A persistent Python interpreter (`interpreter_run`).
    pub interpreter: bool,
    /// Can route the agent's traffic through the daemon's egress gateway.
    #[serde(default)]
    pub egress: bool,
    /// Can give the agent a network whose every packet goes to its gateway (RFC-0017).
    #[serde(default)]
    pub transparent_egress: bool,
    /// Can freeze a running agent in place (memory and processes kept) and thaw it.
    #[serde(default)]
    pub freeze: bool,
    /// Can use an OCI image as the root filesystem (`spec.image`).
    #[serde(default)]
    pub images: bool,
    /// Can run a program on a terminal (`pty`).
    #[serde(default)]
    pub pty: bool,
    /// Can run a program with its standard streams as binary pipes to the caller (`pipe`).
    #[serde(default)]
    pub pipes: bool,
    /// Can reach a port the agent listens on from outside (`connect_port`).
    #[serde(default)]
    pub ports: bool,
    /// Can attach whole accelerator devices at sandbox start (`spec.resources.accelerators`).
    #[serde(default)]
    pub accelerators: bool,
    /// Can give an agent a display it sees and drives (`spec.display`).
    #[serde(default)]
    pub display: bool,
    pub checkpoint: Checkpoint,
    /// Why the runtime cannot run on this host, if it cannot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetPolicyCapabilities {
    pub default_deny: bool,
    pub port_rules: bool,
    pub host_rules: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsPolicyCapabilities {
    /// Landlock ABI version enforced, if Landlock is the mechanism.
    pub landlock_abi: Option<u32>,
    pub stacked_layers: bool,
}

/// A byte stream to a port inside a sandbox.
pub trait PortStream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin> PortStream for T {}

/// How [`WorkspaceFiles::write`] opens its file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteAt {
    pub offset: u64,
    /// Create the file and its missing parents.
    pub create: bool,
    pub truncate: bool,
    /// The bytes are on disk before [`FileWriter::finish`] answers.
    pub sync: bool,
}

/// Workspace changes a runtime makes from inside a running sandbox, so the agent sees them as
/// its own: its file watchers wake, and what they create belongs to the user it runs as. Paths
/// are relative to the workspace and resolve beneath it; errors from the filesystem come back
/// as [`PlatformError::Io`], a path that leaves it as [`PlatformError::OutsideWorkspace`].
#[async_trait]
pub trait WorkspaceFiles: Send + Sync {
    async fn write(&self, path: &Path, at: WriteAt) -> Result<Box<dyn FileWriter>, PlatformError>;
    async fn set_len(&self, path: &Path, len: u64) -> Result<(), PlatformError>;
    /// False when there was nothing at `path`.
    async fn remove(&self, path: &Path, recursive: bool) -> Result<bool, PlatformError>;
    /// Creates the destination's missing parents.
    async fn rename(&self, from: &Path, to: &Path) -> Result<(), PlatformError>;
}

/// A file [`WorkspaceFiles::write`] opened.
#[async_trait]
pub trait FileWriter: Send {
    /// The file's length when it was opened.
    fn size(&self) -> u64;
    async fn write(&mut self, bytes: &[u8]) -> Result<(), PlatformError>;
    /// Ends the write: the bytes that reached the file, or why they didn't, which is the
    /// filesystem's reason even after a failed [`Self::write`].
    async fn finish(self: Box<Self>) -> Result<u64, PlatformError>;
}

/// Runs sandboxes for one tier. A worker is created already running; `stop` ends every
/// process in it and leaves the agent's workspace alone.
#[async_trait]
pub trait Isolator: Send + Sync {
    fn capabilities(&self) -> RuntimeCapabilities;
    async fn create(
        &self,
        agent: &AgentRef,
        workspace: &Path,
        spec: &SandboxSpec,
    ) -> Result<WorkerId, PlatformError>;
    /// Output is streamed to `io.sink` as it arrives, and also returned, capped, at the end.
    async fn exec(
        &self,
        worker: &WorkerId,
        spec: &ExecSpec,
        limits: ExecLimits,
        io: ExecIo,
    ) -> Result<ExecOutput, PlatformError>;
    /// Runs Python in one of the worker's persistent interpreters, chosen by `context`;
    /// state survives between calls to the same context.
    /// Runs a cell in a persistent Python context, streaming what it produces to `sink` as it
    /// happens. A cell past its timeout is interrupted, keeping the context; one that doesn't
    /// stop [`INTERRUPT_GRACE`] later is killed with its context (`PlatformError::Timeout`).
    async fn interpreter_run(
        &self,
        worker: &WorkerId,
        req: &InterpreterRequest,
        sink: Option<InterpreterSink>,
    ) -> Result<InterpreterOutput, PlatformError>;
    /// The agent's interpreter contexts.
    async fn interpreter_contexts(
        &self,
        _worker: &WorkerId,
    ) -> Result<Vec<InterpreterContext>, PlatformError> {
        Err(PlatformError::Unsupported {
            what: "interpreter contexts",
            platform: "this runtime",
            hint: "use interpreter_run, which creates contexts on first use",
        })
    }
    /// Creates a context that starts in `cwd` (the workspace when `None`). `Exists` if it does,
    /// `Exhausted` past [`MAX_CONTEXTS`].
    async fn interpreter_create(
        &self,
        _worker: &WorkerId,
        _context: &str,
        _cwd: Option<&Path>,
    ) -> Result<(), PlatformError> {
        Err(PlatformError::Unsupported {
            what: "interpreter contexts",
            platform: "this runtime",
            hint: "use interpreter_run, which creates contexts on first use",
        })
    }
    /// Ends a context's interpreter, running or not, losing its state. With `remove` the context
    /// goes too; without, its next cell starts a fresh interpreter in the same `cwd`. False if
    /// there was no such context.
    async fn interpreter_stop(
        &self,
        _worker: &WorkerId,
        _context: &str,
        _remove: bool,
    ) -> Result<bool, PlatformError> {
        Err(PlatformError::Unsupported {
            what: "interpreter contexts",
            platform: "this runtime",
            hint: "use interpreter_run, which creates contexts on first use",
        })
    }
    /// Runs a program on a new terminal of `size`. Only called when `capabilities().pty`.
    async fn pty(
        &self,
        _worker: &WorkerId,
        _spec: &ExecSpec,
        _size: PtySize,
    ) -> Result<PtyHandle, PlatformError> {
        Err(PlatformError::Unsupported {
            what: "terminals",
            platform: "this runtime",
            hint: "use exec or process_start",
        })
    }
    /// Runs a program as `exec` would, its stdin, stdout and stderr streamed to and from the
    /// caller with backpressure: a caller that stops reading stops the program at its next
    /// write. Answers once it runs, so a missing or refused program is an error here. Only
    /// called when `capabilities().pipes`.
    async fn pipe(
        &self,
        _worker: &WorkerId,
        _spec: &ExecSpec,
    ) -> Result<PipeHandle, PlatformError> {
        Err(PlatformError::Unsupported {
            what: "pipe attach",
            platform: "this runtime",
            hint: "use exec, or attach with a terminal",
        })
    }
    /// A connection to 127.0.0.1:`port` inside the sandbox, as a host stream. Fails with
    /// [`PlatformError::Refused`] when nothing listens there. Only called when
    /// `capabilities().ports`.
    async fn connect_port(
        &self,
        _worker: &WorkerId,
        _port: u16,
    ) -> Result<Box<dyn PortStream>, PlatformError> {
        Err(PlatformError::Unsupported {
            what: "ports",
            platform: "this runtime",
            hint: "run the server elsewhere, or call it from inside with exec",
        })
    }
    /// Sends `op` to the sandbox's display and answers its reply as the sandbox wrote it, which
    /// the caller checks. A sandbox without a display answers `Status` with `enabled: false`
    /// and anything else with the error `not_enabled`. Only called when
    /// `capabilities().display`.
    async fn display(
        &self,
        _worker: &WorkerId,
        _op: basera_api::display::Op,
    ) -> Result<basera_api::display::Reply, PlatformError> {
        Err(PlatformError::Unsupported {
            what: "displays",
            platform: "this runtime",
            hint: "use the gvisor runtime",
        })
    }
    /// Where `worker`'s workspace changes are made, when this runtime makes them inside the
    /// sandbox. `None` leaves them to the daemon, on the host: a sandbox on the host's kernel
    /// sees those as its own, and a stopped one has nothing to see.
    fn files(&self, _worker: &WorkerId) -> Option<std::sync::Arc<dyn WorkspaceFiles>> {
        None
    }
    /// Watches the directory `path` (relative to `workspace`, and `max_depth` deep under it when
    /// `recursive`) for changes made inside the sandbox and through [`Self::files`]. Dropping
    /// the receiver ends the watch. The runtime ends it with `Overflow` when changes were lost,
    /// `Stopped` when `path` itself went, and `Suspended` before a checkpoint; the channel closes
    /// without an end when the sandbox stops. Fails as [`WorkspaceFiles`] does for a missing
    /// path or one that leaves the workspace, and with `Exhausted` when the runtime has no
    /// room for another.
    async fn watch(
        &self,
        _worker: &WorkerId,
        _workspace: &Path,
        _path: &Path,
        _recursive: bool,
        _max_depth: usize,
    ) -> Result<tokio::sync::mpsc::Receiver<WatchEvent>, PlatformError> {
        Err(PlatformError::Unsupported {
            what: "watches",
            platform: "this runtime",
            hint: "poll with fs_list or fs_stat",
        })
    }
    async fn stop(&self, worker: &WorkerId) -> Result<(), PlatformError>;
    async fn stats(&self, worker: &WorkerId) -> Result<SandboxStats, PlatformError>;
    /// Pauses every process of the sandbox, keeping its memory. Only called when
    /// `capabilities().freeze`.
    /// Becomes true when the sandbox's pid 1 is gone: crashed, killed, or checkpointed. `None`
    /// where the runtime can't tell.
    fn exited(&self, _worker: &WorkerId) -> Option<tokio::sync::watch::Receiver<bool>> {
        None
    }

    /// Why an exited sandbox stopped, as far as the runtime can tell: `OOMKilled` or `exited`.
    fn exit_reason(&self, _worker: &WorkerId) -> &'static str {
        "exited"
    }

    /// The sandbox's runtime trace, once, if the runtime records one.
    fn take_trace(&self, _worker: &WorkerId) -> Option<tokio::sync::mpsc::Receiver<TraceEvent>> {
        None
    }

    async fn freeze(&self, _worker: &WorkerId) -> Result<(), PlatformError> {
        Err(PlatformError::Unsupported {
            what: "freeze",
            platform: "this runtime",
            hint: "agents are suspended instead",
        })
    }
    /// Saves the sandbox (files, processes, memory) under `dir` and stops it. Only called when
    /// `capabilities().checkpoint == Checkpoint::Memory`.
    async fn checkpoint(&self, _worker: &WorkerId, _dir: &Path) -> Result<(), PlatformError> {
        Err(PlatformError::Unsupported {
            what: "checkpoint",
            platform: "this runtime",
            hint: "agents are suspended without memory",
        })
    }
    /// Saves a running sandbox under `dir` as `checkpoint` does, but keeps it, paused, so the
    /// caller can copy its files to match; `resume_checkpointed` lets it run on.
    async fn checkpoint_paused(
        &self,
        _worker: &WorkerId,
        _dir: &Path,
    ) -> Result<(), PlatformError> {
        Err(PlatformError::Unsupported {
            what: "checkpoint_paused",
            platform: "this runtime",
            hint: "the sandbox is checkpointed and restored instead",
        })
    }
    /// Lets a sandbox kept by `checkpoint_paused` run on, with its sessions.
    async fn resume_checkpointed(&self, _worker: &WorkerId) -> Result<(), PlatformError> {
        Err(PlatformError::Unsupported {
            what: "resume_checkpointed",
            platform: "this runtime",
            hint: "the sandbox is checkpointed and restored instead",
        })
    }
    /// Starts a sandbox from a checkpoint written by `checkpoint`.
    async fn restore(
        &self,
        _agent: &AgentRef,
        _workspace: &Path,
        _spec: &SandboxSpec,
        _dir: &Path,
    ) -> Result<WorkerId, PlatformError> {
        Err(PlatformError::Unsupported {
            what: "restore",
            platform: "this runtime",
            hint: "agents are suspended without memory",
        })
    }
    async fn thaw(&self, _worker: &WorkerId) -> Result<(), PlatformError> {
        Err(PlatformError::Unsupported {
            what: "freeze",
            platform: "this runtime",
            hint: "agents are suspended instead",
        })
    }
    /// Commands still running in a sandbox restored from a checkpoint, by the ids `exec`
    /// reported through [`ExecIo::started`]. Empty where a runtime keeps no processes.
    fn surviving(&self, _worker: &WorkerId) -> Vec<u64> {
        Vec::new()
    }
    /// Picks up a command [`Self::surviving`] lists: what it writes goes to `io.sink`, `io.signals`
    /// reach it, and this returns when it ends, as `exec` would have.
    async fn reattach(
        &self,
        _worker: &WorkerId,
        _id: u64,
        _limits: ExecLimits,
        _io: ExecIo,
    ) -> Result<ExecOutput, PlatformError> {
        Err(PlatformError::Unsupported {
            what: "reattach",
            platform: "this runtime",
            hint: "processes end when the agent is suspended",
        })
    }
    /// Gives a sandbox created with `background` normal CPU priority.
    async fn foreground(&self, _worker: &WorkerId) -> Result<(), PlatformError> {
        Ok(())
    }
    /// Applies new limits to a running sandbox where the runtime can, and says which took
    /// effect; the rest wait for the next start.
    async fn resize(
        &self,
        _worker: &WorkerId,
        _limits: &ResourceLimits,
    ) -> Result<Resized, PlatformError> {
        Ok(Resized::default())
    }
}

/// Which limits a live resize applied.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Resized {
    pub cpu: bool,
    pub memory: bool,
}

#[async_trait]
pub trait Snapshotter: Send + Sync {
    fn capabilities(&self) -> Checkpoint;
    async fn checkpoint(
        &self,
        agent: &AgentRef,
        worker: &WorkerId,
    ) -> Result<SnapshotRef, PlatformError>;
    async fn restore(&self, snapshot: &SnapshotRef, worker: &WorkerId)
    -> Result<(), PlatformError>;
}

/// Default deny: an agent with no attached policy has no network.
#[async_trait]
pub trait NetPolicy: Send + Sync {
    fn capabilities(&self) -> NetPolicyCapabilities;
    async fn attach(&self, agent: &AgentRef, layers: &PolicyLayers) -> Result<(), PlatformError>;
    async fn detach(&self, agent: &AgentRef) -> Result<(), PlatformError>;
}

#[async_trait]
pub trait FsPolicy: Send + Sync {
    fn capabilities(&self) -> FsPolicyCapabilities;
    async fn apply(&self, agent: &AgentRef, layers: &PolicyLayers) -> Result<(), PlatformError>;
    async fn mount_workspace(&self, agent: &AgentRef) -> Result<PathBuf, PlatformError>;
    /// Must leave nothing of the previous agent before the worker hosts another.
    async fn scrub(&self, worker: &WorkerId) -> Result<(), PlatformError>;
}

#[cfg(test)]
mod tests {
    use super::short_hostname;

    #[test]
    fn a_uuid_hostname_is_its_last_group() {
        assert_eq!(
            short_hostname("0190f3a2-7b1c-7d4e-8f00-123456789abc"),
            "123456789abc"
        );
        for name in [
            "demo",
            "gva",
            "warm-123456789abc",
            "0190f3a2-7b1c-7d4e-8f00",
        ] {
            assert_eq!(short_hostname(name), name);
        }
    }
}
