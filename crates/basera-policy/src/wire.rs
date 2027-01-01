//! The protocol between the daemon and `basera-exec`. Internal to one Basera build: the daemon
//! and the helper always come from the same release, so the format carries a version only to
//! fail loudly when they don't.
//!
//! The daemon starts `basera-exec` once per agent with an [`InitSpec`] on fd 3. It becomes the
//! agent's pid 1, prepares the policy once, and then serves [`ToInit`] requests on the
//! `SOCK_SEQPACKET` socket at fd 5: each `Spawn` forks a child that applies the prepared
//! seccomp program and Landlock rulesets and execs the command, with the stdio descriptors that
//! came with the request. Replies are [`FromInit`] messages on the same socket.

use crate::Layers;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

pub const VERSION: u32 = 2;
/// The inherited descriptor carrying the request.
pub const REQUEST_FD: i32 = 3;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub version: u32,
    pub mode: Mode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
// One request per process, parsed once: the size difference doesn't matter.
#[allow(clippy::large_enum_variant)]
pub enum Mode {
    /// Create the agent's namespaces and root, then stay as its pid 1 and serve commands.
    Init(InitSpec),
    /// Inside a sandbox someone else built (gVisor): serve commands over a stream socket, with
    /// stdio framed in messages since descriptors can't cross into the sandbox.
    Sandbox(SandboxInit),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxInit {
    /// The daemon's per-agent socket, as seen inside the sandbox. Reconnected after a restore.
    pub control: PathBuf,
    /// Start the egress relay (see [`EGRESS_SOCKET`]).
    pub egress: bool,
    /// The daemon's per-agent ports socket, as seen inside the sandbox: each [`ToInit::Connect`]
    /// dials it back with the connection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ports: Option<PathBuf>,
    /// The user and group commands run as. Pid 1 stays root inside the sandbox; commands never
    /// are, so the read-only host files root alone can read (`/etc/shadow`) stay unreadable.
    #[serde(default)]
    pub uid: u32,
    #[serde(default)]
    pub gid: u32,
    /// Its root is its own (an image, with the sandbox's writes kept apart), so pid 1 may name
    /// the hostname in its `/etc/hosts`; never a root bound from the host.
    #[serde(default)]
    pub own_root: bool,
}

/// The gVisor tier's agent user and group, which also own its workspace on the host.
pub const SANDBOX_UID: u32 = 1000;

/// Where the gVisor tier mounts its per-agent run directory inside the sandbox.
pub const SANDBOX_RUN_DIR: &str = "/run/basera";

/// The control socket pid 1 serves requests on.
pub const CONTROL_FD: i32 = 5;

/// Largest request a client may send; a command's argv and environment must fit.
pub const MAX_MESSAGE: usize = 192 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TtySize {
    pub cols: u16,
    pub rows: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum ToInit {
    /// Run a command. Carries three descriptors: stdin, stdout, stderr.
    Spawn {
        id: u64,
        argv: Vec<String>,
        env: Vec<(String, String)>,
        cwd: PathBuf,
        /// Framed mode only: give the command a stdin pipe fed by `Input`.
        #[serde(default)]
        stdin: bool,
        /// Run the command on a terminal of this size, as its session leader. In descriptor
        /// mode the three descriptors are the terminal's slave end; in framed mode pid 1 opens
        /// the terminal and frames it like any output.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tty: Option<TtySize>,
        /// Framed mode: the command's stdin, stdout and stderr are connections its child
        /// dials to the ports socket with these hellos, in that order, instead of pipes pid 1
        /// frames; nothing passes through pid 1, so a reader that stops stalls the writer.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        streams: Option<[Dial; 3]>,
        /// Descriptor mode: send `Started` only once the program is exec'd, so a missing or
        /// refused one is `Failed` before any `Started`. A terminal and framed mode always do.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        confirm: bool,
        /// Sandbox mode: run the command chrooted into this read-only directory, with `/proc`
        /// and `/dev` bound in and a private tmpfs at `/tmp`, in a user and mount namespace of
        /// its own (the display controller). `argv[0]` and `cwd` are resolved inside it.
        /// The seccomp filter is applied after, as for every command. A pid 1 older than this
        /// field ignores it, so the daemon sends it only to one that has it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        root: Option<PathBuf>,
        /// Framed mode: stop reading the command's output while this many bytes of it are sent
        /// and not yet [`ToInit::Consumed`], so a reader that falls behind stalls the writer
        /// instead of the daemon holding what it hasn't passed on. A pid 1 older than this
        /// field ignores it, so the daemon sends it only to one that has it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window: Option<u32>,
    },
    /// Framed mode: the daemon passed on `bytes` more of a windowed command's output.
    Consumed { id: u64, bytes: u32 },
    /// Framed mode: a terminal command's window size changed.
    Resize { id: u64, cols: u16, rows: u16 },
    /// Signal a running command's whole process group.
    Signal { id: u64, signal: i32 },
    /// Stop (true) or continue (false) every process of the agent but pid 1: the freezer for
    /// hosts that delegate no cgroup.
    Freeze { frozen: bool },
    /// Framed mode: bytes for a command's stdin, base64.
    Input { id: u64, data: String },
    /// Framed mode: close a command's stdin.
    CloseInput { id: u64 },
    /// Connect to 127.0.0.1:`port` inside the sandbox and hand the connection to the daemon:
    /// a child dials the ports socket, sends an [`IngressHello`] line, then relays bytes.
    Connect {
        id: u64,
        port: u16,
        /// Echoed in the hello; empty from a daemon that predates it.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        nonce: String,
    },
    /// Make `change` in the workspace as the agent's user: a child dials the ports socket with
    /// an [`IngressHello`] line, then answers with [`FileReply`] lines (see [`FileChange`]).
    File {
        id: u64,
        nonce: String,
        change: FileChange,
    },
    /// Watch the workspace directory `path` as the agent's user: a child dials the ports socket
    /// with an [`IngressHello`] line, answers with one [`FileReply`] line, then writes a
    /// [`WatchEvent`] line per change until the daemon hangs up.
    Watch {
        id: u64,
        nonce: String,
        path: PathBuf,
        recursive: bool,
        /// How deep under `path` a recursive watch follows directories.
        max_depth: usize,
    },
    /// Sandbox mode: the secret pid 1 sends back in [`Reconnect::Hello`] when it reconnects, so
    /// no other process in a restored sandbox can take its place.
    Token { token: String },
    /// Sandbox mode: the agent is over its memory. Kill its largest process, as a kernel's OOM
    /// killer would, and answer with [`FromInit::Reclaimed`]. A pid 1 that predates it would
    /// drop the connection, so the daemon sends it only to one known to have it.
    Reclaim { id: u64 },
}

/// One line of a watch: a change, with its path relative to `/workspace`, or why it ended. The
/// API's `files/watch` stream is these lines as they are.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum WatchEvent {
    Create(WatchChange),
    Write(WatchChange),
    Remove(WatchChange),
    /// The old name went away; the new one arrives as a `Create`.
    Rename(WatchChange),
    Chmod(WatchChange),
    End {
        reason: WatchEnd,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchChange {
    pub path: String,
    pub is_dir: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WatchEnd {
    Timeout,
    Suspended,
    Stopped,
    /// Changes were lost (the kernel's queue or the watch's own filled up): rescan.
    Overflow,
}

/// One dial-back a request expects: the hello its connection opens with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dial {
    pub id: u64,
    pub nonce: String,
}

/// A workspace change pid 1 makes for the daemon, so the agent's own kernel sees it. Paths
/// are relative to `/workspace` and resolved beneath it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FileChange {
    /// Open the file (with its missing parents when `create`), answer with its length, write
    /// what the daemon sends at `offset` until it half-closes, and answer with the bytes written,
    /// on disk first when `sync`.
    Write {
        path: PathBuf,
        offset: u64,
        create: bool,
        truncate: bool,
        #[serde(default)]
        sync: bool,
    },
    SetLen {
        path: PathBuf,
        len: u64,
    },
    Remove {
        path: PathBuf,
        recursive: bool,
    },
    /// Creates the destination's missing parents.
    Rename {
        from: PathBuf,
        to: PathBuf,
    },
}

/// A [`ToInit::File`] child's answer, one JSON line. Nothing follows an error.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileReply {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<FileFailure>,
    /// A write's file length when opened.
    #[serde(default)]
    pub size: u64,
    /// A write's bytes written, in its last answer.
    #[serde(default)]
    pub written: u64,
    /// A removal found something to remove.
    #[serde(default)]
    pub existed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileFailure {
    pub errno: i32,
    pub message: String,
    /// The path leads out of the workspace (a symlink, say).
    #[serde(default)]
    pub outside: bool,
}

/// The first line a [`ToInit::Connect`] child writes on the ports socket: which request it
/// answers and, if the port could not be reached, why. Nothing follows an error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngressHello {
    pub id: u64,
    /// The request's nonce, so a process in the sandbox that guesses an id can't answer for it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub nonce: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "lowercase")]
pub enum FromInit {
    Started {
        id: u64,
        pid: i32,
    },
    /// The command never ran: written by the forked child just before it gives up.
    Failed {
        id: u64,
        failure: SetupFailure,
    },
    /// Exit status, or 128 + signal number. In framed mode, sent after the last `Output`.
    Exited {
        id: u64,
        code: i32,
        /// The signal that killed it; absent from a pid 1 that predates it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signal: Option<i32>,
    },
    /// Framed mode: output from a command; `fd` is 1 (stdout) or 2 (stderr), `data` base64.
    Output {
        id: u64,
        fd: u8,
        data: String,
    },
    /// The answer to [`ToInit::Reclaim`]: the process killed, or pid 0 when none could be.
    Reclaimed {
        id: u64,
        pid: i32,
        comm: String,
        rss_kb: u64,
    },
}

/// Sandbox mode: the first frame of a reconnect, with the last [`ToInit::Token`]. Its own type,
/// tagged like [`FromInit`], so it never reaches a command's events; older daemons skip it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "lowercase")]
pub enum Reconnect {
    Hello { token: String },
}

impl FromInit {
    /// The command this message is about.
    pub fn id(&self) -> u64 {
        match self {
            FromInit::Started { id, .. }
            | FromInit::Failed { id, .. }
            | FromInit::Exited { id, .. }
            | FromInit::Output { id, .. }
            | FromInit::Reclaimed { id, .. } => *id,
        }
    }
}

/// Framed mode's wire format: a 4-byte big-endian length, then that many bytes of JSON.
pub fn write_frame<T: Serialize>(w: &mut impl std::io::Write, msg: &T) -> std::io::Result<()> {
    let body = serde_json::to_vec(msg).map_err(std::io::Error::other)?;
    if body.len() > MAX_MESSAGE * 2 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "frame too large",
        ));
    }
    let mut buf = Vec::with_capacity(4 + body.len());
    buf.extend_from_slice(&(body.len() as u32).to_be_bytes());
    buf.extend_from_slice(&body);
    w.write_all(&buf)
}

pub fn read_frame<T: for<'de> Deserialize<'de>>(r: &mut impl std::io::Read) -> std::io::Result<T> {
    let mut len = [0u8; 4];
    r.read_exact(&mut len)?;
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_MESSAGE * 2 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body)?;
    serde_json::from_slice(&body)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InitSpec {
    /// Host directory mounted at `/workspace`.
    pub workspace: PathBuf,
    /// Host directories bind-mounted read-only at the same path in the new root.
    pub ro_binds: Vec<PathBuf>,
    /// Per-agent cgroup the init joins, already created and limited by the daemon.
    pub cgroup: Option<PathBuf>,
    pub hostname: String,
    /// Policy applied to every command, prepared once at start.
    pub layers: Layers,
    /// Refuse to start if the kernel's Landlock ABI is lower than this.
    pub min_landlock_abi: u32,
    /// The daemon's egress gateway socket for this agent. When set, it is mounted at
    /// [`EGRESS_SOCKET`] and a relay listens on 127.0.0.1:[`EGRESS_PROXY_PORT`].
    #[serde(default)]
    pub egress_socket: Option<PathBuf>,
    /// The daemon's ports socket for this agent. When set, it is mounted at [`PORTS_SOCKET`]
    /// and [`ToInit::Connect`] reaches the agent's local ports through it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ports_socket: Option<PathBuf>,
    /// Host paths covered by an empty one wherever `ro_binds` would show them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hidden: Vec<PathBuf>,
}

/// Where the ports socket appears inside a Light sandbox.
pub const PORTS_SOCKET: &str = "/run/basera/ports.sock";

/// Where the gateway socket appears inside the sandbox.
pub const EGRESS_SOCKET: &str = "/run/basera/egress.sock";
/// The in-sandbox proxy port agents reach through HTTP_PROXY and HTTPS_PROXY.
pub const EGRESS_PROXY_PORT: u16 = 3128;

/// Why a command or the agent itself never started. Written to fd 4 for init failures and sent
/// as [`FromInit::Failed`] for commands, so the daemon can tell a refused or missing program
/// from one that ran and exited non-zero.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetupFailure {
    pub stage: String,
    pub errno: i32,
    pub message: String,
}

pub const STATUS_FD: i32 = 4;
