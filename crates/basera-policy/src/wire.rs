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
pub enum Mode {
    /// Create the agent's namespaces and root, then stay as its pid 1 and serve commands.
    Init(InitSpec),
}

/// The control socket pid 1 serves requests on.
pub const CONTROL_FD: i32 = 5;

/// Largest request a client may send; a command's argv and environment must fit.
pub const MAX_MESSAGE: usize = 192 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum ToInit {
    /// Run a command. Carries three descriptors: stdin, stdout, stderr.
    Spawn {
        id: u64,
        argv: Vec<String>,
        env: Vec<(String, String)>,
        cwd: PathBuf,
    },
    /// Signal a running command's whole process group.
    Signal { id: u64, signal: i32 },
    /// Stop (true) or continue (false) every process of the agent but pid 1: the freezer for
    /// hosts that delegate no cgroup.
    Freeze { frozen: bool },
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
    /// Exit status, or 128 + signal number.
    Exited {
        id: u64,
        code: i32,
    },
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
}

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
