//! What the daemon sends `basera-exec` on fd 3. Internal to one Basera build: the daemon and
//! the helper always come from the same release, so the format carries a version only to fail
//! loudly when they don't.

use crate::Layers;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

pub const VERSION: u32 = 1;
/// The inherited descriptor carrying the request.
pub const REQUEST_FD: i32 = 3;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub version: u32,
    pub mode: Mode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Mode {
    /// Create the agent's namespaces and root, then stay as its pid 1.
    Init(InitSpec),
    /// Join an agent's namespaces and run one command under the layered policy.
    Exec(ExecSpec),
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
    /// The daemon's egress gateway socket for this agent. When set, it is mounted at
    /// [`EGRESS_SOCKET`] and a relay listens on 127.0.0.1:[`EGRESS_PROXY_PORT`].
    #[serde(default)]
    pub egress_socket: Option<PathBuf>,
}

/// Where the gateway socket appears inside the sandbox.
pub const EGRESS_SOCKET: &str = "/run/basera/egress.sock";
/// The in-sandbox proxy port agents reach through HTTP_PROXY and HTTPS_PROXY.
pub const EGRESS_PROXY_PORT: u16 = 3128;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecSpec {
    /// Host pid of the agent's init (its pid-namespace pid 1).
    pub init_pid: i32,
    pub cgroup: Option<PathBuf>,
    pub layers: Layers,
    /// Refuse to run if the kernel's Landlock ABI is lower than this.
    pub min_landlock_abi: u32,
    pub argv: Vec<String>,
    pub env: Vec<(String, String)>,
    pub cwd: PathBuf,
}

/// Written by `basera-exec` to fd 4 (close-on-exec) when it fails before `execve`, so the
/// daemon can tell a refused or missing program from one that ran and exited non-zero.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetupFailure {
    pub stage: String,
    pub errno: i32,
    pub message: String,
}

pub const STATUS_FD: i32 = 4;
