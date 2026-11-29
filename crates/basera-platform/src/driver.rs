use async_trait::async_trait;
use basera_core::{AgentName, Checkpoint, Isolation, PolicyLayers, TenantId, Tier};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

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
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Driver(String),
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
}

/// Mirrors the `exec` tool's output in the MCP catalogue.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecOutput {
    pub stdout: String,
    pub stderr: String,
    pub exit_code: i32,
    pub truncated: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxStats {
    pub cpu_usage_usec: u64,
    pub memory_bytes: u64,
    pub pids: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRef {
    pub tenant: TenantId,
    pub agent_uid: String,
    pub snapshot_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeCapabilities {
    pub tier: Tier,
    pub isolation: Isolation,
    pub exec: bool,
    pub processes: bool,
    pub checkpoint: Checkpoint,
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

/// Runs sandboxes for one tier.
#[async_trait]
pub trait Isolator: Send + Sync {
    fn capabilities(&self) -> RuntimeCapabilities;
    async fn create(
        &self,
        agent: &AgentRef,
        layers: &PolicyLayers,
    ) -> Result<WorkerId, PlatformError>;
    async fn start(&self, worker: &WorkerId) -> Result<(), PlatformError>;
    async fn exec(&self, worker: &WorkerId, spec: &ExecSpec) -> Result<ExecOutput, PlatformError>;
    async fn stop(&self, worker: &WorkerId) -> Result<(), PlatformError>;
    async fn destroy(&self, worker: &WorkerId) -> Result<(), PlatformError>;
    async fn stats(&self, worker: &WorkerId) -> Result<SandboxStats, PlatformError>;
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
