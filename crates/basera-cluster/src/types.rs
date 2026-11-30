use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Need {
    pub cpu_millis: i64,
    pub memory_bytes: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChunkCapacity {
    pub cpu_millis: i64,
    pub memory_bytes: i64,
    pub cpu_overcommit: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Starting,
    Running,
    Paused,
    Suspended,
    Failed,
}

impl Phase {
    pub fn as_str(self) -> &'static str {
        match self {
            Phase::Starting => "Starting",
            Phase::Running => "Running",
            Phase::Paused => "Paused",
            Phase::Suspended => "Suspended",
            Phase::Failed => "Failed",
        }
    }

    /// Phases whose agent holds room on its chunk.
    pub fn holds_room(self) -> bool {
        matches!(self, Phase::Starting | Phase::Running | Phase::Paused)
    }
}

impl std::str::FromStr for Phase {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "Starting" => Phase::Starting,
            "Running" => Phase::Running,
            "Paused" => Phase::Paused,
            "Suspended" => Phase::Suspended,
            "Failed" => Phase::Failed,
            other => return Err(format!("unknown phase {other:?}")),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChunkRow {
    pub id: String,
    pub pool: String,
    pub endpoint: String,
    pub labels: serde_json::Value,
    pub capacity: ChunkCapacity,
    pub reserved: Need,
    pub lease_until: DateTime<Utc>,
    pub state: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChunkRegistration {
    pub id: String,
    pub pool: String,
    pub endpoint: String,
    pub labels: serde_json::Value,
    pub capacity: ChunkCapacity,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AgentRow {
    pub tenant: String,
    pub name: String,
    pub uid: String,
    pub spec: serde_json::Value,
    pub phase: Phase,
    pub chunk_id: Option<String>,
    pub epoch: i64,
    pub need: Need,
    pub version: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewAgent {
    pub tenant: String,
    pub name: String,
    pub uid: String,
    pub spec: serde_json::Value,
    pub need: Need,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Placed {
    Created(AgentRow),
    /// Another caller created it first.
    Exists(AgentRow),
    /// The chunk is unknown, expired or full.
    NoRoom,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SharedObject {
    pub kind: String,
    pub tenant: String,
    pub name: String,
    pub body: serde_json::Value,
    pub version: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenRow {
    pub id: String,
    pub name: String,
    pub tenant: String,
    pub platform_admin: bool,
    #[serde(skip)]
    pub secret_sha256: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("cluster store unavailable: {0}")]
    Unavailable(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("cluster store: {0}")]
    Other(String),
}
