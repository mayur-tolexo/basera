use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Devices by class (RFC-0007); a class missing is zero.
pub type Devices = std::collections::BTreeMap<String, i64>;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Need {
    pub cpu_millis: i64,
    pub memory_bytes: i64,
    #[serde(default, skip_serializing_if = "Devices::is_empty")]
    pub devices: Devices,
}

impl Need {
    /// What changes from `self` to `to`, as a pending adjustment.
    pub fn delta(&self, to: &Need) -> Need {
        let mut devices = to.devices.clone();
        for (class, n) in &self.devices {
            *devices.entry(class.clone()).or_default() -= n;
        }
        devices.retain(|_, n| *n != 0);
        Need {
            cpu_millis: to.cpu_millis - self.cpu_millis,
            memory_bytes: to.memory_bytes - self.memory_bytes,
            devices,
        }
    }

    /// The room this gives back.
    pub fn negated(&self) -> Need {
        self.delta(&Need::default())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChunkCapacity {
    pub cpu_millis: i64,
    pub memory_bytes: i64,
    pub cpu_overcommit: f64,
    /// Accelerator devices it offers; older chunks report none, so never get an agent asking.
    #[serde(default, skip_serializing_if = "Devices::is_empty")]
    pub devices: Devices,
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
    /// Free warm slots by `basera_api::warm_key`, from the chunk's last renewal.
    pub warm: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChunkRegistration {
    pub id: String,
    pub pool: String,
    pub endpoint: String,
    pub labels: serde_json::Value,
    pub capacity: ChunkCapacity,
    /// Free warm slots by `basera_api::warm_key`, as of this renewal (RFC-0005).
    pub warm: serde_json::Value,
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
    /// The pool it was placed in; it never leaves it.
    pub pool: String,
    /// The last durable snapshot, and the epoch and sequence it was taken at.
    pub snapshot_ref: Option<String>,
    pub snapshot_epoch: Option<i64>,
    pub snapshot_seq: Option<i64>,
    /// A newer snapshot is on its way: a move waits for it rather than restoring an older one.
    pub snapshot_pending: bool,
    /// Why it failed, when it did.
    pub failure_reason: Option<String>,
}

/// Where a slug leads: one exposed port of one agent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortRow {
    pub tenant: String,
    pub name: String,
    pub port: u16,
    pub public: bool,
}

/// An agent a chunk holds, as the cluster sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    pub tenant: String,
    pub name: String,
    /// Its cluster uid: a local copy of an older agent of the same name is not this one.
    pub uid: String,
    pub epoch: i64,
}

/// What declaring a chunk lost did to its agents.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LostReport {
    /// Had a durable snapshot: suspended, to wake elsewhere.
    pub suspended: usize,
    /// Had none: failed, with nothing to restore.
    pub failed: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewAgent {
    pub tenant: String,
    pub name: String,
    pub uid: String,
    pub pool: String,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Tenancy {
    /// Any tenant its tiers allow, that has no dedicated pool.
    Shared,
    /// One tenant only.
    Dedicated,
}

impl Tenancy {
    pub fn as_str(self) -> &'static str {
        match self {
            Tenancy::Shared => "shared",
            Tenancy::Dedicated => "dedicated",
        }
    }
}

impl std::str::FromStr for Tenancy {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "shared" => Ok(Tenancy::Shared),
            "dedicated" => Ok(Tenancy::Dedicated),
            other => Err(format!("unknown tenancy {other:?}")),
        }
    }
}

/// A set of chunks of one tenancy: the tenant boundary and the unit of capacity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolRow {
    pub id: String,
    pub tenancy: Tenancy,
    /// The tenant of a dedicated pool.
    #[serde(default)]
    pub tenant: Option<String>,
    /// Tiers a shared pool takes; empty takes every tier.
    #[serde(default)]
    pub tiers: Vec<String>,
}

impl PoolRow {
    pub fn validate(&self) -> Result<(), String> {
        match (self.tenancy, &self.tenant) {
            (Tenancy::Dedicated, None) => Err("a dedicated pool names its tenant".into()),
            (Tenancy::Shared, Some(_)) => Err("a shared pool names no tenant".into()),
            (Tenancy::Dedicated, Some(_)) if !self.tiers.is_empty() => {
                Err("a dedicated pool takes no tiers".into())
            }
            _ => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TenantRow {
    pub id: String,
    pub tier: String,
}

/// Which snapshot of which agent placement: a record lands only while all of it still holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotFence {
    pub tenant: String,
    pub name: String,
    pub uid: String,
    pub epoch: i64,
    pub seq: i64,
}

/// What recording a snapshot did.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Recorded {
    pub recorded: bool,
    /// The snapshot it replaced, now unused.
    pub superseded: Option<String>,
    /// Not recorded because a newer sequence of the same placement was: this upload is unused.
    /// False when the fence missed, so nothing about the key is known to be safe to delete.
    pub outdated: bool,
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
    /// Details its callers' audit events carry.
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub labels: std::collections::BTreeMap<String, String>,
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

/// A lifecycle change of an agent, from the outbox. `id` is unique, increasing and stable across
/// redeliveries: the idempotency key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Event {
    pub id: i64,
    pub at: DateTime<Utc>,
    pub tenant: String,
    pub name: String,
    pub uid: String,
    pub epoch: i64,
    /// `created`, `starting`, `running`, `paused`, `suspended`, `failed`, `moved`, `deleted`, or
    /// `ports` when a running agent's exposed ports change.
    pub kind: String,
    pub phase: Option<String>,
    pub chunk: Option<String>,
    pub pool: Option<String>,
    pub reason: Option<String>,
}

/// One agent journal entry as the cluster keeps and exports it: shipped by chunks, read by
/// platforms, delivered to webhooks.
pub type JournalEntry = basera_core::audit::Entry;

/// Event ids with their insert times, and the store's clock when they were read.
pub type EventIds = (Vec<(i64, DateTime<Utc>)>, DateTime<Utc>);

/// The highest id up to which every event can be read without skipping one still being
/// committed: ids are taken before commit, so a lower one may appear after a higher one. A
/// missing id counts as rolled back once an event after it is older than `grace`.
pub fn settled_frontier(
    after: i64,
    seen: &[(i64, DateTime<Utc>)],
    now: DateTime<Utc>,
    grace: chrono::Duration,
) -> i64 {
    let mut frontier = after;
    for (id, at) in seen {
        if *id != frontier + 1 && now - *at < grace {
            break;
        }
        frontier = *id;
    }
    frontier
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_need_changes_by_its_delta_devices_included() {
        let gpu = |n: i64| -> Devices { [("nvidia.com/gpu".to_owned(), n)].into() };
        let a = Need {
            cpu_millis: 500,
            memory_bytes: 1 << 30,
            devices: gpu(1),
        };
        let b = Need {
            cpu_millis: 1000,
            memory_bytes: 1 << 30,
            devices: gpu(2),
        };
        assert_eq!(
            a.delta(&b),
            Need {
                cpu_millis: 500,
                memory_bytes: 0,
                devices: gpu(1)
            }
        );
        assert_eq!(a.delta(&a), Need::default(), "no change, no devices listed");
        assert_eq!(
            a.negated(),
            Need {
                cpu_millis: -500,
                memory_bytes: -(1 << 30),
                devices: gpu(-1)
            }
        );
    }

    #[test]
    fn the_frontier_stops_at_a_fresh_gap_and_skips_an_old_one() {
        let now = Utc::now();
        let fresh = now - chrono::Duration::milliseconds(100);
        let old = now - chrono::Duration::seconds(60);
        let g = chrono::Duration::seconds(10);
        assert_eq!(settled_frontier(5, &[], now, g), 5);
        assert_eq!(settled_frontier(5, &[(6, fresh), (7, fresh)], now, g), 7);
        // 8 is missing and 9 is fresh: 8 may still commit.
        assert_eq!(
            settled_frontier(5, &[(6, fresh), (7, fresh), (9, fresh)], now, g),
            7
        );
        // 8 is missing but 9 is old: 8 rolled back.
        assert_eq!(
            settled_frontier(5, &[(6, old), (7, old), (9, old), (10, fresh)], now, g),
            10
        );
    }
}

/// How a pool's chunks are added and removed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Scaler {
    /// A Deployment's scale subresource, in the pool's namespace; its pods are the chunks.
    Kubernetes {
        namespace: String,
        deployment: String,
    },
    /// A `ScaleRequest` POSTed to any orchestrator.
    Webhook { url: String },
}

/// How big a pool may be, and how many empty chunks it keeps warm.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolScaling {
    /// Named by the URL when set through the API.
    #[serde(default)]
    pub pool: String,
    pub min_chunks: i32,
    pub max_chunks: i32,
    /// Empty chunks kept ready, so creates never wait for one to start.
    pub headroom: i32,
    pub scaler: Scaler,
}

impl PoolScaling {
    pub fn validate(&self) -> Result<(), String> {
        if self.min_chunks < 0 || self.headroom < 0 {
            return Err("min and headroom can't be negative".into());
        }
        if self.max_chunks < self.min_chunks {
            return Err("max is below min".into());
        }
        if self.headroom > self.max_chunks {
            return Err("headroom is above max".into());
        }
        // Headroom is what grows a pool: without it a full pool would never get a chunk.
        if self.headroom == 0 && self.max_chunks > self.min_chunks {
            return Err(
                "headroom 0 never grows the pool past min; set headroom or max = min".into(),
            );
        }
        Ok(())
    }
}

/// A named snapshot of an agent, as the cluster records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedSnapshotRow {
    pub tenant: String,
    /// The agent's cluster uid: a recreated agent with the same name never sees these.
    pub agent_uid: String,
    pub name: String,
    pub snapshot_ref: String,
    pub size: i64,
    pub memory: bool,
    /// Encrypted for `agent_uid`: a fork opens it as that agent.
    pub sealed: bool,
    pub created_at: DateTime<Utc>,
}

/// What claiming a name for a new named snapshot found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NamedClaim {
    /// Claimed for an upload; the token names this claim to finish or release it.
    Reserved(String),
    /// The agent already has a snapshot by that name.
    Exists,
    /// Another snapshot of the agent is uploading.
    InFlight,
    /// No such agent at that uid.
    NoAgent,
    /// The agent is no longer at the epoch the caller routed by.
    Moved,
}
