use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Devices by class (RFC-0007); a class missing is zero.
pub type Devices = std::collections::BTreeMap<String, i64>;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Need {
    pub cpu_millis: i64,
    pub memory_bytes: i64,
    /// Its workspace and root disk sizes; peers that predate them send none.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub disk_bytes: i64,
    #[serde(default, skip_serializing_if = "Devices::is_empty")]
    pub devices: Devices,
}

fn is_zero(n: &i64) -> bool {
    *n == 0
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
            disk_bytes: to.disk_bytes - self.disk_bytes,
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
    /// Its disk as of its last renewal; older chunks report none, and placement skips the check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk: Option<ChunkDisk>,
}

/// A chunk's state-dir filesystem, and what its agents may still write there.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChunkDisk {
    pub free_bytes: i64,
    pub total_bytes: i64,
    /// Workspace and root disk sizes of the agents it holds, running or suspended: their disks
    /// are sparse, so this is what they may grow to, not what they use.
    pub promised_bytes: i64,
    /// Memory of its running agents, which suspending them writes out.
    pub checkpoint_reserve_bytes: i64,
    /// Kept free whatever agents ask for.
    pub floor_bytes: i64,
    /// Disk promised may exceed the total by this factor.
    pub overcommit: f64,
    /// Whether placement keeps room for running agents' checkpoints.
    pub reserve_checkpoints: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Starting,
    Running,
    Paused,
    Suspended,
    Failed,
    /// Its chunk was declared lost while its newest state was only there: it waits for the
    /// chunk (RFC-0009).
    Lost,
}

impl Phase {
    pub fn as_str(self) -> &'static str {
        match self {
            Phase::Starting => "Starting",
            Phase::Running => "Running",
            Phase::Paused => "Paused",
            Phase::Suspended => "Suspended",
            Phase::Failed => "Failed",
            Phase::Lost => "Lost",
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
            "Lost" => Phase::Lost,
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
    /// When the chunk last saw each class's slots wanted, in Unix ms by `warm_key`.
    pub warm_wanted: serde_json::Value,
    /// Said by its last renewal: nothing more is placed on it.
    pub stopping: bool,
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
    /// Last claim or miss per `warm_key` since the chunk started, in Unix ms.
    pub warm_wanted: serde_json::Value,
    /// The chunk is stopping: nothing new is placed on it, and it hands its agents on.
    pub stopping: bool,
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
    /// The snapshot holds its latest state: recorded by a suspend, not a backup, and it hasn't
    /// run since.
    pub snapshot_current: bool,
    /// Why it failed, when it did.
    pub failure_reason: Option<String>,
    /// When it entered its phase: for a Lost agent, when its chunk was declared lost.
    pub phase_since: DateTime<Utc>,
    /// The lost chunk it was unlinked from, until that chunk uploads its copy (RFC-0009).
    pub moved_from: Option<String>,
    /// Its phase before its chunk was lost, until it runs again.
    pub lost_from: Option<Phase>,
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
    /// It has a durable copy elsewhere (a snapshot or backup), so a lost chunk's agent can wake
    /// on another chunk. Routers older than RFC-0009 never say so.
    pub durable: bool,
}

/// What declaring a chunk lost did to its agents.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LostReport {
    /// Suspended with a current snapshot: unlinked, to wake elsewhere.
    pub suspended: usize,
    /// Their newest state is only on the chunk: Lost, waiting for it.
    pub lost: usize,
}

/// What the controller did with agents Lost for longer than `moveAfter`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MoveReport {
    /// Had a durable copy: suspended off the chunk, to wake from it elsewhere.
    pub moved: usize,
    /// Had none: Failed, still on the chunk, so they come back if it does.
    pub failed: usize,
}

/// A chunk's copy of an agent the cluster no longer assigns to it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalCopy {
    pub tenant: String,
    pub name: String,
    /// The agent's cluster uid, from its labels.
    pub uid: String,
    /// The placement epoch the copy was made at.
    pub epoch: i64,
}

/// What a chunk does with a copy the cluster no longer assigns to it (RFC-0009).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Verdict {
    /// It may be the newest state: never deleted.
    Keep,
    /// The agent was deleted, or moved on from a copy at least as new.
    Drop,
    /// The agent woke elsewhere from an older copy: upload this one as a named snapshot, then
    /// delete it.
    Rescue,
    /// The agent was moved off this chunk and hasn't woken since: this copy is its newest, and
    /// the router gives the agent back to this chunk. Never sent to a chunk (it hears `keep`).
    Adopt,
}

/// The verdict on `copy` held by chunk `chunk`, given the agent's row.
pub fn verdict(row: Option<&AgentRow>, chunk: &str, copy: &LocalCopy) -> Verdict {
    let Some(row) = row.filter(|r| r.uid == copy.uid) else {
        return Verdict::Drop;
    };
    if row.chunk_id.as_deref() == Some(chunk) || row.epoch <= copy.epoch {
        return Verdict::Keep;
    }
    let unwoken =
        row.lost_from.is_some() && row.chunk_id.is_none() && row.phase == Phase::Suspended;
    match (row.moved_from.as_deref(), unwoken) {
        (Some(m), true) if m == chunk => Verdict::Adopt,
        (Some(m), false) if m == chunk => Verdict::Rescue,
        // It stopped waiting for this chunk (the retention passed), but this copy, from the
        // placement it was moved off, is still its newest.
        (None, true) if row.epoch == copy.epoch + 1 => Verdict::Rescue,
        _ => Verdict::Drop,
    }
}

/// Where a chunk uploads its rescued copy of an agent, and the claim that records it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RescueClaim {
    pub url: String,
    pub snapshot: String,
    pub claim: String,
    /// A grant to upload in parts instead; routers before it, and some stores, give none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub multipart: Option<String>,
}

/// Named snapshots a chunk uploads of a copy it would otherwise delete are named this and the
/// time.
pub const RESCUED_PREFIX: &str = "rescued-";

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
    /// `created`, `starting`, `running`, `paused`, `suspended`, `failed`, `lost`, `moved`,
    /// `deleted`, or `ports` when a running agent's exposed ports change.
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
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn a_need_changes_by_its_delta_devices_included() {
        let gpu = |n: i64| -> Devices { [("nvidia.com/gpu".to_owned(), n)].into() };
        let a = Need {
            cpu_millis: 500,
            memory_bytes: 1 << 30,
            disk_bytes: 4 << 30,
            devices: gpu(1),
        };
        let b = Need {
            cpu_millis: 1000,
            memory_bytes: 1 << 30,
            disk_bytes: 10 << 30,
            devices: gpu(2),
        };
        assert_eq!(
            a.delta(&b),
            Need {
                cpu_millis: 500,
                memory_bytes: 0,
                disk_bytes: 6 << 30,
                devices: gpu(1)
            }
        );
        assert_eq!(a.delta(&a), Need::default(), "no change, no devices listed");
        assert_eq!(
            a.negated(),
            Need {
                cpu_millis: -500,
                memory_bytes: -(1 << 30),
                disk_bytes: -(4 << 30),
                devices: gpu(-1)
            }
        );
    }

    #[test]
    fn disk_fields_are_left_out_for_peers_that_predate_them() {
        let old = serde_json::json!({"cpuMillis": 500, "memoryBytes": 1});
        let need: Need = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(need.disk_bytes, 0);
        assert_eq!(
            serde_json::to_value(&need).unwrap(),
            old,
            "no diskBytes sent when 0"
        );
        let cap: ChunkCapacity = serde_json::from_value(
            serde_json::json!({"cpuMillis": 1, "memoryBytes": 1, "cpuOvercommit": 1.0}),
        )
        .unwrap();
        assert_eq!(cap.disk, None, "an older chunk's disk is unknown");
        assert!(serde_json::to_value(&cap).unwrap().get("disk").is_none());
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

    fn row(uid: &str, epoch: i64, chunk: Option<&str>, moved_from: Option<&str>) -> AgentRow {
        AgentRow {
            tenant: "t".into(),
            name: "a".into(),
            uid: uid.into(),
            spec: serde_json::json!({}),
            phase: Phase::Suspended,
            chunk_id: chunk.map(Into::into),
            epoch,
            need: Need::default(),
            version: 1,
            pool: "p".into(),
            snapshot_ref: None,
            snapshot_epoch: None,
            snapshot_seq: None,
            snapshot_pending: false,
            snapshot_current: false,
            failure_reason: None,
            phase_since: Utc::now(),
            moved_from: moved_from.map(Into::into),
            lost_from: None,
        }
    }

    #[test]
    fn a_copy_goes_only_when_deleted_or_superseded_and_is_rescued_when_newer() {
        let copy = LocalCopy {
            tenant: "t".into(),
            name: "a".into(),
            uid: "u1".into(),
            epoch: 3,
        };
        let v = |r: Option<AgentRow>| verdict(r.as_ref(), "c1", &copy);
        assert_eq!(v(None), Verdict::Drop, "deleted");
        assert_eq!(
            v(Some(row("u2", 1, None, None))),
            Verdict::Drop,
            "recreated"
        );
        assert_eq!(v(Some(row("u1", 3, Some("c1"), None))), Verdict::Keep);
        // Failed or abandoned at this copy's epoch: it may be the only copy.
        assert_eq!(v(Some(row("u1", 3, None, None))), Verdict::Keep);
        assert_eq!(
            v(Some(row("u1", 4, Some("c2"), None))),
            Verdict::Drop,
            "moved"
        );
        assert_eq!(
            v(Some(row("u1", 4, None, Some("c1")))),
            Verdict::Rescue,
            "woke elsewhere from an older backup"
        );
        let mut unwoken = row("u1", 4, None, Some("c1"));
        unwoken.lost_from = Some(Phase::Running);
        assert_eq!(
            v(Some(unwoken.clone())),
            Verdict::Adopt,
            "never woke: this copy is its newest"
        );
        unwoken.moved_from = None;
        assert_eq!(
            v(Some(unwoken.clone())),
            Verdict::Rescue,
            "no longer waited for, but still its newest"
        );
        unwoken.epoch = 5;
        assert_eq!(v(Some(unwoken)), Verdict::Drop, "a copy older than that");
        assert_eq!(
            v(Some(row("u1", 4, None, Some("c9")))),
            Verdict::Drop,
            "another chunk's copy is the one to rescue"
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
    /// A returning chunk's copy (RFC-0009): expires, and never counts toward `keep`.
    pub rescue: bool,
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
