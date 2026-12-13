//! The cluster store: which chunks exist and what they hold, where each agent lives, shared
//! kinds and tokens. Written on lifecycle changes only; tool calls never touch it.

mod client;
mod lease;
mod pg;
mod schema;
mod types;

pub use client::{RouterClient, UploadUrl};
pub use lease::{ChunkLease, OnAssigned, Renew, StoreRenew, WarmCounts};
pub use pg::PgStore;
pub use types::*;

use std::time::Duration;

/// The controller role. Dropping it gives the role up.
pub trait Leadership: Send + Sync + std::fmt::Debug {
    /// False once the connection holding the role is gone.
    fn held(&self) -> bool;
}

#[async_trait::async_trait]
pub trait ClusterStore: Send + Sync + std::fmt::Debug {
    async fn migrate(&self) -> Result<(), StoreError>;
    /// Registers or renews a chunk, and recomputes what its agents hold.
    /// Returns the agents the cluster says this chunk holds. A chunk declared lost is active
    /// again once it renews, and a chunk id stays in the pool it first registered in (Conflict
    /// otherwise).
    async fn renew_chunk(
        &self,
        c: &ChunkRegistration,
        ttl: Duration,
    ) -> Result<Vec<Assignment>, StoreError>;
    async fn chunks(&self) -> Result<Vec<ChunkRow>, StoreError>;
    async fn agent(&self, tenant: &str, name: &str) -> Result<Option<AgentRow>, StoreError>;
    async fn agents(&self, tenant: &str) -> Result<Vec<AgentRow>, StoreError>;
    /// How many agents a tenant has, and how many hold room (starting, running or paused).
    async fn tenant_counts(&self, tenant: &str) -> Result<(i64, i64), StoreError>;
    /// The devices a tenant's agents holding room need, by class.
    async fn tenant_devices(&self, tenant: &str) -> Result<Devices, StoreError>;
    /// One shared object, unless deleted.
    async fn shared_object(
        &self,
        kind: &str,
        tenant: &str,
        name: &str,
    ) -> Result<Option<SharedObject>, StoreError>;
    /// The exposed port `slug` names, in any tenant.
    async fn port(&self, slug: &str) -> Result<Option<PortRow>, StoreError>;
    /// Every Running agent with a chunk, in every tenant: the route feed's snapshot.
    async fn running_agents(&self) -> Result<Vec<AgentRow>, StoreError>;
    /// Creates the agent on `chunk_id` and reserves its room there, in one transaction.
    async fn place(&self, a: &NewAgent, chunk_id: &str) -> Result<Placed, StoreError>;
    /// Moves the agent from one of `from` to `to`; `release` gives its room back.
    async fn set_phase(
        &self,
        tenant: &str,
        name: &str,
        from: &[Phase],
        to: Phase,
        release: bool,
    ) -> Result<Option<AgentRow>, StoreError>;
    /// Reserves a suspended agent's room on its chunk again; false when it no longer fits.
    async fn reserve_again(&self, tenant: &str, name: &str) -> Result<bool, StoreError>;
    async fn update_spec(
        &self,
        tenant: &str,
        name: &str,
        spec: &serde_json::Value,
        need: Need,
    ) -> Result<(), StoreError>;
    /// Records a new spec and size. An agent holding room on its chunk takes the difference
    /// there, all at once; false, with nothing written, when its chunk lacks the room.
    async fn resize_in_place(
        &self,
        tenant: &str,
        name: &str,
        spec: &serde_json::Value,
        need: Need,
    ) -> Result<bool, StoreError>;
    async fn delete_agent(&self, tenant: &str, name: &str) -> Result<bool, StoreError>;
    async fn put_shared(&self, o: &SharedObject) -> Result<(), StoreError>;
    async fn delete_shared(&self, kind: &str, tenant: &str, name: &str)
    -> Result<bool, StoreError>;
    async fn shared(&self) -> Result<Vec<SharedObject>, StoreError>;
    /// Shared objects deleted in the last day, so chunks that missed the delete still get it.
    async fn shared_tombstones(&self) -> Result<Vec<SharedObject>, StoreError> {
        Ok(Vec::new())
    }
    async fn token(&self, id: &str) -> Result<Option<TokenRow>, StoreError>;
    async fn put_token(&self, t: &TokenRow) -> Result<(), StoreError>;
    async fn tokens(&self) -> Result<Vec<TokenRow>, StoreError>;
    async fn revoke_token(&self, id: &str) -> Result<bool, StoreError>;
    /// Notes that a chunk of `pool` is uploading snapshot `f`: the agent is pending until it (or
    /// a newer one) is recorded, so a move waits rather than restore an older one. `None`
    /// when the agent is not that pool's at that uid and epoch.
    async fn want_snapshot(
        &self,
        f: &SnapshotFence,
        pool: &str,
    ) -> Result<Option<AgentRow>, StoreError>;
    /// The chunk gave up on upload `f`: the agent stops waiting for it if it was the newest.
    async fn abandon_snapshot(&self, f: &SnapshotFence, pool: &str) -> Result<bool, StoreError>;
    /// Records an uploaded snapshot only while uid, epoch and pool still match and no newer
    /// sequence is recorded.
    async fn record_snapshot(
        &self,
        f: &SnapshotFence,
        pool: &str,
        snapshot: &str,
    ) -> Result<Recorded, StoreError>;
    /// Claims snapshot `snapshot` of agent `name` (at `uid` and `epoch`) for an upload to
    /// `snapshot_ref`. Claims older than `stale_after` belong to a router that died: they are
    /// dropped, and their refs returned so their objects can go too.
    #[allow(clippy::too_many_arguments)]
    async fn claim_named(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        epoch: i64,
        snapshot: &str,
        snapshot_ref: &str,
        stale_after: Duration,
    ) -> Result<(NamedClaim, Vec<String>), StoreError>;
    /// Records claim `claim` as uploaded, only while agent `name` is still at `uid` and the
    /// claim's epoch. `None` when it is not, or the claim was replaced.
    #[allow(clippy::too_many_arguments)]
    async fn finish_named(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        snapshot: &str,
        size: i64,
        memory: bool,
        sealed: bool,
        claim: &str,
    ) -> Result<Option<NamedSnapshotRow>, StoreError>;
    /// Drops claim `claim` if it is still pending; returns its ref.
    async fn release_named(
        &self,
        tenant: &str,
        uid: &str,
        snapshot: &str,
        claim: &str,
    ) -> Result<Option<String>, StoreError>;
    /// Removes a named snapshot's row, claimed or recorded; returns its ref.
    async fn drop_named(
        &self,
        tenant: &str,
        uid: &str,
        snapshot: &str,
    ) -> Result<Option<String>, StoreError>;
    /// Removes every named snapshot row of agent `uid`, claimed or recorded; returns their refs.
    async fn drop_all_named(&self, tenant: &str, uid: &str) -> Result<Vec<String>, StoreError>;
    /// Agent `uid`'s recorded snapshots, oldest first.
    async fn named_snapshots(
        &self,
        tenant: &str,
        uid: &str,
    ) -> Result<Vec<NamedSnapshotRow>, StoreError>;
    /// Moves a suspended agent to `to_chunk`, in its own pool, if its row is still at `version`
    /// and its newest snapshot is recorded: epoch + 1, room reserved there, phase Starting.
    /// `None` when another caller won, there is no room, or a snapshot is still uploading.
    async fn wake_move(
        &self,
        tenant: &str,
        name: &str,
        version: i64,
        to_chunk: &str,
    ) -> Result<Option<AgentRow>, StoreError>;
    /// A start at `epoch` failed: no chunk and its room released. With a snapshot it is
    /// Suspended, so the next call starts it again; without one it is Failed with `reason`.
    async fn abandon_start(
        &self,
        tenant: &str,
        name: &str,
        epoch: i64,
        reason: &str,
    ) -> Result<bool, StoreError>;
    /// Declares a chunk lost if its lease is still more than `grace` overdue: its agents become
    /// Suspended (with a snapshot) or Failed, each at a new epoch.
    async fn mark_chunk_lost(&self, chunk: &str, grace: Duration)
    -> Result<LostReport, StoreError>;
    /// Deletes chunks lost for longer than `older_than` that no agent names, returning how many.
    /// One that comes back registers again on its next renewal.
    async fn forget_lost_chunks(&self, older_than: Duration) -> Result<u64, StoreError>;
    /// Agents Starting for longer than `older_than`: their starter may have died.
    async fn stale_starts(&self, older_than: Duration) -> Result<Vec<AgentRow>, StoreError>;
    async fn pools(&self) -> Result<Vec<PoolRow>, StoreError>;
    async fn put_pool(&self, p: &PoolRow) -> Result<(), StoreError>;
    /// Conflict while chunks or agents still belong to it.
    async fn delete_pool(&self, id: &str) -> Result<bool, StoreError>;
    async fn tenants(&self) -> Result<Vec<TenantRow>, StoreError>;
    async fn put_tenant(&self, t: &TenantRow) -> Result<(), StoreError>;
    async fn delete_tenant(&self, id: &str) -> Result<bool, StoreError>;
    /// Active chunks whose lease ran out more than `grace` ago.
    async fn lapsed_chunks(&self, grace: Duration) -> Result<Vec<String>, StoreError>;
    /// The cluster-wide controller role, if no one else holds it. Held while the returned
    /// handle lives and its connection does.
    async fn acquire_leadership(&self) -> Result<Option<Box<dyn Leadership>>, StoreError> {
        Ok(None)
    }
    /// Events after `after`, oldest first, for one tenant or all.
    async fn events_after(
        &self,
        after: i64,
        tenant: Option<&str>,
        limit: i64,
    ) -> Result<Vec<Event>, StoreError>;
    /// Ids and insert times after `after`, and the store's clock now, for `settled_frontier`.
    async fn event_ids_after(&self, after: i64, limit: i64) -> Result<EventIds, StoreError>;
    /// The newest event id kept; with none kept, the last one handed out, once every
    /// transaction that could still commit an earlier one has ended.
    async fn max_event_id(&self) -> Result<i64, StoreError>;
    async fn oldest_event_id(&self) -> Result<Option<i64>, StoreError>;
    async fn sink_cursor(&self, sink: &str) -> Result<i64, StoreError>;
    async fn set_sink_cursor(&self, sink: &str, id: i64) -> Result<(), StoreError>;
    /// Deletes events older than `older_than` that every one of `sinks` has passed.
    async fn prune_events(&self, older_than: Duration, sinks: &[String])
    -> Result<u64, StoreError>;
    /// Keeps shipped journal entries; a retry adds nothing. Returns how many were new.
    async fn insert_journal(&self, entries: &[JournalEntry], pool: &str)
    -> Result<u64, StoreError>;
    /// Journal entries after `after`, oldest first, for one tenant or all.
    async fn journal_after(
        &self,
        after: i64,
        tenant: Option<&str>,
        limit: i64,
    ) -> Result<Vec<JournalEntry>, StoreError>;
    async fn journal_ids_after(&self, after: i64, limit: i64) -> Result<EventIds, StoreError>;
    async fn max_journal_id(&self) -> Result<i64, StoreError>;
    async fn oldest_journal_id(&self) -> Result<Option<i64>, StoreError>;
    /// Deletes entries older than `older_than` that every one of `sinks` has passed.
    async fn prune_journal(
        &self,
        older_than: Duration,
        sinks: &[String],
    ) -> Result<u64, StoreError>;
    async fn scalings(&self) -> Result<Vec<PoolScaling>, StoreError>;
    async fn put_scaling(&self, s: &PoolScaling) -> Result<(), StoreError>;
    /// Makes the flag-managed scalings exactly `flags`: upserted, and any other flag row
    /// removed. Rows set through the API are untouched.
    async fn sync_flag_scalings(&self, flags: &[PoolScaling]) -> Result<(), StoreError>;
    async fn delete_scaling(&self, pool: &str) -> Result<bool, StoreError>;
    /// How many agent rows each chunk holds.
    async fn chunk_agent_counts(
        &self,
    ) -> Result<std::collections::HashMap<String, i64>, StoreError>;
    /// Stops placements on an active chunk with no agents, before it is removed; false when it
    /// holds an agent (or isn't active).
    async fn drain_chunk(&self, id: &str) -> Result<bool, StoreError>;
    /// Chunks whose every agent is suspended with a current, durable snapshot, and how many
    /// agents each holds: a scale-down can release them.
    async fn releasable_chunks(&self)
    -> Result<std::collections::HashMap<String, i64>, StoreError>;
    /// Drains an active chunk whose agents can all be released, unlinking them so they wake on
    /// any chunk; false when one holds room, lacks a current snapshot or is busy.
    async fn drain_chunk_releasing(&self, id: &str) -> Result<bool, StoreError>;
    /// Puts a draining chunk back into service at once (its removal failed).
    async fn undrain(&self, id: &str) -> Result<(), StoreError>;
    /// Draining chunks still renewing after `older_than`: the scaler didn't remove them, so they
    /// serve again.
    async fn undrain_stale(&self, older_than: Duration) -> Result<u64, StoreError>;
    /// Streams "tenant/name" for every agent row change.
    async fn listen_agents(&self) -> Result<tokio::sync::mpsc::Receiver<String>, StoreError>;
}
