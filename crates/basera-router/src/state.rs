//! What a router keeps in memory: the chunks, where agents live, and verified tokens.

use basera_cluster::{ChunkCapacity, ClusterStore, Need, Phase, PoolRow, PoolScaling, StoreError};
use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct RouterConfig {
    /// Every pool's secret is derived from it; it never leaves the routers.
    pub router_key: String,
    /// Where snapshots live; chunks reach it only through URLs this router presigns.
    pub snapshots: Option<Arc<dyn basera_snapshot::SnapshotStore>>,
    /// How often the chunk view is reread.
    pub refresh: Duration,
    /// What an agent without resources is placed as.
    pub default_need: Need,
    pub token_cache_ttl: Duration,
    /// How long after its lease runs out a chunk is declared lost.
    pub lost_after: Duration,
    /// How long a lost chunk is listed before it is deleted, so it no longer holds its pool.
    pub forget_lost_after: Duration,
    /// How long a Lost agent waits for its chunk before it wakes elsewhere from its last backup
    /// (or, without one, fails).
    pub move_after: Duration,
    /// How long the snapshots of copies rescued from returning chunks are kept.
    pub rescue_retention: Duration,
    /// How long an agent stays suspended on its chunk before it is released to the snapshot
    /// store: the chunk drops its copy and the agent wakes from the store on any chunk. Zero
    /// keeps every copy.
    pub release_suspended_after: Duration,
    /// How often the controller deletes snapshots nothing refers to; zero never does.
    pub snapshot_gc_every: Duration,
    /// How old an unreferenced snapshot must be before it is deleted: an upload is recorded
    /// only after it lands, so a younger one may still be on its way to its agent.
    pub snapshot_gc_grace: Duration,
    /// How often the controller looks for lost chunks.
    pub controller_every: Duration,
    /// How long an agent may stay Starting before the controller settles it.
    pub stale_start_after: Duration,
    /// Where lifecycle events are delivered, at least once and in order.
    pub event_sinks: Vec<Arc<dyn crate::events::EventSink>>,
    /// How long delivered events are kept for streams and the route feed.
    pub event_retention: Duration,
    /// Admission hooks, authenticators and placement beyond the built-ins.
    pub plugins: crate::plugins::Plugins,
    /// How often the controller resizes scaled pools.
    pub scale_every: Duration,
    /// The Kubernetes API, for pools a Deployment scales.
    pub kube: Option<Arc<crate::scale::KubeApi>>,
    /// Signs scale webhook requests (Standard Webhooks).
    pub scale_secret: Option<String>,
    /// How long a placement with no room waits for a scaled pool below its max to grow; zero
    /// answers 507 at once.
    pub capacity_wait: Duration,
    /// Exposed ports answer at `<slug>.<preview_domain>`; `None` serves them by path only.
    pub preview_domain: Option<String>,
    /// Keep chunks' agent journals: readable at `/cluster/v1/audit`, and delivered to sinks
    /// that take them.
    pub audit: bool,
    /// Names this cluster in events' `source`.
    pub cluster_name: String,
    /// How long a call whose chunk refused the connection, before anything was sent, is tried
    /// again while the chunk's lease holds: a chunk restarting keeps its calls. Zero fails at once.
    pub chunk_retry: Duration,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChunkView {
    pub id: String,
    pub pool: String,
    pub endpoint: String,
    pub labels: serde_json::Value,
    pub capacity: ChunkCapacity,
    pub reserved: Need,
    /// Placed by this router since the last read; not yet in `reserved`.
    pub pending: Need,
    pub lease_until: DateTime<Utc>,
    /// Free warm slots by `basera_api::warm_key`, from the chunk's last renewal, less those this
    /// router has placed agents on since it read them.
    pub warm: HashMap<String, i64>,
    /// When the chunk last saw each class's slots wanted, in Unix ms by `warm_key`.
    pub warm_wanted: HashMap<String, i64>,
    /// Stopping: still routed to for the agents it holds, never placed on.
    pub stopping: bool,
}

impl ChunkView {
    pub fn live(&self, now: DateTime<Utc>) -> bool {
        self.lease_until > now
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AgentRoute {
    pub chunk_id: String,
    pub pool: String,
    pub endpoint: String,
    pub phase: Phase,
    pub epoch: i64,
    /// The agent's cluster uid: with the epoch, what its chunk checks the call is for.
    pub uid: String,
}

/// Why a token was not accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthError {
    Invalid(&'static str),
    /// The store couldn't be asked; not the caller's fault.
    Unavailable,
}

/// A caller this router authenticated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Principal {
    pub name: String,
    pub tenant: String,
    pub platform_admin: bool,
}

struct Inner {
    store: Arc<dyn ClusterStore>,
    cfg: RouterConfig,
    http: reqwest::Client,
    chunks: RwLock<HashMap<String, ChunkView>>,
    routes: RwLock<HashMap<(String, String), AgentRoute>>,
    /// Verified tokens by hash: the principal, until when it may be reused, and when it was
    /// last verified (an outage serves it only for so long).
    tokens: RwLock<HashMap<String, (Principal, Instant, Instant)>>,
    pools: RwLock<Vec<PoolRow>>,
    scalings: RwLock<HashMap<String, PoolScaling>>,
    tiers: RwLock<HashMap<String, String>>,
    secrets: RwLock<HashMap<String, String>>,
    leading: std::sync::atomic::AtomicBool,
    /// When a placement waiting for room last reread the chunks.
    waited_refresh: tokio::sync::Mutex<Option<Instant>>,
    /// Every event up to this id can be read without skipping one still being committed.
    frontier: tokio::sync::watch::Sender<i64>,
    journal_frontier: tokio::sync::watch::Sender<i64>,
    /// Counts refreshes that found a chunk at a new address under its id (it restarted).
    moved: tokio::sync::watch::Sender<u64>,
    /// AgentClasses for creates, read from the store at most once per refresh.
    classes: crate::classes::ClassCache,
    /// When this router last placed an agent on a warm slot, by (chunk, warm key).
    warm_taken: std::sync::Mutex<HashMap<(String, String), Instant>>,
    /// Set once the router is stopping: readiness fails so load balancers send nothing new.
    draining: std::sync::atomic::AtomicBool,
    /// Cancelled when the router stops accepting: endless streams end so clients reconnect.
    stopping: tokio_util::sync::CancellationToken,
    /// WebSockets spliced to chunks, which outlive their HTTP request, and what closes them.
    splices: tokio_util::task::TaskTracker,
    cut: tokio_util::sync::CancellationToken,
    /// Since when each chunk has refused connections, and when it last did, until it accepts one.
    unreachable: RwLock<HashMap<String, (DateTime<Utc>, Instant)>>,
    /// Calls that waited out a chunk's restart, and calls that gave up waiting.
    retried: std::sync::atomic::AtomicU64,
    retries_gave_up: std::sync::atomic::AtomicU64,
    /// Agent reads answered from the store because the chunk did not answer.
    stale_reads: std::sync::atomic::AtomicU64,
}

#[derive(Clone)]
pub struct Router(Arc<Inner>);

impl std::fmt::Debug for Router {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Router").finish_non_exhaustive()
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// How often a placement waiting for room looks again.
const WAIT_STEP: Duration = Duration::from_millis(250);

/// Verified tokens kept at most; expired ones go first.
const MAX_CACHED_TOKENS: usize = 50_000;
/// How long a chunk that refused a connection counts as out of reach without another refusal.
const REFUSALS_HOLD: Duration = Duration::from_secs(15);
/// How long an outage of the store or an authenticator keeps serving a token verified before.
const OUTAGE_GRACE: Duration = Duration::from_secs(600);

pub(crate) fn sha256_hex(s: &str) -> String {
    hex(&Sha256::digest(s.as_bytes()))
}

pub(crate) fn constant_time_eq(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .fold(0u8, |acc, (x, y)| acc | (x ^ y))
            == 0
}

/// How long a router keeps an idle connection to a chunk. Shorter than a stopping chunk keeps
/// its connections open, so a router never sends on one the chunk is closing.
pub const POOL_IDLE: Duration = Duration::from_secs(2);

/// The client a router reaches chunks with.
pub fn chunk_client() -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .pool_idle_timeout(POOL_IDLE)
        .pool_max_idle_per_host(64)
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(1))
        // Notice a partitioned chunk on pooled connections and calls in flight.
        .tcp_keepalive(Duration::from_secs(5))
        .tcp_keepalive_interval(Duration::from_secs(2))
        .tcp_keepalive_retries(3u32)
        .build()
}

impl Router {
    pub async fn new(store: Arc<dyn ClusterStore>, cfg: RouterConfig) -> Result<Self, StoreError> {
        // ring has no post-quantum key exchange yet; moving providers is a change of its own.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = chunk_client().map_err(|e| StoreError::Other(e.to_string()))?;
        let classes = crate::classes::ClassCache::new(cfg.refresh);
        let r = Router(Arc::new(Inner {
            classes,
            warm_taken: Default::default(),
            store,
            cfg,
            http,
            chunks: RwLock::default(),
            routes: RwLock::default(),
            tokens: RwLock::default(),
            pools: RwLock::default(),
            scalings: RwLock::default(),
            tiers: RwLock::default(),
            secrets: RwLock::default(),
            leading: std::sync::atomic::AtomicBool::new(false),
            waited_refresh: tokio::sync::Mutex::new(None),
            // -1 until the first read of the outbox.
            frontier: tokio::sync::watch::Sender::new(-1),
            journal_frontier: tokio::sync::watch::Sender::new(-1),
            moved: tokio::sync::watch::Sender::new(0),
            draining: Default::default(),
            stopping: Default::default(),
            splices: Default::default(),
            cut: Default::default(),
            unreachable: Default::default(),
            retried: Default::default(),
            retries_gave_up: Default::default(),
            stale_reads: Default::default(),
        }));
        Ok(r)
    }

    pub(crate) fn frontier(&self) -> &tokio::sync::watch::Sender<i64> {
        &self.0.frontier
    }

    pub(crate) fn chunks_moved(&self) -> &tokio::sync::watch::Sender<u64> {
        &self.0.moved
    }

    pub(crate) fn journal_frontier(&self) -> &tokio::sync::watch::Sender<i64> {
        &self.0.journal_frontier
    }

    pub(crate) fn leading_flag(&self) -> &std::sync::atomic::AtomicBool {
        &self.0.leading
    }

    /// AgentClass `name` for an agent of `tenant`: its tenant's, else another's.
    pub async fn agent_class(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<Option<serde_json::Value>, StoreError> {
        let store = self.0.store.clone();
        self.0
            .classes
            .get(tenant, name, move || {
                let store = store.clone();
                async move { store.shared().await }
            })
            .await
    }

    /// The classes that keep a warm pool, with the pools each may use.
    pub async fn warm_classes(&self) -> Result<Vec<crate::warm::WarmClass>, StoreError> {
        let store = self.0.store.clone();
        let all = self
            .0
            .classes
            .all(move || {
                let store = store.clone();
                async move { store.shared().await }
            })
            .await?;
        Ok(all
            .into_iter()
            .filter_map(|(tenant, name, body)| {
                let pools = self.pools_for(&tenant);
                crate::warm::WarmClass::from_object(&tenant, &name, &body, pools)
            })
            .collect())
    }

    /// Forgets cached AgentClasses after this router changed a shared object.
    pub async fn classes_changed(&self) {
        self.0.classes.invalidate().await;
    }

    pub fn store(&self) -> &Arc<dyn ClusterStore> {
        &self.0.store
    }

    pub fn config(&self) -> &RouterConfig {
        &self.0.cfg
    }

    pub fn http(&self) -> &reqwest::Client {
        &self.0.http
    }

    /// Rereads chunks every `refresh`, and drops routes as the store announces agent changes.
    pub fn spawn_background(&self) {
        self.spawn_controller();
        self.spawn_scaler();
        self.spawn_snapshot_gc();
        self.spawn_recording_gc();
        self.spawn_releaser();
        self.spawn_events();
        self.spawn_journal();
        let r = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(r.0.cfg.refresh);
            let mut last_push = Instant::now();
            loop {
                tick.tick().await;
                let before: std::collections::HashSet<String> =
                    r.chunks().into_iter().map(|c| c.id).collect();
                if let Err(e) = r.refresh_chunks().await {
                    tracing::warn!(error = %e, "could not read chunks");
                    continue;
                }
                let joined = r.chunks().iter().any(|c| !before.contains(&c.id));
                if joined || last_push.elapsed() >= Duration::from_secs(30) {
                    r.push_pass().await;
                    last_push = Instant::now();
                }
            }
        });
        let r = self.clone();
        tokio::spawn(async move {
            loop {
                match r.0.store.listen_agents().await {
                    Ok(mut rx) => {
                        // Changes made while unsubscribed went unheard: reread every route. Not
                        // when the feed drops: the store is usually down then too, and cached
                        // routes keep calls going; a chunk answers 421 for an agent it lost.
                        if let Ok(mut routes) = r.0.routes.write() {
                            routes.clear();
                        }
                        while let Some(key) = rx.recv().await {
                            if let Some((t, n)) = key.split_once('/') {
                                r.forget(t, n);
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "agent change feed unavailable");
                        // The store answers but the feed doesn't come back: routes can't be kept.
                        if r.0.store.pools().await.is_ok()
                            && let Ok(mut routes) = r.0.routes.write()
                        {
                            routes.clear();
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }

    /// Rereads chunks, pools, their scaling and tenant tiers. A chunk of a pool nobody created is
    /// ignored.
    pub async fn refresh_chunks(&self) -> Result<(), StoreError> {
        let pools = self.0.store.pools().await?;
        let scalings: HashMap<String, PoolScaling> = self
            .0
            .store
            .scalings()
            .await?
            .into_iter()
            .map(|s| (s.pool.clone(), s))
            .collect();
        let tiers: HashMap<String, String> = self
            .0
            .store
            .tenants()
            .await?
            .into_iter()
            .map(|t| (t.id, t.tier))
            .collect();
        let rows = self.0.store.chunks().await?;
        let view: HashMap<String, ChunkView> = rows
            .into_iter()
            .filter(|c| c.state == "active")
            .filter(|c| pools.iter().any(|p| p.id == c.pool))
            .map(|c| {
                (
                    c.id.clone(),
                    ChunkView {
                        id: c.id,
                        pool: c.pool,
                        endpoint: c.endpoint,
                        labels: c.labels,
                        capacity: c.capacity,
                        reserved: c.reserved,
                        pending: Need::default(),
                        lease_until: c.lease_until,
                        stopping: c.stopping,
                        warm: counts(&c.warm),
                        warm_wanted: counts(&c.warm_wanted),
                    },
                )
            })
            .collect();
        let mut view = view;
        self.keep_warm_takes(&mut view);
        self.keep_unreported_disk(&mut view);
        let mut readdressed = Vec::new();
        if let Ok(mut chunks) = self.0.chunks.write() {
            readdressed = view
                .iter()
                .filter(|(id, c)| chunks.get(*id).is_some_and(|o| o.endpoint != c.endpoint))
                .map(|(id, _)| id.clone())
                .collect();
            if let Ok(mut u) = self.0.unreachable.write() {
                // One back at a new address has restarted: its refusals are history.
                u.retain(|id, _| view.contains_key(id) && !readdressed.contains(id));
            }
            *chunks = view;
        }
        let moved = !readdressed.is_empty();
        if moved {
            self.0.moved.send_modify(|n| *n += 1);
        }
        if let Ok(mut p) = self.0.pools.write() {
            *p = pools;
        }
        if let Ok(mut s) = self.0.scalings.write() {
            *s = scalings;
        }
        if let Ok(mut t) = self.0.tiers.write() {
            *t = tiers;
        }
        Ok(())
    }

    /// What this router presents to a chunk of `pool`, and expects from it.
    pub fn secret_for(&self, pool: &str) -> String {
        if let Some(s) = self
            .0
            .secrets
            .read()
            .ok()
            .and_then(|m| m.get(pool).cloned())
        {
            return s;
        }
        let s = crate::pools::pool_secret(&self.0.cfg.router_key, pool);
        if let Ok(mut m) = self.0.secrets.write() {
            m.insert(pool.to_owned(), s.clone());
        }
        s
    }

    pub fn pool(&self, id: &str) -> Option<PoolRow> {
        self.0
            .pools
            .read()
            .ok()?
            .iter()
            .find(|p| p.id == id)
            .cloned()
    }

    /// Whether a chunk of `pool` may hold `tenant`'s agents and objects: a pool its agents may be
    /// placed in.
    pub fn pool_holds(&self, pool: &str, tenant: &str) -> bool {
        self.pools_for(tenant).iter().any(|p| p == pool)
    }

    /// The pools `tenant`'s new agents may go to; empty when it has none.
    pub fn pools_for(&self, tenant: &str) -> Vec<String> {
        let pools = self.0.pools.read().map(|p| p.clone()).unwrap_or_default();
        let tier = self
            .0
            .tiers
            .read()
            .ok()
            .and_then(|t| t.get(tenant).cloned());
        crate::pools::pools_for(&pools, tier.as_deref(), tenant)
    }

    /// How `pool` is sized, when it is.
    pub fn scaling(&self, pool: &str) -> Option<PoolScaling> {
        self.0.scalings.read().ok()?.get(pool).cloned()
    }

    /// The configured strategy, else `pack` for a scaled pool (so empty chunks can go) and
    /// `spread` for the rest.
    pub fn strategy_for(&self, pool: &str) -> crate::place::Strategy {
        self.0
            .cfg
            .plugins
            .placement
            .unwrap_or(if self.scaling(pool).is_some() {
                crate::place::Strategy::Pack
            } else {
                crate::place::Strategy::Spread
            })
    }

    /// Whether one of `pools` is scaled and has room to grow, or has a chunk stopping, so a
    /// placement with no room may wait for a new chunk.
    pub fn may_grow(&self, pools: &[String]) -> bool {
        let now = Utc::now();
        // A stopping chunk's replacement is on its way, scaled or not.
        let replacing = self.0.chunks.read().is_ok_and(|c| {
            c.values()
                .any(|c| c.stopping && c.live(now) && pools.contains(&c.pool))
        });
        if replacing {
            return true;
        }
        let chunks = self.chunks();
        pools.iter().any(|p| {
            self.scaling(p).is_some_and(|s| {
                let live = chunks
                    .iter()
                    .filter(|c| &c.pool == p && c.live(now))
                    .count();
                (live as i32) < s.max_chunks
            })
        })
    }

    /// Waits a moment for room, rereading the chunks at most every `WAIT_STEP` however many
    /// placements wait; false once `deadline` has passed.
    pub async fn wait_for_room(&self, deadline: Instant) -> bool {
        let now = Instant::now();
        if now >= deadline {
            return false;
        }
        tokio::time::sleep(WAIT_STEP.min(deadline - now)).await;
        self.refresh_now().await;
        true
    }

    /// Rereads the chunks at most every `WAIT_STEP`, however many callers wait on them.
    pub(crate) async fn refresh_now(&self) {
        let mut last = self.0.waited_refresh.lock().await;
        if last.is_none_or(|t| t.elapsed() >= WAIT_STEP) {
            if let Err(e) = self.refresh_chunks().await {
                tracing::warn!(error = %e, "could not reread chunks");
            }
            *last = Some(Instant::now());
        }
    }

    pub fn chunk(&self, id: &str) -> Option<ChunkView> {
        self.0.chunks.read().ok()?.get(id).cloned()
    }

    fn chunk_endpoint(&self, id: &str) -> Option<String> {
        Some(self.0.chunks.read().ok()?.get(id)?.endpoint.clone())
    }

    /// The chunks that take placements; `chunk` also finds stopping ones, for their agents.
    pub fn chunks(&self) -> Vec<ChunkView> {
        self.0
            .chunks
            .read()
            .map(|c| c.values().filter(|c| !c.stopping).cloned().collect())
            .unwrap_or_default()
    }

    /// Counts a placement against a chunk until the next read of the store.
    /// Counts one of chunk `id`'s free warm slots under `key` as used, until the next read.
    pub fn take_warm(&self, id: &str, key: &str) {
        if let Ok(mut chunks) = self.0.chunks.write()
            && let Some(n) = chunks.get_mut(id).and_then(|c| c.warm.get_mut(key))
        {
            *n = (*n - 1).max(0);
        }
        if let Ok(mut t) = self.0.warm_taken.lock() {
            t.insert((id.to_owned(), key.to_owned()), Instant::now());
        }
    }

    /// A chunk reports its free slots with each lease, which a burst's placements outrun: the
    /// chunk gets an agent only after this router counted its slot. For a while after this
    /// router took a slot, a refreshed count may lower its view of that pool but not raise it.
    fn keep_warm_takes(&self, view: &mut HashMap<String, ChunkView>) {
        // A lease reaches the store within a chunk renewal and the router within a refresh.
        let hold = self.0.cfg.refresh * 3;
        let Ok(mut taken) = self.0.warm_taken.lock() else {
            return;
        };
        taken.retain(|_, at| at.elapsed() < hold);
        if taken.is_empty() {
            return;
        }
        let Ok(old) = self.0.chunks.read() else {
            return;
        };
        for (id, c) in view.iter_mut() {
            let Some(was) = old.get(id) else {
                continue;
            };
            for (key, n) in c.warm.iter_mut() {
                if taken.contains_key(&(id.clone(), key.clone())) {
                    *n = (*n).min(was.warm.get(key).copied().unwrap_or(0));
                }
            }
        }
    }

    /// Disks placed since a chunk last renewed stay pending: its promised bytes don't hold them
    /// yet, though the store's reservations already hold their memory.
    fn keep_unreported_disk(&self, view: &mut HashMap<String, ChunkView>) {
        let Ok(old) = self.0.chunks.read() else {
            return;
        };
        for (id, c) in view.iter_mut() {
            if let Some(was) = old.get(id)
                && was.lease_until == c.lease_until
            {
                c.pending.disk_bytes = was.pending.disk_bytes;
            }
        }
    }

    /// Counts room held or given back on chunk `id` until the next read; disk is counted by
    /// [`Router::add_pending_disk`] alone, since holding room doesn't move an agent's disks.
    pub fn add_pending(&self, id: &str, need: Need) {
        if let Ok(mut chunks) = self.0.chunks.write()
            && let Some(c) = chunks.get_mut(id)
        {
            c.pending.cpu_millis += need.cpu_millis;
            c.pending.memory_bytes += need.memory_bytes;
            for (class, n) in need.devices {
                *c.pending.devices.entry(class).or_default() += n;
            }
        }
    }

    /// Counts disks placed on chunk `id` (or, negative, taken back) until it next reports its
    /// disk.
    pub fn add_pending_disk(&self, id: &str, bytes: i64) {
        if let Ok(mut chunks) = self.0.chunks.write()
            && let Some(c) = chunks.get_mut(id)
        {
            c.pending.disk_bytes += bytes;
        }
    }

    /// Where an agent lives: the cache, else its row.
    pub async fn route(&self, tenant: &str, name: &str) -> Result<Option<AgentRoute>, StoreError> {
        let key = (tenant.to_owned(), name.to_owned());
        if let Some(mut r) = self.0.routes.read().ok().and_then(|m| m.get(&key).cloned()) {
            // A chunk keeps its id across a restart but not its address: take the current one.
            if let Some(e) = self.chunk_endpoint(&r.chunk_id) {
                r.endpoint = e;
            }
            return Ok(Some(r));
        }
        let Some(row) = self.0.store.agent(tenant, name).await? else {
            return Ok(None);
        };
        let Some(chunk_id) = row.chunk_id else {
            return Ok(None);
        };
        // A chunk that joined since the last read: another router placed the agent there.
        if self.chunk(&chunk_id).is_none() {
            self.refresh_now().await;
        }
        let Some(chunk) = self.chunk(&chunk_id) else {
            return Ok(None);
        };
        if chunk.pool != row.pool {
            tracing::error!(agent = %name, chunk = %chunk_id, "agent and chunk in different pools");
            return Ok(None);
        }
        let route = AgentRoute {
            chunk_id,
            pool: chunk.pool,
            endpoint: chunk.endpoint,
            phase: row.phase,
            epoch: row.epoch,
            uid: row.uid,
        };
        self.remember(tenant, name, route.clone());
        Ok(Some(route))
    }

    pub fn remember(&self, tenant: &str, name: &str, route: AgentRoute) {
        if let Ok(mut m) = self.0.routes.write() {
            m.insert((tenant.to_owned(), name.to_owned()), route);
        }
    }

    pub fn forget(&self, tenant: &str, name: &str) {
        if let Ok(mut m) = self.0.routes.write() {
            m.remove(&(tenant.to_owned(), name.to_owned()));
        }
    }

    /// Verifies a token: Basera's own (`bsr_<id>_<secret>`) against the store, anything else
    /// through the configured authenticators in order. Successes are cached by token hash.
    pub async fn authenticate(&self, token: &str) -> Result<Principal, AuthError> {
        let digest = sha256_hex(token);
        let cached = self
            .0
            .tokens
            .read()
            .ok()
            .and_then(|m| m.get(&digest).cloned());
        if let Some((p, until, _)) = &cached
            && Instant::now() < *until
        {
            return Ok(p.clone());
        }
        let verified = if token.starts_with("bsr_") {
            self.verify_basera(token).await
        } else {
            self.verify_plugins(token).await
        };
        match verified {
            Ok((p, valid_for)) => {
                let ttl = valid_for.map_or(self.0.cfg.token_cache_ttl, |v| {
                    v.min(self.0.cfg.token_cache_ttl)
                });
                if let Ok(mut m) = self.0.tokens.write() {
                    let now = Instant::now();
                    if m.len() >= MAX_CACHED_TOKENS {
                        m.retain(|_, (_, until, _)| *until > now);
                        if m.len() >= MAX_CACHED_TOKENS {
                            m.clear();
                        }
                    }
                    m.insert(digest, (p.clone(), now + ttl, now));
                }
                Ok(p)
            }
            // Can't check it now: a token verified recently keeps working; others wait.
            Err(AuthError::Unavailable) => cached
                .filter(|(_, _, at)| at.elapsed() < OUTAGE_GRACE)
                .map(|(p, _, _)| p)
                .ok_or(AuthError::Unavailable),
            Err(e) => {
                // Refused now: never served from cache again, outage or not.
                if let Ok(mut m) = self.0.tokens.write() {
                    m.remove(&digest);
                }
                Err(e)
            }
        }
    }

    /// A Basera token, and how long its verification may be reused.
    async fn verify_basera(&self, token: &str) -> Result<(Principal, Option<Duration>), AuthError> {
        let (id, secret) = token
            .strip_prefix("bsr_")
            .and_then(|t| t.split_once('_'))
            .ok_or(AuthError::Invalid("malformed token"))?;
        let rec = match self.0.store.token(id).await {
            Ok(Some(rec)) => rec,
            Ok(None) => return Err(AuthError::Invalid("unknown token")),
            Err(_) => return Err(AuthError::Unavailable),
        };
        if !constant_time_eq(&rec.secret_sha256, &sha256_hex(secret)) {
            return Err(AuthError::Invalid("unknown token"));
        }
        if rec.revoked_at.is_some() {
            return Err(AuthError::Invalid("revoked token"));
        }
        if rec.expires_at.is_some_and(|e| e < Utc::now()) {
            return Err(AuthError::Invalid("expired token"));
        }
        let left = rec.expires_at.and_then(|e| (e - Utc::now()).to_std().ok());
        Ok((
            Principal {
                name: basera_core::audit::Principal::named(&format!("token:{}", rec.name))
                    .with_extra(&rec.labels)
                    .encode(),
                tenant: rec.tenant,
                platform_admin: rec.platform_admin,
            },
            left,
        ))
    }

    /// Any other token, through the configured authenticators: the first that knows it decides.
    async fn verify_plugins(
        &self,
        token: &str,
    ) -> Result<(Principal, Option<Duration>), AuthError> {
        use crate::plugins::AuthFailure;
        for a in &self.0.cfg.plugins.auth {
            match a.authenticate(token).await {
                Ok(Some(ok)) => return Ok((ok.principal, ok.valid_for)),
                Ok(None) => continue,
                Err(AuthFailure::Invalid(why)) => {
                    tracing::debug!(reason = %why, "token refused");
                    return Err(AuthError::Invalid("invalid token"));
                }
                Err(AuthFailure::Unavailable(why)) => {
                    tracing::warn!(reason = %why, "an authenticator is unavailable");
                    return Err(AuthError::Unavailable);
                }
            }
        }
        Err(AuthError::Invalid("unknown token"))
    }

    /// Readiness fails from now on, while calls are still served.
    pub fn start_draining(&self) {
        self.0
            .draining
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn draining(&self) -> bool {
        self.0.draining.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Ends the streams that never end on their own (event watches, the route feed).
    pub fn stop_streams(&self) {
        self.0.stopping.cancel();
    }

    pub(crate) fn stopping(&self) -> &tokio_util::sync::CancellationToken {
        &self.0.stopping
    }

    pub fn splices(&self) -> &tokio_util::task::TaskTracker {
        &self.0.splices
    }

    /// Closes every WebSocket still spliced to a chunk.
    pub fn cut_splices(&self) {
        self.0.cut.cancel();
    }

    pub(crate) fn cut(&self) -> &tokio_util::sync::CancellationToken {
        &self.0.cut
    }

    pub(crate) fn note_unreachable(&self, chunk: &str) {
        if let Ok(mut m) = self.0.unreachable.write() {
            let e = m
                .entry(chunk.to_owned())
                .or_insert_with(|| (Utc::now(), Instant::now()));
            // A refusal after a quiet spell starts a new outage, not the old one.
            if e.1.elapsed() >= REFUSALS_HOLD {
                e.0 = Utc::now();
            }
            e.1 = Instant::now();
        }
    }

    pub(crate) fn note_reachable(&self, chunk: &str) {
        let known = self
            .0
            .unreachable
            .read()
            .is_ok_and(|m| m.contains_key(chunk));
        if known && let Ok(mut m) = self.0.unreachable.write() {
            m.remove(chunk);
        }
    }

    /// Since when chunk `id` has been out of reach: refusing connections lately, or its lease
    /// ended.
    pub fn unreachable_since(&self, id: &str, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let refused = self
            .0
            .unreachable
            .read()
            .ok()
            .and_then(|m| m.get(id).copied())
            // Nothing tried it since: whether it is back is unknown, so it isn't claimed down.
            .filter(|(_, last)| last.elapsed() < REFUSALS_HOLD)
            .map(|(since, _)| since);
        let lapsed = match self.chunk(id) {
            Some(c) if c.live(now) => None,
            Some(c) => Some(c.lease_until),
            None => None,
        };
        match (refused, lapsed) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    pub(crate) fn count_retry(&self, reached: bool) {
        let n = if reached {
            &self.0.retried
        } else {
            &self.0.retries_gave_up
        };
        n.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn count_stale_read(&self) {
        self.0
            .stale_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// (calls retried that reached their chunk, calls that gave up, reads answered from the store).
    pub(crate) fn resilience_counts(&self) -> (u64, u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        (
            self.0.retried.load(Relaxed),
            self.0.retries_gave_up.load(Relaxed),
            self.0.stale_reads.load(Relaxed),
        )
    }

    /// Drops cached verifications, so a revoked token stops working at once on this router.
    pub fn forget_tokens(&self) {
        if let Ok(mut m) = self.0.tokens.write() {
            m.clear();
        }
    }
}

fn counts(v: &serde_json::Value) -> HashMap<String, i64> {
    v.as_object()
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| Some((k.clone(), v.as_i64()?)))
                .collect()
        })
        .unwrap_or_default()
}
