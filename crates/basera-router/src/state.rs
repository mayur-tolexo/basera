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

impl Router {
    pub async fn new(store: Arc<dyn ClusterStore>, cfg: RouterConfig) -> Result<Self, StoreError> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::builder()
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(64)
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(1))
            // Notice a partitioned chunk on pooled connections and calls in flight.
            .tcp_keepalive(Duration::from_secs(5))
            .tcp_keepalive_interval(Duration::from_secs(2))
            .tcp_keepalive_retries(3u32)
            .build()
            .map_err(|e| StoreError::Other(e.to_string()))?;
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
                        while let Some(key) = rx.recv().await {
                            if let Some((t, n)) = key.split_once('/') {
                                r.forget(t, n);
                            }
                        }
                    }
                    Err(e) => tracing::warn!(error = %e, "agent change feed unavailable"),
                }
                // A notification may have been missed: no cached route can be trusted now.
                if let Ok(mut routes) = r.0.routes.write() {
                    routes.clear();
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
                        warm: c
                            .warm
                            .as_object()
                            .map(|m| {
                                m.iter()
                                    .filter_map(|(k, v)| Some((k.clone(), v.as_i64()?)))
                                    .collect()
                            })
                            .unwrap_or_default(),
                    },
                )
            })
            .collect();
        let mut view = view;
        self.keep_warm_takes(&mut view);
        let mut moved = false;
        if let Ok(mut chunks) = self.0.chunks.write() {
            moved = view
                .iter()
                .any(|(id, c)| chunks.get(id).is_some_and(|o| o.endpoint != c.endpoint));
            *chunks = view;
        }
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

    /// Whether one of `pools` is scaled and has room to grow, so a placement with no room may
    /// wait for a new chunk.
    pub fn may_grow(&self, pools: &[String]) -> bool {
        let now = Utc::now();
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
        let mut last = self.0.waited_refresh.lock().await;
        if last.is_none_or(|t| t.elapsed() >= WAIT_STEP) {
            if let Err(e) = self.refresh_chunks().await {
                tracing::warn!(error = %e, "could not read chunks while waiting for room");
            }
            *last = Some(Instant::now());
        }
        true
    }

    pub fn chunk(&self, id: &str) -> Option<ChunkView> {
        self.0.chunks.read().ok()?.get(id).cloned()
    }

    fn chunk_endpoint(&self, id: &str) -> Option<String> {
        Some(self.0.chunks.read().ok()?.get(id)?.endpoint.clone())
    }

    pub fn chunks(&self) -> Vec<ChunkView> {
        self.0
            .chunks
            .read()
            .map(|c| c.values().cloned().collect())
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

    /// Drops cached verifications, so a revoked token stops working at once on this router.
    pub fn forget_tokens(&self) {
        if let Ok(mut m) = self.0.tokens.write() {
            m.clear();
        }
    }
}
