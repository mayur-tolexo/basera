//! What a router keeps in memory: the chunks, where agents live, and verified tokens.

use basera_cluster::{ChunkCapacity, ClusterStore, Need, Phase, PoolRow, StoreError};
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
    /// How often the controller looks for lost chunks.
    pub controller_every: Duration,
    /// How long an agent may stay Starting before the controller settles it.
    pub stale_start_after: Duration,
    /// Where lifecycle events are delivered, at least once and in order.
    pub event_sinks: Vec<Arc<dyn crate::events::EventSink>>,
    /// How long delivered events are kept for streams and the route feed.
    pub event_retention: Duration,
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
    tokens: RwLock<HashMap<String, (Principal, Instant)>>,
    pools: RwLock<Vec<PoolRow>>,
    tiers: RwLock<HashMap<String, String>>,
    secrets: RwLock<HashMap<String, String>>,
    leading: std::sync::atomic::AtomicBool,
    /// Every event up to this id can be read without skipping one still being committed.
    frontier: tokio::sync::watch::Sender<i64>,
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
        let r = Router(Arc::new(Inner {
            store,
            cfg,
            http,
            chunks: RwLock::default(),
            routes: RwLock::default(),
            tokens: RwLock::default(),
            pools: RwLock::default(),
            tiers: RwLock::default(),
            secrets: RwLock::default(),
            leading: std::sync::atomic::AtomicBool::new(false),
            // -1 until the first read of the outbox.
            frontier: tokio::sync::watch::Sender::new(-1),
        }));
        Ok(r)
    }

    pub(crate) fn frontier(&self) -> &tokio::sync::watch::Sender<i64> {
        &self.0.frontier
    }

    pub(crate) fn leading_flag(&self) -> &std::sync::atomic::AtomicBool {
        &self.0.leading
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
        self.spawn_events();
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

    /// Rereads chunks, pools and tenant tiers. A chunk of a pool nobody created is ignored.
    pub async fn refresh_chunks(&self) -> Result<(), StoreError> {
        let pools = self.0.store.pools().await?;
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
                    },
                )
            })
            .collect();
        if let Ok(mut chunks) = self.0.chunks.write() {
            *chunks = view;
        }
        if let Ok(mut p) = self.0.pools.write() {
            *p = pools;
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

    pub fn chunk(&self, id: &str) -> Option<ChunkView> {
        self.0.chunks.read().ok()?.get(id).cloned()
    }

    pub fn chunks(&self) -> Vec<ChunkView> {
        self.0
            .chunks
            .read()
            .map(|c| c.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Counts a placement against a chunk until the next read of the store.
    pub fn add_pending(&self, id: &str, need: Need) {
        if let Ok(mut chunks) = self.0.chunks.write()
            && let Some(c) = chunks.get_mut(id)
        {
            c.pending.cpu_millis += need.cpu_millis;
            c.pending.memory_bytes += need.memory_bytes;
        }
    }

    /// Where an agent lives: the cache, else its row.
    pub async fn route(&self, tenant: &str, name: &str) -> Result<Option<AgentRoute>, StoreError> {
        let key = (tenant.to_owned(), name.to_owned());
        if let Some(r) = self.0.routes.read().ok().and_then(|m| m.get(&key).cloned()) {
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

    /// Verifies a `bsr_<id>_<secret>` token against the store, caching successes.
    pub async fn authenticate(&self, token: &str) -> Result<Principal, AuthError> {
        let digest = sha256_hex(token);
        let cached = self
            .0
            .tokens
            .read()
            .ok()
            .and_then(|m| m.get(&digest).cloned());
        if let Some((p, at)) = &cached
            && at.elapsed() < self.0.cfg.token_cache_ttl
        {
            return Ok(p.clone());
        }
        let (id, secret) = token
            .strip_prefix("bsr_")
            .and_then(|t| t.split_once('_'))
            .ok_or(AuthError::Invalid("malformed token"))?;
        let rec = match self.0.store.token(id).await {
            Ok(Some(rec)) => rec,
            Ok(None) => return Err(AuthError::Invalid("unknown token")),
            // Can't check it now: a token verified before keeps working; others wait for the store.
            Err(_) => return cached.map(|(p, _)| p).ok_or(AuthError::Unavailable),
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
        let p = Principal {
            name: format!("token:{}", rec.name),
            tenant: rec.tenant,
            platform_admin: rec.platform_admin,
        };
        if let Ok(mut m) = self.0.tokens.write() {
            m.insert(digest, (p.clone(), Instant::now()));
        }
        Ok(p)
    }

    /// Drops cached verifications, so a revoked token stops working at once on this router.
    pub fn forget_tokens(&self) {
        if let Ok(mut m) = self.0.tokens.write() {
            m.clear();
        }
    }
}
