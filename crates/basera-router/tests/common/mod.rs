#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::result_large_err,
    clippy::panic
)]
use basera_cluster::*;
use basera_router::{Router, RouterConfig};
use std::sync::Arc;
use std::time::Duration;

pub const SECRET: &str = "cluster-secret-for-tests-0123456789abcdef";

/// Tests share one database: each holds this lock for its whole run.
pub static DB: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub async fn store() -> Option<Arc<PgStore>> {
    let dsn = std::env::var("BASERA_TEST_PG").ok()?;
    let s = PgStore::connect(&dsn).await.unwrap();
    s.migrate().await.unwrap();
    s.reset_for_tests().await.unwrap();
    Some(Arc::new(s))
}

/// What a chunk of `pool` holds and checks routers by.
pub fn pool_secret(pool: &str) -> String {
    basera_router::pools::pool_secret(SECRET, pool)
}

/// A local snapshot store in a directory that outlives the test, signed with the router key.
pub fn snapshot_store() -> Arc<dyn basera_snapshot::SnapshotStore> {
    let dir = tempfile::tempdir().unwrap().keep();
    Arc::new(
        basera_snapshot::LocalStore::new(dir).with_signing(basera_router::pools::blob_key(SECRET)),
    )
}

pub fn config() -> RouterConfig {
    RouterConfig {
        router_key: SECRET.into(),
        snapshots: Some(snapshot_store()),
        stale_start_after: Duration::from_secs(2),
        event_sinks: vec![],
        event_retention: Duration::from_secs(7 * 86400),
        plugins: basera_router::plugins::Plugins::default(),
        scale_every: Duration::from_millis(200),
        kube: None,
        scale_secret: None,
        refresh: Duration::from_secs(60),
        default_need: Need {
            cpu_millis: 250,
            memory_bytes: 256 << 20,
            disk_bytes: 0,
            devices: Default::default(),
        },
        token_cache_ttl: Duration::from_millis(50),
        lost_after: Duration::from_millis(300),
        forget_lost_after: Duration::from_secs(3600),
        move_after: Duration::from_secs(3600),
        rescue_retention: Duration::from_secs(3600),
        // Tests release and sweep by calling them.
        release_suspended_after: Duration::ZERO,
        snapshot_gc_every: Duration::ZERO,
        snapshot_gc_grace: Duration::from_secs(3600),
        controller_every: Duration::from_millis(100),
        audit: false,
        cluster_name: "basera".into(),
        capacity_wait: Duration::ZERO,
        preview_domain: Some("preview.test".into()),
        // Tests that stop a chunk expect the answer at once; retry tests turn it on.
        chunk_retry: Duration::ZERO,
    }
}

pub async fn router() -> Option<(Arc<PgStore>, Router, tokio::sync::MutexGuard<'static, ()>)> {
    std::env::var("BASERA_TEST_PG").ok()?;
    let lock = DB.lock().await;
    let s = store().await?;
    let r = Router::new(s.clone(), config()).await.unwrap();
    r.spawn_background();
    // Give the LISTEN connection a moment to subscribe.
    tokio::time::sleep(Duration::from_millis(100)).await;
    Some((s, r, lock))
}

pub async fn register_at(store: &PgStore, id: &str, endpoint: &str, mem_gib: i64, ttl: Duration) {
    register_in(store, id, "default", endpoint, mem_gib, ttl).await
}

pub async fn register_in(
    store: &PgStore,
    id: &str,
    pool: &str,
    endpoint: &str,
    mem_gib: i64,
    ttl: Duration,
) {
    register_with(
        store,
        id,
        pool,
        endpoint,
        mem_gib,
        ttl,
        Default::default(),
        serde_json::json!({}),
    )
    .await
}

/// As `register_in`, offering `devices` and carrying `labels`, as a chunk with accelerators does.
#[allow(clippy::too_many_arguments)]
pub async fn register_with(
    store: &PgStore,
    id: &str,
    pool: &str,
    endpoint: &str,
    mem_gib: i64,
    ttl: Duration,
    devices: basera_cluster::Devices,
    labels: serde_json::Value,
) {
    store
        .renew_chunk(
            &ChunkRegistration {
                warm_wanted: serde_json::json!({}),
                stopping: false,
                id: id.into(),
                pool: pool.into(),
                endpoint: endpoint.into(),
                labels,
                capacity: ChunkCapacity {
                    cpu_millis: 8000,
                    memory_bytes: mem_gib << 30,
                    cpu_overcommit: 1.0,
                    devices,
                    disk: None,
                },
                warm: serde_json::json!({}),
            },
            ttl,
        )
        .await
        .unwrap();
}

pub async fn register(store: &PgStore, id: &str, mem_gib: i64) {
    register_at(
        store,
        id,
        &format!("{id}:7878"),
        mem_gib,
        Duration::from_secs(30),
    )
    .await;
}

pub async fn place(store: &PgStore, tenant: &str, name: &str, chunk: &str) {
    let a = NewAgent {
        tenant: tenant.into(),
        name: name.into(),
        uid: uuid::Uuid::now_v7().to_string(),
        pool: "default".into(),
        spec: serde_json::json!({"state": "Running"}),
        need: Need {
            cpu_millis: 250,
            memory_bytes: 256 << 20,
            disk_bytes: 0,
            devices: Default::default(),
        },
    };
    assert!(matches!(
        store.place(&a, chunk).await.unwrap(),
        Placed::Created(_)
    ));
    store
        .set_phase(tenant, name, &[Phase::Starting], Phase::Running, false)
        .await
        .unwrap();
}

/// Records snapshot `seq` of an agent the way its chunk does (ask, then record); its ref.
pub async fn record(store: &PgStore, tenant: &str, name: &str, seq: i64) -> String {
    let row = store.agent(tenant, name).await.unwrap().unwrap();
    let f = SnapshotFence {
        tenant: tenant.into(),
        name: name.into(),
        uid: row.uid.clone(),
        epoch: row.epoch,
        seq,
    };
    let r = format!("local:tenants/{tenant}/{name}/{}-{seq}.tar", row.epoch);
    store.want_snapshot(&f, &row.pool).await.unwrap().unwrap();
    assert!(
        store
            .record_snapshot(&f, &row.pool, &r, true, true)
            .await
            .unwrap()
            .recorded
    );
    r
}

pub async fn move_agent(store: &PgStore, tenant: &str, name: &str, chunk: &str) {
    store
        .exec_for_tests(
            "update agents set chunk_id = $3 where tenant = $1 and name = $2",
            &[&tenant, &name, &chunk],
        )
        .await
        .unwrap();
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// A token for `tenant`, as `bsr_<id>_<secret>`.
pub async fn token(store: &PgStore, tenant: &str, admin: bool) -> String {
    use sha2::Digest;
    let id = hex(&uuid::Uuid::now_v7().as_bytes()[10..]);
    let secret = hex(uuid::Uuid::new_v4().as_bytes()) + &hex(uuid::Uuid::new_v4().as_bytes());
    store
        .put_token(&TokenRow {
            id: id.clone(),
            name: format!("{tenant}-test"),
            tenant: tenant.into(),
            platform_admin: admin,
            secret_sha256: hex(&sha2::Sha256::digest(secret.as_bytes())),
            created_at: chrono::Utc::now(),
            expires_at: None,
            revoked_at: None,
            labels: Default::default(),
        })
        .await
        .unwrap();
    format!("bsr_{id}_{secret}")
}

// ---- Stand-in chunks: just enough of a chunk's API to exercise the router. ----

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// (tenant, name, snapshot, bytes downloaded).
pub type Rollback = (String, String, String, Vec<u8>);

#[derive(Debug, Default)]
pub struct Fake {
    pub id: String,
    pub memory: u64,
    /// The pool secret a router must present.
    pub secret: String,
    /// The only tenant a dedicated pool's chunk serves.
    pub tenant: Option<String>,
    /// (tenant, name) → memory held (0 when suspended).
    pub agents: Mutex<HashMap<(String, String), u64>>,
    pub objects: Mutex<HashSet<(String, String)>>,
    pub refuse_all: AtomicBool,
    /// Fail every shared-object write, like a chunk that is briefly unreachable.
    pub refuse_objects: AtomicBool,
    /// Accept a PUT, then drop the connection before answering.
    pub crash_after_put: AtomicBool,
    /// (tenant, name, snapshot) for every restore this chunk was asked to do.
    pub restores: Mutex<Vec<(String, String, String)>>,
    /// The download URL of each restore.
    pub restore_urls: Mutex<Vec<String>>,
    /// The query string of each restore.
    pub restore_queries: Mutex<Vec<Option<String>>>,
    /// The `forked_from_uid` of each restore, `None` where the body had no such field.
    pub restore_sources: Mutex<Vec<Option<serde_json::Value>>>,
    /// The uid label of the last PUT per agent.
    pub uids: Mutex<HashMap<(String, String), String>>,
    /// Refuse every restore, like a chunk whose download fails.
    pub refuse_restore: AtomicBool,
    /// Milliseconds each restore takes before answering.
    pub slow_restore: std::sync::atomic::AtomicU64,
    /// The epoch label of the last PUT per agent.
    pub epochs: Mutex<HashMap<(String, String), String>>,
    pub requests: AtomicUsize,
    /// The handoff paths this chunk was sent.
    pub handoffs: Mutex<Vec<String>>,
    /// The router's base URL, which relative snapshot URLs are on.
    pub router: Mutex<Option<String>>,
    /// (tenant, name, snapshot) for every named snapshot this chunk uploaded.
    pub snapshots: Mutex<Vec<(String, String, String)>>,
    /// The `memory` field of every snapshot request, `None` when it was left out.
    pub snapshot_memory: Mutex<Vec<Option<bool>>>,
    /// The upload grant every snapshot request carried.
    pub snapshot_grants: Mutex<Vec<Option<String>>>,
    /// (tenant, name, snapshot, bytes downloaded) for every rollback.
    pub rollbacks: Mutex<Vec<Rollback>>,
    /// Answer snapshot requests with 507, like a chunk out of disk.
    pub refuse_snapshot: AtomicBool,
    /// Report named snapshots as encrypted, like a chunk with a snapshot key.
    pub seal: AtomicBool,
    /// (name, spec.state) of every agent PUT, in order.
    pub puts: Mutex<Vec<(String, String)>>,
    /// Accelerator devices it offers by class, and the labels it renews with.
    pub devices: Mutex<basera_cluster::Devices>,
    pub labels: Mutex<Option<serde_json::Value>>,
    /// Devices it says are free, whatever the cluster thinks: below what it offers, another
    /// agent took them since the last renewal.
    pub free_devices: Mutex<Option<i64>>,
    /// Answer this many agent creates, reads and tool calls with 503 `lease_lost`, like a chunk
    /// back from a restart, or out of touch with the store, whose renewal hasn't returned.
    pub fenced: AtomicUsize,
    /// Requests that reached the agent's server behind a port.
    pub port_hits: AtomicUsize,
    /// Answer tool calls 409 `agent_suspended`: refused before running (true), or cut short by a
    /// suspend once running (false).
    pub suspended: Mutex<Option<bool>>,
    /// (tenant, name) → message: agents its listing reports Failed, as after a sandbox exited.
    pub failed: Mutex<HashMap<(String, String), String>>,
    /// Milliseconds the agent listing takes before answering.
    pub slow_list: std::sync::atomic::AtomicU64,
    /// Milliseconds each agent PUT takes before it is handled.
    pub slow_put: std::sync::atomic::AtomicU64,
}

/// A fenced chunk's refusal, while `f.fenced` lasts.
fn fenced(f: &Fake) -> Option<Response> {
    f.fenced
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
        .ok()
        .map(|_| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                [(basera_core::cluster::FENCED, "true")],
                axum::Json(serde_json::json!({"code": "lease_lost", "message": "fenced"})),
            )
                .into_response()
        })
}

/// As a chunk does: 421 when the router names another copy of the agent than the one here.
async fn same_agent(
    State(f): State<Arc<Fake>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if another_copy(&f, &req) {
        return StatusCode::MISDIRECTED_REQUEST.into_response();
    }
    next.run(req).await
}

fn another_copy(f: &Fake, req: &axum::extract::Request) -> bool {
    let header = |k: &str| {
        req.headers()
            .get(k)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    let rest = req
        .uri()
        .path()
        .strip_prefix("/apis/basera.dev/v1alpha1/agents/");
    let (Some(rest), Some(tenant)) = (rest, header(basera_core::cluster::TENANT)) else {
        return false;
    };
    let (name, sub) = rest.split_once('/').unwrap_or((rest, ""));
    if sub.is_empty() && req.method() != axum::http::Method::GET {
        return false;
    }
    let key = (tenant, name.to_owned());
    let differs = |have: Option<String>, want: Option<String>| matches!((have, want), (Some(h), Some(w)) if h != w);
    let epoch = f.epochs.lock().unwrap().get(&key).cloned();
    let uid = f.uids.lock().unwrap().get(&key).cloned();
    differs(epoch, header(basera_core::cluster::AGENT_EPOCH))
        || differs(uid, header(basera_core::cluster::AGENT_UID))
}

#[derive(Debug, Clone)]
pub struct StandIn {
    pub id: String,
    pub endpoint: String,
    pub fake: Arc<Fake>,
    pub renewing: Arc<AtomicBool>,
    pub shutdown: Arc<tokio::sync::Notify>,
    /// Held while a lease renewal is in flight, so stopping can wait one out.
    pub renewal: Arc<tokio::sync::Mutex<()>>,
}

impl StandIn {
    pub fn holds(&self, tenant: &str, name: &str) -> bool {
        self.fake
            .agents
            .lock()
            .unwrap()
            .contains_key(&(tenant.into(), name.into()))
    }
    pub fn count(&self) -> usize {
        self.fake.agents.lock().unwrap().len()
    }
    /// The chunk process goes away: its port refuses connections from now on.
    pub fn stop(&self) {
        self.renewing.store(false, Ordering::SeqCst);
        self.shutdown.notify_one();
    }
    /// [`Self::stop`], then waits out a renewal already under way, which would otherwise land
    /// after a replacement registered under the same id and point it back here.
    pub async fn stopped(&self) {
        self.stop();
        let _ = self.renewal.lock().await;
    }
    pub fn restores(&self) -> Vec<(String, String, String)> {
        self.fake.restores.lock().unwrap().clone()
    }
    pub fn has_object(&self, plural: &str, name: &str) -> bool {
        self.fake
            .objects
            .lock()
            .unwrap()
            .contains(&(plural.into(), name.into()))
    }
}

fn who_at(f: &Fake, h: &HeaderMap) -> Result<String, Response> {
    let given = h
        .get(basera_core::cluster::SECRET)
        .and_then(|v| v.to_str().ok());
    if given != Some(f.secret.as_str())
        && given != Some(basera_core::cluster::edge_secret(&f.secret).as_str())
    {
        return Err(StatusCode::UNAUTHORIZED.into_response());
    }
    let tenant = h
        .get(basera_core::cluster::TENANT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    if f.tenant.as_ref().is_some_and(|t| *t != tenant) {
        return Err(StatusCode::FORBIDDEN.into_response());
    }
    Ok(tenant)
}

fn mem_of(v: &serde_json::Value) -> u64 {
    v["spec"]["resources"]["memory"]
        .as_str()
        .and_then(basera_core::quantity::parse_memory)
        .unwrap_or(256 << 20)
}

async fn put_agent(
    State(f): State<Arc<Fake>>,
    Path(name): Path<String>,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    f.requests.fetch_add(1, Ordering::SeqCst);
    let delay = f.slow_put.load(Ordering::SeqCst);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    let tenant = match who_at(&f, &h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if let Some(r) = fenced(&f) {
        return r;
    }
    if f.refuse_all.load(Ordering::SeqCst) {
        return (
            StatusCode::INSUFFICIENT_STORAGE,
            axum::Json(serde_json::json!({"code": "insufficient_capacity"})),
        )
            .into_response();
    }
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    let key = (tenant, name.clone());
    f.puts.lock().unwrap().push((
        name.clone(),
        v["spec"]["state"].as_str().unwrap_or("Running").to_owned(),
    ));
    if let Some(e) = v["metadata"]["labels"]["basera.dev/epoch"].as_str() {
        f.epochs.lock().unwrap().insert(key.clone(), e.to_owned());
    }
    if let Some(u) = v["metadata"]["labels"]["basera.dev/uid"].as_str() {
        f.uids.lock().unwrap().insert(key.clone(), u.to_owned());
    }
    let wants_devices = v["spec"]["resources"]["accelerators"]
        .as_object()
        .is_some_and(|m| !m.is_empty());
    if wants_devices && *f.free_devices.lock().unwrap() == Some(0) {
        return (
            StatusCode::CONFLICT,
            axum::Json(
                serde_json::json!({"code": "accelerators_unavailable", "message": "0 free"}),
            ),
        )
            .into_response();
    }
    let mut agents = f.agents.lock().unwrap();
    let existed = agents.contains_key(&key);
    let want = if v["spec"]["state"] == "Suspended" {
        0
    } else {
        mem_of(&v)
    };
    let used: u64 = agents
        .iter()
        .filter(|(k, _)| **k != key)
        .map(|(_, m)| *m)
        .sum();
    if want > 0 && used + want > f.memory {
        return (
            StatusCode::INSUFFICIENT_STORAGE,
            axum::Json(serde_json::json!({"code": "insufficient_capacity"})),
        )
            .into_response();
    }
    agents.insert(key, want);
    if f.crash_after_put.swap(false, Ordering::SeqCst) {
        drop(agents);
        panic!("stand-in drops the connection after accepting the agent");
    }
    let status = if existed {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    (
        status,
        axum::Json(serde_json::json!({"metadata": {"name": name}, "chunk": f.id})),
    )
        .into_response()
}

async fn get_agent(State(f): State<Arc<Fake>>, Path(name): Path<String>, h: HeaderMap) -> Response {
    if let Some(r) = fenced(&f) {
        return r;
    }
    let tenant = match who_at(&f, &h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let key = (tenant, name.clone());
    let held = f.agents.lock().unwrap().get(&key).copied();
    if let Some(mem) = held {
        let epoch = f
            .epochs
            .lock()
            .unwrap()
            .get(&key)
            .cloned()
            .unwrap_or_default();
        let phase = if mem == 0 { "Suspended" } else { "Running" };
        axum::Json(serde_json::json!({
            "metadata": {"name": name, "labels": {"basera.dev/epoch": epoch}},
            "status": {"phase": phase},
            "chunk": f.id,
        }))
        .into_response()
    } else {
        StatusCode::MISDIRECTED_REQUEST.into_response()
    }
}

async fn list_agents(State(f): State<Arc<Fake>>, h: HeaderMap) -> Response {
    let tenant = match who_at(&f, &h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let wait = f.slow_list.load(Ordering::SeqCst);
    if wait > 0 {
        tokio::time::sleep(std::time::Duration::from_millis(wait)).await;
    }
    let held: Vec<_> = f
        .agents
        .lock()
        .unwrap()
        .iter()
        .filter(|((t, _), _)| *t == tenant)
        .map(|(k, m)| (k.clone(), *m))
        .collect();
    let items: Vec<_> = held
        .into_iter()
        .map(|(key, mem)| {
            let uid = f
                .uids
                .lock()
                .unwrap()
                .get(&key)
                .cloned()
                .unwrap_or_default();
            let status = match f.failed.lock().unwrap().get(&key) {
                Some(m) => serde_json::json!({"phase": "Failed", "message": m}),
                None if mem == 0 => serde_json::json!({"phase": "Suspended"}),
                None => serde_json::json!({"phase": "Running"}),
            };
            serde_json::json!({
                "metadata": {"name": key.1, "labels": {"basera.dev/uid": uid}},
                "status": status,
            })
        })
        .collect();
    axum::Json(serde_json::json!({"kind": "AgentList", "items": items})).into_response()
}

async fn delete_agent(
    State(f): State<Arc<Fake>>,
    Path(name): Path<String>,
    h: HeaderMap,
) -> Response {
    let tenant = match who_at(&f, &h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    match f.agents.lock().unwrap().remove(&(tenant, name)) {
        Some(_) => axum::Json(serde_json::json!({"deleted": true})).into_response(),
        None => StatusCode::MISDIRECTED_REQUEST.into_response(),
    }
}

async fn tool(
    State(f): State<Arc<Fake>>,
    Path((name, _)): Path<(String, String)>,
    h: HeaderMap,
) -> Response {
    f.requests.fetch_add(1, Ordering::SeqCst);
    if let Some(r) = fenced(&f) {
        return r;
    }
    let tenant = match who_at(&f, &h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if !f.agents.lock().unwrap().contains_key(&(tenant, name)) {
        return StatusCode::MISDIRECTED_REQUEST.into_response();
    }
    if let Some(before) = *f.suspended.lock().unwrap() {
        let mut resp = (
            StatusCode::CONFLICT,
            axum::Json(serde_json::json!({"code": "agent_suspended"})),
        )
            .into_response();
        if before {
            resp.headers_mut().insert(
                basera_core::cluster::NOT_RUN,
                axum::http::HeaderValue::from_static("true"),
            );
        }
        return resp;
    }
    let principal = h
        .get("x-basera-principal")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    axum::Json(serde_json::json!({"chunk": f.id, "principal": principal})).into_response()
}

async fn stats(State(f): State<Arc<Fake>>, Path(name): Path<String>, h: HeaderMap) -> Response {
    let tenant = match who_at(&f, &h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if !f.agents.lock().unwrap().contains_key(&(tenant, name)) {
        return StatusCode::MISDIRECTED_REQUEST.into_response();
    }
    axum::Json(serde_json::json!({"chunk": f.id, "running": true, "cpu_seconds": 2.5}))
        .into_response()
}

/// Interpreter context calls: which chunk answered, and the method and path it saw.
async fn interpreters(
    State(f): State<Arc<Fake>>,
    method: axum::http::Method,
    uri: axum::http::Uri,
    h: HeaderMap,
) -> Response {
    if let Err(r) = who_at(&f, &h) {
        return r;
    }
    axum::Json(serde_json::json!({"chunk": f.id, "method": method.as_str(), "path": uri.path()}))
        .into_response()
}

/// An exec stream: one line now, the next a second later, so a buffering proxy shows.
async fn stream_exec(
    State(f): State<Arc<Fake>>,
    Path(name): Path<String>,
    h: HeaderMap,
) -> Response {
    let tenant = match who_at(&f, &h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if !f.agents.lock().unwrap().contains_key(&(tenant, name)) {
        return StatusCode::MISDIRECTED_REQUEST.into_response();
    }
    let id = f.id.clone();
    let stream = async_stream_lines(id);
    Response::builder()
        .header("content-type", "application/x-ndjson")
        .body(axum::body::Body::from_stream(stream))
        .unwrap()
}

fn async_stream_lines(
    id: String,
) -> impl futures_util::Stream<Item = Result<Bytes, std::convert::Infallible>> {
    futures_util::stream::unfold(0, move |n| {
        let id = id.clone();
        async move {
            match n {
                0 => Some((Ok(Bytes::from(format!("{{\"chunk\":\"{id}\"}}\n"))), 1)),
                1 => {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    Some((Ok(Bytes::from_static(b"{\"exit\":0}\n")), 2))
                }
                _ => None,
            }
        }
    })
}

/// A ten-byte file: HEAD gives its size, GET honours `Range`, PUT echoes its `Content-Range`
/// and counts what arrived.
async fn stream_raw(
    State(f): State<Arc<Fake>>,
    Path(name): Path<String>,
    method: axum::http::Method,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    let tenant = match who_at(&f, &h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if !f.agents.lock().unwrap().contains_key(&(tenant, name)) {
        return StatusCode::MISDIRECTED_REQUEST.into_response();
    }
    let data = b"0123456789";
    match method.as_str() {
        "HEAD" => Response::builder()
            .header("content-length", data.len())
            .body(axum::body::Body::empty())
            .unwrap(),
        "PUT" if !body.is_empty() && h.get("content-range").is_none() => {
            axum::Json(serde_json::json!({"bytes": body.len(), "chunk": f.id})).into_response()
        }
        "PUT" => axum::Json(serde_json::json!({
            "content_range": h.get("content-range").and_then(|v| v.to_str().ok()),
            "chunk": f.id,
        }))
        .into_response(),
        _ => match h.get("range").and_then(|v| v.to_str().ok()) {
            Some("bytes=4-") => Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header("content-range", "bytes 4-9/10")
                .body(axum::body::Body::from(&data[4..]))
                .unwrap(),
            _ => data.to_vec().into_response(),
        },
    }
}

/// Echoes binary frames, after the same checks as any chunk call.
async fn stream_attach(
    State(f): State<Arc<Fake>>,
    Path(name): Path<String>,
    h: HeaderMap,
    query: axum::extract::RawQuery,
    ws: axum::extract::ws::WebSocketUpgrade,
) -> Response {
    let tenant = match who_at(&f, &h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if !f.agents.lock().unwrap().contains_key(&(tenant, name)) {
        return StatusCode::MISDIRECTED_REQUEST.into_response();
    }
    // A pipe attach's first frame shows the query reached the chunk as sent.
    let id = match query.0 {
        Some(q) if q.contains("pty=false") => format!("{} {q}", f.id),
        _ => f.id.clone(),
    };
    ws.on_upgrade(move |mut s| async move {
        use axum::extract::ws::Message;
        let _ = s.send(Message::Text(id.into())).await;
        while let Some(Ok(m)) = s.recv().await {
            if let Message::Binary(b) = m
                && s.send(Message::Binary(b)).await.is_err()
            {
                return;
            }
        }
    })
}

/// A tunnel to a port: says which chunk it reached, the port and the agent it was told it is
/// for, then echoes binary frames.
async fn port_connect(
    State(f): State<Arc<Fake>>,
    Path((name, port)): Path<(String, u16)>,
    h: HeaderMap,
    ws: axum::extract::ws::WebSocketUpgrade,
) -> Response {
    let tenant = match who_at(&f, &h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if !f.agents.lock().unwrap().contains_key(&(tenant, name)) {
        return StatusCode::MISDIRECTED_REQUEST.into_response();
    }
    let hello = serde_json::json!({
        "chunk": f.id,
        "port": port,
        "uid": h.get(basera_core::cluster::AGENT_UID).and_then(|v| v.to_str().ok()),
        "epoch": h.get(basera_core::cluster::AGENT_EPOCH).and_then(|v| v.to_str().ok()),
    });
    ws.on_upgrade(move |mut s| async move {
        use axum::extract::ws::Message;
        let _ = s.send(Message::Text(hello.to_string().into())).await;
        while let Some(Ok(m)) = s.recv().await {
            if let Message::Binary(b) = m
                && s.send(Message::Binary(b)).await.is_err()
            {
                return;
            }
        }
    })
}

/// The agent's server on a port: echoes what reached it as JSON, or WebSocket text frames
/// prefixed with the chunk's id.
async fn port_proxy(
    State(f): State<Arc<Fake>>,
    Path(params): Path<HashMap<String, String>>,
    h: HeaderMap,
    req: axum::extract::Request,
) -> Response {
    let tenant = match who_at(&f, &h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let name = params["name"].clone();
    if !f
        .agents
        .lock()
        .unwrap()
        .contains_key(&(tenant.clone(), name))
    {
        return StatusCode::MISDIRECTED_REQUEST.into_response();
    }
    let id = f.id.clone();
    if h.contains_key("upgrade") {
        use axum::extract::FromRequest;
        let ws = axum::extract::ws::WebSocketUpgrade::from_request(req, &())
            .await
            .unwrap();
        return ws.on_upgrade(move |mut s| async move {
            use axum::extract::ws::Message;
            while let Some(Ok(m)) = s.recv().await {
                if let Message::Text(t) = m
                    && s.send(Message::Text(format!("{id}: {t}").into()))
                        .await
                        .is_err()
                {
                    return;
                }
            }
        });
    }
    f.port_hits.fetch_add(1, Ordering::SeqCst);
    // The agent's server answering 503 itself, in a body that looks like a chunk's refusal.
    if req.uri().path().ends_with("/unavailable") {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(serde_json::json!({"code": "lease_lost"})),
        )
            .into_response();
    }
    if req.uri().path().ends_with("/endless") {
        let s = futures_util::stream::repeat_with(|| {
            Ok::<_, std::io::Error>(Bytes::from(vec![b'x'; 64 << 10]))
        });
        return Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(axum::body::Body::from_stream(s))
            .unwrap();
    }
    let header = |k: &str| h.get(k).and_then(|v| v.to_str().ok()).map(str::to_owned);
    let (uri, method) = (req.uri().to_string(), req.method().to_string());
    // Read it all before answering, as a server does: an early answer cuts an upload short.
    let received = axum::body::to_bytes(req.into_body(), usize::MAX)
        .await
        .map_or(0, |b| b.len());
    axum::Json(serde_json::json!({
        "chunk": id,
        "tenant": tenant,
        "principal": header(basera_core::cluster::NAME),
        "port": params["port"],
        "uri": uri,
        "method": method,
        "received": received,
        "forwarded_host": header("x-forwarded-host"),
        "forwarded_authorization": header("x-forwarded-authorization"),
        "authorization": header("authorization"),
        "content_length": header("content-length"),
        "chunked": header("transfer-encoding").is_some(),
    }))
    .into_response()
}

async fn restore(
    State(f): State<Arc<Fake>>,
    Path(name): Path<String>,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    // As strict as a real chunk's JSON extractor.
    if h.get("content-type").and_then(|v| v.to_str().ok()) != Some("application/json") {
        return StatusCode::UNSUPPORTED_MEDIA_TYPE.into_response();
    }
    let tenant = match who_at(&f, &h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if !f
        .agents
        .lock()
        .unwrap()
        .contains_key(&(tenant.clone(), name.clone()))
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    if f.refuse_restore.load(Ordering::SeqCst) {
        return StatusCode::BAD_GATEWAY.into_response();
    }
    let delay = f.slow_restore.load(Ordering::SeqCst);
    if delay > 0 {
        tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
    }
    let snap = v["snapshot"].as_str().unwrap_or_default().to_owned();
    let url = v["url"].as_str().unwrap_or_default().to_owned();
    f.restores.lock().unwrap().push((tenant, name, snap));
    f.restore_urls.lock().unwrap().push(url);
    f.restore_queries.lock().unwrap().push(query);
    f.restore_sources
        .lock()
        .unwrap()
        .push(v.get("forked_from_uid").cloned());
    StatusCode::OK.into_response()
}

/// What a stand-in uploads as agent `name`'s named snapshot.
async fn handoff(State(f): State<Arc<Fake>>, uri: axum::http::Uri) -> &'static str {
    f.handoffs.lock().unwrap().push(uri.path().to_owned());
    "page"
}

pub fn snapshot_bytes(name: &str, snapshot: &str) -> Vec<u8> {
    format!("{name} at {snapshot}").into_bytes()
}

fn absolute(f: &Fake, url: &str) -> String {
    match f.router.lock().unwrap().as_deref() {
        Some(base) if url.starts_with('/') => format!("{base}{url}"),
        _ => url.to_owned(),
    }
}

async fn take_snapshot(
    State(f): State<Arc<Fake>>,
    Path(name): Path<String>,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    let tenant = match who_at(&f, &h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if !f
        .agents
        .lock()
        .unwrap()
        .contains_key(&(tenant.clone(), name.clone()))
    {
        return StatusCode::MISDIRECTED_REQUEST.into_response();
    }
    if f.refuse_snapshot.load(Ordering::SeqCst) {
        return (
            StatusCode::INSUFFICIENT_STORAGE,
            axum::Json(serde_json::json!({"code": "insufficient_storage", "message": "full"})),
        )
            .into_response();
    }
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    f.snapshot_grants.lock().unwrap().push(
        h.get(basera_core::cluster::UPLOAD_GRANT)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned),
    );
    f.snapshot_memory
        .lock()
        .unwrap()
        .push(v["memory"].as_bool());
    let snap = v["snapshot"].as_str().unwrap_or_default().to_owned();
    let bytes = snapshot_bytes(&name, &snap);
    let url = absolute(&f, v["url"].as_str().unwrap_or_default());
    let put = reqwest::Client::new()
        .put(url)
        .body(bytes.clone())
        .send()
        .await;
    if !put.is_ok_and(|r| r.status().is_success()) {
        return StatusCode::BAD_GATEWAY.into_response();
    }
    f.snapshots.lock().unwrap().push((tenant, name, snap));
    let sealed = f.seal.load(Ordering::SeqCst);
    axum::Json(serde_json::json!({"size": bytes.len(), "memory": false, "sealed": sealed}))
        .into_response()
}

async fn roll_back(
    State(f): State<Arc<Fake>>,
    Path(name): Path<String>,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    let tenant = match who_at(&f, &h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    let url = absolute(&f, v["url"].as_str().unwrap_or_default());
    let Ok(resp) = reqwest::get(url).await else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    if !resp.status().is_success() {
        return StatusCode::BAD_GATEWAY.into_response();
    }
    let bytes = resp.bytes().await.unwrap().to_vec();
    let snap = v["snapshot"].as_str().unwrap_or_default().to_owned();
    f.rollbacks
        .lock()
        .unwrap()
        .push((tenant, name, snap.clone(), bytes));
    axum::Json(serde_json::json!({"rolledBack": snap})).into_response()
}

async fn put_object(
    State(f): State<Arc<Fake>>,
    Path((_g, _v, plural, name)): Path<(String, String, String, String)>,
    h: HeaderMap,
) -> Response {
    if let Err(r) = who_at(&f, &h) {
        return r;
    }
    if f.refuse_objects.load(Ordering::SeqCst) {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    f.objects.lock().unwrap().insert((plural, name));
    StatusCode::OK.into_response()
}

async fn delete_object(
    State(f): State<Arc<Fake>>,
    Path((_g, _v, plural, name)): Path<(String, String, String, String)>,
    h: HeaderMap,
) -> Response {
    if let Err(r) = who_at(&f, &h) {
        return r;
    }
    if f.refuse_objects.load(Ordering::SeqCst) {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    f.objects.lock().unwrap().remove(&(plural, name));
    StatusCode::OK.into_response()
}

pub async fn stand_in(id: &str, mem_gib: u64) -> StandIn {
    stand_in_pool(id, mem_gib, "default", None).await
}

pub async fn stand_in_pool(id: &str, mem_gib: u64, pool: &str, tenant: Option<&str>) -> StandIn {
    let fake = Arc::new(Fake {
        id: id.into(),
        memory: mem_gib << 30,
        secret: pool_secret(pool),
        tenant: tenant.map(Into::into),
        ..Default::default()
    });
    let g = "/apis/basera.dev/v1alpha1/agents";
    let app = axum::Router::new()
        .route(g, get(list_agents))
        .route(
            &format!("{g}/{{name}}"),
            put(put_agent).get(get_agent).delete(delete_agent),
        )
        .route(&format!("{g}/{{name}}/tools/{{tool}}"), post(tool))
        .route(&format!("{g}/{{name}}/exec"), post(stream_exec))
        .route(&format!("{g}/{{name}}/files/watch"), post(stream_exec))
        .route(
            &format!("{g}/{{name}}/files/raw"),
            get(stream_raw).put(stream_raw),
        )
        .route(&format!("{g}/{{name}}/attach"), get(stream_attach))
        .route(
            &format!("{g}/{{name}}/ports/{{port}}/connect"),
            get(port_connect),
        )
        .route(
            &format!("{g}/{{name}}/ports/{{port}}/proxy"),
            axum::routing::any(port_proxy),
        )
        .route(
            &format!("{g}/{{name}}/ports/{{port}}/proxy/"),
            axum::routing::any(port_proxy),
        )
        .route(
            &format!("{g}/{{name}}/ports/{{port}}/proxy/{{*rest}}"),
            axum::routing::any(port_proxy),
        )
        .route(&format!("{g}/{{name}}/stats"), get(stats))
        .route(
            &format!("{g}/{{name}}/interpreters"),
            get(interpreters).post(interpreters),
        )
        .route(
            &format!("{g}/{{name}}/interpreters/{{*rest}}"),
            post(interpreters).delete(interpreters),
        )
        .route("/handoffs/{*rest}", get(handoff).post(handoff))
        .route("/cluster/v1/agents/{name}/restore", post(restore))
        .route("/cluster/v1/agents/{name}/snapshots", post(take_snapshot))
        .route("/cluster/v1/agents/{name}/rollback", post(roll_back))
        .route(
            "/apis/{g}/{v}/{plural}/{name}",
            put(put_object).delete(delete_object),
        )
        .route(
            "/apis",
            get(|| async { axum::Json(serde_json::json!({"groups": []})) }),
        )
        .layer(axum::extract::DefaultBodyLimit::max(64 << 20))
        .layer(axum::middleware::from_fn_with_state(
            fake.clone(),
            same_agent,
        ))
        .with_state(fake.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = l.local_addr().unwrap().to_string();
    let shutdown = Arc::new(tokio::sync::Notify::new());
    let stop = shutdown.clone();
    tokio::spawn(async move {
        axum::serve(l, app)
            .with_graceful_shutdown(async move { stop.notified().await })
            .await
            .unwrap()
    });
    StandIn {
        id: id.into(),
        endpoint,
        fake,
        renewing: Arc::new(AtomicBool::new(true)),
        shutdown,
        renewal: Arc::default(),
    }
}

// ---- The harness: Postgres, stand-ins, a router and its API. ----

/// Forwards to Postgres, or fails every call while `down` is set.
#[derive(Debug)]
pub struct ToggleStore {
    pub inner: Arc<PgStore>,
    pub down: Arc<AtomicBool>,
}

macro_rules! fwd {
    ($self:ident, $e:expr) => {{
        if $self.down.load(Ordering::SeqCst) {
            return Err(StoreError::Unavailable("store switched off".into()));
        }
        $e.await
    }};
}

#[async_trait::async_trait]
impl ClusterStore for ToggleStore {
    async fn migrate(&self) -> Result<(), StoreError> {
        fwd!(self, self.inner.migrate())
    }
    async fn insert_journal(&self, e: &[JournalEntry], p: &str) -> Result<u64, StoreError> {
        fwd!(self, self.inner.insert_journal(e, p))
    }
    async fn journal_after(
        &self,
        a: i64,
        t: Option<&str>,
        l: i64,
    ) -> Result<Vec<JournalEntry>, StoreError> {
        fwd!(self, self.inner.journal_after(a, t, l))
    }
    async fn journal_ids_after(&self, a: i64, l: i64) -> Result<EventIds, StoreError> {
        fwd!(self, self.inner.journal_ids_after(a, l))
    }
    async fn display_steps(
        &self,
        t: &str,
        a: &str,
        u: &str,
        after: i64,
        l: i64,
    ) -> Result<Vec<JournalEntry>, StoreError> {
        fwd!(self, self.inner.display_steps(t, a, u, after, l))
    }
    async fn max_journal_id(&self) -> Result<i64, StoreError> {
        fwd!(self, self.inner.max_journal_id())
    }
    async fn oldest_journal_id(&self) -> Result<Option<i64>, StoreError> {
        fwd!(self, self.inner.oldest_journal_id())
    }
    async fn prune_journal(&self, o: Duration, s: &[String]) -> Result<u64, StoreError> {
        fwd!(self, self.inner.prune_journal(o, s))
    }
    async fn renew_chunk(
        &self,
        c: &ChunkRegistration,
        t: Duration,
    ) -> Result<Vec<Assignment>, StoreError> {
        fwd!(self, self.inner.renew_chunk(c, t))
    }
    async fn chunks(&self) -> Result<Vec<ChunkRow>, StoreError> {
        fwd!(self, self.inner.chunks())
    }
    async fn agent(&self, t: &str, n: &str) -> Result<Option<AgentRow>, StoreError> {
        fwd!(self, self.inner.agent(t, n))
    }
    async fn agents(&self, t: &str) -> Result<Vec<AgentRow>, StoreError> {
        fwd!(self, self.inner.agents(t))
    }
    async fn place(&self, a: &NewAgent, c: &str) -> Result<Placed, StoreError> {
        fwd!(self, self.inner.place(a, c))
    }
    async fn set_phase(
        &self,
        t: &str,
        n: &str,
        f: &[Phase],
        to: Phase,
        r: bool,
    ) -> Result<Option<AgentRow>, StoreError> {
        fwd!(self, self.inner.set_phase(t, n, f, to, r))
    }
    async fn reserve_again(&self, t: &str, n: &str) -> Result<bool, StoreError> {
        fwd!(self, self.inner.reserve_again(t, n))
    }
    async fn update_spec(
        &self,
        t: &str,
        n: &str,
        s: &serde_json::Value,
        need: Need,
    ) -> Result<(), StoreError> {
        fwd!(self, self.inner.update_spec(t, n, s, need))
    }
    async fn resize_in_place(
        &self,
        t: &str,
        n: &str,
        s: &serde_json::Value,
        need: Need,
    ) -> Result<bool, StoreError> {
        fwd!(self, self.inner.resize_in_place(t, n, s, need))
    }
    async fn delete_agent(&self, t: &str, n: &str) -> Result<bool, StoreError> {
        fwd!(self, self.inner.delete_agent(t, n))
    }
    async fn put_shared(&self, o: &SharedObject) -> Result<(), StoreError> {
        fwd!(self, self.inner.put_shared(o))
    }
    async fn delete_shared(&self, k: &str, t: &str, n: &str) -> Result<bool, StoreError> {
        fwd!(self, self.inner.delete_shared(k, t, n))
    }
    async fn shared(&self) -> Result<Vec<SharedObject>, StoreError> {
        fwd!(self, self.inner.shared())
    }
    async fn shared_tombstones(&self) -> Result<Vec<SharedObject>, StoreError> {
        fwd!(self, self.inner.shared_tombstones())
    }
    async fn token(&self, id: &str) -> Result<Option<TokenRow>, StoreError> {
        fwd!(self, self.inner.token(id))
    }
    async fn put_token(&self, t: &TokenRow) -> Result<(), StoreError> {
        fwd!(self, self.inner.put_token(t))
    }
    async fn tokens(&self) -> Result<Vec<TokenRow>, StoreError> {
        fwd!(self, self.inner.tokens())
    }
    async fn revoke_token(&self, id: &str) -> Result<bool, StoreError> {
        fwd!(self, self.inner.revoke_token(id))
    }
    async fn claim_named(
        &self,
        t: &str,
        n: &str,
        u: &str,
        epoch: i64,
        s: &str,
        r: &str,
        stale: Duration,
    ) -> Result<(NamedClaim, Vec<String>), StoreError> {
        fwd!(self, self.inner.claim_named(t, n, u, epoch, s, r, stale))
    }
    async fn drop_all_named(&self, t: &str, u: &str) -> Result<Vec<String>, StoreError> {
        fwd!(self, self.inner.drop_all_named(t, u))
    }
    async fn finish_named(
        &self,
        t: &str,
        n: &str,
        u: &str,
        s: &str,
        size: i64,
        memory: bool,
        sealed: bool,
        claim: &str,
    ) -> Result<Option<NamedSnapshotRow>, StoreError> {
        fwd!(
            self,
            self.inner
                .finish_named(t, n, u, s, size, memory, sealed, claim)
        )
    }
    async fn release_named(
        &self,
        t: &str,
        u: &str,
        s: &str,
        claim: &str,
    ) -> Result<Option<String>, StoreError> {
        fwd!(self, self.inner.release_named(t, u, s, claim))
    }
    async fn drop_named(&self, t: &str, u: &str, s: &str) -> Result<Option<String>, StoreError> {
        fwd!(self, self.inner.drop_named(t, u, s))
    }
    async fn named_snapshots(&self, t: &str, u: &str) -> Result<Vec<NamedSnapshotRow>, StoreError> {
        fwd!(self, self.inner.named_snapshots(t, u))
    }
    async fn want_snapshot(
        &self,
        f: &SnapshotFence,
        p: &str,
    ) -> Result<Option<AgentRow>, StoreError> {
        fwd!(self, self.inner.want_snapshot(f, p))
    }
    async fn tenant_counts(&self, t: &str) -> Result<(i64, i64), StoreError> {
        fwd!(self, self.inner.tenant_counts(t))
    }
    async fn tenant_devices(&self, t: &str) -> Result<basera_cluster::Devices, StoreError> {
        fwd!(self, self.inner.tenant_devices(t))
    }
    async fn shared_object(
        &self,
        k: &str,
        t: &str,
        n: &str,
    ) -> Result<Option<SharedObject>, StoreError> {
        fwd!(self, self.inner.shared_object(k, t, n))
    }
    async fn scalings(&self) -> Result<Vec<PoolScaling>, StoreError> {
        fwd!(self, self.inner.scalings())
    }
    async fn put_scaling(&self, p: &PoolScaling) -> Result<(), StoreError> {
        fwd!(self, self.inner.put_scaling(p))
    }
    async fn sync_flag_scalings(&self, f: &[PoolScaling]) -> Result<(), StoreError> {
        fwd!(self, self.inner.sync_flag_scalings(f))
    }
    async fn undrain(&self, id: &str) -> Result<(), StoreError> {
        fwd!(self, self.inner.undrain(id))
    }
    async fn delete_scaling(&self, p: &str) -> Result<bool, StoreError> {
        fwd!(self, self.inner.delete_scaling(p))
    }
    async fn chunk_agent_counts(&self) -> Result<HashMap<String, i64>, StoreError> {
        fwd!(self, self.inner.chunk_agent_counts())
    }
    async fn drain_chunk(&self, id: &str) -> Result<bool, StoreError> {
        fwd!(self, self.inner.drain_chunk(id))
    }
    async fn releasable_chunks(&self) -> Result<HashMap<String, i64>, StoreError> {
        fwd!(self, self.inner.releasable_chunks())
    }
    async fn drain_chunk_releasing(&self, id: &str) -> Result<bool, StoreError> {
        fwd!(self, self.inner.drain_chunk_releasing(id))
    }
    async fn undrain_stale(&self, o: Duration) -> Result<u64, StoreError> {
        fwd!(self, self.inner.undrain_stale(o))
    }
    async fn running_agents(&self) -> Result<Vec<AgentRow>, StoreError> {
        fwd!(self, self.inner.running_agents())
    }
    async fn port(&self, slug: &str) -> Result<Option<PortRow>, StoreError> {
        fwd!(self, self.inner.port(slug))
    }
    async fn events_after(
        &self,
        a: i64,
        t: Option<&str>,
        l: i64,
    ) -> Result<Vec<Event>, StoreError> {
        fwd!(self, self.inner.events_after(a, t, l))
    }
    async fn event_ids_after(&self, a: i64, l: i64) -> Result<EventIds, StoreError> {
        fwd!(self, self.inner.event_ids_after(a, l))
    }
    async fn max_event_id(&self) -> Result<i64, StoreError> {
        fwd!(self, self.inner.max_event_id())
    }
    async fn oldest_event_id(&self) -> Result<Option<i64>, StoreError> {
        fwd!(self, self.inner.oldest_event_id())
    }
    async fn sink_cursor(&self, s: &str) -> Result<i64, StoreError> {
        fwd!(self, self.inner.sink_cursor(s))
    }
    async fn set_sink_cursor(&self, s: &str, id: i64) -> Result<(), StoreError> {
        fwd!(self, self.inner.set_sink_cursor(s, id))
    }
    async fn prune_events(&self, o: Duration, s: &[String]) -> Result<u64, StoreError> {
        fwd!(self, self.inner.prune_events(o, s))
    }
    async fn abandon_snapshot(&self, f: &SnapshotFence, p: &str) -> Result<bool, StoreError> {
        fwd!(self, self.inner.abandon_snapshot(f, p))
    }
    async fn release_stopped(&self, f: &SnapshotFence, p: &str) -> Result<bool, StoreError> {
        fwd!(self, self.inner.release_stopped(f, p))
    }
    async fn record_snapshot(
        &self,
        f: &SnapshotFence,
        p: &str,
        r: &str,
        current: bool,
        asleep: bool,
    ) -> Result<Recorded, StoreError> {
        fwd!(self, self.inner.record_snapshot(f, p, r, current, asleep))
    }
    async fn abandon_start(&self, t: &str, n: &str, e: i64, why: &str) -> Result<bool, StoreError> {
        fwd!(self, self.inner.abandon_start(t, n, e, why))
    }
    async fn stale_starts(&self, o: Duration) -> Result<Vec<AgentRow>, StoreError> {
        fwd!(self, self.inner.stale_starts(o))
    }
    async fn pools(&self) -> Result<Vec<PoolRow>, StoreError> {
        fwd!(self, self.inner.pools())
    }
    async fn put_pool(&self, p: &PoolRow) -> Result<(), StoreError> {
        fwd!(self, self.inner.put_pool(p))
    }
    async fn delete_pool(&self, id: &str) -> Result<bool, StoreError> {
        fwd!(self, self.inner.delete_pool(id))
    }
    async fn tenants(&self) -> Result<Vec<TenantRow>, StoreError> {
        fwd!(self, self.inner.tenants())
    }
    async fn put_tenant(&self, t: &TenantRow) -> Result<(), StoreError> {
        fwd!(self, self.inner.put_tenant(t))
    }
    async fn delete_tenant(&self, id: &str) -> Result<bool, StoreError> {
        fwd!(self, self.inner.delete_tenant(id))
    }
    async fn wake_move(
        &self,
        t: &str,
        n: &str,
        v: i64,
        c: &str,
    ) -> Result<Option<AgentRow>, StoreError> {
        fwd!(self, self.inner.wake_move(t, n, v, c))
    }
    async fn mark_chunk_lost(&self, c: &str, g: Duration) -> Result<LostReport, StoreError> {
        fwd!(self, self.inner.mark_chunk_lost(c, g))
    }
    async fn move_lost_agents(&self, o: Duration) -> Result<MoveReport, StoreError> {
        fwd!(self, self.inner.move_lost_agents(o))
    }
    async fn settle_rescue(&self, t: &str, n: &str, u: &str, c: &str) -> Result<bool, StoreError> {
        fwd!(self, self.inner.settle_rescue(t, n, u, c))
    }
    async fn mark_rescue(&self, t: &str, u: &str, s: &str, c: &str) -> Result<bool, StoreError> {
        fwd!(self, self.inner.mark_rescue(t, u, s, c))
    }
    async fn rescuing_from(&self, t: &str, u: &str) -> Result<Option<String>, StoreError> {
        fwd!(self, self.inner.rescuing_from(t, u))
    }
    async fn copies_reported(&self, p: &str, c: &str, u: &[String]) -> Result<u64, StoreError> {
        fwd!(self, self.inner.copies_reported(p, c, u))
    }
    async fn forget_rescues(&self, r: Duration) -> Result<u64, StoreError> {
        fwd!(self, self.inner.forget_rescues(r))
    }
    async fn adopt_copy(
        &self,
        t: &str,
        n: &str,
        u: &str,
        c: &str,
    ) -> Result<Option<AgentRow>, StoreError> {
        fwd!(self, self.inner.adopt_copy(t, n, u, c))
    }
    async fn finish_adopt(&self, t: &str, n: &str, e: i64, to: Phase) -> Result<bool, StoreError> {
        fwd!(self, self.inner.finish_adopt(t, n, e, to))
    }
    async fn expire_rescues(&self, o: Duration) -> Result<Vec<String>, StoreError> {
        fwd!(self, self.inner.expire_rescues(o))
    }
    async fn snapshot_refs(&self) -> Result<std::collections::HashSet<String>, StoreError> {
        fwd!(self, self.inner.snapshot_refs())
    }
    async fn release_suspended(&self, o: Duration, l: i64) -> Result<u64, StoreError> {
        fwd!(self, self.inner.release_suspended(o, l))
    }
    async fn lost_agents(&self) -> Result<std::collections::HashMap<String, i64>, StoreError> {
        fwd!(self, self.inner.lost_agents())
    }
    async fn forget_lost_chunks(&self, older_than: Duration) -> Result<u64, StoreError> {
        fwd!(self, self.inner.forget_lost_chunks(older_than))
    }
    async fn lapsed_chunks(&self, g: Duration) -> Result<Vec<String>, StoreError> {
        fwd!(self, self.inner.lapsed_chunks(g))
    }
    async fn acquire_leadership(&self) -> Result<Option<Box<dyn Leadership>>, StoreError> {
        fwd!(self, self.inner.acquire_leadership())
    }
    /// The feed ends when the store goes down, as a restarting Postgres drops LISTEN.
    async fn listen_agents(&self) -> Result<tokio::sync::mpsc::Receiver<String>, StoreError> {
        let mut inner = fwd!(self, self.inner.listen_agents())?;
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let down = self.down.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    key = inner.recv() => {
                        let Some(k) = key else { return };
                        if tx.send(k).await.is_err() {
                            return;
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_millis(20)) => {
                        if down.load(Ordering::SeqCst) {
                            return;
                        }
                    }
                }
            }
        });
        Ok(rx)
    }
}

pub struct Harness {
    /// Held for the test's run; `None` on a second router sharing the first's database.
    pub lock: Option<tokio::sync::MutexGuard<'static, ()>>,
    pub down: Arc<AtomicBool>,
    pub store: Arc<PgStore>,
    pub router: Router,
    pub base: String,
    pub chunks: Vec<StandIn>,
    pub tokens: HashMap<String, String>,
    pub http: reqwest::Client,
}

pub async fn harness(chunks: &[(&str, u64)]) -> Option<Harness> {
    harness_with_ttl(chunks, Duration::from_secs(30)).await
}

pub async fn harness_with_ttl(chunks: &[(&str, u64)], ttl: Duration) -> Option<Harness> {
    let chunks: Vec<_> = chunks.iter().map(|(id, g)| (*id, *g, "default")).collect();
    harness_pools(&chunks, &[], ttl).await
}

/// Chunks as (id, GiB, pool), with `pools` created first (`default` always exists).
pub async fn harness_pools(
    chunks: &[(&str, u64, &str)],
    pools: &[PoolRow],
    ttl: Duration,
) -> Option<Harness> {
    harness_full(chunks, pools, ttl, |_| {}).await
}

/// A harness whose router config `tune` adjusts.
pub async fn harness_cfg(
    chunks: &[(&str, u64)],
    tune: impl FnOnce(&mut RouterConfig),
) -> Option<Harness> {
    let chunks: Vec<_> = chunks.iter().map(|(id, g)| (*id, *g, "default")).collect();
    harness_full(&chunks, &[], Duration::from_secs(30), tune).await
}

pub async fn harness_full(
    chunks: &[(&str, u64, &str)],
    pools: &[PoolRow],
    ttl: Duration,
    tune: impl FnOnce(&mut RouterConfig),
) -> Option<Harness> {
    std::env::var("BASERA_TEST_PG").ok()?;
    let lock = DB.lock().await;
    let store = store().await?;
    for p in pools {
        store.put_pool(p).await.unwrap();
    }
    let mut stand_ins = Vec::new();
    for (id, gib, pool) in chunks {
        let tenant = pools
            .iter()
            .find(|p| p.id == *pool)
            .and_then(|p| p.tenant.as_deref());
        let s = stand_in_pool(id, *gib, pool, tenant).await;
        renew_loop(store.clone(), s.clone(), pool.to_string(), *gib as i64, ttl);
        register_in(&store, id, pool, &s.endpoint, *gib as i64, ttl).await;
        stand_ins.push(s);
    }
    let mut tokens = HashMap::new();
    tokens.insert("acme".to_owned(), token(&store, "acme", false).await);
    tokens.insert("globex".to_owned(), token(&store, "globex", false).await);
    tokens.insert("org-a".to_owned(), token(&store, "org-a", false).await);
    tokens.insert("admin".to_owned(), token(&store, "acme", true).await);
    let down = Arc::new(AtomicBool::new(false));
    let toggle = Arc::new(ToggleStore {
        inner: store.clone(),
        down: down.clone(),
    });
    let mut cfg = config();
    tune(&mut cfg);
    let router = Router::new(toggle, cfg).await.unwrap();
    router.spawn_background();
    router.refresh_chunks().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let base = serve(router.clone()).await;
    for s in &stand_ins {
        *s.fake.router.lock().unwrap() = Some(base.clone());
    }
    Some(Harness {
        lock: Some(lock),
        down,
        store,
        router,
        base,
        chunks: stand_ins,
        tokens,
        http: reqwest::Client::new(),
    })
}

fn renew_loop(store: Arc<PgStore>, s: StandIn, pool: String, gib: i64, ttl: Duration) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let _renewal = s.renewal.lock().await;
            if s.renewing.load(Ordering::SeqCst) {
                let devices = s.fake.devices.lock().unwrap().clone();
                let labels = s
                    .fake
                    .labels
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(|| serde_json::json!({}));
                register_with(&store, &s.id, &pool, &s.endpoint, gib, ttl, devices, labels).await;
            }
        }
    });
}

pub async fn serve(router: Router) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    let app = basera_router::api(router);
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    base
}

const G: &str = "/apis/basera.dev/v1alpha1/agents";

impl Harness {
    /// The chunk dies for good and the controller's verdicts land at once: its lease ended a
    /// minute ago, and its agents' wait for it (`move_after`) is over.
    pub async fn lose(&self, chunk: &str) {
        self.chunk(chunk).stopped().await;
        self.store
            .exec_for_tests(
                "update chunks set lease_until = now() - interval '1 minute' where id = $1",
                &[&chunk],
            )
            .await
            .unwrap();
        self.store
            .mark_chunk_lost(chunk, Duration::ZERO)
            .await
            .unwrap();
        self.store.move_lost_agents(Duration::ZERO).await.unwrap();
    }
    pub fn url(&self, name: &str) -> String {
        format!("{}{G}/{name}", self.base)
    }
    pub async fn put(
        &self,
        tenant: &str,
        name: &str,
        body: serde_json::Value,
    ) -> reqwest::Response {
        self.put_with(&self.tokens[tenant], name, body).await
    }
    pub async fn put_with(
        &self,
        token: &str,
        name: &str,
        body: serde_json::Value,
    ) -> reqwest::Response {
        let mut body = body;
        body["apiVersion"] = "basera.dev/v1alpha1".into();
        body["kind"] = "Agent".into();
        self.http
            .put(self.url(name))
            .bearer_auth(token)
            .json(&body)
            .send()
            .await
            .unwrap()
    }
    pub async fn call(&self, tenant: &str, name: &str, tool: &str) -> reqwest::Response {
        self.http
            .post(format!("{}/tools/{tool}", self.url(name)))
            .bearer_auth(&self.tokens[tenant])
            .json(&serde_json::json!({"command": ["true"]}))
            .send()
            .await
            .unwrap()
    }
    /// A raw file upload: the one call whose body streams past a chunk's buffering cap.
    pub async fn upload(&self, tenant: &str, name: &str, body: Vec<u8>) -> reqwest::Response {
        self.http
            .put(format!("{}/files/raw?path=f", self.url(name)))
            .bearer_auth(&self.tokens[tenant])
            .body(body)
            .send()
            .await
            .unwrap()
    }
    pub async fn delete(&self, tenant: &str, name: &str) -> reqwest::Response {
        self.http
            .delete(self.url(name))
            .bearer_auth(&self.tokens[tenant])
            .send()
            .await
            .unwrap()
    }
    pub async fn list(&self, tenant: &str) -> Vec<serde_json::Value> {
        let v: serde_json::Value = self
            .http
            .get(format!("{}{G}", self.base))
            .bearer_auth(&self.tokens[tenant])
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        v["items"].as_array().cloned().unwrap_or_default()
    }
    pub async fn store_agents(&self, tenant: &str) -> usize {
        self.store.agents(tenant).await.unwrap().len()
    }
    pub async fn store_reserved(&self, chunk: &str) -> i64 {
        self.store
            .chunks()
            .await
            .unwrap()
            .into_iter()
            .find(|c| c.id == chunk)
            .map(|c| c.reserved.memory_bytes)
            .unwrap_or(0)
    }
    pub async fn admin_put(
        &self,
        plural: &str,
        name: &str,
        body: serde_json::Value,
    ) -> reqwest::Response {
        self.http
            .put(format!(
                "{}/apis/basera.dev/v1alpha1/{plural}/{name}",
                self.base
            ))
            .bearer_auth(&self.tokens["admin"])
            .json(&body)
            .send()
            .await
            .unwrap()
    }
    pub async fn admin_post(&self, path: &str, body: serde_json::Value) -> reqwest::Response {
        self.post_with("admin", path, body).await
    }
    pub async fn post_with(
        &self,
        who: &str,
        path: &str,
        body: serde_json::Value,
    ) -> reqwest::Response {
        self.http
            .post(format!("{}{path}", self.base))
            .bearer_auth(&self.tokens[who])
            .json(&body)
            .send()
            .await
            .unwrap()
    }
    pub async fn get_path(&self, path: &str) -> reqwest::Response {
        self.http
            .get(format!("{}{path}", self.base))
            .bearer_auth(&self.tokens["admin"])
            .send()
            .await
            .unwrap()
    }
    /// A new stand-in joins: registered and in the router's view.
    pub async fn add_chunk(&self, id: &str, gib: u64) -> StandIn {
        let s = stand_in(id, gib).await;
        register_at(
            &self.store,
            id,
            &s.endpoint,
            gib as i64,
            Duration::from_secs(30),
        )
        .await;
        self.router.refresh_chunks().await.unwrap();
        s
    }
    pub fn break_store(&self) {
        self.down.store(true, Ordering::SeqCst);
    }
    pub fn chunk(&self, id: &str) -> &StandIn {
        self.chunks.iter().find(|c| c.id == id).unwrap()
    }
    pub fn stop_renewing(&self, id: &str) {
        self.chunk(id).renewing.store(false, Ordering::SeqCst);
    }
    /// Moves an agent between stand-ins and its row, without the router hearing about it.
    pub async fn move_behind_the_routers_back(
        &self,
        tenant: &str,
        name: &str,
        from: &str,
        to: &str,
    ) {
        let key = (tenant.to_owned(), name.to_owned());
        let held = self
            .chunk(from)
            .fake
            .agents
            .lock()
            .unwrap()
            .remove(&key)
            .unwrap();
        self.chunk(to).fake.agents.lock().unwrap().insert(key, held);
        // Raw update with notifications suppressed for this statement.
        self.store
            .exec_for_tests(
                "update agents set chunk_id = $3 where tenant = $1 and name = $2",
                &[&tenant, &name, &to],
            )
            .await
            .unwrap();
    }
    pub async fn where_is(&self, tenant: &str, name: &str) -> String {
        self.store
            .agent(tenant, name)
            .await
            .unwrap()
            .unwrap()
            .chunk_id
            .unwrap()
    }
    /// Another router over the same store, with its own API listener.
    pub async fn second_router(&self) -> Harness {
        let router = Router::new(self.store.clone(), config()).await.unwrap();
        router.spawn_background();
        router.refresh_chunks().await.unwrap();
        let base = serve(router.clone()).await;
        Harness {
            lock: None,
            down: Arc::new(AtomicBool::new(false)),
            store: self.store.clone(),
            router,
            base,
            chunks: self.chunks.clone(),
            tokens: self.tokens.clone(),
            http: reqwest::Client::new(),
        }
    }
}
