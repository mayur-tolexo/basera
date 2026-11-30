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

pub fn config() -> RouterConfig {
    RouterConfig {
        cluster_secret: SECRET.into(),
        refresh: Duration::from_secs(60),
        default_need: Need {
            cpu_millis: 250,
            memory_bytes: 256 << 20,
        },
        token_cache_ttl: Duration::from_millis(50),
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
    store
        .renew_chunk(
            &ChunkRegistration {
                id: id.into(),
                pool: "default".into(),
                endpoint: endpoint.into(),
                labels: serde_json::json!({}),
                capacity: ChunkCapacity {
                    cpu_millis: 8000,
                    memory_bytes: mem_gib << 30,
                    cpu_overcommit: 1.0,
                },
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
        spec: serde_json::json!({"state": "Running"}),
        need: Need {
            cpu_millis: 250,
            memory_bytes: 256 << 20,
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

#[derive(Debug, Default)]
pub struct Fake {
    pub id: String,
    pub memory: u64,
    /// (tenant, name) → memory held (0 when suspended).
    pub agents: Mutex<HashMap<(String, String), u64>>,
    pub objects: Mutex<HashSet<(String, String)>>,
    pub refuse_all: AtomicBool,
    /// Fail every shared-object write, like a chunk that is briefly unreachable.
    pub refuse_objects: AtomicBool,
    /// Accept a PUT, then drop the connection before answering.
    pub crash_after_put: AtomicBool,
    pub requests: AtomicUsize,
}

#[derive(Debug, Clone)]
pub struct StandIn {
    pub id: String,
    pub endpoint: String,
    pub fake: Arc<Fake>,
    pub renewing: Arc<AtomicBool>,
    pub shutdown: Arc<tokio::sync::Notify>,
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
    pub fn has_object(&self, plural: &str, name: &str) -> bool {
        self.fake
            .objects
            .lock()
            .unwrap()
            .contains(&(plural.into(), name.into()))
    }
}

fn who(h: &HeaderMap) -> Result<String, Response> {
    if h.get(basera_core::cluster::SECRET)
        .and_then(|v| v.to_str().ok())
        != Some(SECRET)
    {
        return Err(StatusCode::UNAUTHORIZED.into_response());
    }
    Ok(h.get(basera_core::cluster::TENANT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned())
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
    let tenant = match who(&h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if f.refuse_all.load(Ordering::SeqCst) {
        return (
            StatusCode::INSUFFICIENT_STORAGE,
            axum::Json(serde_json::json!({"code": "insufficient_capacity"})),
        )
            .into_response();
    }
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    let key = (tenant, name.clone());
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
    let tenant = match who(&h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if f.agents
        .lock()
        .unwrap()
        .contains_key(&(tenant, name.clone()))
    {
        axum::Json(serde_json::json!({"metadata": {"name": name}, "chunk": f.id})).into_response()
    } else {
        StatusCode::MISDIRECTED_REQUEST.into_response()
    }
}

async fn delete_agent(
    State(f): State<Arc<Fake>>,
    Path(name): Path<String>,
    h: HeaderMap,
) -> Response {
    let tenant = match who(&h) {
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
    Path((name, tool)): Path<(String, String)>,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    f.requests.fetch_add(1, Ordering::SeqCst);
    let tenant = match who(&h) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if !f.agents.lock().unwrap().contains_key(&(tenant, name)) {
        return StatusCode::MISDIRECTED_REQUEST.into_response();
    }
    if tool == "fs_write" {
        return axum::Json(serde_json::json!({"bytes": body.len()})).into_response();
    }
    axum::Json(serde_json::json!({"chunk": f.id})).into_response()
}

async fn put_object(
    State(f): State<Arc<Fake>>,
    Path((_g, _v, plural, name)): Path<(String, String, String, String)>,
    h: HeaderMap,
) -> Response {
    if let Err(r) = who(&h) {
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
    if let Err(r) = who(&h) {
        return r;
    }
    if f.refuse_objects.load(Ordering::SeqCst) {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    f.objects.lock().unwrap().remove(&(plural, name));
    StatusCode::OK.into_response()
}

pub async fn stand_in(id: &str, mem_gib: u64) -> StandIn {
    let fake = Arc::new(Fake {
        id: id.into(),
        memory: mem_gib << 30,
        ..Default::default()
    });
    let g = "/apis/basera.dev/v1alpha1/agents";
    let app = axum::Router::new()
        .route(
            &format!("{g}/{{name}}"),
            put(put_agent).get(get_agent).delete(delete_agent),
        )
        .route(&format!("{g}/{{name}}/tools/{{tool}}"), post(tool))
        .route(
            "/apis/{g}/{v}/{plural}/{name}",
            put(put_object).delete(delete_object),
        )
        .route(
            "/apis",
            get(|| async { axum::Json(serde_json::json!({"groups": []})) }),
        )
        .layer(axum::extract::DefaultBodyLimit::max(64 << 20))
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
    async fn renew_chunk(&self, c: &ChunkRegistration, t: Duration) -> Result<(), StoreError> {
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
    async fn listen_agents(&self) -> Result<tokio::sync::mpsc::Receiver<String>, StoreError> {
        fwd!(self, self.inner.listen_agents())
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
    std::env::var("BASERA_TEST_PG").ok()?;
    let lock = DB.lock().await;
    let store = store().await?;
    let mut stand_ins = Vec::new();
    for (id, gib) in chunks {
        let s = stand_in(id, *gib).await;
        renew_loop(store.clone(), s.clone(), *gib as i64, ttl);
        register_at(&store, id, &s.endpoint, *gib as i64, ttl).await;
        stand_ins.push(s);
    }
    let mut tokens = HashMap::new();
    tokens.insert("acme".to_owned(), token(&store, "acme", false).await);
    tokens.insert("globex".to_owned(), token(&store, "globex", false).await);
    tokens.insert("admin".to_owned(), token(&store, "acme", true).await);
    let down = Arc::new(AtomicBool::new(false));
    let toggle = Arc::new(ToggleStore {
        inner: store.clone(),
        down: down.clone(),
    });
    let router = Router::new(toggle, config()).await.unwrap();
    router.spawn_background();
    router.refresh_chunks().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let base = serve(router.clone()).await;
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

fn renew_loop(store: Arc<PgStore>, s: StandIn, gib: i64, ttl: Duration) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if s.renewing.load(Ordering::SeqCst) {
                register_at(&store, &s.id, &s.endpoint, gib, ttl).await;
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
    pub async fn raw_call(
        &self,
        tenant: &str,
        name: &str,
        tool: &str,
        body: Vec<u8>,
    ) -> reqwest::Response {
        self.http
            .post(format!("{}/tools/{tool}", self.url(name)))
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
