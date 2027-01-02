//! Named snapshots in a cluster: routers record them in the cluster store and hand the chunk
//! holding the agent a URL presigned for exactly one snapshot, so chunks never hold store
//! credentials. Rollback and fork move them the other way the same way.
// Errors are responses ready to send; boxing them would only add noise.
#![allow(clippy::result_large_err)]

use crate::api::{error, store_error};
use crate::forward;
use crate::state::{AgentRoute, Principal, Router};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use basera_api::SnapshotInfo;
use basera_cluster::{AgentRow, NamedClaim, NamedSnapshotRow};
use basera_snapshot::{SnapshotKey, SnapshotRef, SnapshotStore};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

/// How long a snapshot URL works: enough for a large workspace on a slow link.
const URL_TTL: Duration = Duration::from_secs(15 * 60);
/// A claim older than this belongs to a router that died mid-snapshot: its upload URL, or its
/// grant to upload in parts, has expired, so nothing more can arrive for it.
pub(crate) fn stale_claim(store: &dyn SnapshotStore) -> Duration {
    let lasts = if store.takes_parts() {
        crate::uploads::GRANT_TTL
    } else {
        URL_TTL
    };
    lasts + Duration::from_secs(60)
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotBody {
    name: String,
    /// `false` keeps the agent's files only, never its memory.
    #[serde(default = "with_memory")]
    memory: bool,
}

fn with_memory() -> bool {
    true
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RollbackBody {
    snapshot: String,
}

fn no_store() -> Response {
    error(
        StatusCode::NOT_IMPLEMENTED,
        "snapshots_unavailable",
        "the routers have no snapshot store configured; named snapshots, rollback and fork need one",
    )
}

pub(crate) fn snapshots(r: &Router) -> Result<Arc<dyn SnapshotStore>, Response> {
    r.config().snapshots.clone().ok_or_else(no_store)
}

fn invalid_snapshot_name(name: &str) -> Option<Response> {
    basera_core::AgentName::new(name).err().map(|_| {
        error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_name",
            format!(
                "snapshot name {name:?} must be 1 to 63 lowercase letters, digits and '-', starting and ending with a letter or digit"
            ),
        )
    })
}

fn not_found(what: String) -> Response {
    error(StatusCode::NOT_FOUND, "not_found", what)
}

fn info(n: &NamedSnapshotRow) -> SnapshotInfo {
    SnapshotInfo {
        snapshot: n.name.clone(),
        size: u64::try_from(n.size).unwrap_or_default(),
        memory: n.memory,
        created_at: n.created_at,
    }
}

async fn row(r: &Router, p: &Principal, name: &str) -> Result<AgentRow, Response> {
    if !crate::api::plain_name(name) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "invalid_name",
            "bad agent name",
        ));
    }
    match r.store().agent(&p.tenant, name).await {
        Ok(Some(row)) => Ok(row),
        Ok(None) => Err(not_found(format!("agent {name} not found"))),
        Err(e) => Err(store_error(e)),
    }
}

/// Where agent `name` lives, waking it on a chunk with room if the cluster suspended it; never
/// one its owner suspended, which would wake running.
async fn running_route(r: &Router, p: &Principal, name: &str) -> Result<AgentRoute, Response> {
    match crate::api::live_route(r, p, name).await {
        Ok(route) => Ok(route),
        Err(resp) if resp.status() == StatusCode::NOT_FOUND => {
            let row = row(r, p, name).await?;
            if row.chunk_id.is_none()
                && matches!(row.spec["state"].as_str(), Some("Suspended" | "Frozen"))
            {
                return Err(error(
                    StatusCode::CONFLICT,
                    "agent_suspended",
                    format!(
                        "agent {name} is suspended with no chunk; resume it first (set spec.state to Running)"
                    ),
                ));
            }
            crate::api::wake_for_call(r, p, name).await
        }
        Err(resp) => Err(*resp),
    }
}

fn json_headers() -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    h
}

/// POSTs `body` to the agent's chunk at `path`; a success's JSON, or the response to send.
async fn post_chunk(
    r: &Router,
    p: &Principal,
    route: &AgentRoute,
    path: &str,
    body: &Value,
    grant: Option<String>,
) -> Result<Value, Response> {
    let mut to: forward::Dest = route.into();
    to.grant = grant.as_deref();
    let resp = forward::send(
        r,
        to,
        p,
        Method::POST,
        path,
        &json_headers(),
        serde_json::to_vec(body).unwrap_or_default(),
    )
    .await
    .map_err(|e| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "chunk_unavailable",
            format!("{}: {e}", route.endpoint),
        )
    })?;
    if !resp.status().is_success() {
        return Err(resp);
    }
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .map_err(|e| error(StatusCode::BAD_GATEWAY, "bad_chunk_answer", e.to_string()))?;
    Ok(serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

/// Takes snapshot `snapshot` of agent `name`: claimed in the store, captured and uploaded by
/// its chunk, then recorded if the agent is still at the uid and epoch it was claimed for.
/// `keep` applies `spec.snapshots.keep`; a fork's own snapshot must not evict another.
pub(crate) async fn take(
    r: &Router,
    p: &Principal,
    name: &str,
    snapshot: &str,
    keep: bool,
    memory: bool,
) -> Result<SnapshotInfo, Response> {
    let store = snapshots(r)?;
    if let Some(resp) = invalid_snapshot_name(snapshot) {
        return Err(resp);
    }
    row(r, p, name).await?;
    let route = running_route(r, p, name).await?;
    let row = row(r, p, name).await?;
    let key = SnapshotKey::named(&p.tenant, &row.uid, snapshot);
    let uploaded = store.ref_for(&key);
    let (claim, stale) = r
        .store()
        .claim_named(
            &p.tenant,
            name,
            &row.uid,
            route.epoch,
            snapshot,
            &uploaded.0,
            stale_claim(store.as_ref()),
        )
        .await
        .map_err(store_error)?;
    // Leftovers of abandoned attempts: best effort, never in the way of this snapshot.
    if !stale.is_empty() {
        let store = store.clone();
        tokio::spawn(async move {
            for gone in stale {
                let _ = store.delete(&SnapshotRef(gone)).await;
            }
        });
    }
    let token = match claim {
        NamedClaim::Reserved(token) => token,
        NamedClaim::Exists => {
            return Err(error(
                StatusCode::CONFLICT,
                "snapshot_exists",
                format!("agent {name} already has a snapshot {snapshot}; delete it first"),
            ));
        }
        NamedClaim::InFlight => {
            return Err(error(
                StatusCode::CONFLICT,
                "snapshot_in_progress",
                "another snapshot of this agent is under way; retry when it is done",
            ));
        }
        NamedClaim::Moved => {
            return Err(error(
                StatusCode::CONFLICT,
                "fenced",
                format!("agent {name} moved while the snapshot started; retry"),
            ));
        }
        NamedClaim::NoAgent => return Err(not_found(format!("agent {name} not found"))),
    };
    // From the claim on, the work runs to its end even if the caller hangs up, so the claim is
    // always either recorded or dropped.
    let job = Claimed {
        r: r.clone(),
        p: p.clone(),
        name: name.to_owned(),
        snapshot: snapshot.to_owned(),
        token,
        uid: row.uid.clone(),
        keep: row.spec["snapshots"]["keep"].as_u64().filter(|_| keep),
        memory,
        route,
        key,
        uploaded,
        store,
    };
    tokio::spawn(job.run()).await.unwrap_or_else(|e| {
        Err(error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            e.to_string(),
        ))
    })
}

/// A claimed snapshot on its way to being recorded.
struct Claimed {
    r: Router,
    p: Principal,
    name: String,
    snapshot: String,
    /// Names this claim, so a router that outlived it never finishes or drops a newer one.
    token: String,
    uid: String,
    keep: Option<u64>,
    memory: bool,
    route: AgentRoute,
    key: SnapshotKey,
    uploaded: SnapshotRef,
    store: Arc<dyn SnapshotStore>,
}

impl Claimed {
    async fn run(self) -> Result<SnapshotInfo, Response> {
        let url = match self.store.presign_put(&self.key, URL_TTL) {
            Ok(u) => u,
            Err(e) => {
                let resp = error(StatusCode::BAD_GATEWAY, "snapshot_store", e.to_string());
                return Err(self.give_up(resp).await);
            }
        };
        let path = format!("/cluster/v1/agents/{}/snapshots", self.name);
        let mut body = json!({"snapshot": self.snapshot, "url": url});
        let grant = crate::uploads::grant(&self.r, &self.key.path());
        // Only when false: a chunk too old to know it refuses it instead of keeping memory.
        if !self.memory {
            body["memory"] = json!(false);
        }
        let out = match post_chunk(&self.r, &self.p, &self.route, &path, &body, grant).await {
            Ok(v) => v,
            Err(resp) => return Err(self.give_up(resp).await),
        };
        let size = out["size"].as_i64().unwrap_or_default();
        let memory = out["memory"].as_bool().unwrap_or_default();
        let sealed = out["sealed"].as_bool().unwrap_or_default();
        let (tenant, name, uid) = (&self.p.tenant, &self.name, &self.uid);
        let done = match self
            .r
            .store()
            .finish_named(
                tenant,
                name,
                uid,
                &self.snapshot,
                size,
                memory,
                sealed,
                &self.token,
            )
            .await
        {
            Ok(Some(done)) => done,
            Ok(None) => {
                let resp = error(
                    StatusCode::CONFLICT,
                    "fenced",
                    format!("agent {name} moved or was replaced during the snapshot; retry"),
                );
                return Err(self.give_up(resp).await);
            }
            Err(e) => return Err(self.give_up(store_error(e)).await),
        };
        if let Some(keep) = self.keep {
            keep_newest(&self.r, tenant, uid, keep as usize, self.store.as_ref()).await;
        }
        Ok(info(&done))
    }

    /// Nothing of a snapshot that didn't make it stays: neither its claim nor its upload.
    async fn give_up(&self, resp: Response) -> Response {
        let released = self
            .r
            .store()
            .release_named(&self.p.tenant, &self.uid, &self.snapshot, &self.token)
            .await;
        // Replaced by a newer claim: the object at this ref is now that claim's.
        if let Ok(Some(_)) = released {
            let _ = self.store.delete(&self.uploaded).await;
        }
        resp
    }
}

/// `spec.snapshots.keep`: the oldest snapshots beyond `keep` go.
async fn keep_newest(r: &Router, tenant: &str, uid: &str, keep: usize, store: &dyn SnapshotStore) {
    let Ok(mut all) = r.store().named_snapshots(tenant, uid).await else {
        return;
    };
    // A rescued copy expires on its own and never pushes out one of the owner's.
    all.retain(|n| !n.rescue);
    let extra = all.len().saturating_sub(keep.max(1));
    for n in all.into_iter().take(extra) {
        if let Err(e) = store.delete(&SnapshotRef(n.snapshot_ref.clone())).await {
            tracing::warn!(snapshot = %n.snapshot_ref, error = %e, "could not delete a snapshot beyond keep");
            continue;
        }
        let _ = r.store().drop_named(tenant, uid, &n.name).await;
    }
}

/// `POST agents/{name}/snapshots`.
pub async fn create(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(name): Path<String>,
    Json(b): Json<SnapshotBody>,
) -> Response {
    match take(&r, &p, &name, &b.name, true, b.memory).await {
        Ok(info) => (StatusCode::CREATED, Json(info)).into_response(),
        Err(resp) => resp,
    }
}

/// `GET agents/{name}/snapshots`.
pub async fn list(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(name): Path<String>,
) -> Response {
    match list_of(&r, &p, &name).await {
        Ok(v) => Json(v).into_response(),
        Err(resp) => resp,
    }
}

async fn list_of(r: &Router, p: &Principal, name: &str) -> Result<Value, Response> {
    snapshots(r)?;
    let row = row(r, p, name).await?;
    match r.store().named_snapshots(&p.tenant, &row.uid).await {
        Ok(all) => Ok(json!({"items": all.iter().map(info).collect::<Vec<_>>()})),
        Err(e) => Err(store_error(e)),
    }
}

/// `DELETE agents/{name}/snapshots/{snapshot}`.
pub async fn delete(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path((name, snapshot)): Path<(String, String)>,
) -> Response {
    let store = match snapshots(&r) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let row = match row(&r, &p, &name).await {
        Ok(row) => row,
        Err(resp) => return resp,
    };
    let held = match r.store().named_snapshots(&p.tenant, &row.uid).await {
        Ok(all) => all.into_iter().any(|n| n.name == snapshot),
        Err(e) => return store_error(e),
    };
    if !held {
        return not_found(format!("agent {name} has no snapshot {snapshot}"));
    }
    match r.store().drop_named(&p.tenant, &row.uid, &snapshot).await {
        Ok(Some(gone)) => {
            if let Err(e) = store.delete(&SnapshotRef(gone)).await {
                tracing::warn!(error = %e, "could not delete a named snapshot's object");
            }
            Json(json!({"deleted": snapshot})).into_response()
        }
        Ok(None) => not_found(format!("agent {name} has no snapshot {snapshot}")),
        Err(e) => store_error(e),
    }
}

/// A recorded snapshot of agent `row` and a URL that downloads exactly it.
pub(crate) async fn download(
    r: &Router,
    p: &Principal,
    row: &AgentRow,
    snapshot: &str,
) -> Result<(NamedSnapshotRow, String), Response> {
    let store = snapshots(r)?;
    let found = r
        .store()
        .named_snapshots(&p.tenant, &row.uid)
        .await
        .map_err(store_error)?
        .into_iter()
        .find(|n| n.name == snapshot)
        .ok_or_else(|| {
            error(
                StatusCode::NOT_FOUND,
                "snapshot_not_found",
                format!("agent {} has no snapshot {snapshot}", row.name),
            )
        })?;
    let url = store
        .presign_get(&SnapshotRef(found.snapshot_ref.clone()), URL_TTL)
        .map_err(|e| error(StatusCode::BAD_GATEWAY, "snapshot_store", e.to_string()))?;
    Ok((found, url))
}

/// `POST agents/{name}/rollback`: the chunk holding the agent (woken if it must be) rolls it
/// back to the snapshot.
pub async fn rollback(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(name): Path<String>,
    Json(b): Json<RollbackBody>,
) -> Response {
    match roll_back(&r, &p, &name, &b.snapshot).await {
        Ok(v) => Json(v).into_response(),
        Err(resp) => resp,
    }
}

async fn roll_back(
    r: &Router,
    p: &Principal,
    name: &str,
    snapshot: &str,
) -> Result<Value, Response> {
    let row = row(r, p, name).await?;
    let (_, url) = download(r, p, &row, snapshot).await?;
    let route = running_route(r, p, name).await?;
    let path = format!("/cluster/v1/agents/{name}/rollback");
    post_chunk(
        r,
        p,
        &route,
        &path,
        &json!({"snapshot": snapshot, "url": url}),
        None,
    )
    .await
}

/// `POST agents/{name}/tools/{tool}`: the snapshot tools are answered here, with this router's
/// store, as the snapshot routes are, since chunks hold no store credentials. Every other tool
/// goes to the agent's chunk.
pub async fn tool(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(params): Path<Vec<(String, String)>>,
    req: axum::extract::Request,
) -> Response {
    let param = |k: &str| params.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
    let (Some(name), Some(tool)) = (param("name"), param("tool")) else {
        return crate::api::agent_call(State(r), Extension(p), Path(params), req).await;
    };
    if !matches!(
        tool.as_str(),
        "snapshot_save" | "snapshot_rollback" | "snapshot_list"
    ) {
        return crate::api::agent_call(State(r), Extension(p), Path(params), req).await;
    }
    let Ok(body) = axum::body::to_bytes(req.into_body(), 64 << 10).await else {
        return error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "too_large",
            "the input is too large",
        );
    };
    let input: Value = if body.is_empty() {
        json!({})
    } else {
        match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(e) => {
                return error(
                    StatusCode::BAD_REQUEST,
                    "invalid_input",
                    format!("{tool}: {e}"),
                );
            }
        }
    };
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Save {
        name: String,
        #[serde(default = "with_memory")]
        memory: bool,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Named {
        name: String,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Nothing {}
    fn input_of<T: serde::de::DeserializeOwned>(tool: &str, v: Value) -> Result<T, Response> {
        serde_json::from_value(v).map_err(|e| {
            error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_input",
                format!("{tool}: {e}"),
            )
        })
    }
    let out = async {
        match tool.as_str() {
            "snapshot_save" => {
                let i: Save = input_of(&tool, input)?;
                let info = take(&r, &p, &name, &i.name, true, i.memory).await?;
                Ok(json!(info))
            }
            "snapshot_rollback" => {
                let i: Named = input_of(&tool, input)?;
                roll_back(&r, &p, &name, &i.name).await
            }
            _ => {
                let _: Nothing = input_of(&tool, input)?;
                list_of(&r, &p, &name).await
            }
        }
    }
    .await;
    match out {
        Ok(v) => Json(v).into_response(),
        Err(resp) => resp,
    }
}

/// `POST agents/{name}/forks`: `count` copies of the agent from one snapshot, each created and
/// placed as one fork is. Answers each copy's outcome: one that fails leaves the others.
pub async fn forks(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(b): Json<basera_api::ForksRequest>,
) -> Response {
    let names = match b.names(&name) {
        Ok(n) => n,
        Err(why) => return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid", why),
    };
    let source = match row(&r, &p, &name).await {
        Ok(row) => row,
        Err(resp) => return resp,
    };
    let mut taken = Vec::new();
    for n in &names {
        match r.store().agent(&p.tenant, n).await {
            Ok(Some(_)) => taken.push(n.clone()),
            Ok(None) => {}
            Err(e) => return store_error(e),
        }
    }
    // A PUT of an existing name would change that agent: none is touched.
    if !taken.is_empty() {
        return error(
            StatusCode::CONFLICT,
            "already_exists",
            format!("agents already exist: {}", taken.join(", ")),
        );
    }
    let own = b.snapshot.is_none();
    let snapshot = match b.snapshot.clone() {
        Some(s) => s,
        None => {
            let s = format!("forks-{}", chrono::Utc::now().format("%Y%m%d%H%M%S%3f"));
            if let Err(resp) = take(&r, &p, &name, &s, true, true).await {
                return resp;
            }
            s
        }
    };
    let mut spec = basera_api::fork_spec(&source.spec, &name, Some(&snapshot));
    if b.running {
        spec["state"] = json!("Running");
    }
    let copies = names.iter().map(|n| {
        let body = json!({
            "apiVersion": basera_api::core_api_version(),
            "kind": "Agent",
            "metadata": {"name": n},
            "spec": spec,
        });
        crate::api::put_agent(
            State(r.clone()),
            Extension(p.clone()),
            Path(n.clone()),
            headers.clone(),
            axum::body::Bytes::from(body.to_string()),
        )
    });
    let made = futures_util::future::join_all(copies).await;
    if own {
        let gone = delete(
            State(r.clone()),
            Extension(p.clone()),
            Path((name.clone(), snapshot.clone())),
        )
        .await;
        if !gone.status().is_success() {
            tracing::warn!(agent = %name, snapshot, "the forks' snapshot was kept");
        }
    }
    let mut agents = Vec::new();
    for (n, resp) in names.iter().zip(made) {
        let status = resp.status();
        if status.is_success() {
            agents.push(json!({"name": n}));
            continue;
        }
        let body = axum::body::to_bytes(resp.into_body(), 64 << 10)
            .await
            .ok()
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            .unwrap_or_default();
        agents
            .push(json!({"name": n, "error": {"code": body["code"], "message": body["message"]}}));
    }
    let snapshot = if own { None } else { Some(snapshot) };
    (
        StatusCode::CREATED,
        Json(json!({"agents": agents, "snapshot": snapshot})),
    )
        .into_response()
}

/// Every named snapshot of a deleted agent goes with it: a cluster has no janitor.
pub(crate) async fn forget(r: &Router, tenant: &str, uid: &str) {
    let Some(store) = r.config().snapshots.clone() else {
        return;
    };
    let refs = match r.store().drop_all_named(tenant, uid).await {
        Ok(refs) => refs,
        Err(e) => {
            tracing::warn!(error = %e, "could not forget a deleted agent's named snapshots");
            return;
        }
    };
    for gone in refs {
        if let Err(e) = store.delete(&SnapshotRef(gone.clone())).await {
            tracing::warn!(snapshot = %gone, error = %e, "could not delete a deleted agent's named snapshot");
        }
    }
}

/// What a fork restores on its new chunk: the source's snapshot and a URL for it.
#[derive(Debug, Clone)]
pub(crate) struct ForkPlan {
    pub snapshot_ref: String,
    pub url: String,
    pub from: String,
    /// The source's uid when its snapshot is encrypted for it, so the new chunk opens it as that.
    pub source_uid: Option<String>,
    /// A snapshot taken only for this fork: (source uid, name), deleted once the fork is done.
    pub temporary: Option<(String, String)>,
}

/// Resolves `spec.from` for a new agent `new`, taking the source's snapshot first when it names
/// none.
pub(crate) async fn plan_fork(
    r: &Router,
    p: &Principal,
    new: &str,
    from: &Value,
) -> Result<ForkPlan, Response> {
    snapshots(r)?;
    let from: basera_api::ForkFrom = serde_json::from_value(from.clone()).map_err(|e| {
        error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid",
            format!("spec.from: {e}"),
        )
    })?;
    let src = row(r, p, &from.agent)
        .await
        .map_err(|_| not_found(format!("spec.from: agent {} not found", from.agent)))?;
    let (snapshot, temporary) = match from.snapshot {
        Some(s) => (s, None),
        None => {
            let mut s = format!("fork-{new}");
            s.truncate(63);
            let s = s.trim_end_matches('-').to_owned();
            take(r, p, &from.agent, &s, false, true).await?;
            (s.clone(), Some((src.uid.clone(), s)))
        }
    };
    let plan = download(r, p, &src, &snapshot).await;
    let (found, url) = match plan {
        Ok(found) => found,
        Err(resp) => {
            if let Some((uid, s)) = &temporary {
                drop_temporary(r, &p.tenant, uid, s).await;
            }
            return Err(resp);
        }
    };
    Ok(ForkPlan {
        snapshot_ref: found.snapshot_ref,
        url,
        from: format!("{}/{snapshot}", from.agent),
        source_uid: found.sealed.then(|| src.uid.clone()),
        temporary,
    })
}

/// Deletes the snapshot a fork took of its source, once the fork no longer needs it.
pub(crate) async fn drop_temporary(r: &Router, tenant: &str, uid: &str, snapshot: &str) {
    let Some(store) = r.config().snapshots.clone() else {
        return;
    };
    if let Ok(Some(gone)) = r.store().drop_named(tenant, uid, snapshot).await
        && let Err(e) = store.delete(&SnapshotRef(gone)).await
    {
        tracing::warn!(error = %e, "could not delete a fork's temporary snapshot");
    }
}
