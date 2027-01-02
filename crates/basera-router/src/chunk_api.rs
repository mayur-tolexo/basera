//! What chunks call on a router, as their pool: leases, and snapshots through URLs presigned
//! for exactly one key. Chunks hold no database or object-storage credentials.
// Errors are responses ready to send; boxing them would only add noise.
#![allow(clippy::result_large_err)]

use crate::api::{error, store_error};
use crate::state::{Router, constant_time_eq};
use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use basera_cluster::{
    ChunkCapacity, ChunkRegistration, LocalCopy, NamedClaim, RESCUED_PREFIX, RescueClaim,
    SnapshotFence, StoreError,
};
use basera_core::cluster;
use basera_snapshot::{BlobMethod, SnapshotKey, SnapshotRef};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::io::AsyncWriteExt;

/// How long a presigned URL works: enough for a large snapshot on a slow link.
const URL_TTL: Duration = Duration::from_secs(15 * 60);

/// The pool a chunk proved it belongs to.
#[derive(Debug, Clone)]
pub struct ChunkPool(pub String);

/// Checks `x-basera-pool` and its secret; only pools that exist are accepted.
pub async fn authenticate(
    State(r): State<Router>,
    mut req: Request,
    next: axum::middleware::Next,
) -> Response {
    let h = req.headers();
    let get = |k: &str| h.get(k).and_then(|v| v.to_str().ok()).map(str::to_owned);
    let (Some(pool), Some(secret)) = (get(cluster::POOL), get(cluster::SECRET)) else {
        return error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "name the pool and its secret",
        );
    };
    if r.pool(&pool).is_none() || !constant_time_eq(&secret, &r.secret_for(&pool)) {
        return error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "wrong pool or secret",
        );
    }
    req.extensions_mut().insert(ChunkPool(pool));
    next.run(req).await
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LeaseBody {
    id: String,
    endpoint: String,
    #[serde(default)]
    labels: Value,
    capacity: ChunkCapacity,
    ttl_seconds: u64,
    /// Free warm slots by tenant/class (RFC-0005); older chunks send none.
    #[serde(default)]
    warm: Value,
    /// Last claim or miss per class, in Unix ms; older chunks send none.
    #[serde(default)]
    warm_wanted: Value,
    #[serde(default)]
    stopping: bool,
}

/// `POST /cluster/v1/lease`: registers or renews the chunk; answers what it holds.
pub async fn lease(
    State(r): State<Router>,
    Extension(ChunkPool(pool)): Extension<ChunkPool>,
    Json(b): Json<LeaseBody>,
) -> Response {
    let reg = ChunkRegistration {
        stopping: b.stopping,
        id: b.id,
        pool,
        endpoint: b.endpoint,
        labels: if b.labels.is_null() {
            json!({})
        } else {
            b.labels
        },
        capacity: b.capacity,
        warm: if b.warm.is_object() {
            b.warm
        } else {
            json!({})
        },
        warm_wanted: if b.warm_wanted.is_object() {
            b.warm_wanted
        } else {
            json!({})
        },
    };
    let ttl = Duration::from_secs(b.ttl_seconds.clamp(1, 60));
    let id = reg.id.clone();
    match r.store().renew_chunk(&reg, ttl).await {
        Ok(assigned) => {
            let items: Vec<Value> = assigned
                .into_iter()
                .map(|a| {
                    json!({"tenant": a.tenant, "name": a.name, "uid": a.uid, "epoch": a.epoch,
                           "durable": a.durable})
                })
                .collect();
            // How long until a copy of its agents may run elsewhere: a chunk cut off that long
            // stops its own (RFC-0009).
            let c = r.config();
            let give_up = ttl + c.lost_after + c.move_after;
            let mut answer = json!({"assignments": items, "giveUpAfterSeconds": give_up.as_secs()});
            // Without the classes, saying nothing keeps the chunk's last split.
            match r.warm_classes().await {
                Ok(classes) => {
                    let shares =
                        crate::warm::shares(&id, &classes, &r.chunks(), chrono::Utc::now());
                    answer["warmShares"] = json!(shares);
                }
                Err(e) => {
                    tracing::warn!(error = %e, "warm classes unreadable: no split this renewal")
                }
            }
            Json(answer).into_response()
        }
        Err(StoreError::Conflict(m)) => error(StatusCode::CONFLICT, "chunk_in_another_pool", m),
        Err(e) => store_error(e),
    }
}

fn key(f: &SnapshotFence) -> Result<SnapshotKey, Response> {
    let seq = u64::try_from(f.seq).map_err(|_| {
        error(
            StatusCode::BAD_REQUEST,
            "invalid_seq",
            "seq must not be negative",
        )
    })?;
    Ok(SnapshotKey {
        tenant: f.tenant.clone(),
        name: f.name.clone(),
        epoch: f.epoch,
        seq,
        named: None,
    })
}

pub(crate) fn fenced() -> Response {
    error(
        StatusCode::CONFLICT,
        "fenced",
        "this pool does not hold that agent at that uid and epoch",
    )
}

pub(crate) fn no_store() -> Response {
    error(
        StatusCode::SERVICE_UNAVAILABLE,
        "no_snapshot_store",
        "the routers have no snapshot store configured",
    )
}

/// A URL that uploads `k`, and a grant to upload it in parts where the store takes them.
fn upload_reply(
    r: &Router,
    k: &SnapshotKey,
    url: String,
    snapshots: &dyn basera_snapshot::SnapshotStore,
) -> Response {
    let mut reply = json!({"url": url, "ref": snapshots.ref_for(k).0});
    if let Some(g) = crate::uploads::grant(r, &k.path()) {
        reply["multipart"] = json!(g);
    }
    Json(reply).into_response()
}

/// `POST /cluster/v1/snapshots/upload`: a URL that uploads exactly this snapshot.
pub async fn upload(
    State(r): State<Router>,
    Extension(ChunkPool(pool)): Extension<ChunkPool>,
    Json(f): Json<SnapshotFence>,
) -> Response {
    let Some(snapshots) = r.config().snapshots.clone() else {
        return no_store();
    };
    let k = match key(&f) {
        Ok(k) => k,
        Err(e) => return e,
    };
    match r.store().want_snapshot(&f, &pool).await {
        Ok(Some(_)) => {}
        Ok(None) => return fenced(),
        Err(e) => return store_error(e),
    }
    match snapshots.presign_put(&k, URL_TTL) {
        Ok(url) => upload_reply(&r, &k, url, snapshots.as_ref()),
        Err(e) => error(StatusCode::BAD_GATEWAY, "snapshot_store", e.to_string()),
    }
}

/// `POST /cluster/v1/snapshots/warm` `{tenant, class}`: a download of the snapshot the class's
/// warm slots are restored from, for a chunk to fill its pool or fork a create it has no slot
/// for. `url` is null when the class names none.
pub async fn warm(
    State(r): State<Router>,
    Extension(ChunkPool(pool)): Extension<ChunkPool>,
    Json(q): Json<Value>,
) -> Response {
    let Some(snapshots) = r.config().snapshots.clone() else {
        return no_store();
    };
    let (Some(tenant), Some(class)) = (q["tenant"].as_str(), q["class"].as_str()) else {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid",
            "tenant and class are needed",
        );
    };
    // Only a chunk that may run the tenant's agents gets its snapshot.
    if !r.pools_for(tenant).iter().any(|p| p == &pool) {
        return error(
            StatusCode::FORBIDDEN,
            "forbidden",
            format!("pool {pool} runs no agents of tenant {tenant}"),
        );
    }
    let class = match r.agent_class(tenant, class).await {
        Ok(c) => c,
        Err(e) => return store_error(e),
    };
    let from = class
        .and_then(|c| serde_json::from_value::<basera_api::AgentClassSpec>(c["spec"].clone()).ok())
        .and_then(|c| c.warm_from);
    let Some(basera_api::ForkFrom {
        agent,
        snapshot: Some(snapshot),
    }) = from
    else {
        return Json(json!({"url": null})).into_response();
    };
    let src = match r.store().agent(tenant, &agent).await {
        Ok(Some(row)) => row,
        Ok(None) => {
            return error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("warmFrom: agent {agent} not found"),
            );
        }
        Err(e) => return store_error(e),
    };
    let found = match r.store().named_snapshots(tenant, &src.uid).await {
        Ok(all) => all.into_iter().find(|n| n.name == snapshot),
        Err(e) => return store_error(e),
    };
    let Some(found) = found else {
        return error(
            StatusCode::NOT_FOUND,
            "snapshot_not_found",
            format!("warmFrom: agent {agent} has no snapshot {snapshot}"),
        );
    };
    match snapshots.presign_get(&SnapshotRef(found.snapshot_ref.clone()), URL_TTL) {
        // A save under the same name reuses the reference: the time tells the saves apart.
        Ok(url) => Json(json!({
            "url": url,
            "ref": found.snapshot_ref,
            "version": format!("{}@{}", found.snapshot_ref, found.created_at.to_rfc3339()),
            "sealed_for": found.sealed.then_some(src.uid),
        }))
        .into_response(),
        Err(e) => error(StatusCode::BAD_GATEWAY, "snapshot_store", e.to_string()),
    }
}

/// `POST /cluster/v1/snapshots/record`: records an uploaded snapshot if it still counts, and
/// deletes whichever copy no longer does.
pub async fn record(
    State(r): State<Router>,
    Extension(ChunkPool(pool)): Extension<ChunkPool>,
    Json(b): Json<RecordBody>,
) -> Response {
    record_as(&r, &pool, &b.fence, true, b.asleep).await
}

#[derive(Debug, serde::Deserialize)]
pub struct RecordBody {
    #[serde(flatten)]
    fence: SnapshotFence,
    /// The agent has not run since this suspend; a chunk that predates it never says so.
    #[serde(default)]
    asleep: bool,
}

/// `POST /cluster/v1/backups/upload`: a URL for a backup of a running agent. Unlike a
/// snapshot's, it claims nothing: no move or drain ever waits for a backup.
pub async fn upload_backup(
    State(r): State<Router>,
    Extension(ChunkPool(pool)): Extension<ChunkPool>,
    Json(f): Json<SnapshotFence>,
) -> Response {
    let Some(snapshots) = r.config().snapshots.clone() else {
        return no_store();
    };
    let k = match key(&f) {
        Ok(k) => k,
        Err(e) => return e,
    };
    match r.store().agent(&f.tenant, &f.name).await {
        Ok(Some(row)) if row.uid == f.uid && row.epoch == f.epoch && row.pool == pool => {}
        Ok(_) => return fenced(),
        Err(e) => return store_error(e),
    }
    match snapshots.presign_put(&k, URL_TTL) {
        Ok(url) => upload_reply(&r, &k, url, snapshots.as_ref()),
        Err(e) => error(StatusCode::BAD_GATEWAY, "snapshot_store", e.to_string()),
    }
}

/// `POST /cluster/v1/backups/record`: as `record`, for a backup of a running agent, which is
/// its durable copy but not its latest state.
pub async fn record_backup(
    State(r): State<Router>,
    Extension(ChunkPool(pool)): Extension<ChunkPool>,
    Json(f): Json<SnapshotFence>,
) -> Response {
    record_as(&r, &pool, &f, false, false).await
}

async fn record_as(
    r: &Router,
    pool: &str,
    f: &SnapshotFence,
    current: bool,
    asleep: bool,
) -> Response {
    let Some(snapshots) = r.config().snapshots.clone() else {
        return no_store();
    };
    let k = match key(f) {
        Ok(k) => k,
        Err(e) => return e,
    };
    let uploaded = snapshots.ref_for(&k);
    match r
        .store()
        .record_snapshot(f, pool, &uploaded.0, current, asleep)
        .await
    {
        Ok(rec) => {
            // Only what the fence proved unused: a miss says nothing about whose key this is.
            let unused = match (rec.recorded, rec.superseded, rec.outdated) {
                (true, Some(old), _) => Some(SnapshotRef(old)),
                (false, _, true) => Some(uploaded),
                _ => None,
            };
            if let Some(gone) = unused {
                tokio::spawn(async move {
                    if let Err(e) = snapshots.delete(&gone).await {
                        tracing::warn!(snapshot = %gone.0, error = %e, "could not delete an unused snapshot");
                    }
                });
            }
            Json(json!({"recorded": rec.recorded})).into_response()
        }
        Err(e) => store_error(e),
    }
}

#[derive(Debug, serde::Deserialize)]
pub struct PlacementsBody {
    chunk: String,
    agents: Vec<LocalCopy>,
    /// `agents` is every unassigned copy the chunk holds: one missing from it is gone.
    #[serde(default)]
    complete: bool,
}

/// `POST /cluster/v1/placements`: what a chunk does with copies the cluster no longer assigns
/// to it (RFC-0009). Another pool's agent is never the asker's to drop. An agent moved off the
/// chunk and not woken since goes back to it, in the background; the chunk hears `keep`.
pub async fn placements(
    State(r): State<Router>,
    Extension(ChunkPool(pool)): Extension<ChunkPool>,
    Json(b): Json<PlacementsBody>,
) -> Response {
    let mut verdicts = Vec::with_capacity(b.agents.len());
    for copy in &b.agents {
        let row = match r.store().agent(&copy.tenant, &copy.name).await {
            Ok(row) => row,
            Err(e) => return store_error(e),
        };
        let v = match &row {
            Some(row) if row.uid == copy.uid && row.pool != pool => basera_cluster::Verdict::Keep,
            _ => basera_cluster::verdict(row.as_ref(), &b.chunk, copy),
        };
        if v == basera_cluster::Verdict::Adopt
            && let Some(row) = row
        {
            let (r, chunk) = (r.clone(), b.chunk.clone());
            tokio::spawn(async move { crate::wake::adopt(&r, row, &chunk).await });
        }
        verdicts.push(match v {
            basera_cluster::Verdict::Adopt => basera_cluster::Verdict::Keep,
            v => v,
        });
    }
    // Only the chunk's own word that a copy is gone stops an agent waiting for it.
    if b.complete {
        let uids: Vec<String> = b.agents.iter().map(|c| c.uid.clone()).collect();
        match r.store().copies_reported(&pool, &b.chunk, &uids).await {
            Ok(0) => {}
            Ok(n) => {
                tracing::info!(chunk = %b.chunk, agents = n, "a chunk no longer holds the copies agents moved off it were waiting for")
            }
            Err(e) => return store_error(e),
        }
    }
    Json(json!({ "verdicts": verdicts })).into_response()
}

#[derive(Debug, serde::Deserialize)]
pub struct RescueBody {
    chunk: String,
    #[serde(flatten)]
    copy: LocalCopy,
}

/// The agent, if chunk `chunk` of `pool` still holds the copy to rescue.
async fn rescuable(
    r: &Router,
    pool: &str,
    chunk: &str,
    copy: &LocalCopy,
) -> Result<basera_cluster::AgentRow, Response> {
    match r.store().agent(&copy.tenant, &copy.name).await {
        Ok(Some(row))
            if row.pool == pool
                && basera_cluster::verdict(Some(&row), chunk, copy)
                    == basera_cluster::Verdict::Rescue =>
        {
            Ok(row)
        }
        Ok(_) => Err(fenced()),
        Err(e) => Err(store_error(e)),
    }
}

/// `POST /cluster/v1/snapshots/rescue`: claims a named snapshot `rescued-<time>` for a chunk's
/// copy of an agent restored elsewhere from an older one, and a URL to upload it to.
pub async fn rescue(
    State(r): State<Router>,
    Extension(ChunkPool(pool)): Extension<ChunkPool>,
    Json(b): Json<RescueBody>,
) -> Response {
    let Some(snapshots) = r.config().snapshots.clone() else {
        return no_store();
    };
    let row = match rescuable(&r, &pool, &b.chunk, &b.copy).await {
        Ok(row) => row,
        Err(resp) => return resp,
    };
    let snapshot = format!(
        "{RESCUED_PREFIX}{}",
        chrono::Utc::now().format("%Y%m%d-%H%M%S")
    );
    let key = SnapshotKey::named(&row.tenant, &row.uid, &snapshot);
    let uploaded = snapshots.ref_for(&key);
    let claimed = r
        .store()
        .claim_named(
            &row.tenant,
            &row.name,
            &row.uid,
            row.epoch,
            &snapshot,
            &uploaded.0,
            crate::named::stale_claim(snapshots.as_ref()),
        )
        .await;
    let claim = match claimed {
        Ok((NamedClaim::Reserved(token), _)) => token,
        Ok((NamedClaim::NoAgent | NamedClaim::Moved, _)) => return fenced(),
        Ok(_) => {
            return error(
                StatusCode::CONFLICT,
                "snapshot_in_progress",
                "another snapshot of this agent is under way; retry",
            );
        }
        Err(e) => return store_error(e),
    };
    if let Err(e) = r
        .store()
        .mark_rescue(&row.tenant, &row.uid, &snapshot, &b.chunk)
        .await
    {
        let _ = r
            .store()
            .release_named(&row.tenant, &row.uid, &snapshot, &claim)
            .await;
        return store_error(e);
    }
    match snapshots.presign_put(&key, URL_TTL) {
        Ok(url) => Json(RescueClaim {
            url,
            snapshot,
            claim,
            multipart: crate::uploads::grant(&r, &key.path()),
        })
        .into_response(),
        Err(e) => {
            let _ = r
                .store()
                .release_named(&row.tenant, &row.uid, &snapshot, &claim)
                .await;
            error(StatusCode::BAD_GATEWAY, "snapshot_store", e.to_string())
        }
    }
}

#[derive(Debug, serde::Deserialize)]
pub struct RescuedBody {
    chunk: String,
    #[serde(flatten)]
    copy: LocalCopy,
    snapshot: String,
    claim: String,
    size: i64,
    memory: bool,
    sealed: bool,
}

/// `POST /cluster/v1/snapshots/rescued`: records a rescue upload; the agent then no longer
/// waits for that chunk's copy, which the chunk deletes.
pub async fn rescued(
    State(r): State<Router>,
    Extension(ChunkPool(pool)): Extension<ChunkPool>,
    Json(b): Json<RescuedBody>,
) -> Response {
    let Some(snapshots) = r.config().snapshots.clone() else {
        return no_store();
    };
    let row = match rescuable(&r, &pool, &b.chunk, &b.copy).await {
        Ok(row) => row,
        Err(resp) => return resp,
    };
    let done = r
        .store()
        .finish_named(
            &row.tenant,
            &row.name,
            &row.uid,
            &b.snapshot,
            b.size,
            b.memory,
            b.sealed,
            &b.claim,
        )
        .await;
    match done {
        Ok(Some(_)) => {}
        Ok(None) => {
            if let Ok(Some(gone)) = r
                .store()
                .release_named(&row.tenant, &row.uid, &b.snapshot, &b.claim)
                .await
            {
                let _ = snapshots.delete(&SnapshotRef(gone)).await;
            }
            return Json(json!({"recorded": false})).into_response();
        }
        Err(e) => return store_error(e),
    }
    tracing::info!(agent = %row.name, tenant = %row.tenant, chunk = %b.chunk, snapshot = %b.snapshot, "rescued a lost chunk's copy");
    match r
        .store()
        .settle_rescue(&row.tenant, &row.name, &row.uid, &b.chunk)
        .await
    {
        Ok(_) => Json(json!({"recorded": true})).into_response(),
        Err(e) => store_error(e),
    }
}

/// `POST /cluster/v1/snapshots/release`: a stopping chunk hands the agent on.
pub async fn release(
    State(r): State<Router>,
    Extension(ChunkPool(pool)): Extension<ChunkPool>,
    Json(f): Json<SnapshotFence>,
) -> Response {
    match r.store().release_stopped(&f, &pool).await {
        Ok(done) => Json(json!({"released": done})).into_response(),
        Err(e) => store_error(e),
    }
}

/// `POST /cluster/v1/snapshots/abandon`: the chunk gave up on this upload.
pub async fn abandon(
    State(r): State<Router>,
    Extension(ChunkPool(pool)): Extension<ChunkPool>,
    Json(f): Json<SnapshotFence>,
) -> Response {
    match r.store().abandon_snapshot(&f, &pool).await {
        Ok(done) => Json(json!({"abandoned": done})).into_response(),
        Err(e) => store_error(e),
    }
}

fn blob_path(r: &Router, token: &str, method: BlobMethod) -> Result<std::path::PathBuf, Response> {
    let local = r
        .config()
        .snapshots
        .as_ref()
        .and_then(|s| s.as_local())
        .ok_or_else(|| {
            error(
                StatusCode::NOT_FOUND,
                "not_found",
                "no local snapshot store",
            )
        })?;
    local
        .blob(token, method)
        .map_err(|e| error(StatusCode::FORBIDDEN, "forbidden", e.to_string()))
}

/// `PUT /cluster/v1/blobs/{token}`: a local store's presigned upload.
pub async fn put_blob(State(r): State<Router>, Path(token): Path<String>, body: Body) -> Response {
    let path = match blob_path(&r, &token, BlobMethod::Put) {
        Ok(p) => p,
        Err(e) => return e,
    };
    // One temporary file per request: a retry may overlap a write still in progress.
    let tmp = path.with_extension(format!("partial-{}", uuid::Uuid::now_v7().simple()));
    let written = async {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let mut f = tokio::fs::File::create(&tmp).await?;
        let mut stream = body.into_data_stream();
        while let Some(chunk) = stream.next().await {
            f.write_all(&chunk.map_err(std::io::Error::other)?).await?;
        }
        f.sync_all().await?;
        tokio::fs::rename(&tmp, &path).await
    }
    .await;
    match written {
        Ok(()) => StatusCode::OK.into_response(),
        Err(e) => {
            let _ = tokio::fs::remove_file(&tmp).await;
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "write_failed",
                e.to_string(),
            )
        }
    }
}

/// `GET /cluster/v1/blobs/{token}`: a local store's presigned download.
pub async fn get_blob(State(r): State<Router>, Path(token): Path<String>) -> Response {
    let path = match blob_path(&r, &token, BlobMethod::Get) {
        Ok(p) => p,
        Err(e) => return e,
    };
    match tokio::fs::File::open(&path).await {
        Ok(f) => Body::from_stream(tokio_util::io::ReaderStream::new(f)).into_response(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            error(StatusCode::NOT_FOUND, "not_found", "no such snapshot")
        }
        Err(e) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "read_failed",
            e.to_string(),
        ),
    }
}
