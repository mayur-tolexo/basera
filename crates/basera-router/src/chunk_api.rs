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
use basera_cluster::{ChunkCapacity, ChunkRegistration, SnapshotFence, StoreError};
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
}

/// `POST /cluster/v1/lease`: registers or renews the chunk; answers what it holds.
pub async fn lease(
    State(r): State<Router>,
    Extension(ChunkPool(pool)): Extension<ChunkPool>,
    Json(b): Json<LeaseBody>,
) -> Response {
    let reg = ChunkRegistration {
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
    };
    let ttl = Duration::from_secs(b.ttl_seconds.clamp(1, 60));
    match r.store().renew_chunk(&reg, ttl).await {
        Ok(assigned) => {
            let items: Vec<Value> = assigned
                .into_iter()
                .map(
                    |a| json!({"tenant": a.tenant, "name": a.name, "uid": a.uid, "epoch": a.epoch}),
                )
                .collect();
            Json(json!({"assignments": items})).into_response()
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

fn fenced() -> Response {
    error(
        StatusCode::CONFLICT,
        "fenced",
        "this pool does not hold that agent at that uid and epoch",
    )
}

fn no_store() -> Response {
    error(
        StatusCode::SERVICE_UNAVAILABLE,
        "no_snapshot_store",
        "the routers have no snapshot store configured",
    )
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
        Ok(url) => Json(json!({"url": url, "ref": snapshots.ref_for(&k).0})).into_response(),
        Err(e) => error(StatusCode::BAD_GATEWAY, "snapshot_store", e.to_string()),
    }
}

/// `POST /cluster/v1/snapshots/record`: records an uploaded snapshot if it still counts, and
/// deletes whichever copy no longer does.
pub async fn record(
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
    let uploaded = snapshots.ref_for(&k);
    match r.store().record_snapshot(&f, &pool, &uploaded.0).await {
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
