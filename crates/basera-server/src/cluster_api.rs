//! Calls only a cluster router may make on a chunk.

use crate::error::ApiErr;
use crate::{AppState, Principal};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreRequest {
    /// The snapshot's reference, for the record.
    snapshot: String,
    /// Where to download it: presigned for exactly that snapshot.
    url: String,
    /// `AGENT/SNAPSHOT` when this restore starts a fork, for its journal.
    #[serde(default)]
    forked_from: Option<String>,
    /// The fork source's uid in the cluster: its snapshot is encrypted for that agent.
    #[serde(default)]
    forked_from_uid: Option<String>,
}

/// Set when a restore wakes an agent from a lost chunk's backup (RFC-0009). A query parameter,
/// so routers can send it to chunks that predate it.
#[derive(Debug, Default, Deserialize)]
pub struct RestoreQuery {
    /// When the backup was taken, in Unix milliseconds.
    backup_taken_ms: Option<i64>,
}

/// `POST /cluster/v1/agents/{name}/restore`: give a not-running agent a snapshot's workspace
/// and checkpoint; the next start resumes from them.
pub async fn restore(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(name): Path<String>,
    Query(q): Query<RestoreQuery>,
    Json(req): Json<RestoreRequest>,
) -> Result<Json<Value>, ApiErr> {
    if !p.cluster {
        return Err(ApiErr::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "only a cluster router may restore agents",
        ));
    }
    let tenant = p
        .tenant
        .as_ref()
        .ok_or_else(|| ApiErr::new(StatusCode::FORBIDDEN, "no_tenant", "no tenant named"))?
        .to_string();
    let mgr = s.agents.clone().ok_or_else(|| {
        ApiErr::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "runtime_unavailable",
            "this daemon runs no sandboxes",
        )
    })?;
    tracing::info!(agent = %name, snapshot = %req.snapshot, "restoring");
    mgr.restore(&tenant, &name, &req.url, req.forked_from_uid.as_deref())
        .await?;
    if let Some(from) = &req.forked_from {
        mgr.note_fork(&tenant, &name, from, &p.name).await;
    }
    if let Some(taken) = q.backup_taken_ms {
        mgr.note_backup_restore(&tenant, &name, &req.snapshot, taken)
            .await;
    }
    Ok(Json(json!({"restored": name})))
}

/// The caller must be a cluster router; returns its tenant and this chunk's agent manager.
fn routed(
    s: &AppState,
    p: &Principal,
) -> Result<(String, std::sync::Arc<crate::agents::AgentManager>), ApiErr> {
    if !p.cluster {
        return Err(ApiErr::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "only a cluster router may call this",
        ));
    }
    let tenant = p
        .tenant
        .as_ref()
        .ok_or_else(|| ApiErr::new(StatusCode::FORBIDDEN, "no_tenant", "no tenant named"))?
        .to_string();
    let mgr = s.agents.clone().ok_or_else(|| {
        ApiErr::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "runtime_unavailable",
            "this daemon runs no sandboxes",
        )
    })?;
    Ok((tenant, mgr))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotRequest {
    snapshot: String,
    /// Where to upload it: presigned for exactly that snapshot.
    url: String,
    /// `false` keeps the agent's files only. Sent only when false, so an older chunk refuses
    /// it rather than taking memory.
    #[serde(default = "with_memory")]
    memory: bool,
}

fn with_memory() -> bool {
    true
}

/// `POST /cluster/v1/agents/{name}/snapshots`: capture the agent and upload it for its router,
/// which records it.
pub async fn snapshot(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(name): Path<String>,
    headers: axum::http::HeaderMap,
    Json(req): Json<SnapshotRequest>,
) -> Result<Json<Value>, ApiErr> {
    let (tenant, mgr) = routed(&s, &p)?;
    crate::agents::check_snapshot_name(&req.snapshot)?;
    let grant = headers
        .get(basera_core::cluster::UPLOAD_GRANT)
        .and_then(|v| v.to_str().ok());
    Ok(Json(
        mgr.snapshot_to(&tenant, &name, &req.url, req.memory, grant)
            .await?,
    ))
}

/// `POST /cluster/v1/agents/{name}/rollback`: roll the agent back to the snapshot at `url`.
pub async fn rollback(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(name): Path<String>,
    Json(req): Json<SnapshotRequest>,
) -> Result<Json<Value>, ApiErr> {
    let (tenant, mgr) = routed(&s, &p)?;
    mgr.rollback_from(&tenant, &name, &req.snapshot, &req.url, &p.name)
        .await
        .map(Json)
}
