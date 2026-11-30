//! Calls only a cluster router may make on a chunk.

use crate::error::ApiErr;
use crate::{AppState, Principal};
use axum::extract::{Path, State};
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
}

/// `POST /cluster/v1/agents/{name}/restore`: give a not-running agent a snapshot's workspace
/// and checkpoint; the next start resumes from them.
pub async fn restore(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(name): Path<String>,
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
    mgr.restore(&tenant, &name, &req.url).await?;
    Ok(Json(json!({"restored": name})))
}
