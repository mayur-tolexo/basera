//! `/tokens` in cluster mode: tokens live in the cluster store, so every router accepts them.

use crate::api::{error, store_error};
use crate::state::{Principal, Router, sha256_hex};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use basera_cluster::TokenRow;
use serde_json::json;

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NewToken {
    name: String,
    tenant: String,
    #[serde(default)]
    platform_admin: bool,
    #[serde(default)]
    ttl_seconds: Option<i64>,
    /// Details the audit events of this token's callers carry.
    #[serde(default)]
    labels: std::collections::BTreeMap<String, String>,
}

fn random_hex(n: usize) -> Option<String> {
    let mut b = vec![0u8; n];
    getrandom::fill(&mut b).ok()?;
    Some(b.iter().map(|x| format!("{x:02x}")).collect())
}

/// The store row for an admin token handed to the router in a file (`bsr_<id>_<secret>`).
pub fn admin_row(token: &str, tenant: &str) -> Result<TokenRow, String> {
    let (id, secret) = token
        .trim()
        .strip_prefix("bsr_")
        .and_then(|t| t.split_once('_'))
        .ok_or("the admin token must look like bsr_<id>_<secret>")?;
    if id.is_empty() || secret.len() < 32 {
        return Err("the admin token's secret must be at least 32 characters".into());
    }
    basera_core::TenantId::new(tenant).map_err(|e| format!("tenant: {e}"))?;
    Ok(TokenRow {
        id: id.to_owned(),
        name: "admin".into(),
        tenant: tenant.to_owned(),
        platform_admin: true,
        secret_sha256: sha256_hex(secret),
        created_at: chrono::Utc::now(),
        expires_at: None,
        revoked_at: None,
        labels: Default::default(),
    })
}

fn admin_only(p: &Principal) -> Option<Response> {
    (!p.platform_admin).then(|| {
        error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "managing tokens needs a platform admin",
        )
    })
}

pub async fn create(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Json(req): Json<NewToken>,
) -> Response {
    if let Some(resp) = admin_only(&p) {
        return resp;
    }
    if basera_core::TenantId::new(&req.tenant).is_err() {
        return error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid",
            "tenant is not a valid name",
        );
    }
    if req.name.is_empty() || req.name.len() > 63 {
        return error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid",
            "name must be 1 to 63 characters",
        );
    }
    if basera_core::audit::Principal::named("token:x")
        .with_extra(&req.labels)
        .extra
        != req.labels
    {
        return error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid",
            "labels: at most 16, keys up to 64 and values up to 256 printable characters",
        );
    }
    let (Some(id), Some(secret)) = (random_hex(6), random_hex(32)) else {
        return error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            "no randomness for a token",
        );
    };
    let now = chrono::Utc::now();
    let row = TokenRow {
        id: id.clone(),
        name: req.name,
        tenant: req.tenant,
        platform_admin: req.platform_admin,
        secret_sha256: sha256_hex(&secret),
        created_at: now,
        expires_at: req.ttl_seconds.map(|t| now + chrono::Duration::seconds(t)),
        revoked_at: None,
        labels: req.labels,
    };
    if let Err(e) = r.store().put_token(&row).await {
        return store_error(e);
    }
    let mut out = serde_json::to_value(&row).unwrap_or_default();
    out["token"] = json!(format!("bsr_{id}_{secret}"));
    (StatusCode::CREATED, Json(out)).into_response()
}

pub async fn list(State(r): State<Router>, Extension(p): Extension<Principal>) -> Response {
    if let Some(resp) = admin_only(&p) {
        return resp;
    }
    match r.store().tokens().await {
        Ok(all) => Json(json!({"items": all})).into_response(),
        Err(e) => store_error(e),
    }
}

pub async fn revoke(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(id): Path<String>,
) -> Response {
    if let Some(resp) = admin_only(&p) {
        return resp;
    }
    match r.store().revoke_token(&id).await {
        Ok(true) => {
            r.forget_tokens();
            Json(json!({"id": id, "revoked": true})).into_response()
        }
        Ok(false) => error(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("no live token {id}"),
        ),
        Err(e) => store_error(e),
    }
}

/// `GET /capacity`: every chunk, and the totals.
pub async fn capacity(State(r): State<Router>) -> Response {
    let chunks = r.chunks();
    let sum = |f: &dyn Fn(&crate::ChunkView) -> i64| chunks.iter().map(f).sum::<i64>();
    let totals = json!({
        "cpuMillis": sum(&|c| c.capacity.cpu_millis),
        "memoryBytes": sum(&|c| c.capacity.memory_bytes),
        "reservedCpuMillis": sum(&|c| c.reserved.cpu_millis + c.pending.cpu_millis),
        "reservedMemoryBytes": sum(&|c| c.reserved.memory_bytes + c.pending.memory_bytes),
    });
    Json(json!({"chunks": chunks, "totals": totals})).into_response()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn admin_rows_from_token_files() {
        let t = format!("bsr_adm1n_{}", "a".repeat(40));
        let row = admin_row(&format!("{t}\n"), "acme").unwrap();
        assert_eq!((row.id.as_str(), row.tenant.as_str()), ("adm1n", "acme"));
        assert!(row.platform_admin);
        assert_eq!(row.secret_sha256, sha256_hex(&"a".repeat(40)));
        assert!(
            admin_row("bsr_x_short", "acme").is_err(),
            "secret too short"
        );
        assert!(admin_row("garbage", "acme").is_err());
        assert!(admin_row(&t, "Not A Tenant").is_err());
    }
}
