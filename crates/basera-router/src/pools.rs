//! Pools, the tenant boundary: their secrets, which pools a tenant may use, and the admin API.
// Errors are responses ready to send; boxing them would only add noise.
#![allow(clippy::result_large_err)]

use crate::api::{error, store_error};
use crate::state::{Principal, Router};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use basera_cluster::{PoolRow, Tenancy, TenantRow};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::json;
use sha2::Sha256;

fn derive(router_key: &str, label: &str) -> String {
    let Ok(mut m) = <Hmac<Sha256> as KeyInit>::new_from_slice(router_key.as_bytes()) else {
        return String::new();
    };
    m.update(label.as_bytes());
    m.finalize()
        .into_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// A pool's secret, derived from the router key: routers sign calls to the pool's chunks with
/// it and check the chunks' calls by it, and nothing stores it.
pub fn pool_secret(router_key: &str, pool: &str) -> String {
    derive(router_key, &format!("basera pool v1:{pool}"))
}

/// What a local snapshot store signs its blob URLs with.
pub fn blob_key(router_key: &str) -> Vec<u8> {
    derive(router_key, "basera blobs v1").into_bytes()
}

/// What routers sign grants to upload a snapshot in parts with.
pub fn upload_key(router_key: &str) -> Vec<u8> {
    derive(router_key, "basera uploads v1").into_bytes()
}

/// The pools a tenant's new agents may go to: its dedicated pool, else the shared pools its
/// tier allows. Empty when it has none.
pub fn pools_for(pools: &[PoolRow], tier: Option<&str>, tenant: &str) -> Vec<String> {
    if let Some(d) = pools
        .iter()
        .find(|p| p.tenancy == Tenancy::Dedicated && p.tenant.as_deref() == Some(tenant))
    {
        return vec![d.id.clone()];
    }
    pools
        .iter()
        .filter(|p| p.tenancy == Tenancy::Shared)
        .filter(|p| p.tiers.is_empty() || tier.is_some_and(|t| p.tiers.iter().any(|x| x == t)))
        .map(|p| p.id.clone())
        .collect()
}

/// Parses a `--pool` flag: `shared:<id>[:<tier>,...]` or `dedicated:<id>:<tenant>`.
pub fn parse_pool_flag(s: &str) -> Result<PoolRow, String> {
    let mut parts = s.splitn(3, ':');
    let (kind, id, rest) = (parts.next(), parts.next(), parts.next());
    let id = id
        .filter(|i| !i.is_empty())
        .ok_or_else(|| format!("--pool {s:?}: name the pool"))?;
    let p = match kind {
        Some("shared") => PoolRow {
            id: id.into(),
            tenancy: Tenancy::Shared,
            tenant: None,
            tiers: rest
                .map(|r| {
                    r.split(',')
                        .filter(|t| !t.is_empty())
                        .map(Into::into)
                        .collect()
                })
                .unwrap_or_default(),
        },
        Some("dedicated") => PoolRow {
            id: id.into(),
            tenancy: Tenancy::Dedicated,
            tenant: Some(
                rest.filter(|t| !t.is_empty())
                    .ok_or_else(|| format!("--pool {s:?}: a dedicated pool names its tenant"))?
                    .into(),
            ),
            tiers: vec![],
        },
        _ => {
            return Err(format!(
                "--pool {s:?}: use shared:<id> or dedicated:<id>:<tenant>"
            ));
        }
    };
    p.validate()?;
    Ok(p)
}

fn admin(p: &Principal) -> Result<(), Response> {
    if p.platform_admin {
        Ok(())
    } else {
        Err(error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "only a platform admin manages pools and tenants",
        ))
    }
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PoolBody {
    tenancy: Tenancy,
    #[serde(default)]
    tenant: Option<String>,
    #[serde(default)]
    tiers: Vec<String>,
}

pub async fn list(State(r): State<Router>, Extension(p): Extension<Principal>) -> Response {
    if let Err(e) = admin(&p) {
        return e;
    }
    match (
        r.store().pools().await,
        r.store().tenants().await,
        r.store().scalings().await,
    ) {
        (Ok(pools), Ok(tenants), Ok(scaling)) => {
            Json(json!({"items": pools, "tenants": tenants, "scaling": scaling})).into_response()
        }
        (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => store_error(e),
    }
}

pub async fn put(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(id): Path<String>,
    Json(b): Json<PoolBody>,
) -> Response {
    if let Err(e) = admin(&p) {
        return e;
    }
    let pool = PoolRow {
        id,
        tenancy: b.tenancy,
        tenant: b.tenant,
        tiers: b.tiers,
    };
    if let Err(why) = pool.validate() {
        return error(StatusCode::BAD_REQUEST, "invalid_pool", why);
    }
    match r.store().put_pool(&pool).await {
        Ok(()) => {
            let _ = r.refresh_chunks().await;
            Json(pool).into_response()
        }
        Err(e) => store_error(e),
    }
}

pub async fn delete(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(id): Path<String>,
) -> Response {
    if let Err(e) = admin(&p) {
        return e;
    }
    match r.store().delete_pool(&id).await {
        Ok(true) => {
            let _ = r.refresh_chunks().await;
            Json(json!({"deleted": id})).into_response()
        }
        Ok(false) => error(StatusCode::NOT_FOUND, "not_found", format!("no pool {id}")),
        Err(e) => store_error(e),
    }
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TenantBody {
    tier: String,
}

pub async fn put_tenant(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(id): Path<String>,
    Json(b): Json<TenantBody>,
) -> Response {
    if let Err(e) = admin(&p) {
        return e;
    }
    let t = TenantRow { id, tier: b.tier };
    match r.store().put_tenant(&t).await {
        Ok(()) => {
            let _ = r.refresh_chunks().await;
            Json(t).into_response()
        }
        Err(e) => store_error(e),
    }
}

pub async fn delete_tenant(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(id): Path<String>,
) -> Response {
    if let Err(e) = admin(&p) {
        return e;
    }
    match r.store().delete_tenant(&id).await {
        Ok(true) => {
            let _ = r.refresh_chunks().await;
            Json(json!({"deleted": id})).into_response()
        }
        Ok(false) => error(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("no tenant {id}"),
        ),
        Err(e) => store_error(e),
    }
}

/// `PUT /cluster/v1/pools/{id}/scaling`: how big the pool may be and how it is scaled.
pub async fn put_scaling(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(id): Path<String>,
    Json(mut s): Json<basera_cluster::PoolScaling>,
) -> Response {
    if let Err(e) = admin(&p) {
        return e;
    }
    s.pool = id;
    if let Err(why) = s.validate() {
        return error(StatusCode::BAD_REQUEST, "invalid_scaling", why);
    }
    match r.store().put_scaling(&s).await {
        Ok(()) => Json(s).into_response(),
        Err(e) => store_error(e),
    }
}

/// `DELETE /cluster/v1/pools/{id}/scaling`: the controller stops resizing the pool.
pub async fn delete_scaling(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(id): Path<String>,
) -> Response {
    if let Err(e) = admin(&p) {
        return e;
    }
    match r.store().delete_scaling(&id).await {
        Ok(true) => Json(json!({"deleted": id})).into_response(),
        Ok(false) => error(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("pool {id} is not scaled"),
        ),
        Err(e) => store_error(e),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn pool_secret_is_stable_and_distinct() {
        let a = pool_secret("k".repeat(32).as_str(), "org-a");
        assert_eq!(a, pool_secret("k".repeat(32).as_str(), "org-a"));
        assert_eq!(a.len(), 64);
        assert_ne!(a, pool_secret("k".repeat(32).as_str(), "org-b"));
        assert_ne!(a, pool_secret("j".repeat(32).as_str(), "org-a"));
    }

    #[test]
    fn dedicated_first_then_shared_by_tier() {
        let pools = vec![
            parse_pool_flag("shared:free").unwrap(),
            parse_pool_flag("shared:paid:paid,pro").unwrap(),
            parse_pool_flag("dedicated:org-a:org-a").unwrap(),
        ];
        assert_eq!(pools_for(&pools, None, "org-a"), vec!["org-a"]);
        assert_eq!(pools_for(&pools, None, "acme"), vec!["free"]);
        assert_eq!(pools_for(&pools, Some("pro"), "acme"), vec!["free", "paid"]);
        assert!(pools_for(&pools[1..2], None, "acme").is_empty());
    }

    #[test]
    fn pool_flags_parse_or_explain() {
        assert!(parse_pool_flag("dedicated:org-a").is_err());
        assert!(parse_pool_flag("weird:x").is_err());
        assert!(parse_pool_flag("shared:").is_err());
        assert_eq!(parse_pool_flag("shared:s:a").unwrap().tiers, vec!["a"]);
    }
}
