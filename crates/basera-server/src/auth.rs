//! API tokens for remote callers. A token is `bsr_<id>_<secret>`: the id finds the record, and
//! only a SHA-256 of the secret is stored, compared in constant time. The local socket keeps
//! its fixed owner principal; tokens are for the TCP API (`routes_remote`).

use crate::error::ApiErr;
use crate::{AppState, Principal};
use axum::Json;
use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use basera_core::TenantId;
use basera_store::TokenRecord;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const PREFIX: &str = "bsr_";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn random_hex(n: usize) -> Result<String, ApiErr> {
    let mut buf = vec![0u8; n];
    getrandom::fill(&mut buf).map_err(|e| ApiErr::internal(e.to_string()))?;
    Ok(hex(&buf))
}

fn sha256_hex(s: &str) -> String {
    hex(&Sha256::digest(s.as_bytes()))
}

/// Equal-length strings compared without an early exit, so timing reveals nothing.
pub(crate) fn constant_time_eq(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .fold(0u8, |acc, (x, y)| acc | (x ^ y))
            == 0
}

/// Splits `bsr_<id>_<secret>`.
fn parse(token: &str) -> Option<(&str, &str)> {
    token.strip_prefix(PREFIX)?.split_once('_')
}

/// Registers `token` (`bsr_<id>_<secret>`) as an admin token for `tenant`, replacing a record
/// with the same id: the daemon's way to accept a token generated outside it, such as a
/// Kubernetes Secret.
pub fn register_admin(
    store: &basera_store::Store,
    token: &str,
    tenant: &str,
) -> Result<(), String> {
    let (id, secret) =
        parse(token.trim()).ok_or("the admin token must look like bsr_<id>_<secret>")?;
    if id.is_empty() || secret.len() < 32 {
        return Err("the admin token's secret must be at least 32 characters".into());
    }
    if let Ok(Some(existing)) = store.token(id)
        && existing.revoked_at.is_none()
        && existing.platform_admin
        && existing.tenant == tenant
        && constant_time_eq(&existing.secret_sha256, &sha256_hex(secret))
    {
        return Ok(());
    }
    let rec = TokenRecord {
        id: id.to_owned(),
        name: "admin".into(),
        tenant: tenant.to_owned(),
        platform_admin: true,
        secret_sha256: sha256_hex(secret),
        created_at: chrono::Utc::now(),
        expires_at: None,
        revoked_at: None,
        labels: Default::default(),
    };
    store.put_token(&rec).map_err(|e| e.to_string())
}

/// The principal a bearer token stands for, or why not.
pub fn verify(store: &basera_store::Store, token: &str) -> Result<Principal, &'static str> {
    let (id, secret) = parse(token).ok_or("malformed token")?;
    let rec = store
        .token(id)
        .map_err(|_| "token lookup failed")?
        .ok_or("unknown token")?;
    if !constant_time_eq(&rec.secret_sha256, &sha256_hex(secret)) {
        return Err("unknown token");
    }
    if rec.revoked_at.is_some() {
        return Err("revoked token");
    }
    if rec.expires_at.is_some_and(|e| e < chrono::Utc::now()) {
        return Err("expired token");
    }
    Ok(Principal {
        name: basera_core::audit::Principal::named(&format!("token:{}", rec.name))
            .with_extra(&rec.labels)
            .encode(),
        tenant: TenantId::new(&rec.tenant).ok(),
        platform_admin: rec.platform_admin,
        cluster: false,
    })
}

/// Resolves `Authorization: Bearer` into the request's principal, or answers 401.
pub async fn bearer(
    State(s): State<AppState>,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    if let Some(trust) = &s.cluster {
        match trust.principal(req.headers()) {
            Ok(Some(_)) if trust.fenced() => {
                use axum::response::IntoResponse;
                let mut resp = ApiErr::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "lease_lost",
                    "this chunk's cluster lease lapsed",
                )
                .into_response();
                resp.headers_mut().insert(
                    basera_core::cluster::FENCED,
                    axum::http::HeaderValue::from_static("true"),
                );
                return resp;
            }
            Ok(Some(p)) if !trust.allows(p.tenant.as_ref()) => {
                use axum::response::IntoResponse;
                return ApiErr::new(
                    StatusCode::FORBIDDEN,
                    "tenant_not_in_pool",
                    "this chunk's pool does not hold that tenant",
                )
                .into_response();
            }
            Ok(Some(p)) => {
                req.extensions_mut().insert(p);
                return next.run(req).await;
            }
            Ok(None) => {}
            Err(why) => return unauthorized(why),
        }
    }
    // X-Basera-Token is for callers behind a proxy that uses Authorization itself, such as a
    // Kubernetes API server's service proxy.
    let token = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .or_else(|| {
            req.headers()
                .get("x-basera-token")
                .and_then(|v| v.to_str().ok())
        })
        .map(str::to_owned);
    let Some(token) = token else {
        return unauthorized("missing bearer token");
    };
    let store = s.store.clone();
    match tokio::task::spawn_blocking(move || verify(&store, &token)).await {
        Ok(Ok(p)) => {
            req.extensions_mut().insert(p);
            next.run(req).await
        }
        Ok(Err(why)) => unauthorized(why),
        Err(_) => unauthorized("token check failed"),
    }
}

fn unauthorized(why: &str) -> axum::response::Response {
    use axum::response::IntoResponse;
    let mut resp = ApiErr::new(StatusCode::UNAUTHORIZED, "unauthenticated", why).into_response();
    resp.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        header::HeaderValue::from_static("Bearer"),
    );
    resp
}

fn admin_only(p: &Principal) -> Result<(), ApiErr> {
    if p.platform_admin {
        Ok(())
    } else {
        Err(ApiErr::forbidden(
            "forbidden",
            "managing tokens needs a platform admin",
        ))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NewToken {
    pub name: String,
    pub tenant: String,
    #[serde(default)]
    pub platform_admin: bool,
    /// Lifetime in seconds; unset never expires.
    #[serde(default)]
    pub ttl_seconds: Option<i64>,
    /// Details the audit events of this token's callers carry (`team = "red"`).
    #[serde(default)]
    pub labels: std::collections::BTreeMap<String, String>,
}

/// `POST /tokens`: the token is in the response and nowhere else.
pub async fn create(
    State(s): State<AppState>,
    axum::Extension(p): axum::Extension<Principal>,
    Json(req): Json<NewToken>,
) -> Result<(StatusCode, Json<Value>), ApiErr> {
    admin_only(&p)?;
    TenantId::new(&req.tenant).map_err(|e| ApiErr::invalid(format!("tenant: {e}"), vec![]))?;
    if req.name.is_empty() || req.name.len() > 63 {
        return Err(ApiErr::invalid("name must be 1 to 63 characters", vec![]));
    }
    let probe = basera_core::audit::Principal::named("token:x").with_extra(&req.labels);
    if probe.extra != req.labels {
        return Err(ApiErr::invalid(
            format!(
                "labels: at most {} of up to {} and {} printable characters",
                basera_core::audit::MAX_EXTRA,
                basera_core::audit::MAX_KEY,
                basera_core::audit::MAX_VALUE
            ),
            vec![],
        ));
    }
    let id = random_hex(6)?;
    let secret = random_hex(32)?;
    let now = chrono::Utc::now();
    let rec = TokenRecord {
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
    let store = s.store.clone();
    let r2 = rec.clone();
    tokio::task::spawn_blocking(move || store.create_token(&r2))
        .await
        .map_err(ApiErr::internal)??;
    let mut out = serde_json::to_value(&rec).map_err(ApiErr::internal)?;
    out["token"] = json!(format!("{PREFIX}{id}_{secret}"));
    Ok((StatusCode::CREATED, Json(out)))
}

/// `GET /tokens`
pub async fn list(
    State(s): State<AppState>,
    axum::Extension(p): axum::Extension<Principal>,
) -> Result<Json<Value>, ApiErr> {
    admin_only(&p)?;
    let store = s.store.clone();
    let all = tokio::task::spawn_blocking(move || store.tokens())
        .await
        .map_err(ApiErr::internal)??;
    Ok(Json(json!({ "items": all })))
}

/// `DELETE /tokens/{id}`
pub async fn revoke(
    State(s): State<AppState>,
    axum::Extension(p): axum::Extension<Principal>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiErr> {
    admin_only(&p)?;
    let store = s.store.clone();
    let id2 = id.clone();
    let revoked = tokio::task::spawn_blocking(move || store.revoke_token(&id2))
        .await
        .map_err(ApiErr::internal)??;
    if !revoked {
        return Err(ApiErr::not_found(format!("no live token {id}")));
    }
    Ok(Json(json!({ "id": id, "revoked": true })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_verify_and_fail_closed() {
        let store = basera_store::Store::open_in_memory().unwrap();
        let secret = "s3cret";
        let rec = TokenRecord {
            id: "abc123".into(),
            name: "ci".into(),
            tenant: "acme".into(),
            platform_admin: false,
            secret_sha256: sha256_hex(secret),
            created_at: chrono::Utc::now(),
            expires_at: None,
            revoked_at: None,
            labels: Default::default(),
        };
        store.create_token(&rec).unwrap();
        let p = verify(&store, "bsr_abc123_s3cret").unwrap();
        assert_eq!(
            (
                p.name.as_str(),
                p.tenant.as_ref().map(|t| t.as_str()),
                p.platform_admin
            ),
            ("token:ci", Some("acme"), false)
        );
        assert_eq!(verify(&store, "bsr_abc123_wrong"), Err("unknown token"));
        assert_eq!(verify(&store, "bsr_nope_s3cret"), Err("unknown token"));
        assert_eq!(verify(&store, "garbage"), Err("malformed token"));
        store.revoke_token("abc123").unwrap();
        assert_eq!(verify(&store, "bsr_abc123_s3cret"), Err("revoked token"));
        let expired = TokenRecord {
            id: "old".into(),
            expires_at: Some(chrono::Utc::now() - chrono::Duration::seconds(1)),
            ..rec
        };
        store.create_token(&expired).unwrap();
        assert_eq!(verify(&store, "bsr_old_s3cret"), Err("expired token"));
        // A token's labels go with its callers into their audit events.
        let labelled = TokenRecord {
            id: "lab".into(),
            expires_at: None,
            labels: [("team".to_owned(), "red".to_owned())].into(),
            ..expired
        };
        store.create_token(&labelled).unwrap();
        let p = verify(&store, "bsr_lab_s3cret").unwrap();
        let who = basera_core::audit::Principal::decode(&p.name);
        assert_eq!(
            (who.id.as_str(), who.extra["team"].as_str()),
            ("token:ci", "red")
        );
        assert!(
            constant_time_eq("abc", "abc")
                && !constant_time_eq("abc", "abd")
                && !constant_time_eq("abc", "ab")
        );
    }

    #[test]
    fn admin_tokens_register_idempotently_and_rotate() {
        let store = basera_store::Store::open_in_memory().unwrap();
        let t1 = format!("bsr_adm1n_{}", "a".repeat(40));
        register_admin(&store, &t1, "acme").unwrap();
        register_admin(&store, &t1, "acme").unwrap();
        let p = verify(&store, &t1).unwrap();
        assert!(p.platform_admin);
        assert_eq!(p.tenant.unwrap().as_str(), "acme");
        // A new secret under the same id replaces the old one.
        let t2 = format!("bsr_adm1n_{}", "b".repeat(40));
        register_admin(&store, &t2, "acme").unwrap();
        assert!(verify(&store, &t2).is_ok());
        assert!(verify(&store, &t1).is_err());
        assert!(register_admin(&store, "bsr_x_short", "acme").is_err());
    }
}
