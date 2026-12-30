//! Kinds every chunk needs (classes, policies, quotas): stored once, pushed to every chunk.

use crate::api::{error, store_error};
use crate::forward;
use crate::state::{Principal, Router};
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use basera_cluster::SharedObject;
use serde_json::{Value, json};

#[derive(Debug, serde::Deserialize)]
pub struct ObjectPath {
    group: String,
    version: String,
    plural: String,
    name: String,
}

fn kind_key(group: &str, version: &str, plural: &str) -> String {
    format!("{group}/{version}/{plural}")
}

fn object_path(kind: &str, name: &str) -> String {
    format!("/apis/{kind}/{name}")
}

/// Writes `o` to every live chunk whose pool holds its tenant; returns the chunks that refused
/// or failed.
async fn push(r: &Router, p: &Principal, method: Method, path: &str, body: &Bytes) -> Vec<String> {
    let now = chrono::Utc::now();
    let chunks: Vec<_> = r
        .chunks()
        .into_iter()
        .filter(|c| c.live(now) && r.pool_holds(&c.pool, &p.tenant))
        .collect();
    let sends = chunks.iter().map(|c| {
        let body = body.clone();
        let method = method.clone();
        async move {
            let ok = match forward::send(r, c.into(), p, method, path, &HeaderMap::new(), body)
                .await
            {
                Ok(resp) => resp.status().is_success() || resp.status() == StatusCode::NOT_FOUND,
                Err(_) => false,
            };
            (c.id.clone(), ok)
        }
    });
    futures_util::future::join_all(sends)
        .await
        .into_iter()
        .filter(|(_, ok)| !ok)
        .map(|(id, _)| id)
        .collect()
}

fn with_warning(mut resp: Response, failed: &[String]) -> Response {
    if !failed.is_empty()
        && let Ok(v) = axum::http::HeaderValue::from_str(&format!(
            "199 basera \"not yet on chunks {}; retried in the background\"",
            failed.join(",")
        ))
    {
        resp.headers_mut().insert(axum::http::header::WARNING, v);
    }
    resp
}

/// The kind name (`Agent`, `RegistryCredential`) in an object body.
fn kind_name(v: &Value) -> &str {
    v["kind"].as_str().unwrap_or_default()
}

/// The object as `p` may read it: secrets only for platform admins.
pub(crate) fn reveal(p: &Principal, mut v: Value) -> Value {
    if !p.platform_admin {
        let kind = kind_name(&v).to_owned();
        if let Some(spec) = v.get_mut("spec") {
            basera_api::secrets::redact_spec(&kind, spec);
        }
    }
    v
}

pub async fn put_object(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
    body: Bytes,
) -> Response {
    let mut v: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => return error(StatusCode::BAD_REQUEST, "invalid_body", e.to_string()),
    };
    let kind = kind_key(&o.group, &o.version, &o.plural);
    // Secrets a write leaves out come from the stored copy, which every chunk is given.
    let stored = match r.store().shared().await {
        Ok(all) => all
            .into_iter()
            .find(|s| s.kind == kind && s.tenant == p.tenant && s.name == o.name)
            .map(|s| s.body),
        Err(e) => return store_error(e),
    };
    let name = kind_name(&v).to_owned();
    let policy = match name.as_str() {
        "AgentClass" => &v["spec"]["policy"],
        "Policy" => &v["spec"],
        _ => &Value::Null,
    };
    if let Some(resp) = bad_hosts(policy) {
        return resp;
    }
    if name == "AgentClass"
        && let Some(resp) = bad_routes(&v["spec"])
    {
        return resp;
    }
    if name == "AgentClass"
        && let Some(why) = crate::recording::refused(&r, &v["spec"])
    {
        return error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "recording_unavailable",
            why,
        );
    }
    let old_spec = stored.as_ref().map(|b| b["spec"].clone());
    if let Some(spec) = v.get_mut("spec")
        && let Err(e) = basera_api::secrets::keep_stored(&name, spec, old_spec.as_ref())
    {
        return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid", e);
    }
    if kind == crate::classes::CLASS_KIND {
        stamp_updated(&mut v, stored.as_ref(), chrono::Utc::now());
    }
    let body = Bytes::from(serde_json::to_vec(&v).unwrap_or_default());
    let obj = SharedObject {
        kind: kind.clone(),
        tenant: p.tenant.clone(),
        name: o.name.clone(),
        body: v.clone(),
        version: 0,
    };
    // A chunk validates the object; the first chunk's answer decides before anything is stored.
    let path = object_path(&kind, &o.name);
    let now = chrono::Utc::now();
    let Some(first) = r
        .chunks()
        .into_iter()
        .find(|c| c.live(now) && r.pool_holds(&c.pool, &p.tenant))
    else {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "no_chunks",
            "no chunk is available",
        );
    };
    let resp = match forward::send(
        &r,
        (&first).into(),
        &p,
        Method::PUT,
        &path,
        &HeaderMap::new(),
        body.clone(),
    )
    .await
    {
        Ok(resp) => resp,
        Err(e) => {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                "chunk_unavailable",
                e.to_string(),
            );
        }
    };
    if !resp.status().is_success() {
        return resp;
    }
    if let Err(e) = r.store().put_shared(&obj).await {
        return store_error(e);
    }
    r.classes_changed().await;
    let failed: Vec<String> = push(&r, &p, Method::PUT, &path, &body)
        .await
        .into_iter()
        .filter(|id| *id != first.id)
        .collect();
    with_warning(resp, &failed)
}

pub async fn delete_object(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
) -> Response {
    let kind = kind_key(&o.group, &o.version, &o.plural);
    // Chunks refuse quota writes from tenants; deletes never reach them, so check here.
    if o.plural == "quotas" && !p.platform_admin {
        return error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "quotas are set by a platform admin",
        );
    }
    match r.store().delete_shared(&kind, &p.tenant, &o.name).await {
        Ok(true) => r.classes_changed().await,
        Ok(false) => {
            return error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("{} not found", o.name),
            );
        }
        Err(e) => return store_error(e),
    }
    let failed = push(
        &r,
        &p,
        Method::DELETE,
        &object_path(&kind, &o.name),
        &Bytes::new(),
    )
    .await;
    with_warning(Json(json!({"deleted": true})).into_response(), &failed)
}

pub async fn get_object(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
) -> Response {
    let kind = kind_key(&o.group, &o.version, &o.plural);
    match r.store().shared().await {
        Ok(all) => match all.into_iter().find(|s| {
            s.kind == kind && s.name == o.name && (s.tenant == p.tenant || p.platform_admin)
        }) {
            Some(s) => Json(reveal(&p, s.body)).into_response(),
            None => error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("{} not found", o.name),
            ),
        },
        Err(e) => store_error(e),
    }
}

#[derive(Debug, serde::Deserialize)]
pub struct KindPath {
    group: String,
    version: String,
    plural: String,
}

pub async fn list_objects(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(k): Path<KindPath>,
) -> Response {
    let kind = kind_key(&k.group, &k.version, &k.plural);
    match r.store().shared().await {
        Ok(all) => {
            let items: Vec<Value> = all
                .into_iter()
                .filter(|s| s.kind == kind && (s.tenant == p.tenant || p.platform_admin))
                .map(|s| reveal(&p, s.body))
                .collect();
            Json(json!({"items": items})).into_response()
        }
        Err(e) => store_error(e),
    }
}

impl Router {
    /// Sends every stored shared object to every live chunk, so chunks that missed a write or
    /// joined later converge.
    pub async fn push_pass(&self) {
        let all = match self.store().shared().await {
            Ok(all) => all,
            Err(e) => return tracing::warn!(error = %e, "push pass: store unavailable"),
        };
        for o in all {
            let p = Principal {
                name: "router".into(),
                tenant: o.tenant.clone(),
                platform_admin: true,
            };
            let body = match serde_json::to_vec(&o.body) {
                Ok(b) => Bytes::from(b),
                Err(_) => continue,
            };
            let failed = push(self, &p, Method::PUT, &object_path(&o.kind, &o.name), &body).await;
            if !failed.is_empty() {
                tracing::warn!(kind = %o.kind, name = %o.name, chunks = ?failed, "not yet on every chunk");
            }
        }
        let gone = match self.store().shared_tombstones().await {
            Ok(gone) => gone,
            Err(e) => return tracing::warn!(error = %e, "push pass: store unavailable"),
        };
        for o in gone {
            let p = Principal {
                name: "router".into(),
                tenant: o.tenant.clone(),
                platform_admin: true,
            };
            let failed = push(
                self,
                &p,
                Method::DELETE,
                &object_path(&o.kind, &o.name),
                &Bytes::new(),
            )
            .await;
            if !failed.is_empty() {
                tracing::warn!(kind = %o.kind, name = %o.name, chunks = ?failed, "delete not yet on every chunk");
            }
        }
    }
}

/// 422 for a written policy whose grant hosts include a malformed network. Only caller writes
/// are checked: chunks accept what the router replays, so a stored one never blocks a chunk.
pub(crate) fn bad_hosts(policy: &Value) -> Option<Response> {
    let errors = basera_policy::bad_hosts(policy);
    (!errors.is_empty()).then(|| {
        error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid",
            format!("invalid policy: {}", errors.join("; ")),
        )
    })
}

/// 422 for a written agent whose `egressRoutes` are malformed.
pub(crate) fn bad_routes(spec: &Value) -> Option<Response> {
    let errors = basera_policy::bad_routes(&spec["egressRoutes"]);
    (!errors.is_empty()).then(|| {
        error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid",
            format!("invalid egressRoutes: {}", errors.join("; ")),
        )
    })
}

/// Restamps `metadata.updatedAt` only on a spec change, so rewriting a class can't revive it.
fn stamp_updated(v: &mut Value, stored: Option<&Value>, now: chrono::DateTime<chrono::Utc>) {
    let kept = stored
        .filter(|s| s["spec"] == v["spec"])
        .and_then(|s| s["metadata"]["updatedAt"].as_str())
        .map(str::to_owned);
    let at = kept.unwrap_or_else(|| now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
    if !v["metadata"].is_object() {
        v["metadata"] = json!({});
    }
    v["metadata"]["updatedAt"] = Value::String(at);
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn a_class_is_stamped_when_its_spec_changes_and_keeps_its_stamp_otherwise() {
        let t0 = chrono::DateTime::parse_from_rfc3339("2027-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let t1 = t0 + chrono::Duration::hours(1);
        let mut first = json!({"spec": {"warmPool": 2}});
        stamp_updated(&mut first, None, t0);
        assert_eq!(first["metadata"]["updatedAt"], "2027-01-01T00:00:00.000Z");
        let mut same = json!({"metadata": {"name": "c"}, "spec": {"warmPool": 2}});
        stamp_updated(&mut same, Some(&first), t1);
        assert_eq!(same["metadata"]["updatedAt"], "2027-01-01T00:00:00.000Z");
        assert_eq!(same["metadata"]["name"], "c");
        let mut edited = json!({"spec": {"warmPool": 3}});
        stamp_updated(&mut edited, Some(&first), t1);
        assert_eq!(edited["metadata"]["updatedAt"], "2027-01-01T01:00:00.000Z");
    }
}
