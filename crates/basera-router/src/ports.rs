//! Preview ports across the cluster (ADR-048). The cluster store owns slugs: a trigger keeps its
//! `ports` table from each agent's `spec.ports`, so every write of a spec claims its slugs, and a
//! router checks them before a chunk hears of a new spec. A slug host is routed like any agent
//! call to `.../ports/{port}/proxy/...`, which wakes the agent and follows moves.
// A refusal is the response itself, as everywhere in the router.
#![allow(clippy::result_large_err)]

use crate::api::{AGENTS, error, store_error};
use crate::state::{Principal, Router};
use axum::extract::{Path, Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use basera_api::PortSpec;
use basera_cluster::AgentRow;
use serde_json::{Value, json};

/// Set for a public port: routers never forward `Authorization`, so the app's own goes here.
const FORWARDED_AUTHORIZATION: &str = "x-forwarded-authorization";

fn ports_of(spec: &Value) -> Vec<PortSpec> {
    spec.get("ports")
        .and_then(|p| serde_json::from_value(p.clone()).ok())
        .unwrap_or_default()
}

fn describe(r: &Router, p: &PortSpec) -> Value {
    let mut v = json!({"port": p.port, "slug": p.slug, "public": p.public});
    if let (Some(domain), Some(slug)) = (&r.config().preview_domain, &p.slug) {
        v["url"] = json!(format!("https://{slug}.{domain}"));
    }
    v
}

/// The agent's ports as route lines carry them: where an edge sends a slug's requests.
pub(crate) fn route_ports(name: &str, spec: &Value) -> Vec<Value> {
    ports_of(spec)
        .iter()
        .map(|p| {
            json!({
                "slug": p.slug, "port": p.port, "public": p.public,
                "path": format!("{AGENTS}/{name}/ports/{}/proxy", p.port),
            })
        })
        .collect()
}

/// Fills in and checks the ports of a spec a caller sent, so the store and the chunk agree on
/// every slug. `None` when they are fine.
pub(crate) fn normalize(tenant: &str, name: &str, spec: &mut Value) -> Option<Response> {
    let raw = spec.get("ports")?;
    let mut ports: Vec<PortSpec> = match serde_json::from_value(raw.clone()) {
        Ok(p) => p,
        Err(e) => return Some(invalid(vec![e.to_string()])),
    };
    if let Err(e) = basera_api::ports::normalize(tenant, name, &mut ports) {
        return Some(invalid(e));
    }
    spec["ports"] = json!(ports);
    None
}

/// A 409 when a slug in `spec` belongs to another agent.
pub(crate) async fn claimed_elsewhere(
    r: &Router,
    tenant: &str,
    name: &str,
    spec: &Value,
) -> Option<Response> {
    for slug in ports_of(spec).into_iter().filter_map(|p| p.slug) {
        match r.store().port(&slug).await {
            Ok(Some(o)) if o.tenant != tenant || o.name != name => {
                return Some(error(
                    StatusCode::CONFLICT,
                    "conflict",
                    format!("slug {slug:?} is taken by another agent"),
                ));
            }
            Ok(_) => {}
            Err(e) => return Some(store_error(e)),
        }
    }
    None
}

fn invalid(details: Vec<String>) -> Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        Json(json!({"code": "validation_failed", "message": "invalid spec.ports", "details": details})),
    )
        .into_response()
}

async fn row(r: &Router, p: &Principal, name: &str) -> Result<AgentRow, Response> {
    match r.store().agent(&p.tenant, name).await {
        Ok(Some(row)) => Ok(row),
        Ok(None) => Err(error(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("agent {name} not found"),
        )),
        Err(e) => Err(store_error(e)),
    }
}

/// `GET agents/{name}/ports`, from the store: an agent asleep without a chunk has ports too.
pub async fn list(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(name): Path<String>,
) -> Response {
    match row(&r, &p, &name).await {
        Ok(row) => {
            let items: Vec<Value> = ports_of(&row.spec)
                .iter()
                .map(|x| describe(&r, x))
                .collect();
            Json(json!({ "items": items })).into_response()
        }
        Err(resp) => resp,
    }
}

#[derive(Debug, Clone)]
pub struct Hosts {
    pub r: Router,
}

/// Middleware: a request for `<slug>.<preview domain>` goes to that port; any other host is the
/// API as before.
pub async fn by_host(
    State(h): State<Hosts>,
    req: Request,
    next: axum::middleware::Next,
) -> Response {
    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .or_else(|| req.uri().host());
    let slug = match (&h.r.config().preview_domain, host) {
        (Some(domain), Some(host)) => basera_api::ports::slug_of(host, domain),
        _ => None,
    };
    match slug {
        Some(slug) => serve_slug(&h, &slug, req).await,
        None => next.run(req).await,
    }
}

async fn serve_slug(h: &Hosts, slug: &str, mut req: Request) -> Response {
    let unknown = || {
        error(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("no port is exposed as {slug}"),
        )
    };
    let route = match h.r.store().port(slug).await {
        Ok(Some(route)) => route,
        Ok(None) => return unknown(),
        Err(e) => return store_error(e),
    };
    let p = if route.public {
        Principal {
            name: "public".into(),
            tenant: route.tenant.clone(),
            platform_admin: false,
        }
    } else {
        let h2 = req.headers();
        let token = h2
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .or_else(|| h2.get("x-basera-token").and_then(|v| v.to_str().ok()))
            .map(str::to_owned);
        let Some(token) = token else {
            return error(
                StatusCode::UNAUTHORIZED,
                "unauthenticated",
                "missing bearer token",
            );
        };
        match h.r.authenticate(&token).await {
            // Another tenant's slug doesn't exist for this caller.
            Ok(p) if p.tenant != route.tenant => return unknown(),
            Ok(p) => p,
            Err(crate::state::AuthError::Invalid(why)) => {
                return error(StatusCode::UNAUTHORIZED, "unauthenticated", why);
            }
            Err(crate::state::AuthError::Unavailable) => {
                return error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "store_unavailable",
                    "the token can't be checked right now",
                );
            }
        }
    };
    let headers = req.headers_mut();
    if route.public
        && let Some(a) = headers.get(header::AUTHORIZATION).cloned()
        && !basera_api::ports::basera_token(a.as_bytes())
    {
        headers.insert(FORWARDED_AUTHORIZATION, a);
    }
    if !headers.contains_key("x-forwarded-host")
        && let Some(host) = headers.get(header::HOST).cloned()
    {
        headers.insert("x-forwarded-host", host);
    }
    let pq = req
        .uri()
        .path_and_query()
        .map(|x| x.as_str())
        .unwrap_or("/");
    // The query is the app's business; only the path could climb into another route.
    let path = pq.split('?').next().unwrap_or("/");
    if !crate::api::proxy_path_ok(path) {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_path",
            "the path may not climb with `..`",
        );
    }
    let to = format!("{AGENTS}/{}/ports/{}/proxy{pq}", route.name, route.port);
    match to.parse() {
        Ok(uri) => *req.uri_mut() = uri,
        Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_path", "bad path"),
    }
    let params = vec![
        ("name".to_owned(), route.name.clone()),
        ("port".to_owned(), route.port.to_string()),
    ];
    crate::api::agent_call(State(h.r.clone()), Extension(p), Path(params), req).await
}
