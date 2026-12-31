//! `/handoffs/...`: a handoff's page and its routes, sent on to the agent's chunk without a
//! token. The secret in the path is the credential, and the chunk checks it before the agent
//! wakes.

use crate::forward;
use crate::state::{Principal, Router};
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use basera_api::display::HANDOFF_PREFIX;

/// Who calls on a handoff's behalf, for the chunk's journal.
const PERSON: &str = "handoff-link";

pub async fn by_path(
    State(r): State<Router>,
    req: Request,
    next: axum::middleware::Next,
) -> Response {
    let Some(rest) = req
        .uri()
        .path()
        .strip_prefix(HANDOFF_PREFIX)
        .and_then(|r| r.strip_prefix('/'))
        .map(str::to_owned)
    else {
        return next.run(req).await;
    };
    let gone = || {
        crate::api::error(
            StatusCode::NOT_FOUND,
            "handoff_over",
            "this handoff has ended, or the link is wrong",
        )
    };
    // The page's own files are the same on every chunk.
    if rest.starts_with("_assets/") {
        let Some(c) = r.chunks().into_iter().next() else {
            return gone();
        };
        let to = forward::Dest {
            chunk: &c.id,
            endpoint: &c.endpoint,
            pool: &c.pool,
            retry: false,
            resend_fenced: false,
            agent: None,
            grant: None,
        };
        let p = Principal {
            name: PERSON.into(),
            tenant: String::new(),
            platform_admin: false,
        };
        return send(&r, to, &p, req).await;
    }
    let mut parts = rest.splitn(3, '/');
    let (Some(tenant), Some(agent), Some(_)) = (parts.next(), parts.next(), parts.next()) else {
        return gone();
    };
    if !crate::api::plain_name(agent) || tenant.is_empty() {
        return gone();
    }
    let p = Principal {
        name: PERSON.into(),
        tenant: tenant.to_owned(),
        platform_admin: false,
    };
    // An agent with no chunk lost its handoff with it.
    let route = match crate::api::live_route(&r, &p, agent).await {
        Ok(route) => route,
        Err(resp) if resp.status() == StatusCode::NOT_FOUND => return gone(),
        Err(resp) => return *resp,
    };
    if forward::is_upgrade(req.headers()) {
        return forward::upgrade(&r, (&route).into(), &p, req).await;
    }
    send(&r, (&route).into(), &p, req).await
}

async fn send(r: &Router, to: forward::Dest<'_>, p: &Principal, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let Ok(body) = axum::body::to_bytes(body, 64 << 10).await else {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    };
    let pq = parts
        .uri
        .path_and_query()
        .map(|x| x.as_str())
        .unwrap_or("/")
        .to_owned();
    let endpoint = to.endpoint.to_owned();
    match forward::send(r, to, p, parts.method, &pq, &parts.headers, body).await {
        Ok(resp) => resp,
        Err(e) => crate::api::chunk_unavailable(&endpoint, e),
    }
}
