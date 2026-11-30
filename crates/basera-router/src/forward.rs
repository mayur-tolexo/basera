//! Sends a request to a chunk as the authenticated caller, streaming both ways.

use crate::state::{AgentRoute, ChunkView, Principal, Router};
use axum::body::Body;
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use basera_core::cluster;

/// Never copied between client, router and chunk.
const HOP: &[&str] = &[
    "host",
    "connection",
    "keep-alive",
    "proxy-connection",
    "transfer-encoding",
    "upgrade",
    "te",
    "trailer",
    "content-length",
    "authorization",
    "x-basera-token",
];

/// Where a request goes: a chunk's address, and the pool whose secret it checks.
#[derive(Debug, Clone, Copy)]
pub struct Dest<'a> {
    pub endpoint: &'a str,
    pub pool: &'a str,
}

impl<'a> From<&'a ChunkView> for Dest<'a> {
    fn from(c: &'a ChunkView) -> Self {
        Dest {
            endpoint: &c.endpoint,
            pool: &c.pool,
        }
    }
}

impl<'a> From<&'a AgentRoute> for Dest<'a> {
    fn from(c: &'a AgentRoute) -> Self {
        Dest {
            endpoint: &c.endpoint,
            pool: &c.pool,
        }
    }
}

pub async fn send(
    r: &Router,
    to: Dest<'_>,
    p: &Principal,
    method: Method,
    path_and_query: &str,
    headers: &HeaderMap,
    body: reqwest::Body,
) -> Result<Response, reqwest::Error> {
    let mut req = r
        .http()
        .request(method, format!("http://{}{path_and_query}", to.endpoint));
    for (k, v) in headers {
        let k = k.as_str();
        if !HOP.contains(&k) && !k.starts_with("x-basera-") {
            req = req.header(k, v);
        }
    }
    req = req
        .header(cluster::SECRET, r.secret_for(to.pool))
        .header(cluster::TENANT, &p.tenant)
        .header(cluster::NAME, &p.name);
    if p.platform_admin {
        req = req.header(cluster::ADMIN, "true");
    }
    let resp = req.body(body).send().await?;
    let mut out = Response::builder().status(resp.status());
    for (k, v) in resp.headers() {
        if !HOP.contains(&k.as_str()) {
            out = out.header(k, v);
        }
    }
    Ok(out
        .body(Body::from_stream(resp.bytes_stream()))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response()))
}
