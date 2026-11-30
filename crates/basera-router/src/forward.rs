//! Sends a request to a chunk as the authenticated caller, streaming both ways.

use crate::state::{Principal, Router};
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

pub async fn send(
    r: &Router,
    endpoint: &str,
    p: &Principal,
    method: Method,
    path_and_query: &str,
    headers: &HeaderMap,
    body: reqwest::Body,
) -> Result<Response, reqwest::Error> {
    let mut req = r
        .http()
        .request(method, format!("http://{endpoint}{path_and_query}"));
    for (k, v) in headers {
        let k = k.as_str();
        if !HOP.contains(&k) && !k.starts_with("x-basera-") {
            req = req.header(k, v);
        }
    }
    req = req
        .header(cluster::SECRET, &r.config().cluster_secret)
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
