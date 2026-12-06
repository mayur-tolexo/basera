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
    // A streamed body is the client's own, so its length still holds and goes along: a server
    // behind a port may read by it and nothing else. A buffered one gets its length from reqwest.
    if body.as_bytes().is_none()
        && let Some(n) = headers.get(axum::http::header::CONTENT_LENGTH)
    {
        req = req.header(axum::http::header::CONTENT_LENGTH, n);
    }
    req = req
        .header(cluster::SECRET, r.secret_for(to.pool))
        .header(cluster::TENANT, &p.tenant)
        .header(cluster::NAME, &p.name);
    if p.platform_admin {
        req = req.header(cluster::ADMIN, "true");
    }
    let resp = req.body(body).send().await?;
    // The answer streams through unchanged, so its length holds too (for HEAD, a file's size).
    let mut out = Response::builder().status(resp.status());
    for (k, v) in resp.headers() {
        if !HOP.contains(&k.as_str()) || k == axum::http::header::CONTENT_LENGTH {
            out = out.header(k, v);
        }
    }
    Ok(out
        .body(Body::from_stream(resp.bytes_stream()))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response()))
}

/// Whether the client asks to switch protocols (a WebSocket).
pub fn is_upgrade(headers: &HeaderMap) -> bool {
    headers
        .get(axum::http::header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
}

/// Never copied on an upgrade; `connection` and `upgrade` are, since they are the request.
const UPGRADE_HOP: &[&str] = &[
    "host",
    "keep-alive",
    "proxy-connection",
    "transfer-encoding",
    "te",
    "trailer",
    "content-length",
    "authorization",
    "x-basera-token",
];

/// Sends an upgrade request to a chunk as the authenticated caller and, once the chunk
/// switches protocols, splices the client's connection to the chunk's.
pub async fn upgrade(
    r: &Router,
    to: Dest<'_>,
    p: &Principal,
    mut req: axum::extract::Request,
) -> Response {
    use axum::http::header;
    use hyper_util::rt::TokioIo;
    let client_side = hyper::upgrade::on(&mut req);
    let pq = req
        .uri()
        .path_and_query()
        .map(|x| x.as_str())
        .unwrap_or("/")
        .to_owned();
    let unavailable = |why: String| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(serde_json::json!({"code": "chunk_unavailable", "message": why})),
        )
            .into_response()
    };
    let stream = match tokio::net::TcpStream::connect(to.endpoint).await {
        Ok(s) => s,
        Err(e) => return unavailable(format!("chunk {}: {e}", to.endpoint)),
    };
    let _ = stream.set_nodelay(true);
    let (mut sender, conn) = match hyper::client::conn::http1::handshake(TokioIo::new(stream)).await
    {
        Ok(x) => x,
        Err(e) => return unavailable(format!("chunk {}: {e}", to.endpoint)),
    };
    tokio::spawn(async move {
        let _ = conn.with_upgrades().await;
    });
    let mut out = hyper::Request::builder()
        .method(req.method().clone())
        .uri(&pq)
        .header(header::HOST, to.endpoint);
    for (k, v) in req.headers() {
        let k = k.as_str();
        if !UPGRADE_HOP.contains(&k) && !k.starts_with("x-basera-") {
            out = out.header(k, v);
        }
    }
    out = out
        .header(cluster::SECRET, r.secret_for(to.pool))
        .header(cluster::TENANT, &p.tenant)
        .header(cluster::NAME, &p.name);
    if p.platform_admin {
        out = out.header(cluster::ADMIN, "true");
    }
    let Ok(out) = out.body(http_body_util::Empty::<bytes::Bytes>::new()) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let mut resp = match sender.send_request(out).await {
        Ok(r) => r,
        Err(e) => return unavailable(format!("chunk {}: {e}", to.endpoint)),
    };
    let mut answer = Response::builder().status(resp.status());
    for (k, v) in resp.headers() {
        answer = answer.header(k, v);
    }
    if resp.status() != StatusCode::SWITCHING_PROTOCOLS {
        // A refusal (not found, forbidden) passes through as the chunk wrote it.
        return answer
            .body(Body::new(resp.into_body()))
            .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
    }
    let chunk_side = hyper::upgrade::on(&mut resp);
    tokio::spawn(async move {
        if let (Ok(c), Ok(k)) = (client_side.await, chunk_side.await) {
            let mut c = TokioIo::new(c);
            let mut k = TokioIo::new(k);
            let _ = tokio::io::copy_bidirectional(&mut c, &mut k).await;
        }
    });
    answer
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}
