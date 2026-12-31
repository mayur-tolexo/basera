//! Sends a request to a chunk as the authenticated caller, streaming both ways.

use crate::state::{AgentRoute, ChunkView, Principal, Router};
use axum::body::{Body, BodyDataStream, Bytes};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use basera_core::cluster;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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

/// The first wait before trying a refusing chunk again, and the longest.
const FIRST_STEP: Duration = Duration::from_millis(100);
const MAX_STEP: Duration = Duration::from_millis(500);
/// As the HTTP client's: an address nobody answers at fails like a refusal.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

/// Where a request goes: a chunk's address, and the pool whose secret it checks.
#[derive(Debug, Clone, Copy)]
pub struct Dest<'a> {
    pub chunk: &'a str,
    pub endpoint: &'a str,
    pub pool: &'a str,
    /// Wait out the chunk restarting rather than fail at once: what is asked of it can't be
    /// asked of another chunk.
    pub retry: bool,
    /// Also send again what a chunk refused as fenced; never for an agent's own server, whose
    /// answers aren't the chunk's.
    pub resend_fenced: bool,
    /// The agent's cluster uid and epoch, so a chunk holding another copy answers 421.
    pub agent: Option<(&'a str, i64)>,
    /// The router's grant to upload a snapshot in parts; set here, since every `x-basera-`
    /// header a client sends is dropped.
    pub grant: Option<&'a str>,
}

impl<'a> From<&'a ChunkView> for Dest<'a> {
    fn from(c: &'a ChunkView) -> Self {
        Dest {
            chunk: &c.id,
            endpoint: &c.endpoint,
            pool: &c.pool,
            retry: false,
            resend_fenced: false,
            agent: None,
            grant: None,
        }
    }
}

impl<'a> From<&'a AgentRoute> for Dest<'a> {
    fn from(c: &'a AgentRoute) -> Self {
        Dest {
            chunk: &c.chunk_id,
            endpoint: &c.endpoint,
            pool: &c.pool,
            retry: true,
            resend_fenced: true,
            agent: Some((&c.uid, c.epoch)),
            grant: None,
        }
    }
}

/// A request body, kept until the chunk reads it, so a connection refused before that can be
/// tried again with the same body.
pub enum Payload {
    Bytes(Bytes),
    Stream(Arc<Mutex<Option<BodyDataStream>>>),
}

impl Payload {
    pub fn stream(body: Body) -> Self {
        Payload::Stream(Arc::new(Mutex::new(Some(body.into_data_stream()))))
    }

    fn body(&self) -> reqwest::Body {
        match self {
            Payload::Bytes(b) => reqwest::Body::from(b.clone()),
            Payload::Stream(slot) => reqwest::Body::wrap_stream(Lent {
                slot: slot.clone(),
                held: None,
            }),
        }
    }

    /// Whether none of it has been sent, so sending it again is the same request.
    fn unsent(&self) -> bool {
        match self {
            Payload::Bytes(_) => true,
            Payload::Stream(slot) => slot.lock().is_ok_and(|s| s.is_some()),
        }
    }
}

impl std::fmt::Debug for Payload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Payload::Bytes(b) => write!(f, "Payload::Bytes({} bytes)", b.len()),
            Payload::Stream(_) => f.write_str("Payload::Stream"),
        }
    }
}

impl From<Bytes> for Payload {
    fn from(b: Bytes) -> Self {
        Payload::Bytes(b)
    }
}

impl From<Vec<u8>> for Payload {
    fn from(b: Vec<u8>) -> Self {
        Payload::Bytes(b.into())
    }
}

impl From<&'static str> for Payload {
    fn from(b: &'static str) -> Self {
        Payload::Bytes(Bytes::from_static(b.as_bytes()))
    }
}

/// A streamed body taken from its slot only when first read: hyper reads a body once the
/// connection is up, so a failed connect leaves it for the next attempt.
struct Lent {
    slot: Arc<Mutex<Option<BodyDataStream>>>,
    held: Option<BodyDataStream>,
}

impl futures_util::Stream for Lent {
    type Item = Result<Bytes, axum::Error>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.held.is_none() {
            self.held = self.slot.lock().ok().and_then(|mut s| s.take());
        }
        match self.held.as_mut() {
            Some(s) => std::pin::Pin::new(s).poll_next(cx),
            None => std::task::Poll::Ready(None),
        }
    }
}

/// Waits out a chunk that refuses connections while its lease holds, as one restarting does.
struct Patience {
    chunk: String,
    until: Option<Instant>,
    step: Duration,
    tried: bool,
}

impl Patience {
    fn new(r: &Router, to: &Dest<'_>) -> Self {
        let window = r.config().chunk_retry;
        Patience {
            chunk: to.chunk.to_owned(),
            // A fenced chunk ran nothing, so waiting out its renewal is safe even where a refused
            // connection should move on at once (a create can try another chunk).
            until: ((to.retry || to.resend_fenced) && !window.is_zero())
                .then(|| Instant::now() + window),
            step: FIRST_STEP,
            tried: false,
        }
    }

    /// After a refused connection: `again`, where the call may wait for the chunk; else it is
    /// only noted unreachable, so a create moves on to another chunk at once.
    async fn reconnect(&mut self, r: &Router, wait: bool) -> Option<String> {
        if wait {
            return self.again(r).await;
        }
        r.note_unreachable(&self.chunk);
        None
    }

    /// The chunk's address to try again, after a pause; `None` once the window or the lease ends.
    async fn again(&mut self, r: &Router) -> Option<String> {
        r.note_unreachable(&self.chunk);
        let until = self.until?;
        let next = async {
            if Instant::now() + self.step > until {
                return None;
            }
            tokio::time::sleep(self.step).await;
            self.step = (self.step * 2).min(MAX_STEP);
            // A chunk back from a restart may be at a new address, which its lease now names.
            r.refresh_now().await;
            r.chunk(&self.chunk)
                .filter(|c| c.live(chrono::Utc::now()))
                .map(|c| c.endpoint)
        }
        .await;
        match next {
            Some(endpoint) => {
                self.tried = true;
                Some(endpoint)
            }
            None => {
                r.count_retry(false);
                None
            }
        }
    }

    fn armed(&self) -> bool {
        self.until.is_some()
    }

    fn reached(&self, r: &Router) {
        r.note_reachable(&self.chunk);
        if self.tried {
            r.count_retry(true);
        }
    }
}

/// Sends a request to a chunk and streams its answer back. A connection the chunk refuses before
/// any of the request is sent is tried again while `to.retry` and the chunk's lease allow;
/// nothing that may have reached the chunk is ever sent twice.
pub async fn send(
    r: &Router,
    to: Dest<'_>,
    p: &Principal,
    method: Method,
    path_and_query: &str,
    headers: &HeaderMap,
    body: impl Into<Payload>,
) -> Result<Response, reqwest::Error> {
    let body = body.into();
    let mut patience = Patience::new(r, &to);
    let mut endpoint = to.endpoint.to_owned();
    let resp = loop {
        let req = request(
            r,
            &endpoint,
            &to,
            p,
            method.clone(),
            path_and_query,
            headers,
            &body,
        );
        match req.send().await {
            Ok(resp) => {
                // A restarted chunk refuses calls until its first renewal comes back, before any
                // handler reads them: a body kept whole can go again. The body is never read.
                let resend = fenced(resp.status(), resp.headers())
                    && to.resend_fenced
                    && matches!(body, Payload::Bytes(_));
                if resend && let Some(next) = patience.again(r).await {
                    endpoint = next;
                    continue;
                }
                if !resend {
                    patience.reached(r);
                }
                break resp;
            }
            Err(e) if e.is_connect() && body.unsent() => {
                match patience.reconnect(r, to.retry).await {
                    Some(next) => endpoint = next,
                    None => return Err(e),
                }
            }
            Err(e) => return Err(e),
        }
    };
    // The answer streams through unchanged, so its length holds too (for HEAD, a file's size).
    let mut builder = Response::builder().status(resp.status());
    for (k, v) in resp.headers() {
        if !HOP.contains(&k.as_str()) || k == axum::http::header::CONTENT_LENGTH {
            builder = builder.header(k, v);
        }
    }
    Ok(builder
        .body(Body::from_stream(resp.bytes_stream()))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response()))
}

/// Whether a chunk refused as fenced: up, its lease not renewed yet, so it ran nothing. Chunks
/// strip the header from what an agent's server answers.
fn fenced(status: StatusCode, headers: &HeaderMap) -> bool {
    status == StatusCode::SERVICE_UNAVAILABLE && headers.contains_key(cluster::FENCED)
}

/// The headers naming the agent a call is for.
fn agent_headers(to: &Dest<'_>) -> Vec<(&'static str, String)> {
    let Some((uid, epoch)) = to.agent else {
        return Vec::new();
    };
    let mut out = vec![(cluster::AGENT_EPOCH, epoch.to_string())];
    if !uid.is_empty() {
        out.push((cluster::AGENT_UID, uid.to_owned()));
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn request(
    r: &Router,
    endpoint: &str,
    to: &Dest<'_>,
    p: &Principal,
    method: Method,
    path_and_query: &str,
    headers: &HeaderMap,
    body: &Payload,
) -> reqwest::RequestBuilder {
    let mut req = r
        .http()
        .request(method, format!("http://{endpoint}{path_and_query}"));
    for (k, v) in headers {
        let k = k.as_str();
        if !HOP.contains(&k) && !k.starts_with("x-basera-") {
            req = req.header(k, v);
        }
    }
    // The host the caller reached, for answers that point back at it.
    if !headers.contains_key("x-forwarded-host")
        && let Some(h) = headers.get(axum::http::header::HOST)
    {
        req = req.header("x-forwarded-host", h);
    }
    // A streamed body is the client's own, so its length still holds and goes along: a server
    // behind a port may read by it and nothing else. A buffered one gets its length from reqwest.
    if matches!(body, Payload::Stream(_))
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
    for (k, v) in agent_headers(to) {
        req = req.header(k, v);
    }
    if let Some(g) = to.grant {
        req = req.header(cluster::UPLOAD_GRANT, g);
    }
    req.body(body.body())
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
    let mut patience = Patience::new(r, &to);
    let mut endpoint = to.endpoint.to_owned();
    let mut resp = loop {
        let failed =
            match tokio::time::timeout(CONNECT_TIMEOUT, tokio::net::TcpStream::connect(&endpoint))
                .await
            {
                Ok(Ok(s)) => {
                    let _ = s.set_nodelay(true);
                    let (mut sender, conn) =
                        match hyper::client::conn::http1::handshake(TokioIo::new(s)).await {
                            Ok(x) => x,
                            Err(e) => return unavailable(format!("chunk {endpoint}: {e}")),
                        };
                    tokio::spawn(async move {
                        let _ = conn.with_upgrades().await;
                    });
                    let mut out = hyper::Request::builder()
                        .method(req.method().clone())
                        .uri(&pq)
                        .header(header::HOST, &endpoint);
                    for (k, v) in req.headers() {
                        let k = k.as_str();
                        if !UPGRADE_HOP.contains(&k) && !k.starts_with("x-basera-") {
                            out = out.header(k, v);
                        }
                    }
                    if !req.headers().contains_key("x-forwarded-host")
                        && let Some(h) = req.headers().get(header::HOST)
                    {
                        out = out.header("x-forwarded-host", h);
                    }
                    out = out
                        .header(cluster::SECRET, r.secret_for(to.pool))
                        .header(cluster::TENANT, &p.tenant)
                        .header(cluster::NAME, &p.name);
                    if p.platform_admin {
                        out = out.header(cluster::ADMIN, "true");
                    }
                    for (k, v) in agent_headers(&to) {
                        out = out.header(k, v);
                    }
                    let Ok(out) = out.body(http_body_util::Empty::<bytes::Bytes>::new()) else {
                        return StatusCode::BAD_REQUEST.into_response();
                    };
                    let resp = match sender.send_request(out).await {
                        Ok(r) => r,
                        Err(e) => return unavailable(format!("chunk {endpoint}: {e}")),
                    };
                    // The upgrade has no body, so a fenced chunk's refusal can be sent again.
                    if !(fenced(resp.status(), resp.headers())
                        && to.resend_fenced
                        && patience.armed())
                    {
                        patience.reached(r);
                        break resp;
                    }
                    "the chunk's lease is not renewed yet".to_owned()
                }
                Ok(Err(e)) => e.to_string(),
                Err(_) => "connect timed out".to_owned(),
            };
        match patience.again(r).await {
            Some(next) => endpoint = next,
            None => return unavailable(format!("chunk {endpoint}: {failed}")),
        }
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
    let cut = r.cut().clone();
    r.splices().spawn(async move {
        if let (Ok(c), Ok(k)) = (client_side.await, chunk_side.await) {
            let mut c = TokioIo::new(c);
            let mut k = TokioIo::new(k);
            // Dropping both ends closes them, once a stopping router's time is up.
            tokio::select! {
                _ = tokio::io::copy_bidirectional(&mut c, &mut k) => {}
                _ = cut.cancelled() => {}
            }
        }
    });
    answer
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}
