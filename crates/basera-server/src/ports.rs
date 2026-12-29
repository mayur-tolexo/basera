//! Preview ports (ADR-048): servers an agent runs, reached from outside at `<slug>.<preview
//! domain>` or by path. Exposed ports live in `spec.ports`, so they travel with the agent through
//! suspends, restores and moves. The proxy opens one connection per request through the
//! runtime's ports socket and streams both ways, WebSocket upgrades included.

use crate::Principal;
use crate::agents::tools::platform_err;
use crate::agents::{AgentManager, Live, OwnedBusy};
use crate::error::ApiErr;
use crate::handlers::blocking;
use crate::streams::Target;
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use basera_api::{GROUP, PortSpec};
use basera_platform::PlatformError;
use basera_store::Key;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Instant;

/// Fills in missing slugs and checks `spec.ports` before an agent is written.
pub fn normalize_spec(tenant: &str, name: &str, spec: &mut Value) -> Result<(), ApiErr> {
    let Some(raw) = spec.get("ports") else {
        return Ok(());
    };
    let mut ports: Vec<PortSpec> = serde_json::from_value(raw.clone())
        .map_err(|e| ApiErr::invalid("invalid spec.ports", vec![e.to_string()]))?;
    basera_api::ports::normalize(tenant, name, &mut ports)
        .map_err(|e| ApiErr::invalid("invalid spec.ports", e))?;
    spec["ports"] = serde_json::to_value(ports).map_err(ApiErr::internal)?;
    Ok(())
}

fn describe(mgr: &AgentManager, p: &PortSpec) -> Value {
    let mut v = json!({"port": p.port, "slug": p.slug, "public": p.public});
    if let (Some(domain), Some(slug)) = (mgr.preview_domain(), &p.slug) {
        v["url"] = json!(format!("https://{slug}.{domain}"));
    }
    v
}

fn ports_of(spec: &Value) -> Result<Vec<PortSpec>, ApiErr> {
    match spec.get("ports") {
        Some(p) => serde_json::from_value(p.clone()).map_err(ApiErr::internal),
        None => Ok(vec![]),
    }
}

/// `GET .../ports`: the agent's exposed ports.
pub async fn list(t: Target) -> Result<Response, ApiErr> {
    let obj = agent(&t).await?;
    let items: Vec<Value> = ports_of(&obj.spec)?
        .iter()
        .map(|p| describe(&t.mgr, p))
        .collect();
    Ok(axum::Json(json!({ "items": items })).into_response())
}

async fn agent(t: &Target) -> Result<basera_api::Object, ApiErr> {
    let (store, tenant, name) = (t.mgr.store().clone(), t.tenant.clone(), t.agent.clone());
    blocking(move || {
        store
            .get(agent_key(&tenant, &name))?
            .ok_or_else(|| ApiErr::not_found(format!("agent {name} not found")))
    })
    .await
}

fn agent_key<'a>(tenant: &'a str, name: &'a str) -> Key<'a> {
    Key {
        tenant,
        group: GROUP,
        kind: crate::agents::AGENT,
        name,
    }
}

/// The journal entries an agent write makes for its ports: `port_exposed` for each port added
/// or changed, `port_revoked` for each one gone.
pub fn changes(old: &Value, new: &Value) -> Vec<(&'static str, Value)> {
    let (old, new) = (
        ports_of(old).unwrap_or_default(),
        ports_of(new).unwrap_or_default(),
    );
    let mut out = vec![];
    for p in new.iter().filter(|p| !old.contains(p)) {
        out.push((
            "port_exposed",
            json!({"port": p.port, "slug": p.slug, "public": p.public}),
        ));
    }
    for p in old.iter().filter(|p| !new.iter().any(|n| n.port == p.port)) {
        out.push(("port_revoked", json!({"port": p.port, "slug": p.slug})));
    }
    out
}

/// What reads of an agent show in `status.ports`: each exposed port with its slug and, when this
/// node has a preview domain, its URL.
pub fn status(mgr: &AgentManager, spec: &Value) -> Option<Value> {
    let ports = ports_of(spec).ok().filter(|p| !p.is_empty())?;
    Some(json!(
        ports.iter().map(|p| describe(mgr, p)).collect::<Vec<_>>()
    ))
}

// ---- the proxy ----

/// Hop-by-hop headers (RFC 9110 7.6.1), never passed on. An upgrade keeps `connection` and
/// `upgrade`, which are the request.
const HOP: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// An agent's server can't speak for Basera: a router acts on `x-basera-*` headers (one says a
/// refused request may be sent again).
fn strip_ours(h: &mut axum::http::HeaderMap) {
    let ours: Vec<_> = h
        .keys()
        .filter(|k| k.as_str().starts_with("x-basera-"))
        .cloned()
        .collect();
    for k in ours {
        h.remove(k);
    }
}

/// Set by a router for a public port, whose own `Authorization` routers never forward.
pub const FORWARDED_AUTHORIZATION: &str = "x-forwarded-authorization";

fn is_upgrade(h: &HeaderMap) -> bool {
    h.get(header::UPGRADE).is_some()
        && h.get(header::CONNECTION)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.to_ascii_lowercase().contains("upgrade"))
}

/// The raw path after the first `n` segments, query included: what the agent's server sees.
pub fn rest_of(req: &Request, n: usize) -> String {
    let path = req.uri().path();
    let rest = path
        .splitn(n + 2, '/')
        .nth(n + 1)
        .map(|r| format!("/{r}"))
        .unwrap_or_else(|| "/".into());
    match req.uri().query() {
        Some(q) => format!("{rest}?{q}"),
        None => rest,
    }
}

pub(crate) fn port_err(port: u16, e: PlatformError) -> ApiErr {
    match e {
        PlatformError::Refused(_) => ApiErr::new(
            StatusCode::BAD_GATEWAY,
            "port_closed",
            format!("nothing listens on port {port} in the agent"),
        ),
        PlatformError::Timeout(m) => ApiErr::new(StatusCode::GATEWAY_TIMEOUT, "port_timeout", m),
        e @ PlatformError::Unsupported { .. } => platform_err(e),
        other => ApiErr::new(
            StatusCode::BAD_GATEWAY,
            "port_unreachable",
            other.to_string(),
        ),
    }
}

/// Sends `req` to `port` inside the agent as `path_and_query`, waking the agent first. The port
/// must be exposed; an unexposed one doesn't exist as far as callers can tell.
pub async fn proxy(
    t: Target,
    port: u16,
    req: Request,
    path_and_query: &str,
) -> Result<Response, ApiErr> {
    let path = path_and_query.split('?').next().unwrap_or("/");
    if basera_api::ports::climbs(path) {
        return Err(ApiErr::new(
            StatusCode::BAD_REQUEST,
            "invalid_path",
            "the path may not climb with `..`",
        ));
    }
    let obj = agent(&t).await?;
    let spec = ports_of(&obj.spec)?
        .into_iter()
        .find(|p| p.port == port)
        .ok_or_else(|| ApiErr::not_found(format!("port {port} is not exposed")))?;
    relay(t, port, req, path_and_query, spec.public).await
}

/// Relays `req` to `port` on the agent's loopback as `path_and_query`, upgrades included. A
/// `public` port's server gets the caller's own `Authorization`; nothing else of Basera's goes in.
pub(crate) async fn relay(
    t: Target,
    port: u16,
    mut req: Request,
    path_and_query: &str,
    public: bool,
) -> Result<Response, ApiErr> {
    let path = path_and_query.split('?').next().unwrap_or("/");
    let live = t.mgr.live(&t.tenant, &t.agent).await?;
    if !live.runtime.capabilities().ports {
        return Err(port_err(
            port,
            PlatformError::Unsupported {
                what: "ports",
                platform: "this runtime",
                hint: "call the server from inside with exec",
            },
        ));
    }
    let stream = live
        .runtime
        .connect_port(&live.worker, port)
        .await
        .map_err(|e| port_err(port, e))?;
    t.mgr
        .journal_queued(
            &live,
            "port_opened",
            &t.principal,
            json!({"port": port, "path": path}),
        )
        .await;
    let conn = Conn {
        mgr: t.mgr.clone(),
        principal: t.principal.clone(),
        port,
        opened: Instant::now(),
        busy: Some(live.busy_owned()),
        live,
    };

    let upgrade = is_upgrade(req.headers());
    let client_side = upgrade.then(|| hyper::upgrade::on(&mut req));
    let mut out = hyper::Request::builder()
        .method(req.method().clone())
        .uri(path_and_query);
    let headers = req.headers();
    for (k, v) in headers {
        let k = k.as_str();
        // Cluster credentials stay out of the sandbox, as does a Basera token.
        let drop = k == "host"
            || k.starts_with("x-basera-")
            || k == FORWARDED_AUTHORIZATION
            || (k == "authorization" && (!public || basera_api::ports::basera_token(v.as_bytes())))
            || (HOP.contains(&k) && !(upgrade && (k == "connection" || k == "upgrade")));
        if !drop {
            out = out.header(k, v);
        }
    }
    if public
        && let Some(a) = headers.get(FORWARDED_AUTHORIZATION)
        && !basera_api::ports::basera_token(a.as_bytes())
    {
        out = out.header(header::AUTHORIZATION, a);
    }
    // Development servers often accept only local host names; the caller's host goes along.
    out = out.header(header::HOST, format!("localhost:{port}"));
    if !headers.contains_key("x-forwarded-host")
        && let Some(h) = headers.get(header::HOST)
    {
        out = out.header("x-forwarded-host", h);
    }
    let out = out
        .body(req.into_body())
        .map_err(|e| ApiErr::bad_request(e.to_string()))?;

    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
            .await
            .map_err(|e| bad_gateway(port, e))?;
    tokio::spawn(async move {
        let _ = connection.with_upgrades().await;
    });
    let mut resp = sender
        .send_request(out)
        .await
        .map_err(|e| bad_gateway(port, e))?;
    if resp.status() == StatusCode::SWITCHING_PROTOCOLS
        && let Some(client_side) = client_side
    {
        let agent_side = hyper::upgrade::on(&mut resp);
        tokio::spawn(async move {
            let mut conn = conn;
            if let (Ok(c), Ok(a)) = (client_side.await, agent_side.await) {
                // Upgraded, it is a stream like a tunnel: only its bytes keep the agent active.
                drop(conn.busy.take());
                let (cr, cw) = tokio::io::split(hyper_util::rt::TokioIo::new(c));
                let (ar, aw) = tokio::io::split(hyper_util::rt::TokioIo::new(a));
                let _ = tokio::try_join!(
                    pump(cr, aw, &conn.live, Some(&conn.mgr)),
                    pump(ar, cw, &conn.live, None),
                );
            }
            drop(conn);
        });
        let (mut parts, _) = resp.into_parts();
        strip_ours(&mut parts.headers);
        return Ok(Response::from_parts(parts, Body::empty()));
    }
    let (mut parts, body) = resp.into_parts();
    for h in HOP {
        parts.headers.remove(*h);
    }
    strip_ours(&mut parts.headers);
    Ok(Response::from_parts(
        parts,
        Body::new(Guarded {
            inner: body,
            _conn: conn,
        }),
    ))
}

/// Copies `from` into `to` until `from` ends, then half-closes `to`. Bytes into the agent (with
/// `mgr`) thaw it if it was frozen; bytes out of it mark it active.
async fn pump(
    mut from: impl tokio::io::AsyncRead + Unpin,
    mut to: impl tokio::io::AsyncWrite + Unpin,
    live: &Arc<Live>,
    mgr: Option<&Arc<AgentManager>>,
) -> std::io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut buf = vec![0u8; 16 << 10];
    loop {
        let n = from.read(&mut buf).await?;
        match mgr {
            Some(m) => m.stream_input(live),
            None => live.active(),
        }
        if n == 0 {
            return to.shutdown().await;
        }
        to.write_all(&buf[..n]).await?;
        to.flush().await?;
    }
}

fn bad_gateway(port: u16, e: hyper::Error) -> ApiErr {
    ApiErr::new(
        StatusCode::BAD_GATEWAY,
        "bad_gateway",
        format!("port {port} did not answer HTTP: {e}"),
    )
}

/// One proxied connection: keeps the agent from being parked until its response body ends or it
/// is upgraded, and journals its end.
struct Conn {
    mgr: Arc<AgentManager>,
    live: Arc<Live>,
    principal: String,
    port: u16,
    opened: Instant,
    busy: Option<OwnedBusy>,
}

impl Drop for Conn {
    fn drop(&mut self) {
        let (mgr, live, principal) = (self.mgr.clone(), self.live.clone(), self.principal.clone());
        let payload = json!({"port": self.port, "ms": self.opened.elapsed().as_millis() as u64});
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move {
                mgr.journal_queued(&live, "port_closed", &principal, payload)
                    .await;
            });
        }
    }
}

/// The agent's response body, holding its connection until the body ends.
struct Guarded {
    inner: hyper::body::Incoming,
    _conn: Conn,
}

impl axum::body::HttpBody for Guarded {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, Self::Error>>> {
        std::pin::Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

// ---- slug hosts ----

/// Who may reach a slug that isn't public, on one listener.
#[derive(Debug, Clone)]
pub enum Callers {
    /// The local socket: its fixed principal.
    Local(Principal),
    /// A network listener: bearer tokens.
    Tokens,
}

#[derive(Clone)]
pub struct Hosts {
    pub mgr: Arc<AgentManager>,
    pub callers: Callers,
}

impl std::fmt::Debug for Hosts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hosts")
            .field("callers", &self.callers)
            .finish()
    }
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
    let slug = match (h.mgr.preview_domain(), host) {
        (Some(domain), Some(host)) => basera_api::ports::slug_of(host, domain),
        _ => None,
    };
    let Some(slug) = slug else {
        return next.run(req).await;
    };
    serve_slug(&h, &slug, req)
        .await
        .unwrap_or_else(IntoResponse::into_response)
}

async fn serve_slug(h: &Hosts, slug: &str, req: Request) -> Result<Response, ApiErr> {
    let unknown = || ApiErr::not_found(format!("no port is exposed as {slug}"));
    let store = h.mgr.store().clone();
    let s = slug.to_owned();
    let route = blocking(move || Ok(store.port(&s)?))
        .await?
        .ok_or_else(unknown)?;
    let tenant_ok = |t: Option<&str>| t == Some(route.tenant.as_str());
    let principal = match &h.callers {
        _ if route.public => "public".to_owned(),
        Callers::Local(p) if tenant_ok(p.tenant.as_ref().map(|t| t.as_str())) => p.name.clone(),
        Callers::Local(_) => return Err(unknown()),
        Callers::Tokens => {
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
                .map(str::to_owned)
                .ok_or_else(|| {
                    ApiErr::new(
                        StatusCode::UNAUTHORIZED,
                        "unauthenticated",
                        "missing bearer token",
                    )
                })?;
            let store = h.mgr.store().clone();
            let p = blocking(move || {
                crate::auth::verify(&store, &token)
                    .map_err(|why| ApiErr::new(StatusCode::UNAUTHORIZED, "unauthenticated", why))
            })
            .await?;
            // Another tenant's slug doesn't exist for this caller.
            if !tenant_ok(p.tenant.as_ref().map(|t| t.as_str())) {
                return Err(unknown());
            }
            p.name
        }
    };
    let pq = rest_of(&req, 0);
    let t = Target {
        mgr: h.mgr.clone(),
        tenant: route.tenant,
        agent: route.name,
        principal,
    };
    proxy(t, route.port, req, &pq).await
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn an_agents_server_cant_send_basera_headers() {
        let mut h = axum::http::HeaderMap::new();
        h.insert("x-basera-fenced", "true".parse().unwrap());
        h.insert("x-basera-agent-uid", "u".parse().unwrap());
        h.insert("content-type", "text/plain".parse().unwrap());
        strip_ours(&mut h);
        assert_eq!(h.len(), 1);
        assert!(h.contains_key("content-type"));
    }

    #[test]
    fn the_rest_of_a_path_keeps_its_encoding_and_query() {
        let req = |uri: &str| Request::builder().uri(uri).body(Body::empty()).unwrap();
        assert_eq!(
            rest_of(&req("/v1/ports/8000/a%20b/c?x=1"), 3),
            "/a%20b/c?x=1"
        );
        assert_eq!(rest_of(&req("/v1/ports/8000"), 3), "/");
        assert_eq!(rest_of(&req("/v1/ports/8000?q"), 3), "/?q");
        assert_eq!(rest_of(&req("/v1/ports/8000/"), 3), "/");
        assert_eq!(rest_of(&req("/x/y"), 0), "/x/y");
    }
}
