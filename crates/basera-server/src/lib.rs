//! The generic resource API (RFC-0001, "API"). Every kind, built-in or defined by a
//! `ResourceDefinition`, goes through the same handlers, store and journal.

pub mod agents;
pub mod auth;
mod cluster_api;
pub mod cluster_auth;
mod devtools;
mod error;
pub mod export;
pub mod gateway;
mod handlers;
mod handoff;
pub mod metrics;
mod ports;
mod principal;
mod recording_api;
mod registry;
mod rfb;
mod streams;
mod watch;

use axum::Router;
use axum::routing::get;
use basera_store::Store;
use std::sync::Arc;

pub use error::ApiErr;
pub use principal::Principal;
pub use registry::Registry;

#[derive(Debug, Clone)]
pub struct AppState {
    pub store: Arc<Store>,
    pub registry: Arc<Registry>,
    /// Serialises definition changes against object writes (see `handlers::put_one`).
    pub defs: Arc<tokio::sync::RwLock<()>>,
    /// Runs agents' sandboxes; `None` in a daemon that serves only the resource API.
    pub agents: Option<Arc<agents::AgentManager>>,
    /// Accepts callers named by a cluster router; `None` outside cluster mode.
    pub cluster: Option<cluster_auth::ClusterTrust>,
}

/// Holds the definitions lock for the rest of a handler.
#[allow(dead_code)]
pub(crate) enum DefsGuard {
    Shared(tokio::sync::OwnedRwLockReadGuard<()>),
    Exclusive(tokio::sync::OwnedRwLockWriteGuard<()>),
}

/// Largest accepted request body. Specs are configuration, not data.
pub const MAX_BODY: usize = 1 << 20;

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("load resource definitions: {0}")]
    Load(String),
}

/// Routes for the resource API. `principal` is every caller's identity until M5 adds
/// authentication; the daemon serves these only on its owner-only Unix socket.
pub fn routes(store: Arc<Store>, principal: Principal) -> Result<Router, ServerError> {
    routes_with_agents(store, principal, None)
}

/// Routes plus the agent tools, served by `agents`, all as `principal`: the local socket.
pub fn routes_with_agents(
    store: Arc<Store>,
    principal: Principal,
    agents: Option<Arc<agents::AgentManager>>,
) -> Result<Router, ServerError> {
    let (router, state) = api(store, agents)?;
    let hosts = state.agents.clone().map(|mgr| ports::Hosts {
        mgr,
        callers: ports::Callers::Local(principal.clone()),
    });
    Ok(with_hosts(
        router.layer(axum::Extension(principal)).with_state(state),
        hosts,
    ))
}

/// Serves `<slug>.<preview domain>` and handoff pages in front of `router`, whose token
/// checks they don't take, when the daemon runs agents; and remembers each request's URL for
/// the links it hands out.
fn with_hosts(router: Router, hosts: Option<ports::Hosts>) -> Router {
    let mgr = hosts.as_ref().map(|h| h.mgr.clone());
    let router = router
        .layer(axum::middleware::from_fn_with_state(mgr, handoff::by_path))
        .layer(axum::middleware::from_fn(request_base));
    match hosts {
        Some(h) => router.layer(axum::middleware::from_fn_with_state(h, ports::by_host)),
        None => router,
    }
}

async fn request_base(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let base = agents::control::base_of(req.headers());
    agents::control::REQUEST_BASE
        .scope(base, next.run(req))
        .await
}

/// The same routes for a network listener: every request must carry a bearer token, which
/// decides its principal (see `auth`).
pub fn routes_remote(
    store: Arc<Store>,
    agents: Option<Arc<agents::AgentManager>>,
    cluster: Option<cluster_auth::ClusterTrust>,
) -> Result<Router, ServerError> {
    let (router, mut state) = api(store, agents)?;
    state.cluster = cluster;
    let hosts = state.agents.clone().map(|mgr| ports::Hosts {
        mgr,
        callers: ports::Callers::Tokens,
    });
    Ok(with_hosts(
        router
            .layer(axum::middleware::from_fn_with_state(
                state.clone(),
                handlers::same_agent,
            ))
            .layer(axum::middleware::from_fn_with_state(
                state.clone(),
                auth::bearer,
            ))
            .with_state(state),
        hosts,
    ))
}

fn api(
    store: Arc<Store>,
    agents: Option<Arc<agents::AgentManager>>,
) -> Result<(Router<AppState>, AppState), ServerError> {
    let registry = Arc::new(Registry::load(&store).map_err(ServerError::Load)?);
    let state = AppState {
        store,
        registry,
        defs: Arc::default(),
        agents,
        cluster: None,
    };
    let router = Router::new()
        .route("/apis", get(handlers::discovery))
        .route("/apis/{group}/{version}/{plural}", get(handlers::list))
        .route(
            "/apis/{group}/{version}/{plural}/{name}",
            get(handlers::get_one)
                .put(handlers::put_one)
                .delete(handlers::delete_one),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/status",
            axum::routing::put(handlers::put_status),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/events",
            get(handlers::events),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/tools",
            get(handlers::list_tools),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/stats",
            get(handlers::stats),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/snapshots",
            get(handlers::list_snapshots).post(handlers::create_snapshot),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/snapshots/{snapshot}",
            axum::routing::delete(handlers::delete_snapshot),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/rollback",
            axum::routing::post(handlers::rollback),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/forks",
            axum::routing::post(handlers::forks),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/tools/{tool}",
            axum::routing::post(handlers::call_tool),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/exec",
            axum::routing::post(handlers::stream_exec),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/interpreter/run",
            axum::routing::post(handlers::stream_interpreter),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/interpreters",
            get(handlers::interpreters_list).post(handlers::interpreter_create),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/interpreters/{context}",
            axum::routing::delete(handlers::interpreter_delete),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/interpreters/{context}/restart",
            axum::routing::post(handlers::interpreter_restart),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/processes/logs",
            axum::routing::post(handlers::stream_logs),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/files/raw",
            get(handlers::stream_raw_read)
                .head(handlers::stream_raw_head)
                .put(handlers::stream_raw_write),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/files/watch",
            axum::routing::post(handlers::stream_watch),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/attach",
            get(handlers::stream_attach),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/display",
            get(handlers::display_status),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/display/screenshot",
            get(handlers::display_screenshot),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/display/windows",
            get(handlers::display_windows),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/display/a11y",
            get(handlers::display_a11y),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/display/text",
            get(handlers::display_text),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/display/marks",
            get(handlers::display_marks),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/display/actions",
            axum::routing::post(handlers::display_actions),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/display/vnc",
            get(handlers::display_vnc),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/display/control/wait",
            get(handlers::wait_display_control),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/display/control",
            get(handlers::display_control).post(handlers::set_display_control),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/devtools/{*rest}",
            axum::routing::any(devtools::devtools),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/recording",
            get(recording_api::steps),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/recording/frames/{frame}",
            get(recording_api::frame),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/recording/export",
            get(recording_api::export),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/ports",
            get(handlers::ports_list),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/ports/{port}/connect",
            get(handlers::port_connect),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/ports/{port}/proxy",
            axum::routing::any(handlers::port_proxy),
        )
        // A wildcard never matches an empty rest, so `proxy/` is a route of its own.
        .route(
            "/apis/{group}/{version}/{plural}/{name}/ports/{port}/proxy/",
            axum::routing::any(handlers::port_proxy),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/ports/{port}/proxy/{*rest}",
            axum::routing::any(handlers::port_proxy),
        )
        .route("/audit", get(export::audit))
        .route("/tokens", get(auth::list).post(auth::create))
        .route("/tokens/{id}", axum::routing::delete(auth::revoke))
        .route(
            "/snapshots/restore",
            axum::routing::post(handlers::restore_snapshots),
        )
        .route("/metrics", get(serve_metrics))
        .route("/capacity", get(serve_capacity))
        .route(
            "/cluster/v1/agents/{name}/restore",
            axum::routing::post(cluster_api::restore),
        )
        .route(
            "/cluster/v1/agents/{name}/snapshots",
            axum::routing::post(cluster_api::snapshot),
        )
        .route(
            "/cluster/v1/agents/{name}/rollback",
            axum::routing::post(cluster_api::rollback),
        )
        .layer(axum::middleware::from_fn(on_behalf))
        .layer(axum::middleware::from_fn(count_requests))
        .layer(axum::middleware::from_fn(json_too_large))
        .layer(axum::extract::DefaultBodyLimit::max(MAX_BODY));
    Ok((router, state))
}

#[cfg(test)]
mod agents_tests;
#[cfg(test)]
mod tests;

/// A platform admin acting for an end user names them in `X-Basera-Principal`, a name or JSON
/// `{id, kind, extra}`; the journal then records that. Cluster callers already carry the
/// principal their router accepted.
async fn on_behalf(
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let named = req
        .headers()
        .get(basera_core::audit::PRINCIPAL_HEADER)
        .map(|v| {
            v.to_str()
                .ok()
                .and_then(basera_core::audit::Principal::from_header)
        });
    let Some(named) = named else {
        return next.run(req).await;
    };
    let Some(p) = req.extensions_mut().get_mut::<Principal>() else {
        return next.run(req).await;
    };
    if p.cluster {
        return next.run(req).await;
    }
    if !p.platform_admin {
        return ApiErr::forbidden(
            "principal_not_allowed",
            "only a platform admin may name the principal it acts for",
        )
        .into_response();
    }
    match named {
        Some(named) => p.name = named.encode(),
        None => {
            return ApiErr::bad_request(format!(
                "{} must be a name of 1 to {} printable characters, or JSON {{id, kind, extra}} \
                 with at most {} extra details",
                basera_core::audit::PRINCIPAL_HEADER,
                basera_core::audit::MAX_ID,
                basera_core::audit::MAX_EXTRA,
            ))
            .into_response();
        }
    }
    next.run(req).await
}

/// Request counts and latency, labelled by the matched route template so agent names never
/// become label values.
/// Axum refuses an oversized body in plain text; answer in the API's JSON. A port's own
/// answers pass through untouched.
async fn json_too_large(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let proxied = req
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .is_some_and(|p| p.as_str().contains("/ports/{port}/proxy"));
    let resp = next.run(req).await;
    let plain = resp
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .is_some_and(|v| v.as_bytes().starts_with(b"text/plain"));
    if proxied || resp.status() != axum::http::StatusCode::PAYLOAD_TOO_LARGE || !plain {
        return resp;
    }
    ApiErr::new(
        axum::http::StatusCode::PAYLOAD_TOO_LARGE,
        "too_large",
        format!("request bodies are capped at {} MiB", MAX_BODY >> 20),
    )
    .into_response()
}

async fn count_requests(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let method = req.method().to_string();
    let route = req
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .map(|p| p.as_str().to_owned())
        .unwrap_or_else(|| "unmatched".into());
    let started = std::time::Instant::now();
    let resp = next.run(req).await;
    let m = metrics::get();
    m.http_requests
        .get_or_create(&metrics::HttpLabels {
            method,
            route: route.clone(),
            status: resp.status().as_u16(),
        })
        .inc();
    m.http_duration
        .get_or_create(&metrics::RuntimeLabel { runtime: route })
        .observe(started.elapsed().as_secs_f64());
    resp
}

/// `GET /metrics`: Prometheus text format. Agent counts are taken at scrape time.
/// This node's name for the capacity report: `BASERA_NODE_NAME` (the downward API's
/// `spec.nodeName` in Kubernetes), else the host name.
fn node_name() -> String {
    std::env::var("BASERA_NODE_NAME")
        .ok()
        .filter(|n| !n.is_empty())
        .or_else(|| {
            std::fs::read_to_string("/etc/hostname")
                .ok()
                .map(|h| h.trim().to_owned())
        })
        .unwrap_or_default()
}

/// `GET /capacity`: what this node may hand out and what its running agents hold, for a
/// router placing agents across nodes.
async fn serve_capacity(
    axum::extract::State(s): axum::extract::State<AppState>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    match &s.agents {
        Some(m) => axum::Json(m.capacity(&node_name())).into_response(),
        None => axum::http::StatusCode::NOT_FOUND.into_response(),
    }
}

async fn serve_metrics(
    axum::extract::State(s): axum::extract::State<AppState>,
    caller: Option<axum::Extension<Principal>>,
) -> axum::response::Response {
    let m = metrics::get();
    let store = s.store.clone();
    if let Ok(Ok(agents)) =
        tokio::task::spawn_blocking(move || store.list_kind(basera_api::GROUP, "Agent")).await
    {
        m.agents.clear();
        for a in agents {
            let phase = a.status["phase"].as_str().unwrap_or("Created").to_owned();
            m.agents
                .get_or_create(&metrics::PhaseLabels { phase })
                .inc();
        }
    }
    if let Some(mgr) = &s.agents {
        // Sets the disk gauges.
        let _ = mgr.disk_report();
        m.live_agents.clear();
        for (runtime, n) in mgr.live_by_runtime() {
            m.live_agents
                .get_or_create(&metrics::RuntimeLabel { runtime })
                .set(n as i64);
        }
        m.accelerators.clear();
        for c in mgr.accelerator_status() {
            for (state, n) in [
                ("free", c.free),
                ("used", c.used),
                ("unavailable", c.unavailable),
            ] {
                m.accelerators
                    .get_or_create(&metrics::AcceleratorLabels {
                        class: c.class.clone(),
                        state: state.into(),
                    })
                    .set(n as i64);
            }
        }
    }
    axum::response::Response::builder()
        .header(
            "content-type",
            "application/openmetrics-text; version=1.0.0; charset=utf-8",
        )
        .body(axum::body::Body::from(match caller {
            Some(axum::Extension(p)) if !p.platform_admin => own_agent_series(m.encode(), &p),
            _ => m.encode(),
        }))
        .unwrap_or_default()
}

/// The text a tenant may read: per-agent series name agents, so only its own are kept.
fn own_agent_series(text: String, p: &Principal) -> String {
    let own = p
        .tenant
        .as_ref()
        .map(|t| format!("tenant=\"{}\"", t.as_str()));
    text.lines()
        .filter(|l| {
            !l.starts_with("basera_agent_")
                || !l.contains("tenant=")
                || own.as_ref().is_some_and(|o| l.contains(o.as_str()))
        })
        .flat_map(|l| [l, "\n"])
        .collect()
}

/// A router with only `GET /metrics`, for a TCP listener Prometheus can scrape. It exposes no
/// API, so it needs no authentication; its per-agent series name tenants and agents unless
/// `metrics.agent_series` is off, so bind it where only the scraper reaches it.
pub fn metrics_router(
    store: Arc<Store>,
    agents: Option<Arc<agents::AgentManager>>,
) -> Result<Router, ServerError> {
    let registry = Arc::new(Registry::load(&store).map_err(ServerError::Load)?);
    let state = AppState {
        store,
        registry,
        defs: Arc::default(),
        agents,
        cluster: None,
    };
    Ok(Router::new()
        .route("/metrics", get(serve_metrics))
        .with_state(state))
}
