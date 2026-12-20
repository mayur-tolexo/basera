//! `/handoffs/{tenant}/{agent}/{secret}`: the page a person uses to take an agent's display
//! during a handoff, its live view, and Done. The secret in the path is the only credential, so
//! these routes sit in front of the API's token check.

use crate::agents::AgentManager;
use crate::agents::control::{self, HANDOFF_PERSON};
use crate::error::ApiErr;
use axum::body::Body;
use axum::extract::{FromRequestParts, Request, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use basera_api::display::HANDOFF_PREFIX;
use std::sync::Arc;

static ASSETS: include_dir::Dir<'static> = include_dir::include_dir!("$CARGO_MANIFEST_DIR/assets");
const PAGE: &str = include_str!("../assets/handoff/page.html");

/// Middleware: `/handoffs/...` is served here; everything else goes on to the API.
pub async fn by_path(
    State(mgr): State<Option<Arc<AgentManager>>>,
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
    let Some(mgr) = mgr else {
        return control::gone().into_response();
    };
    match serve(mgr, &rest, req).await {
        Ok(r) => r,
        Err(e) => e.into_response(),
    }
}

async fn serve(mgr: Arc<AgentManager>, rest: &str, req: Request) -> Result<Response, ApiErr> {
    if let Some(file) = rest.strip_prefix("_assets/") {
        return asset(file);
    }
    let parts: Vec<&str> = rest.split('/').collect();
    let (tenant, agent, secret, what) = match parts[..] {
        [t, a, s] => (t, a, s, ""),
        [t, a, s, w] => (t, a, s, w),
        _ => return Err(control::gone()),
    };
    if [tenant, agent, secret]
        .iter()
        .any(|p| p.is_empty() || p.len() > 256)
    {
        return Err(control::gone());
    }
    // Checked against the record on disk before anything wakes.
    let uid = mgr
        .uid_of(tenant, agent)
        .await
        .map_err(|_| control::gone())?;
    if !control::admits(&mgr, tenant, &uid, secret) {
        return Err(control::gone());
    }
    let target = crate::streams::Target {
        mgr: mgr.clone(),
        tenant: tenant.to_owned(),
        agent: agent.to_owned(),
        principal: HANDOFF_PERSON.to_owned(),
    };
    match (req.method().clone(), what) {
        (Method::GET, "") => Ok(page()),
        // Read without waking, so a page left open doesn't keep the agent up.
        (Method::GET, "info") => {
            let c = match mgr.running_live(tenant, agent) {
                Some(live) => control::current(&mgr, &live).await,
                None => control::sleeping(&mgr, tenant, &uid),
            };
            Ok(axum::Json(serde_json::json!({
                "agent": agent,
                "holder": c.holder,
                "message": c.message,
                "until": c.until,
            }))
            .into_response())
        }
        (Method::GET, "vnc") => {
            let (mut parts, _) = req.into_parts();
            let ws = axum::extract::ws::WebSocketUpgrade::from_request_parts(&mut parts, &())
                .await
                .map_err(|e| ApiErr::bad_request(e.body_text()))?;
            crate::streams::view_of(target, ws, Some(secret)).await
        }
        (Method::POST, "done") => {
            let live = mgr.live(tenant, agent).await?;
            let c = control::done(&mgr, &live, secret).await?;
            Ok(axum::Json(c).into_response())
        }
        _ => Err(control::gone()),
    }
}

/// The page itself: never cached, and it sends no referrer, which would carry the secret.
fn page() -> Response {
    let mut r = (StatusCode::OK, PAGE).into_response();
    let h = r.headers_mut();
    for (k, v) in [
        (header::CONTENT_TYPE, "text/html; charset=utf-8"),
        (header::CACHE_CONTROL, "no-store"),
        (header::REFERRER_POLICY, "no-referrer"),
        (header::X_FRAME_OPTIONS, "DENY"),
        (
            header::CONTENT_SECURITY_POLICY,
            "default-src 'self'; connect-src 'self' ws: wss:; img-src 'self' data: blob:; \
             frame-ancestors 'none'",
        ),
    ] {
        h.insert(k, HeaderValue::from_static(v));
    }
    r
}

fn asset(path: &str) -> Result<Response, ApiErr> {
    let f = ASSETS
        .get_file(path)
        .filter(|_| !path.contains(".."))
        .ok_or_else(|| ApiErr::not_found("no such file"))?;
    let kind = match path.rsplit('.').next() {
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        _ => "text/plain; charset=utf-8",
    };
    let mut r = Response::new(Body::from(f.contents()));
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(kind));
    h.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=3600"),
    );
    Ok(r)
}
