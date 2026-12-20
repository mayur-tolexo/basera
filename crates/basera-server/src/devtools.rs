//! `.../devtools/...`: the Chrome DevTools endpoint of the agent's browser, on its loopback, for
//! clients that drive a page by its elements (Playwright `connectOverCDP`, Puppeteer `connect`).
//! A browser page can't reach it: any request with an `Origin` is refused.

use crate::AppState;
use crate::error::ApiErr;
use crate::handlers::stream_target;
use crate::principal::Principal;
use axum::body::Body;
use axum::extract::{Extension, Path, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use serde::Deserialize;
use serde_json::Value;

/// The most of a `/json` answer read to rewrite its URLs.
const MAX_JSON: usize = 4 << 20;

#[derive(Debug, Deserialize)]
pub struct DevtoolsPath {
    group: String,
    version: String,
    plural: String,
    name: String,
    #[serde(default)]
    rest: String,
}

pub async fn devtools(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<DevtoolsPath>,
    req: Request,
) -> Result<Response, ApiErr> {
    if req.headers().contains_key(header::ORIGIN) {
        return Err(ApiErr::forbidden(
            "origin_refused",
            "DevTools take no request from a web page",
        ));
    }
    let path = crate::handlers::AgentPath {
        group: o.group.clone(),
        version: o.version.clone(),
        plural: o.plural.clone(),
        name: o.name.clone(),
    };
    let t = stream_target(&s, &p, &path).await?;
    t.mgr.devtools_allowed(&t.tenant, &t.agent).await?;
    let port = t.mgr.devtools_port();
    let mut pq = format!("/{}", o.rest);
    if let Some(q) = req.uri().query() {
        pq = format!("{pq}?{q}");
    }
    // Where its WebSocket URLs should point: back here, as the caller reached us.
    let base = format!(
        "{}://{}/apis/{}/{}/{}/{}/devtools",
        scheme(req.headers()),
        host(req.headers()),
        o.group,
        o.version,
        o.plural,
        o.name
    );
    let lists = o.rest == "json" || o.rest.starts_with("json/");
    let resp = crate::ports::relay(t, port, req, &pq, false).await?;
    if !lists || resp.status() != StatusCode::OK {
        return Ok(resp);
    }
    let (mut parts, body) = resp.into_parts();
    let bytes = axum::body::to_bytes(body, MAX_JSON)
        .await
        .map_err(|e| ApiErr::new(StatusCode::BAD_GATEWAY, "bad_gateway", e.to_string()))?;
    let Ok(mut v) = serde_json::from_slice::<Value>(&bytes) else {
        return Ok(Response::from_parts(parts, Body::from(bytes)));
    };
    rewrite(&mut v, &base);
    let out = serde_json::to_vec(&v).map_err(ApiErr::internal)?;
    parts.headers.remove(header::CONTENT_LENGTH);
    Ok(Response::from_parts(parts, Body::from(out)))
}

pub(crate) fn host(h: &HeaderMap) -> String {
    h.get("x-forwarded-host")
        .or_else(|| h.get(header::HOST))
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .map(str::trim)
        .filter(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_graphic() && b != b'/'))
        .unwrap_or("localhost")
        .to_owned()
}

fn scheme(h: &HeaderMap) -> &'static str {
    match h.get("x-forwarded-proto").and_then(|v| v.to_str().ok()) {
        Some(p) if p.split(',').next().is_some_and(|p| p.trim() == "https") => "wss",
        _ => "ws",
    }
}

/// Points every DevTools WebSocket URL in a `/json` answer back through `base`, and drops the
/// frontend URLs, which point at the browser's own loopback.
fn rewrite(v: &mut Value, base: &str) {
    match v {
        Value::Array(items) => items.iter_mut().for_each(|i| rewrite(i, base)),
        Value::Object(m) => {
            m.remove("devtoolsFrontendUrl");
            m.remove("devtoolsFrontendUrlCompat");
            if let Some(Value::String(url)) = m.get_mut("webSocketDebuggerUrl")
                && let Some(i) = url.find("/devtools/")
            {
                *url = format!("{base}{}", &url[i + "/devtools".len()..]);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn debugger_urls_point_back_through_the_api() {
        let mut v = json!([{"id": "P1", "webSocketDebuggerUrl": "ws://127.0.0.1:9222/devtools/page/P1",
            "devtoolsFrontendUrl": "/devtools/inspector.html?ws=127.0.0.1:9222/devtools/page/P1"}]);
        rewrite(
            &mut v,
            "wss://api.example/apis/basera.dev/v1alpha1/agents/a/devtools",
        );
        assert_eq!(
            v,
            json!([{"id": "P1", "webSocketDebuggerUrl":
                "wss://api.example/apis/basera.dev/v1alpha1/agents/a/devtools/page/P1"}])
        );
    }

    #[test]
    fn the_callers_host_and_scheme_are_used() {
        let mut h = HeaderMap::new();
        h.insert(header::HOST, "chunk:7878".parse().unwrap());
        assert_eq!((host(&h).as_str(), scheme(&h)), ("chunk:7878", "ws"));
        h.insert("x-forwarded-host", "api.example".parse().unwrap());
        h.insert("x-forwarded-proto", "https".parse().unwrap());
        assert_eq!((host(&h).as_str(), scheme(&h)), ("api.example", "wss"));
        h.insert("x-forwarded-host", "evil/x".parse().unwrap());
        assert_eq!(host(&h), "localhost", "a host that isn't one");
    }
}
