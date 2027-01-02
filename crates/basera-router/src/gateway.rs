//! The gateway protocol at the cluster endpoint: a trusted gateway names the agent in a header,
//! and the router routes the call like any other (route cache, wake, stale-route repair). Like a
//! daemon's gateway listener it checks no credentials: only the gateway may reach it.

use crate::state::{Principal, Router};
use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use basera_core::gateway as proto;
use serde_json::{Value, json};

#[derive(Debug, Clone)]
pub struct GatewayConfig {
    /// The tenant every gateway agent lives in; the platform in front owns tenancy.
    pub tenant: String,
    /// The header naming the agent, set by the gateway (never by the end caller).
    pub agent_header: String,
}

#[derive(Clone)]
struct Gateway {
    r: Router,
    cfg: std::sync::Arc<GatewayConfig>,
}

pub fn gateway(r: Router, cfg: GatewayConfig) -> axum::Router {
    axum::Router::new()
        .route("/v1/tools/call", post(call))
        .route("/v1/tools/list", post(list))
        .route("/v1/stats", get(stats))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(Gateway {
            r,
            cfg: std::sync::Arc::new(cfg),
        })
}

fn refuse(status: u16, reason: &str, message: impl Into<String>) -> Response {
    (
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        Json(json!({"reason_code": reason, "message": message.into()})),
    )
        .into_response()
}

fn version_ok(h: &HeaderMap) -> bool {
    proto::version_ok(h.get("x-protocol-version").and_then(|v| v.to_str().ok()))
}

#[derive(Debug, serde::Deserialize)]
struct Call {
    tool: String,
    #[serde(default)]
    args: Value,
}

/// `GET /v1/stats`: the named agent's activity and usage, from its chunk; never wakes it.
async fn stats(State(g): State<Gateway>, headers: HeaderMap) -> Response {
    let Some(agent) = headers
        .get(g.cfg.agent_header.as_str())
        .and_then(|v| v.to_str().ok())
        .map(|v| v.trim().to_ascii_lowercase())
        .filter(|v| !v.is_empty())
    else {
        return refuse(
            403,
            "permission_denied",
            format!("no {} header", g.cfg.agent_header),
        );
    };
    if !crate::api::plain_name(&agent) {
        return refuse(400, "invalid_argument", "bad agent name");
    }
    let p = Principal {
        name: "gateway".into(),
        tenant: g.cfg.tenant.clone(),
        platform_admin: false,
    };
    let path = format!("/apis/basera.dev/v1alpha1/agents/{agent}/stats");
    let Ok(inner) = axum::http::Request::builder()
        .method(Method::GET)
        .uri(&path)
        .body(axum::body::Body::empty())
    else {
        return refuse(400, "invalid_argument", "bad agent name");
    };
    let params = vec![("name".to_owned(), agent)];
    let resp =
        crate::api::agent_stats(State(g.r.clone()), axum::Extension(p), Path(params), inner).await;
    if resp.status().is_success() {
        return resp;
    }
    let status = resp.status();
    let v: Value = match axum::body::to_bytes(resp.into_body(), 1 << 20).await {
        Ok(b) => serde_json::from_slice(&b).unwrap_or(Value::Null),
        Err(_) => Value::Null,
    };
    let (s, r) = proto::reason(status.as_u16());
    refuse(s, r, v["message"].as_str().unwrap_or("").to_owned())
}

async fn call(State(g): State<Gateway>, headers: HeaderMap, body: axum::body::Bytes) -> Response {
    if !version_ok(&headers) {
        return refuse(412, "failed_precondition", "protocol_version_unsupported");
    }
    let Some(agent) = headers
        .get(g.cfg.agent_header.as_str())
        .and_then(|v| v.to_str().ok())
        .map(|v| v.trim().to_ascii_lowercase())
        .filter(|v| !v.is_empty())
    else {
        return refuse(
            403,
            "permission_denied",
            format!("no {} header", g.cfg.agent_header),
        );
    };
    let req: Call = match serde_json::from_slice(&body) {
        Ok(c) => c,
        Err(e) => return refuse(400, "invalid_argument", e.to_string()),
    };
    let tool = proto::tool_name(&req.tool);
    // Both become path segments of the forwarded request: nothing but plain names.
    if !crate::api::plain_name(&agent) || !proto::valid_tool(&tool) {
        return refuse(400, "invalid_argument", "bad agent or tool name");
    }
    let mut args = if req.args.is_null() {
        json!({})
    } else {
        req.args
    };
    if tool == "interpreter_run"
        && let Some(o) = args.as_object_mut()
    {
        // A gateway's cell deadline; Basera bounds cells itself.
        o.remove("deadline");
    }
    // The gateway authenticated the end user; it may name them for the journal.
    let name = match headers.get(basera_core::audit::PRINCIPAL_HEADER) {
        None => "gateway".to_owned(),
        Some(v) => match v
            .to_str()
            .ok()
            .and_then(basera_core::audit::Principal::from_header)
        {
            Some(n) => n.encode(),
            None => return refuse(400, "invalid_argument", "bad principal header"),
        },
    };
    let p = Principal {
        name,
        tenant: g.cfg.tenant.clone(),
        platform_admin: false,
    };
    let path = format!("/apis/basera.dev/v1alpha1/agents/{agent}/tools/{tool}");
    let body = serde_json::to_vec(&args).unwrap_or_default();
    // A length lets the call be retried on a stale route.
    let Ok(inner) = axum::http::Request::builder()
        .method(Method::POST)
        .uri(&path)
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .header(axum::http::header::CONTENT_LENGTH, body.len())
        .body(axum::body::Body::from(body))
    else {
        return refuse(400, "invalid_argument", "bad agent or tool name");
    };
    let params = vec![("name".to_owned(), agent), ("tool".to_owned(), tool)];
    let resp =
        crate::api::agent_call(State(g.r.clone()), axum::Extension(p), Path(params), inner).await;
    let status = resp.status();
    let v: Value = match axum::body::to_bytes(resp.into_body(), 64 << 20).await {
        Ok(b) => match serde_json::from_slice(&b) {
            Ok(v) => v,
            Err(_) if !status.is_success() => Value::Null,
            Err(e) => return refuse(500, "internal", format!("unreadable answer: {e}")),
        },
        Err(e) => return refuse(503, "unavailable", format!("answer cut short: {e}")),
    };
    if status.is_success() {
        return Json(json!({ "result": v })).into_response();
    }
    let (s, r) = proto::reason(status.as_u16());
    refuse(s, r, v["message"].as_str().unwrap_or("").to_owned())
}

// Read though unused: closing on an unread body resets the reply in flight.
async fn list(headers: HeaderMap, _body: axum::body::Bytes) -> Response {
    if !version_ok(&headers) {
        return refuse(412, "failed_precondition", "protocol_version_unsupported");
    }
    let mut tools: Vec<Value> = basera_api::tools::catalog()
        .into_iter()
        .map(|t| {
            json!({
                "name": t.name.replacen('_', ".", 1),
                "description": t.description,
                "input_schema": t.input_schema,
            })
        })
        .collect();
    tools.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    Json(json!({ "tools": tools })).into_response()
}
