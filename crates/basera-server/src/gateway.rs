//! A listener for a trusted gateway in front of Basera. The gateway has already authenticated
//! the caller and names the agent in a header; this listener runs the call. It speaks the
//! sandbox-daemon tool protocol (`POST /v1/tools/call` with `{tool, args}`, dotted tool names,
//! `{"result": …}` or `{"reason_code", "message"}`), so an existing edge and its clients can use
//! Basera agents unchanged.
//!
//! It checks no credentials: only the gateway must be able to reach it (a NetworkPolicy, or a
//! listener bound to a private address).

use crate::agents::AgentManager;
use crate::error::ApiErr;
use axum::Json;
use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct GatewayConfig {
    /// The tenant every gateway agent lives in; the platform in front owns tenancy.
    pub tenant: String,
    /// The header naming the agent, set by the gateway (never by the end caller).
    pub agent_header: String,
}

#[derive(Clone)]
struct Gateway {
    mgr: Arc<AgentManager>,
    cfg: Arc<GatewayConfig>,
}

/// Protocol versions accepted in `X-Protocol-Version`; a missing header is accepted too.
const VERSIONS: std::ops::RangeInclusive<u32> = 1..=3;

pub fn router(mgr: Arc<AgentManager>, cfg: GatewayConfig) -> Router {
    Router::new()
        .route("/v1/tools/call", post(call))
        .route("/v1/tools/list", post(list))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(Gateway {
            mgr,
            cfg: Arc::new(cfg),
        })
}

#[derive(Debug, Deserialize)]
struct Call {
    tool: String,
    #[serde(default)]
    args: Value,
}

fn refuse(status: StatusCode, reason: &str, message: impl Into<String>) -> Response {
    (
        status,
        Json(json!({"reason_code": reason, "message": message.into()})),
    )
        .into_response()
}

/// Basera's error, in the daemon protocol's reason codes.
fn reason(e: ApiErr) -> Response {
    let r = match e.0 {
        StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED => "permission_denied",
        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY => "invalid_argument",
        StatusCode::NOT_FOUND => "not_found",
        StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED => "failed_precondition",
        StatusCode::TOO_MANY_REQUESTS => "resource_exhausted",
        StatusCode::GATEWAY_TIMEOUT => "deadline_exceeded",
        StatusCode::SERVICE_UNAVAILABLE | StatusCode::BAD_GATEWAY => "unavailable",
        _ => "internal",
    };
    let status = match r {
        "permission_denied" => StatusCode::FORBIDDEN,
        "invalid_argument" => StatusCode::BAD_REQUEST,
        "not_found" => StatusCode::NOT_FOUND,
        "failed_precondition" => StatusCode::PRECONDITION_FAILED,
        "resource_exhausted" => StatusCode::TOO_MANY_REQUESTS,
        "deadline_exceeded" => StatusCode::GATEWAY_TIMEOUT,
        "unavailable" => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    refuse(status, r, e.1.message)
}

fn version_ok(h: &HeaderMap) -> bool {
    match h.get("x-protocol-version").and_then(|v| v.to_str().ok()) {
        None => true,
        Some(v) => v.trim().parse::<u32>().is_ok_and(|n| VERSIONS.contains(&n)),
    }
}

async fn call(State(g): State<Gateway>, headers: HeaderMap, body: axum::body::Bytes) -> Response {
    if !version_ok(&headers) {
        return refuse(
            StatusCode::PRECONDITION_FAILED,
            "failed_precondition",
            "protocol_version_unsupported",
        );
    }
    let Some(agent) = headers
        .get(g.cfg.agent_header.as_str())
        .and_then(|v| v.to_str().ok())
        .map(|v| v.trim().to_ascii_lowercase())
        .filter(|v| !v.is_empty())
    else {
        return refuse(
            StatusCode::FORBIDDEN,
            "permission_denied",
            format!("no {} header", g.cfg.agent_header),
        );
    };
    let req: Call = match serde_json::from_slice(&body) {
        Ok(c) => c,
        Err(e) => return refuse(StatusCode::BAD_REQUEST, "invalid_argument", e.to_string()),
    };
    // `fs.read` → `fs_read`; the argument names are already the same.
    let tool = req.tool.replace('.', "_");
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
    match crate::agents::tools::call(&g.mgr, &g.cfg.tenant, &agent, "gateway", &tool, args).await {
        Ok(result) => Json(json!({ "result": result })).into_response(),
        Err(e) => reason(e),
    }
}

async fn list(headers: HeaderMap) -> Response {
    if !version_ok(&headers) {
        return refuse(
            StatusCode::PRECONDITION_FAILED,
            "failed_precondition",
            "protocol_version_unsupported",
        );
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

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn versions_and_reasons() {
        let mut h = HeaderMap::new();
        assert!(version_ok(&h));
        h.insert("x-protocol-version", "3".parse().unwrap());
        assert!(version_ok(&h));
        h.insert("x-protocol-version", "9".parse().unwrap());
        assert!(!version_ok(&h));
        let r = reason(ApiErr::new(StatusCode::CONFLICT, "agent_suspended", "x"));
        assert_eq!(r.status(), StatusCode::PRECONDITION_FAILED);
        let r = reason(ApiErr::not_found("nope"));
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
    }
}
