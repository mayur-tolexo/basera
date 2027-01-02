//! A listener for a trusted gateway in front of Basera. The gateway has already authenticated
//! the caller and names the agent in a header; this listener runs the call. It speaks the
//! sandbox-daemon tool protocol (`POST /v1/tools/call` with `{tool, args}`, dotted tool names,
//! `{"result": …}` or `{"reason_code", "message"}`), so an existing edge and its clients can use
//! Basera agents unchanged.
//!
//! It checks no credentials: only the gateway must be able to reach it (a NetworkPolicy, or a
//! listener bound to a private address).

// Errors are responses ready to send; boxing them would only add noise.
#![allow(clippy::result_large_err)]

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

pub fn router(mgr: Arc<AgentManager>, cfg: GatewayConfig) -> Router {
    Router::new()
        .route("/v1/tools/call", post(call))
        .route("/v1/tools/list", post(list))
        .route("/v1/stats", get(stats))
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
    let (status, r) = basera_core::gateway::reason(e.0.as_u16());
    refuse(
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        r,
        e.1.message,
    )
}

fn version_ok(h: &HeaderMap) -> bool {
    basera_core::gateway::version_ok(h.get("x-protocol-version").and_then(|v| v.to_str().ok()))
}

/// The agent the gateway named, or the refusal to send.
fn agent_of(g: &Gateway, headers: &HeaderMap) -> Result<String, Response> {
    headers
        .get(g.cfg.agent_header.as_str())
        .and_then(|v| v.to_str().ok())
        .map(|v| v.trim().to_ascii_lowercase())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| {
            refuse(
                StatusCode::FORBIDDEN,
                "permission_denied",
                format!("no {} header", g.cfg.agent_header),
            )
        })
}

/// Who the journal records: the end user the gateway names, else the gateway itself.
fn principal_of(headers: &HeaderMap) -> Result<String, Response> {
    match headers.get(basera_core::audit::PRINCIPAL_HEADER) {
        None => Ok("gateway".into()),
        Some(v) => v
            .to_str()
            .ok()
            .and_then(basera_core::audit::Principal::from_header)
            .map(|p| p.encode())
            .ok_or_else(|| {
                refuse(
                    StatusCode::BAD_REQUEST,
                    "invalid_argument",
                    "bad principal header",
                )
            }),
    }
}

/// `GET /v1/stats`: the agent's activity and usage, without starting it.
async fn stats(State(g): State<Gateway>, headers: HeaderMap) -> Response {
    let agent = match agent_of(&g, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match g.mgr.stats(&g.cfg.tenant, &agent).await {
        Ok(s) => Json(s).into_response(),
        Err(e) => reason(e),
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
    let agent = match agent_of(&g, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    let principal = match principal_of(&headers) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let req: Call = match serde_json::from_slice(&body) {
        Ok(c) => c,
        Err(e) => return refuse(StatusCode::BAD_REQUEST, "invalid_argument", e.to_string()),
    };
    // `fs.read` → `fs_read`; the argument names are already the same.
    let tool = basera_core::gateway::tool_name(&req.tool);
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
    match crate::agents::tools::call(&g.mgr, &g.cfg.tenant, &agent, &principal, &tool, args).await {
        Ok(result) => Json(json!({ "result": result })).into_response(),
        Err(e) => reason(e),
    }
}

// Read though unused: closing on an unread body resets the reply in flight.
async fn list(headers: HeaderMap, _body: axum::body::Bytes) -> Response {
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
