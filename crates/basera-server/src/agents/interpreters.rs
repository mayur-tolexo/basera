//! `.../agents/{name}/interpreters`: an agent's interpreter contexts, listed, made with a
//! working directory, restarted and deleted (RFC-0006). Changes are journalled.

use super::AgentManager;
use super::files;
use super::tools::{fs_err, platform_err};
use crate::error::ApiErr;
use axum::http::StatusCode;
use basera_platform::InterpreterContext;
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::Path;
use std::sync::Arc;

/// The context `interpreter_run` uses when none is named; deleting it restarts it.
pub const DEFAULT_CONTEXT: &str = "default";

fn describe(c: &InterpreterContext) -> Value {
    json!({
        "context_id": c.id, "busy": c.busy, "cwd": c.cwd, "memory_bytes": c.memory_bytes,
        "generation": c.generation,
    })
}

/// A context id: 1 to 64 letters, digits, `-`, `_` or `.`.
fn valid_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

pub async fn list(mgr: &Arc<AgentManager>, tenant: &str, name: &str) -> Result<Value, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    let _busy = live.busy();
    let all = live
        .runtime
        .interpreter_contexts(&live.worker)
        .await
        .map_err(platform_err)?;
    Ok(json!({ "items": all.iter().map(describe).collect::<Vec<_>>() }))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateBody {
    context_id: String,
    #[serde(default)]
    cwd: Option<String>,
}

pub async fn create(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    principal: &str,
    b: CreateBody,
) -> Result<Value, ApiErr> {
    if !valid_id(&b.context_id) {
        return Err(ApiErr::invalid(
            format!(
                "context_id {:?}: use 1 to 64 letters, digits, -, _ or .",
                b.context_id
            ),
            vec![],
        ));
    }
    let live = mgr.live(tenant, name).await?;
    let _busy = live.busy();
    let mut abs = None;
    if let Some(cwd) = &b.cwd {
        // The directory must exist now, or the context's first cell would fail to start. Looked
        // up inside the workspace only, so a symlink can't probe the host.
        let rel = files::resolve(cwd, None).map_err(fs_err)?;
        let dir = files::open(&live.workspace).map_err(fs_err)?;
        if !dir
            .metadata(if rel.as_os_str().is_empty() {
                Path::new(".")
            } else {
                &rel
            })
            .is_ok_and(|m| m.is_dir())
        {
            return Err(ApiErr::not_found(format!("cwd {cwd} is not a directory")));
        }
        // Built with `/` on every OS: the API speaks Linux paths.
        abs = Some(std::path::PathBuf::from(
            format!("/workspace/{}", files::slash_path(&rel))
                .trim_end_matches('/')
                .to_owned(),
        ));
    }
    live.runtime
        .interpreter_create(&live.worker, &b.context_id, abs.as_deref())
        .await
        .map_err(platform_err)?;
    mgr.journal(
        &live,
        "interpreter_created",
        principal,
        json!({"context_id": b.context_id, "cwd": b.cwd}),
    )
    .await;
    find(&live, &b.context_id).await
}

/// Ends a context's interpreter, keeping the context (`restart`) or not; the default context
/// is only ever restarted.
pub async fn stop(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    principal: &str,
    context: &str,
    restart: bool,
) -> Result<Value, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    let _busy = live.busy();
    let remove = !restart && context != DEFAULT_CONTEXT;
    let found = live
        .runtime
        .interpreter_stop(&live.worker, context, remove)
        .await
        .map_err(platform_err)?;
    if !found {
        return Err(ApiErr::not_found(format!(
            "interpreter context {context} not found"
        )));
    }
    let event = if remove {
        "interpreter_deleted"
    } else {
        "interpreter_restarted"
    };
    mgr.journal(&live, event, principal, json!({"context_id": context}))
        .await;
    if remove {
        return Ok(json!({ "deleted": context }));
    }
    find(&live, context).await
}

async fn find(live: &super::Live, context: &str) -> Result<Value, ApiErr> {
    let all = live
        .runtime
        .interpreter_contexts(&live.worker)
        .await
        .map_err(platform_err)?;
    all.iter()
        .find(|c| c.id == context)
        .map(describe)
        .ok_or_else(|| {
            ApiErr::new(
                StatusCode::CONFLICT,
                "conflict",
                format!("interpreter context {context} was deleted meanwhile"),
            )
        })
}
