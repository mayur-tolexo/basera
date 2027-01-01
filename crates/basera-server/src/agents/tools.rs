//! `POST .../agents/{name}/tools/{tool}`: each tool takes and returns the JSON in
//! `basera_api::tools`. Every call is journalled as `tool_call`, then `tool_result`; denials
//! Basera observes itself are journalled as `policy_denied`.

use super::files::{self, FsError};
use super::procs::{self, State};
use super::{AgentManager, CONTROLLER, Live};
use crate::error::ApiErr;
use axum::http::StatusCode;
use basera_api::tools::{self as catalog, Needs};
use basera_platform::{
    Chunk, ExecIo, ExecLimits, ExecSpec, PlatformError, RuntimeCapabilities, Signal, WriteAt,
};
use basera_policy::Access;
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(300);
pub const MAX_LIFETIME: Duration = Duration::from_secs(24 * 3600);

pub fn supported(caps: &RuntimeCapabilities, needs: Needs) -> bool {
    match needs {
        Needs::Workspace => true,
        Needs::Exec => caps.exec,
        Needs::Processes => caps.exec,
        Needs::Interpreter => caps.interpreter,
        Needs::Display => caps.display,
        // Whether a store answers is the daemon's to say (or the router's), not the runtime's.
        Needs::Snapshots => true,
    }
}

fn parse<T: for<'de> Deserialize<'de>>(tool: &str, input: Value) -> Result<T, ApiErr> {
    serde_json::from_value(input)
        .map_err(|e| ApiErr::invalid(format!("invalid {tool} input"), vec![e.to_string()]))
}

pub(crate) fn platform_err(e: PlatformError) -> ApiErr {
    match e {
        PlatformError::PolicyDenied { action, target } => ApiErr::forbidden(
            "policy_denied",
            format!("policy denies {action} on {target}"),
        ),
        PlatformError::NotFound(m) => ApiErr::not_found(m),
        PlatformError::Timeout(m) => {
            ApiErr::new(StatusCode::GATEWAY_TIMEOUT, "deadline_exceeded", m)
        }
        PlatformError::Unsupported { .. } => {
            ApiErr::new(StatusCode::NOT_IMPLEMENTED, "unsupported", e.to_string())
        }
        PlatformError::Busy(m) => ApiErr::new(StatusCode::CONFLICT, "context_busy", m),
        PlatformError::Exists(m) => ApiErr::new(StatusCode::CONFLICT, "conflict", m),
        PlatformError::Exhausted(m) => {
            ApiErr::new(StatusCode::TOO_MANY_REQUESTS, "too_many_contexts", m)
        }
        PlatformError::OutsideWorkspace(m) => ApiErr::forbidden("outside_workspace", m),
        other => ApiErr::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "sandbox_error",
            other.to_string(),
        ),
    }
}

/// [`platform_err`] for a call to `live`'s sandbox, naming the cause when the sandbox stopped
/// because it ran out of memory.
pub(crate) fn sandbox_err(live: &Live, e: PlatformError) -> ApiErr {
    if matches!(e, PlatformError::Driver(_))
        && live.deleting.load(std::sync::atomic::Ordering::SeqCst)
    {
        return ApiErr::not_found(format!(
            "agent {} was deleted while this call ran",
            live.name
        ));
    }
    if matches!(e, PlatformError::Driver(_))
        && live.suspending.load(std::sync::atomic::Ordering::SeqCst)
    {
        return ApiErr::new(
            StatusCode::CONFLICT,
            "agent_suspended",
            format!("agent {} was suspended while this call ran", live.name),
        );
    }
    let oom = matches!(e, PlatformError::Driver(_))
        && live.runtime.exit_reason(&live.worker) == "OOMKilled";
    let mut err = platform_err(e);
    if oom {
        err.1.message = format!("{}: out of memory (OOMKilled)", err.1.message);
    }
    err
}

/// `v` with `"oom_killed": true` when the process was killed for memory, inside its sandbox;
/// absent otherwise, as before.
fn with_oom(mut v: Value, p: &procs::Proc) -> Value {
    if p.oom_killed.load(std::sync::atomic::Ordering::SeqCst) {
        v["oom_killed"] = json!(true);
    }
    v
}

/// [`sandbox_err`] for a workspace change the runtime made inside the sandbox: a failure of its
/// filesystem reads as the same failure on the host would.
pub(crate) fn file_err(live: &Live, e: PlatformError) -> ApiErr {
    match e {
        PlatformError::Io(e) => fs_err(e.into()),
        e => sandbox_err(live, e),
    }
}

pub(crate) fn fs_err(e: FsError) -> ApiErr {
    match e {
        FsError::Outside(m) => ApiErr::forbidden("outside_workspace", m),
        FsError::NotFound(m) => ApiErr::not_found(m),
        FsError::Invalid(m) => ApiErr::invalid(m, vec![]),
        FsError::Io(e) => ApiErr::new(StatusCode::BAD_REQUEST, "io_error", e.to_string()),
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecIn {
    program: String,
    #[serde(default)]
    args: Option<Vec<String>>,
    #[serde(default)]
    env: Option<Vec<String>>,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    stdin: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProcIn {
    program: String,
    #[serde(default)]
    args: Option<Vec<String>>,
    #[serde(default)]
    env: Option<Vec<String>>,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    max_lifetime_ms: Option<u64>,
    #[serde(default)]
    stdin: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PathIn {
    path: String,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    offset: Option<u64>,
    #[serde(default)]
    length: Option<u64>,
    #[serde(default)]
    encoding: Option<String>,
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    recursive: Option<bool>,
}

fn is_base64(enc: &Option<String>) -> Result<bool, ApiErr> {
    match enc.as_deref() {
        None | Some("utf-8") | Some("utf8") => Ok(false),
        Some("base64") => Ok(true),
        Some(o) => Err(ApiErr::invalid(
            format!("unknown encoding {o:?}; use utf-8 or base64"),
            vec![],
        )),
    }
}

pub(crate) fn exec_spec(
    program: String,
    args: Option<Vec<String>>,
    env: Option<Vec<String>>,
    cwd: Option<String>,
    stdin: Option<String>,
    class_env: &[String],
) -> Result<ExecSpec, ApiErr> {
    if let Some(s) = &stdin
        && s.len() > basera_platform::MAX_STDIN
    {
        return Err(ApiErr::invalid(
            format!(
                "stdin is {} bytes; at most {} are taken",
                s.len(),
                basera_platform::MAX_STDIN
            ),
            vec![],
        ));
    }
    let mut all_env = class_env.to_vec();
    all_env.extend(env.unwrap_or_default());
    let args = args.unwrap_or_default();
    let size = program.len() + args.iter().chain(&all_env).map(String::len).sum::<usize>();
    if size > basera_platform::MAX_COMMAND {
        return Err(ApiErr::invalid(
            format!(
                "program, args and env are {size} bytes; at most {} are taken (pass more as stdin or a file)",
                basera_platform::MAX_COMMAND
            ),
            vec![],
        ));
    }
    Ok(ExecSpec {
        program,
        args,
        env: all_env,
        cwd: cwd.map(Into::into),
        stdin,
    })
}

/// Journals the call, runs it, journals the result.
/// Calls a tool, recording its latency and outcome in the metrics.
#[tracing::instrument(name = "tool_call", skip(mgr, input), fields(outcome))]
pub async fn call(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    principal: &str,
    tool: &str,
    input: Value,
) -> Result<Value, ApiErr> {
    let started = std::time::Instant::now();
    let result = call_inner(mgr, tenant, name, principal, tool, input).await;
    tracing::Span::current().record("outcome", outcome(&result));
    crate::metrics::get().tool(tool, outcome(&result), started.elapsed());
    result
}

fn outcome(r: &Result<Value, ApiErr>) -> &str {
    match r {
        Ok(_) => "ok",
        Err(e) => &e.1.code,
    }
}

pub(crate) fn denied(layer: &str) {
    crate::metrics::get()
        .policy_denials
        .get_or_create(&crate::metrics::LayerLabels {
            layer: layer.into(),
        })
        .inc();
}

/// `snapshot_save`, `snapshot_rollback` and `snapshot_list`, as the snapshot API does them;
/// those calls journal what they did.
async fn snapshot_tool(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    principal: &str,
    tool: &str,
    input: Value,
) -> Result<Value, ApiErr> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Save {
        name: String,
        #[serde(default = "yes")]
        memory: bool,
    }
    fn yes() -> bool {
        true
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Named {
        name: String,
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Nothing {}
    match tool {
        "snapshot_save" => {
            let i: Save = parse(tool, input)?;
            let info = mgr.create_snapshot(tenant, name, &i.name, i.memory).await?;
            serde_json::to_value(info).map_err(ApiErr::internal)
        }
        "snapshot_rollback" => {
            let i: Named = parse(tool, input)?;
            mgr.rollback(tenant, name, &i.name, principal).await
        }
        "snapshot_list" => {
            let _: Nothing = parse(tool, input)?;
            Ok(json!({"items": mgr.snapshots(tenant, name).await?}))
        }
        _ => Err(ApiErr::not_found(format!("no tool {tool:?}"))),
    }
}

async fn call_inner(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    principal: &str,
    tool: &str,
    input: Value,
) -> Result<Value, ApiErr> {
    let def = catalog::find(tool).ok_or_else(|| ApiErr::not_found(format!("no tool {tool:?}")))?;
    // Before `live`: saving or rolling back a suspended agent must not start it first.
    if def.needs == Needs::Snapshots {
        return snapshot_tool(mgr, tenant, name, principal, tool, input).await;
    }
    // Neither starts the agent nor keeps it awake: it may suspend while a person helps.
    if tool == "display_wait_control" {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct In {
            #[serde(default)]
            timeout_s: Option<u64>,
        }
        let i: In = parse(tool, input)?;
        let timeout = i
            .timeout_s
            .unwrap_or(basera_api::display::MAX_CONTROL_WAIT_S);
        let c = super::display::wait_control(mgr, tenant, name, timeout).await?;
        return serde_json::to_value(c).map_err(ApiErr::internal);
    }
    let live = mgr.live(tenant, name).await?;
    if !supported(&live.runtime.capabilities(), def.needs) {
        return Err(ApiErr::new(
            StatusCode::NOT_IMPLEMENTED,
            "unsupported",
            format!("{tool} is not available on this agent's runtime"),
        ));
    }
    let _busy = live.busy();
    mgr.journal(
        &live,
        "tool_call",
        principal,
        json!({"tool": tool, "input": redact(tool, &input)}),
    )
    .await;
    let result = dispatch(mgr, &live, principal, tool, input.clone(), None, None).await;
    // A path outside the workspace is refused before any policy layer sees it; it is still a
    // denial Basera observed.
    if let Err(e) = &result
        && e.1.code == "outside_workspace"
    {
        denied("workspace");
        mgr.journal(
            &live,
            "policy_denied",
            principal,
            json!({"tool": tool, "input": redact(tool, &input), "reason": e.1.message}),
        )
        .await;
    }
    let summary = match &result {
        Ok(v) => json!({"tool": tool, "ok": true, "output": summarize(tool, v)}),
        // A display error can describe what was typed: the code is enough there.
        Err(e) if tool.starts_with("display_") => {
            json!({"tool": tool, "ok": false, "error": e.1.code})
        }
        Err(e) => json!({"tool": tool, "ok": false, "error": e.1.code, "message": e.1.message}),
    };
    mgr.journal(&live, "tool_result", principal, summary).await;
    result
}

/// `exec` with output streamed to `sink` as it arrives, and `signals` reaching the program while
/// it runs.
pub async fn exec_stream(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    principal: &str,
    input: Value,
    sink: mpsc::Sender<Chunk>,
    signals: Option<mpsc::Receiver<Signal>>,
) -> Result<Value, ApiErr> {
    let started = std::time::Instant::now();
    let result = exec_stream_inner(mgr, tenant, name, principal, input, sink, signals).await;
    crate::metrics::get().tool("exec", outcome(&result), started.elapsed());
    result
}

async fn exec_stream_inner(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    principal: &str,
    input: Value,
    sink: mpsc::Sender<Chunk>,
    signals: Option<mpsc::Receiver<Signal>>,
) -> Result<Value, ApiErr> {
    let live = mgr.live(tenant, name).await?;
    if !live.runtime.capabilities().exec {
        return Err(ApiErr::new(
            StatusCode::NOT_IMPLEMENTED,
            "unsupported",
            "exec is not available on this agent's runtime",
        ));
    }
    let _busy = live.busy();
    mgr.journal(
        &live,
        "tool_call",
        principal,
        json!({"tool": "exec", "input": redact("exec", &input)}),
    )
    .await;
    let result = dispatch(mgr, &live, principal, "exec", input, Some(sink), signals).await;
    let summary = match &result {
        Ok(v) => json!({"tool": "exec", "ok": true, "output": summarize("exec", v)}),
        Err(e) => json!({"tool": "exec", "ok": false, "error": e.1.code, "message": e.1.message}),
    };
    mgr.journal(&live, "tool_result", principal, summary).await;
    result
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CellIn {
    code: String,
    #[serde(default)]
    context_id: Option<String>,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    envs: Option<std::collections::BTreeMap<String, String>>,
}

/// The most variables one cell's `envs` sets.
const MAX_CELL_ENVS: usize = 64;

/// Runs one interpreter cell, streaming its events to `sink`, and answers what the tool returns:
/// output, results, error, `end_reason` and the context's `generation`. A busy context is
/// waited for if `wait`, else `409 context_busy`.
async fn interpreter_cell(
    live: &Arc<Live>,
    input: Value,
    sink: Option<mpsc::Sender<basera_platform::InterpreterEvent>>,
    wait: bool,
) -> Result<Value, ApiErr> {
    let i: CellIn = parse("interpreter_run", input)?;
    let timeout = match i.timeout_ms {
        None => DEFAULT_TIMEOUT,
        Some(ms) if (1..=DEFAULT_TIMEOUT.as_millis() as u64).contains(&ms) => {
            Duration::from_millis(ms)
        }
        Some(ms) => {
            return Err(ApiErr::invalid(
                format!(
                    "timeout_ms is {ms}; use 1 to {}",
                    DEFAULT_TIMEOUT.as_millis()
                ),
                vec![],
            ));
        }
    };
    let envs: Vec<(String, String)> = i.envs.unwrap_or_default().into_iter().collect();
    if envs.len() > MAX_CELL_ENVS {
        return Err(ApiErr::invalid(
            format!(
                "envs sets {} variables; at most {MAX_CELL_ENVS}",
                envs.len()
            ),
            vec![],
        ));
    }
    if let Some((bad, _)) = envs.iter().find(|(k, _)| !env_name(k)) {
        return Err(ApiErr::invalid(
            format!(
                "{bad:?} is not a variable name: letters, digits and _, not starting with a digit"
            ),
            vec![],
        ));
    }
    let ctx = i.context_id.unwrap_or_else(|| "default".into());
    let req = basera_platform::InterpreterRequest {
        context: ctx.clone(),
        code: i.code,
        env: live.env(),
        envs,
        timeout,
        wait,
    };
    match live.runtime.interpreter_run(&live.worker, &req, sink).await {
        Ok(out) => {
            let end = if out.timed_out {
                "timeout"
            } else if out.error.is_some() {
                "error"
            } else {
                "completed"
            };
            let error = out.error.map(|e| json!({"name": e.name, "value": e.value, "traceback": e.traceback.lines().collect::<Vec<_>>()}));
            let results: Vec<Value> = out
                .results
                .into_iter()
                .map(|r| json!({"data": r.data, "main": r.main}))
                .collect();
            Ok(json!({
                "stdout": out.stdout, "stderr": out.stderr, "results": results, "error": error,
                "end_reason": end, "generation": out.generation,
                "execution_count": out.execution_count, "truncated": out.truncated,
            }))
        }
        Err(PlatformError::Timeout(m)) => Ok(json!({
            "stdout": "", "stderr": m, "results": [], "error": null, "end_reason": "timeout",
            "generation": generation(live, &ctx).await, "execution_count": null, "truncated": false,
        })),
        Err(e) => Err(sandbox_err(live, e)),
    }
}

/// A context's generation now, after its interpreter was killed.
async fn generation(live: &Live, ctx: &str) -> Option<String> {
    let all = live.runtime.interpreter_contexts(&live.worker).await.ok()?;
    all.into_iter().find(|c| c.id == ctx).map(|c| c.generation)
}

/// An environment variable name a shell accepts.
fn env_name(k: &str) -> bool {
    let mut c = k.chars();
    matches!(c.next(), Some(f) if f.is_ascii_alphabetic() || f == '_')
        && c.all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
}

/// `interpreter_run` with its events streamed to `sink` as they happen, journalled as the tool.
pub async fn interpreter_stream(
    mgr: &Arc<AgentManager>,
    tenant: &str,
    name: &str,
    principal: &str,
    input: Value,
    sink: mpsc::Sender<basera_platform::InterpreterEvent>,
) -> Result<Value, ApiErr> {
    let started = std::time::Instant::now();
    let live = mgr.live(tenant, name).await?;
    let result = async {
        if !live.runtime.capabilities().interpreter {
            return Err(ApiErr::new(
                StatusCode::NOT_IMPLEMENTED,
                "unsupported",
                "interpreter_run is not available on this agent's runtime",
            ));
        }
        let _busy = live.busy();
        mgr.journal(&live, "tool_call", principal, json!({"tool": "interpreter_run", "input": redact("interpreter_run", &input)})).await;
        let result = interpreter_cell(&live, input, Some(sink), false).await;
        let summary = match &result {
            Ok(v) => json!({"tool": "interpreter_run", "ok": true, "output": summarize("interpreter_run", v)}),
            Err(e) => json!({"tool": "interpreter_run", "ok": false, "error": e.1.code, "message": e.1.message}),
        };
        mgr.journal(&live, "tool_result", principal, summary).await;
        result
    }
    .await;
    crate::metrics::get().tool("interpreter_run", outcome(&result), started.elapsed());
    result
}

/// File contents and a program's input are not copied into the journal; their size is.
fn redact(tool: &str, input: &Value) -> Value {
    // Typed text and key chords may be passwords: action kinds and counts only.
    if tool == "display_act" {
        return super::display::redact_input(input);
    }
    let mut v = input.clone();
    // A cell's environment may carry secrets, as an agent's env does: names only.
    if tool == "interpreter_run"
        && let Some(envs) = v.get("envs").and_then(Value::as_object)
    {
        let names: Vec<&String> = envs.keys().collect();
        v["envs"] = json!(names);
        return v;
    }
    let field = match tool {
        "fs_write" => "content",
        "exec" | "process_start" => "stdin",
        _ => return v,
    };
    if let Some(c) = v.get(field).and_then(Value::as_str) {
        let n = c.len();
        v[field] = json!(format!("<{n} bytes>"));
    }
    v
}

const SUMMARY_TEXT: usize = 4096;

fn clip(s: &str) -> String {
    if s.len() <= SUMMARY_TEXT {
        return s.to_owned();
    }
    let mut end = SUMMARY_TEXT;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}… ({} bytes)", &s[..end], s.len())
}

fn summarize(tool: &str, out: &Value) -> Value {
    match tool {
        "fs_read" => json!({"size": out["size"], "eof": out["eof"]}),
        // The link carries the handoff's secret.
        "display_handoff" => {
            let mut v = out.clone();
            if let Some(o) = v.as_object_mut() {
                o.remove("link");
            }
            v
        }
        "display_screenshot" => {
            let mut v = image_summary(out);
            if let Some(m) = out["marks"].as_array() {
                v["marks"] = json!(m.len());
            }
            v
        }
        // What is on the screen may be private: how much was found, not what.
        "display_find" => {
            json!({"nodes": out["nodes"].as_array().map_or(0, Vec::len), "walked": out["walked"]})
        }
        "display_read_text" => {
            json!({"matches": out["matches"].as_array().map_or(0, Vec::len), "cpu_ms": out["cpu_ms"]})
        }
        "display_act" => {
            let mut v = out.clone();
            if !out["image"].is_null() {
                v["image"] = image_summary(&out["image"]);
            }
            // Each screenshot in the list too: the journal keeps no screen.
            if let Some(results) = v["results"].as_array_mut() {
                for r in results.iter_mut().filter(|r| !r["image"].is_null()) {
                    r["image"] = image_summary(&r["image"]);
                }
            }
            v
        }
        "exec" | "interpreter_run" => {
            let mut v = out.clone();
            for k in ["stdout", "stderr"] {
                if let Some(s) = out[k].as_str() {
                    v[k] = json!(clip(s));
                }
            }
            v
        }
        _ => out.clone(),
    }
}

/// An image's format and size, without its bytes.
fn image_summary(image: &Value) -> Value {
    let bytes = image["data"].as_str().map_or(0, |d| d.len() / 4 * 3);
    json!({"format": image["format"], "width": image["width"], "height": image["height"], "bytes": bytes})
}

pub(crate) async fn check_fs(
    mgr: &AgentManager,
    live: &Live,
    principal: &str,
    tool: &str,
    rel: &Path,
    want: Access,
) -> Result<(), ApiErr> {
    let p = files::in_sandbox(rel);
    if basera_policy::allowed(&live.effective.fs, &p).contains(want) {
        return Ok(());
    }
    let layer = basera_policy::denied_by(&live.layers, &p, want).unwrap_or("policy");
    denied(layer);
    let action = if want.contains(Access::WRITE) {
        "write"
    } else {
        "read"
    };
    mgr.journal(
        live,
        "policy_denied",
        principal,
        json!({"tool": tool, "path": p, "action": action, "layer": layer}),
    )
    .await;
    Err(ApiErr::forbidden(
        "policy_denied",
        format!(
            "the {layer} policy layer denies {action} on {}",
            p.display()
        ),
    ))
}

pub(crate) async fn fs_blocking<T: Send + 'static>(
    live: &Live,
    f: impl FnOnce(&cap_std::fs::Dir) -> files::Result<T> + Send + 'static,
) -> Result<T, ApiErr> {
    let ws = live.workspace.clone();
    tokio::task::spawn_blocking(move || {
        let dir = files::open(&ws)?;
        f(&dir)
    })
    .await
    .map_err(ApiErr::internal)?
    .map_err(fs_err)
}

/// Writes `bytes` at `offset`, or as the whole file when `None`: inside the sandbox when its
/// runtime makes workspace changes there (see [`basera_platform::Isolator::files`]), else here.
async fn write_file(
    live: &Live,
    rel: PathBuf,
    bytes: Vec<u8>,
    offset: Option<u64>,
) -> Result<u64, ApiErr> {
    let Some(sandbox) = live.runtime.files(&live.worker) else {
        return fs_blocking(live, move |d| files::write(d, &rel, &bytes, offset)).await;
    };
    let at = WriteAt {
        offset: offset.unwrap_or(0),
        create: true,
        truncate: offset.is_none(),
        sync: false,
    };
    let mut w = sandbox
        .write(&rel, at)
        .await
        .map_err(|e| file_err(live, e))?;
    // A failed write is explained by `finish`.
    let _ = w.write(&bytes).await;
    w.finish().await.map_err(|e| file_err(live, e))
}

/// Like [`write_file`], for `fs_remove`. The workspace root takes the host path, which refuses it.
async fn remove_path(live: &Live, rel: PathBuf, recursive: bool) -> Result<bool, ApiErr> {
    match live.runtime.files(&live.worker) {
        Some(sandbox) if !rel.as_os_str().is_empty() => sandbox
            .remove(&rel, recursive)
            .await
            .map_err(|e| file_err(live, e)),
        _ => fs_blocking(live, move |d| files::remove(d, &rel, recursive)).await,
    }
}

/// Like [`write_file`], for `fs_move`; the moved entry is read here either way.
async fn move_path(live: &Live, from: PathBuf, to: PathBuf) -> Result<files::Entry, ApiErr> {
    match live.runtime.files(&live.worker) {
        Some(sandbox) if !from.as_os_str().is_empty() && !to.as_os_str().is_empty() => {
            sandbox
                .rename(&from, &to)
                .await
                .map_err(|e| file_err(live, e))?;
            fs_blocking(live, move |d| files::entry(d, &to)).await
        }
        _ => fs_blocking(live, move |d| files::rename(d, &from, &to)).await,
    }
}

async fn dispatch(
    mgr: &Arc<AgentManager>,
    live: &Arc<Live>,
    principal: &str,
    tool: &str,
    input: Value,
    sink: Option<mpsc::Sender<Chunk>>,
    signals: Option<mpsc::Receiver<Signal>>,
) -> Result<Value, ApiErr> {
    match tool {
        "exec" => {
            let i: ExecIn = parse(tool, input)?;
            let program = i.program.clone();
            let limits = ExecLimits {
                timeout: i
                    .timeout_ms
                    .map(Duration::from_millis)
                    .unwrap_or(DEFAULT_TIMEOUT),
                ..Default::default()
            };
            let spec = exec_spec(i.program, i.args, i.env, i.cwd, i.stdin, &live.env())?;
            let out = live
                .runtime
                .exec(
                    &live.worker,
                    &spec,
                    limits,
                    ExecIo {
                        sink,
                        signals,
                        started: None,
                    },
                )
                .await
                .map_err(|e| sandbox_err(live, e))?;
            if out.timed_out {
                return Err(ApiErr::new(
                    StatusCode::GATEWAY_TIMEOUT,
                    "deadline_exceeded",
                    format!(
                        "{program} ran past its {}ms limit and was killed with its process group",
                        limits.timeout.as_millis()
                    ),
                ));
            }
            if let Some(f) = &out.setup_failure {
                if f.is_denial() {
                    denied("sandbox");
                    mgr.journal(live, "policy_denied", principal, json!({"tool": tool, "program": program, "stage": f.stage, "errno": f.errno})).await;
                    return Err(ApiErr::forbidden(
                        "policy_denied",
                        format!("the sandbox refused to run {program}: {}", f.message),
                    ));
                }
                let code = if f.errno == 2 {
                    StatusCode::NOT_FOUND
                } else {
                    StatusCode::BAD_REQUEST
                };
                return Err(ApiErr::new(
                    code,
                    "exec_failed",
                    format!("{program} did not start: {}", f.message),
                ));
            }
            let mut res = json!({"stdout": out.stdout, "stderr": out.stderr, "exit_code": out.exit_code, "truncated": out.truncated});
            if out.oom_killed {
                res["oom_killed"] = json!(true);
            }
            Ok(res)
        }
        "interpreter_run" => interpreter_cell(live, input, None, true).await,
        "display_screenshot" if input.get("marks").is_some() => {
            let mut input = input.clone();
            let from: super::display::MarksFrom = serde_json::from_value(input["marks"].take())
                .map_err(|e| ApiErr::invalid(format!("marks: {e}"), vec![]))?;
            if let Some(o) = input.as_object_mut() {
                o.remove("marks");
            }
            let q: super::display::ShotQuery = parse(tool, input)?;
            let img = super::display::marked_of(mgr, live, from, &q).await?;
            serde_json::to_value(img).map_err(ApiErr::internal)
        }
        "display_find" => {
            let q: basera_api::display::A11yQuery = parse(tool, input)?;
            let t = super::display::a11y_of(live, q).await?;
            serde_json::to_value(t).map_err(ApiErr::internal)
        }
        "display_read_text" => {
            #[derive(serde::Deserialize)]
            #[serde(deny_unknown_fields)]
            struct In {
                #[serde(default)]
                find: Option<String>,
                #[serde(default)]
                region: Option<basera_api::display::Rect>,
            }
            let i: In = parse(tool, input)?;
            let o = super::display::text_of(mgr, live, i.region, i.find).await?;
            serde_json::to_value(o).map_err(ApiErr::internal)
        }
        "display_screenshot" => {
            let q: super::display::ShotQuery = parse(tool, input)?;
            let shot = super::display::screenshot_of(live, &q).await?;
            super::recording::saw_shot(mgr, live, &q, &shot).await;
            match shot {
                super::display::Shot::Image(image, _) => {
                    serde_json::to_value(image).map_err(ApiErr::internal)
                }
                super::display::Shot::Unchanged(token) => {
                    Ok(json!({"unchanged": true, "token": token}))
                }
            }
        }
        "display_act" => {
            let body = serde_json::to_vec(&input).map_err(ApiErr::internal)?;
            let (actions, opts) = super::display::parse_actions(&body)?;
            super::control::agent_may_act(mgr, live, &actions).await?;
            let recorded =
                super::recording::act(mgr, live, principal, "tool", actions.clone(), &opts).await;
            let r = match recorded {
                Some(r) => r?,
                None => super::display::act_on(live, actions, &opts).await?,
            };
            serde_json::to_value(r).map_err(ApiErr::internal)
        }
        "display_handoff" => {
            #[derive(serde::Deserialize)]
            #[serde(deny_unknown_fields)]
            struct In {
                message: String,
                #[serde(default)]
                timeout_s: Option<u64>,
            }
            let i: In = parse(tool, input)?;
            let req = basera_api::display::ControlRequest {
                holder: basera_api::display::Holder::Human,
                message: Some(i.message),
                timeout_s: i.timeout_s,
            };
            let c = super::control::set(mgr, live, principal, req).await?;
            serde_json::to_value(c).map_err(ApiErr::internal)
        }
        "fs_read" => {
            let i: PathIn = parse(tool, input)?;
            let rel = files::resolve(&i.path, i.cwd.as_deref()).map_err(fs_err)?;
            check_fs(mgr, live, principal, tool, &rel, Access::READ).await?;
            let b64 = is_base64(&i.encoding)?;
            let (offset, length) = (i.offset.unwrap_or(0), i.length);
            let r = fs_blocking(live, move |d| files::read(d, &rel, offset, length, b64)).await?;
            Ok(json!({"content": r.content, "size": r.size, "eof": r.eof}))
        }
        "fs_write" => {
            let i: PathIn = parse(tool, input)?;
            let rel = files::resolve(&i.path, i.cwd.as_deref()).map_err(fs_err)?;
            check_fs(mgr, live, principal, tool, &rel, Access::WRITE).await?;
            let b64 = is_base64(&i.encoding)?;
            let content = i
                .content
                .ok_or_else(|| ApiErr::invalid("content is required", vec![]))?;
            let bytes = files::decode(&content, b64).map_err(fs_err)?;
            let n = write_file(live, rel.clone(), bytes, i.offset).await?;
            mgr.journal(
                live,
                "fs_write",
                principal,
                json!({"path": files::in_sandbox(&rel), "bytes": n, "offset": i.offset}),
            )
            .await;
            Ok(json!({"bytes_written": n}))
        }
        "fs_list" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct In {
                #[serde(default)]
                path: Option<String>,
                #[serde(default)]
                cwd: Option<String>,
                #[serde(default)]
                recursive: bool,
                #[serde(default)]
                max_count: Option<usize>,
            }
            let i: In = parse(tool, input)?;
            let rel = files::resolve(i.path.as_deref().unwrap_or("."), i.cwd.as_deref())
                .map_err(fs_err)?;
            check_fs(mgr, live, principal, tool, &rel, Access::READ).await?;
            let (rec, max) = (i.recursive, i.max_count.unwrap_or(1000).clamp(1, 100_000));
            let entries = fs_blocking(live, move |d| files::list(d, &rel, rec, max)).await?;
            Ok(json!({"entries": entries}))
        }
        "fs_stat" | "fs_exists" => {
            let i: PathIn = parse(tool, input)?;
            let rel = files::resolve(&i.path, i.cwd.as_deref()).map_err(fs_err)?;
            check_fs(mgr, live, principal, tool, &rel, Access::READ).await?;
            let r = fs_blocking(live, move |d| match files::entry(d, &rel) {
                Ok(e) => Ok(Some(e)),
                Err(FsError::NotFound(_)) => Ok(None),
                Err(e) => Err(e),
            })
            .await?;
            match (tool, r) {
                ("fs_exists", r) => Ok(json!({"exists": r.is_some(), "entry": r})),
                (_, Some(e)) => Ok(json!({"entry": e})),
                (_, None) => Err(ApiErr::not_found(format!("{} does not exist", i.path))),
            }
        }
        "fs_remove" => {
            let i: PathIn = parse(tool, input)?;
            let rel = files::resolve(&i.path, i.cwd.as_deref()).map_err(fs_err)?;
            check_fs(mgr, live, principal, tool, &rel, Access::WRITE).await?;
            let rec = i.recursive.unwrap_or(false);
            let removed = remove_path(live, rel.clone(), rec).await?;
            if removed {
                mgr.journal(
                    live,
                    "fs_remove",
                    principal,
                    json!({"path": files::in_sandbox(&rel)}),
                )
                .await;
            }
            Ok(json!({"removed": removed}))
        }
        "fs_move" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct In {
                source: String,
                destination: String,
                #[serde(default)]
                cwd: Option<String>,
            }
            let i: In = parse(tool, input)?;
            let from = files::resolve(&i.source, i.cwd.as_deref()).map_err(fs_err)?;
            let to = files::resolve(&i.destination, i.cwd.as_deref()).map_err(fs_err)?;
            check_fs(mgr, live, principal, tool, &from, Access::WRITE).await?;
            check_fs(mgr, live, principal, tool, &to, Access::WRITE).await?;
            let e = move_path(live, from.clone(), to.clone()).await?;
            mgr.journal(
                live,
                "fs_move",
                principal,
                json!({"from": files::in_sandbox(&from), "to": files::in_sandbox(&to)}),
            )
            .await;
            Ok(json!({"entry": e}))
        }
        "process_start" => start_process(mgr, live, principal, parse(tool, input)?, false).await,
        "process_get" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct In {
                process_id: String,
                #[serde(default)]
                wait: bool,
            }
            let i: In = parse(tool, input)?;
            let p = live
                .procs
                .get(&i.process_id)
                .ok_or_else(|| ApiErr::not_found(format!("no process {}", i.process_id)))?;
            let (state, code) = if i.wait {
                match tokio::time::timeout(DEFAULT_TIMEOUT, p.wait()).await {
                    Ok(s) => s,
                    Err(_) => p.state(),
                }
            } else {
                p.state()
            };
            Ok(with_oom(
                json!({"process_id": p.id, "state": state, "exit_code": code, "started_at": p.started_at, "command": p.spec_command}),
                &p,
            ))
        }
        "process_list" => {
            let list: Vec<Value> = live
                .procs
                .all()
                .iter()
                .map(|p| {
                    let (state, code) = p.state();
                    with_oom(
                        json!({"process_id": p.id, "name": p.name, "args": p.args, "cwd": p.cwd, "state": state, "exit_code": code, "started_at": p.started_at, "command": p.spec_command}),
                        p,
                    )
                })
                .collect();
            Ok(json!({"processes": list}))
        }
        "process_logs" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct In {
                process_id: String,
                #[serde(default)]
                cursor: u64,
            }
            let i: In = parse(tool, input)?;
            let p = live
                .procs
                .get(&i.process_id)
                .ok_or_else(|| ApiErr::not_found(format!("no process {}", i.process_id)))?;
            let (entries, cursor, dropped) = p.read(i.cursor);
            Ok(
                json!({"entries": entries, "cursor": cursor, "dropped": dropped, "state": p.state().0}),
            )
        }
        "process_kill" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct In {
                process_id: String,
                #[serde(default)]
                signal: Option<i32>,
            }
            let i: In = parse(tool, input)?;
            let p = live
                .procs
                .get(&i.process_id)
                .ok_or_else(|| ApiErr::not_found(format!("no process {}", i.process_id)))?;
            let sig = match i.signal.unwrap_or(0) {
                0 | 15 => Signal::Term,
                1 => Signal::Hup,
                2 => Signal::Int,
                3 => Signal::Quit,
                9 => Signal::Kill,
                other => {
                    return Err(ApiErr::invalid(
                        format!("unsupported signal {other}; use 1, 2, 3, 9 or 15"),
                        vec![],
                    ));
                }
            };
            let running = p.state().0 == State::Running;
            if running {
                p.kill_requested
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                let _ = p.signals.send(sig).await;
            }
            Ok(json!({"process_id": p.id, "signalled": running}))
        }
        _ => Err(ApiErr::not_found(format!("no tool {tool:?}"))),
    }
}

/// Waits for a background process in the background and records its end, unless the agent is
/// checkpointed meanwhile: the command lives on in the checkpoint, to be reattached.
pub(super) fn follow_process(
    mgr: &Arc<AgentManager>,
    live: &Arc<Live>,
    p: &Arc<procs::Proc>,
    principal: &str,
    run: impl std::future::Future<
        Output = Result<basera_platform::ExecOutput, basera_platform::PlatformError>,
    > + Send
    + 'static,
) {
    let (mgr, live, p, principal) = (mgr.clone(), live.clone(), p.clone(), principal.to_owned());
    tokio::spawn(async move {
        let out = run.await;
        if p.parking.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        let (state, code, detail) = match out {
            Ok(o) if o.setup_failure.is_some() => {
                (State::Failed, None, o.setup_failure.map(|f| f.message))
            }
            Ok(o) if o.timed_out || p.kill_requested.load(std::sync::atomic::Ordering::SeqCst) => {
                (State::Killed, Some(o.exit_code), None)
            }
            Ok(o) => {
                p.oom_killed
                    .store(o.oom_killed, std::sync::atomic::Ordering::SeqCst);
                (State::Exited, Some(o.exit_code), None)
            }
            Err(e) => (State::Failed, None, Some(e.to_string())),
        };
        p.finish(state, code);
        mgr.journal(
            &live,
            "process_exit",
            &principal,
            with_oom(
                json!({"process_id": p.id, "state": state, "exit_code": code, "detail": detail}),
                &p,
            ),
        )
        .await;
    });
}

/// Starts the agent's `spec.command` as a background process. One that can't start is
/// journalled; the agent runs on without it.
pub(super) async fn start_command(mgr: &Arc<AgentManager>, live: &Arc<Live>, command: &[String]) {
    let Some((program, args)) = command.split_first() else {
        return;
    };
    let i = ProcIn {
        program: program.clone(),
        args: Some(args.to_vec()),
        env: None,
        cwd: None,
        // Like a pod's main process it lives as long as the agent, not a background process's 24h.
        max_lifetime_ms: Some(u64::MAX),
        stdin: None,
    };
    if let Err(e) = start_process(mgr, live, CONTROLLER, i, true).await {
        tracing::warn!(agent = %live.name, error = %e.1.message, "the agent's command did not start");
        mgr.journal(
            live,
            "command_failed",
            CONTROLLER,
            json!({"program": program, "reason": e.1.message}),
        )
        .await;
    }
}

async fn start_process(
    mgr: &Arc<AgentManager>,
    live: &Arc<Live>,
    principal: &str,
    i: ProcIn,
    spec_command: bool,
) -> Result<Value, ApiErr> {
    let cwd = i.cwd.clone().unwrap_or_else(|| "/workspace".into());
    let limits = ExecLimits {
        timeout: i
            .max_lifetime_ms
            .map(Duration::from_millis)
            .unwrap_or(MAX_LIFETIME),
        ..Default::default()
    };
    let spec = exec_spec(i.program, i.args, i.env, i.cwd, i.stdin, &live.env())?;
    let (sig_tx, sig_rx) = mpsc::channel(4);
    let proc_ = live.procs.insert(
        spec.program.clone(),
        spec.args.clone(),
        cwd,
        sig_tx,
        spec_command,
    );
    let (chunk_tx, mut chunk_rx) = mpsc::channel::<Chunk>(256);
    let logger = proc_.clone();
    tokio::spawn(async move {
        while let Some(c) = chunk_rx.recv().await {
            logger.push(c);
        }
    });
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let p = proc_.clone();
    tokio::spawn(async move {
        if let Ok(id) = started_rx.await {
            p.cmd.store(id, std::sync::atomic::Ordering::SeqCst);
        }
    });
    let live2 = live.clone();
    follow_process(mgr, live, &proc_, principal, async move {
        live2
            .runtime
            .exec(
                &live2.worker,
                &spec,
                limits,
                ExecIo {
                    sink: Some(chunk_tx),
                    signals: Some(sig_rx),
                    started: Some(started_tx),
                },
            )
            .await
    });
    mgr.journal(
        live,
        "process_start",
        principal,
        json!({"process_id": proc_.id, "program": proc_.name, "args": proc_.args}),
    )
    .await;
    Ok(
        json!({"process_id": proc_.id, "state": procs::State::Running, "started_at": proc_.started_at}),
    )
}
