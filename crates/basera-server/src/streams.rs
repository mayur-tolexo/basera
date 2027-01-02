//! Exec, attach and file transfer beside the tool calls, in the spirit of `kubectl exec`,
//! `attach` and `cp`: streamed exec, process logs, raw file bytes with ranges, and terminals over
//! a WebSocket. A platform's own protocol (an SDK's REST surface, its terminal) is an adapter over
//! these and the tools, outside Basera (ADR-045).
//!
//! Every handler takes an already-resolved [`Target`], so the resource API and routers serve the
//! same behaviour. Streams are NDJSON: one JSON object per line, bytes base64.

use crate::agents::files::{self, FsError};
use crate::agents::tools;
use crate::agents::{AgentManager, Live, OwnedBusy};
use crate::error::ApiErr;
use axum::body::{Body, Bytes};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use basera_platform::{Chunk, ExecSpec, FileWriter, PtyInput, PtySize, Signal, WriteAt};
use basera_policy::Access;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::sync::{broadcast, mpsc, watch};
use tokio_stream::StreamExt as _;

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;

/// Largest body one raw write takes; bigger files go up in pieces with `Content-Range`.
const MAX_RAW_WRITE: u64 = 4 << 30;
/// Output a detached terminal keeps for its next client.
const RING: usize = 256 * 1024;
/// How long a terminal waits for its client to come back.
const REATTACH: Duration = Duration::from_secs(5 * 60);
/// How long a `persistent` terminal waits.
const REATTACH_PERSISTENT: Duration = Duration::from_secs(30 * 60);
/// How long a terminal that ended stays, so a client that missed its exit can read it.
const AFTER_EXIT: Duration = Duration::from_secs(5 * 60);

/// The agent a call acts on, and who is calling.
#[derive(Clone)]
pub struct Target {
    pub mgr: Arc<AgentManager>,
    pub tenant: String,
    pub agent: String,
    pub principal: String,
}

impl std::fmt::Debug for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Target")
            .field("tenant", &self.tenant)
            .field("agent", &self.agent)
            .field("principal", &self.principal)
            .finish()
    }
}

impl Target {
    async fn live(&self) -> Result<Arc<Live>, ApiErr> {
        self.mgr.live(&self.tenant, &self.agent).await
    }

    async fn live_busy(&self) -> Result<(Arc<Live>, OwnedBusy), ApiErr> {
        self.mgr.live_busy(&self.tenant, &self.agent).await
    }

    async fn journal(&self, live: &Live, kind: &'static str, payload: Value) {
        self.mgr.journal(live, kind, &self.principal, payload).await;
    }
}

fn body_json(body: &Bytes) -> Result<Value, ApiErr> {
    if body.is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_slice(body).map_err(|e| ApiErr::bad_request(format!("body: {e}")))
}

fn parse<T: for<'de> Deserialize<'de>>(what: &str, v: Value) -> Result<T, ApiErr> {
    serde_json::from_value(v)
        .map_err(|e| ApiErr::invalid(format!("invalid {what} input"), vec![e.to_string()]))
}

/// A stream of JSON lines. Ends when the sender drops.
fn ndjson<T: serde::Serialize + Send + 'static>(rx: mpsc::Receiver<T>) -> Response {
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx).map(|v| {
        let mut line = serde_json::to_vec(&v).unwrap_or_default();
        line.push(b'\n');
        Ok::<_, std::convert::Infallible>(Bytes::from(line))
    });
    Response::builder()
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .header(header::CACHE_CONTROL, "no-cache")
        // Proxies must not hold lines back.
        .header("x-accel-buffering", "no")
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn chunk_event(c: Chunk) -> Value {
    match c {
        Chunk::Stdout(d) => json!({"stdout": B64.encode(d)}),
        Chunk::Stderr(d) => json!({"stderr": B64.encode(d)}),
    }
}

fn error_event(e: &ApiErr) -> Value {
    json!({"error": {"code": e.1.code, "message": e.1.message}})
}

// ---- interpreter ----

/// How often a silent streamed cell sends a keepalive, so proxies keep the stream open.
const CELL_KEEPALIVE: Duration = Duration::from_secs(30);

/// `interpreter_run` as NDJSON: `{"stream": "stdout"|"stderr", "text"}`, `{"result": {mime:
/// data}, "main"}` and `{"error": {...}}` as they happen, `{"keepalive": true}` after 30 s of
/// silence, then `{"end": reason, "generation", "execution_count", "truncated"}`.
pub async fn interpreter(t: Target, body: Bytes) -> Result<Response, ApiErr> {
    let input = body_json(&body)?;
    // An unknown agent or a stopped runtime is a plain error, before any stream starts.
    t.live().await?;
    let (tx, rx) = mpsc::channel(256);
    tokio::spawn(async move {
        let (ev_tx, mut ev_rx) = mpsc::channel(256);
        let run =
            tools::interpreter_stream(&t.mgr, &t.tenant, &t.agent, &t.principal, input, ev_tx);
        tokio::pin!(run);
        let result = loop {
            tokio::select! {
                r = &mut run => break r,
                Some(ev) = ev_rx.recv() => {
                    if tx.send(cell_event(ev)).await.is_err() {
                        // The client went away; the cell finishes on its own.
                    }
                }
                _ = tokio::time::sleep(CELL_KEEPALIVE) => {
                    let _ = tx.send(json!({"keepalive": true})).await;
                }
            }
        };
        while let Ok(ev) = ev_rx.try_recv() {
            let _ = tx.send(cell_event(ev)).await;
        }
        let last = match result {
            Ok(v) => json!({
                "end": v["end_reason"], "generation": v["generation"],
                "execution_count": v["execution_count"], "truncated": v["truncated"],
            }),
            Err(e) => error_event(&e),
        };
        let _ = tx.send(last).await;
    });
    Ok(ndjson(rx))
}

fn cell_event(ev: basera_platform::InterpreterEvent) -> Value {
    use basera_platform::InterpreterEvent as E;
    match ev {
        E::Stdout(t) => json!({"stream": "stdout", "text": t}),
        E::Stderr(t) => json!({"stream": "stderr", "text": t}),
        E::Result(r) => json!({"result": r.data, "main": r.main}),
        E::Error(e) => {
            json!({"error": {"name": e.name, "value": e.value, "traceback": e.traceback.lines().collect::<Vec<_>>()}})
        }
    }
}

// ---- exec ----

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecReq {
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
    /// Keep running if the client goes away; the output is then dropped.
    #[serde(default)]
    detach: bool,
}

/// Chunks of a streamed exec's output queued on their way to the reader, each up to 64 KiB.
const EXEC_QUEUE: usize = 16;

/// `exec` as NDJSON: `{"stdout"|"stderr": base64}` as output arrives, then `{"exit": code}` or
/// `{"error": {...}}`. A client that hangs up kills the program unless it asked to `detach`.
pub async fn exec(t: Target, body: Bytes) -> Result<Response, ApiErr> {
    let req: ExecReq = parse("exec", body_json(&body)?)?;
    // An unknown agent or a stopped runtime is a plain error, before any stream starts.
    t.live().await?;
    let input = json!({
        "program": req.program, "args": req.args, "env": req.env, "cwd": req.cwd,
        "timeout_ms": req.timeout_ms, "stdin": req.stdin,
    });
    // Small: what these hold, a slow reader must take before it sees the exit.
    let (tx, rx) = mpsc::channel(EXEC_QUEUE);
    let detach = req.detach;
    tokio::spawn(async move {
        let (chunk_tx, mut chunk_rx) = mpsc::channel::<Chunk>(EXEC_QUEUE);
        let (sig_tx, sig_rx) = mpsc::channel::<Signal>(1);
        let out = tx.clone();
        let forward = tokio::spawn(async move {
            let mut gone = false;
            loop {
                tokio::select! {
                    c = chunk_rx.recv() => match c {
                        Some(c) if !gone => {
                            if out.send(chunk_event(c)).await.is_err() {
                                gone = true;
                                if !detach {
                                    let _ = sig_tx.send(Signal::Kill).await;
                                }
                            }
                        }
                        Some(_) => {}
                        None => return,
                    },
                    _ = out.closed(), if !gone => {
                        gone = true;
                        if !detach {
                            let _ = sig_tx.send(Signal::Kill).await;
                        }
                    }
                }
            }
        });
        let result = tools::exec_stream(
            &t.mgr,
            &t.tenant,
            &t.agent,
            &t.principal,
            input,
            chunk_tx,
            Some(sig_rx),
        )
        .await;
        let _ = forward.await;
        let last = match result {
            Ok(v) if v["oom_killed"] == true => json!({"exit": v["exit_code"], "oom_killed": true}),
            Ok(v) => json!({"exit": v["exit_code"]}),
            Err(e) => error_event(&e),
        };
        let _ = tx.send(last).await;
    });
    Ok(ndjson(rx))
}

// ---- process logs ----

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct LogsReq {
    process_id: String,
    #[serde(default)]
    follow: bool,
    /// The cursor a previous read ended at; 0 for everything still kept.
    #[serde(default)]
    since: u64,
}

/// A background process's output as NDJSON. Without `follow` it ends at what is there now with
/// `{"cursor", "state"}`; with it, it carries on until the process ends.
pub async fn process_logs(t: Target, body: Bytes) -> Result<Response, ApiErr> {
    let req: LogsReq = parse("process logs", body_json(&body)?)?;
    let live = t.live().await?;
    let proc = live
        .procs
        .get(&req.process_id)
        .ok_or_else(|| ApiErr::not_found(format!("no process {}", req.process_id)))?;
    t.journal(
        &live,
        "tool_call",
        json!({"tool": "process_logs", "input": {"process_id": req.process_id, "follow": req.follow}}),
    )
    .await;
    let (tx, rx) = mpsc::channel(256);
    tokio::spawn(async move {
        let mut cursor = req.since;
        loop {
            let (entries, next, dropped) = proc.read(cursor);
            if dropped && tx.send(json!({"dropped": true})).await.is_err() {
                return;
            }
            for e in entries {
                if tx
                    .send(json!({e.stream: B64.encode(e.data)}))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            cursor = next;
            let (state, code) = proc.state();
            let running = state == crate::agents::procs::State::Running;
            if !req.follow || !running {
                let mut end = json!({"cursor": cursor, "state": state});
                if let Some(c) = code {
                    end["exit"] = json!(c);
                }
                if proc.oom_killed.load(std::sync::atomic::Ordering::SeqCst) {
                    end["oom_killed"] = json!(true);
                }
                let _ = tx.send(end).await;
                return;
            }
            tokio::select! {
                _ = proc.wait() => {}
                _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                _ = tx.closed() => return,
            }
        }
    });
    Ok(ndjson(rx))
}

// ---- raw files ----

#[derive(Debug, Deserialize)]
pub struct RawQuery {
    path: String,
    #[serde(default)]
    cwd: Option<String>,
}

/// A single `Range: bytes=...` as an inclusive span of a `size`-byte file. `Ok(None)` means
/// serve the whole file: no header, or one HTTP lets a server ignore (malformed, several ranges).
fn byte_range(h: Option<&HeaderValue>, size: u64) -> Result<Option<(u64, u64)>, ()> {
    let Some(spec) = h
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().strip_prefix("bytes="))
    else {
        return Ok(None);
    };
    let Some((a, b)) = spec.split_once('-').filter(|_| !spec.contains(',')) else {
        return Ok(None);
    };
    let (a, b) = (a.trim(), b.trim());
    if a.is_empty() {
        // A suffix: the last `b` bytes.
        return match b.parse::<u64>() {
            Ok(0) => Err(()),
            Ok(_) if size == 0 => Err(()),
            Ok(n) => Ok(Some((size.saturating_sub(n), size - 1))),
            Err(_) => Ok(None),
        };
    }
    let Ok(start) = a.parse::<u64>() else {
        return Ok(None);
    };
    let end = match b {
        "" => u64::MAX,
        b => match b.parse::<u64>() {
            Ok(e) if e >= start => e,
            _ => return Ok(None),
        },
    };
    if start >= size {
        return Err(());
    }
    Ok(Some((start, end.min(size - 1))))
}

/// A `Content-Range: bytes start-end/total` on a write; `total` may be `*`.
fn content_range(h: &HeaderValue) -> Result<(u64, u64, Option<u64>), ApiErr> {
    let bad =
        || ApiErr::bad_request("Content-Range must be bytes START-END/TOTAL (TOTAL may be *)");
    let v = h.to_str().map_err(|_| bad())?.trim();
    let (span, total) = v
        .strip_prefix("bytes ")
        .and_then(|r| r.split_once('/'))
        .ok_or_else(bad)?;
    let (a, b) = span.split_once('-').ok_or_else(bad)?;
    let start: u64 = a.trim().parse().map_err(|_| bad())?;
    let end: u64 = b.trim().parse().map_err(|_| bad())?;
    let total = match total.trim() {
        "*" => None,
        t => Some(t.parse::<u64>().map_err(|_| bad())?),
    };
    // `end == u64::MAX` would overflow the piece's length.
    if end < start || end == u64::MAX || total.is_some_and(|t| end >= t) {
        return Err(bad());
    }
    Ok((start, end, total))
}

fn http_date(t: SystemTime) -> String {
    chrono::DateTime::<chrono::Utc>::from(t)
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string()
}

/// A regular file, opened once so its size and bytes can't come from two different files when
/// the agent replaces it by rename; with its length and modification time.
fn open_file(
    dir: &cap_std::fs::Dir,
    rel: &std::path::Path,
) -> files::Result<(cap_std::fs::File, u64, SystemTime)> {
    // Windows can't open a directory as a file; checked again on the handle below.
    regular(dir, rel)?;
    let mut opts = cap_std::fs::OpenOptions::new();
    opts.read(true);
    // A FIFO the agent made would block the open, and a blocking thread with it, forever.
    #[cfg(unix)]
    cap_std::fs::OpenOptionsExt::custom_flags(&mut opts, libc::O_NONBLOCK);
    let f = dir.open_with(rel, &opts)?;
    let m = f.metadata()?;
    if !m.is_file() {
        return Err(FsError::Invalid(format!(
            "{} is not a regular file",
            files::slash_path(rel)
        )));
    }
    let modified = m
        .modified()
        .map(|t| t.into_std())
        .unwrap_or(SystemTime::UNIX_EPOCH);
    Ok((f, m.len(), modified))
}

/// Refuses a path that exists and is not a regular file.
fn regular(dir: &cap_std::fs::Dir, rel: &std::path::Path) -> files::Result<()> {
    match dir.metadata(rel) {
        Ok(m) if !m.is_file() => Err(FsError::Invalid(format!(
            "{} is not a regular file",
            files::slash_path(rel)
        ))),
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
        _ => Ok(()),
    }
}

/// `HEAD .../files/raw?path=`: the file's size (`Content-Length`) and `Last-Modified`, so a
/// client can resume an interrupted upload or download.
pub async fn raw_head(t: Target, q: RawQuery) -> Result<Response, ApiErr> {
    let live = t.live().await?;
    let rel = files::resolve(&q.path, q.cwd.as_deref()).map_err(tools::fs_err)?;
    tools::check_fs(&t.mgr, &live, &t.principal, "fs_stat", &rel, Access::READ).await?;
    let r2 = rel.clone();
    let (_, size, modified) = tools::fs_blocking(&live, move |dir| open_file(dir, &r2)).await?;
    Response::builder()
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CONTENT_LENGTH, size)
        .header(header::LAST_MODIFIED, http_date(modified))
        .header(header::ACCEPT_RANGES, "bytes")
        .body(Body::empty())
        .map_err(ApiErr::internal)
}

/// `GET .../files/raw?path=`: the file's bytes, streamed. A `Range: bytes=` header gets a 206
/// with just that span.
pub async fn raw_read(t: Target, q: RawQuery, headers: &HeaderMap) -> Result<Response, ApiErr> {
    let live = t.live().await?;
    let rel = files::resolve(&q.path, q.cwd.as_deref()).map_err(tools::fs_err)?;
    tools::check_fs(&t.mgr, &live, &t.principal, "fs_read", &rel, Access::READ).await?;
    let r2 = rel.clone();
    let (file, size, modified) = tools::fs_blocking(&live, move |dir| {
        let (f, size, modified) = open_file(dir, &r2)?;
        Ok((f.into_std(), size, modified))
    })
    .await?;
    let Ok(range) = byte_range(headers.get(header::RANGE), size) else {
        let mut r = ApiErr::new(
            StatusCode::RANGE_NOT_SATISFIABLE,
            "range_not_satisfiable",
            format!("the file has {size} bytes"),
        )
        .into_response();
        if let Ok(v) = HeaderValue::from_str(&format!("bytes */{size}")) {
            r.headers_mut().insert(header::CONTENT_RANGE, v);
        }
        return Ok(r);
    };
    let (start, len) = match range {
        Some((a, b)) => (a, b - a + 1),
        None => (0, size),
    };
    t.journal(
        &live,
        "tool_call",
        json!({"tool": "fs_read", "input": {"path": q.path, "raw": true, "offset": start}, "size": len}),
    )
    .await;
    let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(8);
    tokio::task::spawn_blocking(move || {
        use std::io::{Read, Seek, SeekFrom};
        let mut f = file;
        if let Err(e) = f.seek(SeekFrom::Start(start)) {
            let _ = tx.blocking_send(Err(e));
            return;
        }
        let mut f = f.take(len);
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            match f.read(&mut buf) {
                Ok(0) => return,
                Ok(n) => {
                    if tx
                        .blocking_send(Ok(Bytes::copy_from_slice(&buf[..n])))
                        .is_err()
                    {
                        return;
                    }
                }
                Err(e) => {
                    let _ = tx.blocking_send(Err(e));
                    return;
                }
            }
        }
    });
    let mut resp = Response::builder()
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CONTENT_LENGTH, len)
        .header(header::LAST_MODIFIED, http_date(modified))
        .header(header::ACCEPT_RANGES, "bytes");
    if let Some((a, b)) = range {
        resp = resp
            .status(StatusCode::PARTIAL_CONTENT)
            .header(header::CONTENT_RANGE, format!("bytes {a}-{b}/{size}"));
    }
    resp.body(Body::from_stream(
        tokio_stream::wrappers::ReceiverStream::new(rx),
    ))
    .map_err(ApiErr::internal)
}

/// Whether a raw write reaches the disk before it answers: a piece of a resumable upload does,
/// since the client resumes from the size HEAD reports; a whole-file write is like fs_write.
fn synced(range: Option<(u64, u64, Option<u64>)>) -> bool {
    range.is_some()
}

/// Writes a request body into an open file, off the async threads. Returns the bytes written;
/// with `sync` they are on disk even when the body was cut short.
async fn copy_body(body: Body, file: std::fs::File, limit: u64, sync: bool) -> Result<u64, ApiErr> {
    let (tx, mut rx) = mpsc::channel::<Bytes>(8);
    let writer = tokio::task::spawn_blocking(move || -> std::io::Result<u64> {
        use std::io::Write;
        let mut f = file;
        let mut n = 0u64;
        while let Some(b) = rx.blocking_recv() {
            f.write_all(&b)?;
            n += b.len() as u64;
        }
        if sync {
            f.sync_all()?;
        }
        Ok(n)
    });
    let mut stream = body.into_data_stream();
    let mut total = 0u64;
    let mut failure = None;
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(b) => {
                total += b.len() as u64;
                if total > limit {
                    failure = Some(ApiErr::new(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "too_large",
                        format!("more than {limit} bytes"),
                    ));
                    break;
                }
                if tx.send(b).await.is_err() {
                    break;
                }
            }
            Err(e) => {
                failure = Some(ApiErr::bad_request(format!("body cut short: {e}")));
                break;
            }
        }
    }
    drop(tx);
    let written = writer
        .await
        .map_err(ApiErr::internal)?
        .map_err(|e| ApiErr::new(StatusCode::BAD_REQUEST, "io_error", e.to_string()))?;
    match failure {
        Some(e) => Err(e),
        None => Ok(written),
    }
}

/// [`copy_body`] into a file the runtime opened inside the sandbox.
async fn copy_body_into(
    body: Body,
    mut file: Box<dyn FileWriter>,
    limit: u64,
    live: &Live,
) -> Result<u64, ApiErr> {
    let mut stream = body.into_data_stream();
    let mut total = 0u64;
    let mut failure = None;
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(b) => {
                total += b.len() as u64;
                if total > limit {
                    failure = Some(ApiErr::new(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "too_large",
                        format!("more than {limit} bytes"),
                    ));
                    break;
                }
                // A failed write is explained by `finish`.
                if file.write(&b).await.is_err() {
                    break;
                }
            }
            Err(e) => {
                failure = Some(ApiErr::bad_request(format!("body cut short: {e}")));
                break;
            }
        }
    }
    let written = file.finish().await.map_err(|e| tools::file_err(live, e))?;
    match failure {
        Some(e) => Err(e),
        None => Ok(written),
    }
}

/// A gap would leave bytes nobody sent; the client resumes from what HEAD reports.
fn check_offset(start: u64, had: u64) -> Result<(), ApiErr> {
    if start > had {
        return Err(ApiErr::new(
            StatusCode::CONFLICT,
            "offset_mismatch",
            format!("the file has {had} bytes; resume at or before {had}"),
        ));
    }
    Ok(())
}

/// `PUT .../files/raw?path=`: the body becomes the file; parents are created. With
/// `Content-Range: bytes START-END/TOTAL` the body is written at START instead, which may not
/// pass the file's end; a range from 0 starts the file afresh and the one ending at TOTAL ends
/// it. Answers the size now on disk.
pub async fn raw_write(
    t: Target,
    q: RawQuery,
    headers: &HeaderMap,
    body: Body,
) -> Result<Response, ApiErr> {
    let range = headers
        .get(header::CONTENT_RANGE)
        .map(content_range)
        .transpose()?;
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    // Refused before the file is opened, so an upload that can't fit never truncates it.
    let piece = range.map(|(a, b, _)| b - a + 1);
    if piece.or(declared).is_some_and(|n| n > MAX_RAW_WRITE) {
        return Err(ApiErr::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "too_large",
            format!("more than {MAX_RAW_WRITE} bytes; send it in pieces with Content-Range"),
        ));
    }
    // In the sandbox an upload is the agent's own write, which a freeze would stall.
    let (live, _busy) = t.live_busy().await?;
    let rel = files::resolve(&q.path, q.cwd.as_deref()).map_err(tools::fs_err)?;
    tools::check_fs(&t.mgr, &live, &t.principal, "fs_write", &rel, Access::WRITE).await?;
    let start = range.map_or(0, |(a, _, _)| a);
    let want = piece;
    let limit = want.unwrap_or(MAX_RAW_WRITE);
    let sandbox = live.runtime.files(&live.worker);
    let wrote = match &sandbox {
        None => {
            let r2 = rel.clone();
            let (file, had) = tools::fs_blocking(&live, move |dir| {
                files::make_parents(dir, &r2)?;
                regular(dir, &r2)?;
                let mut opts = cap_std::fs::OpenOptions::new();
                // Resuming needs the file to exist; a range from 0 starts it.
                opts.write(true).create(start == 0).truncate(start == 0);
                #[cfg(unix)]
                cap_std::fs::OpenOptionsExt::custom_flags(&mut opts, libc::O_NONBLOCK);
                let f = files::open_for_write(dir, &r2, &opts, start == 0)?;
                let m = f.metadata()?;
                if !m.is_file() {
                    return Err(FsError::Invalid(format!(
                        "{} is not a regular file",
                        files::slash_path(&r2)
                    )));
                }
                let had = m.len();
                Ok((f.into_std(), had))
            })
            .await?;
            check_offset(start, had)?;
            let file = {
                use std::io::{Seek, SeekFrom};
                let mut f = file;
                f.seek(SeekFrom::Start(start))
                    .map_err(|e| ApiErr::new(StatusCode::BAD_REQUEST, "io_error", e.to_string()))?;
                f
            };
            copy_body(body, file, limit, synced(range)).await
        }
        Some(sandbox) => {
            let r2 = rel.clone();
            tools::fs_blocking(&live, move |dir| regular(dir, &r2)).await?;
            let at = WriteAt {
                offset: start,
                create: start == 0,
                truncate: start == 0,
                sync: synced(range),
            };
            let w = sandbox
                .write(&rel, at)
                .await
                .map_err(|e| tools::file_err(&live, e))?;
            check_offset(start, w.size())?;
            copy_body_into(body, w, limit, &live).await
        }
    };
    // The last piece ends the file: bytes past TOTAL (an older, longer file) go.
    let last = match (range, &wrote) {
        // Only a complete piece: set_len on a short one would pad the file with zeros.
        (Some((start, end, Some(total))), Ok(n)) if end + 1 == total && *n == end - start + 1 => {
            Some(total)
        }
        _ => None,
    };
    if let (Some(sandbox), Some(total)) = (&sandbox, last) {
        sandbox
            .set_len(&rel, total)
            .await
            .map_err(|e| tools::file_err(&live, e))?;
    }
    let (r3, on_host) = (rel.clone(), sandbox.is_none());
    let size = tools::fs_blocking(&live, move |dir| {
        if let Some(total) = last.filter(|_| on_host) {
            let mut opts = cap_std::fs::OpenOptions::new();
            opts.write(true);
            dir.open_with(&r3, &opts)?.set_len(total)?;
        }
        Ok(dir.metadata(&r3)?.len())
    })
    .await?;
    let wrote = wrote.map_err(|e| match want {
        None if e.0 == StatusCode::PAYLOAD_TOO_LARGE => ApiErr::new(
            e.0,
            &e.1.code,
            format!("{}; send it in pieces with Content-Range", e.1.message),
        ),
        Some(w) if e.0 == StatusCode::PAYLOAD_TOO_LARGE => {
            ApiErr::bad_request(format!("the body is longer than the range's {w} bytes"))
        }
        _ => e,
    })?;
    if want.is_some_and(|w| wrote != w) {
        return Err(ApiErr::bad_request(format!(
            "the body has {wrote} bytes, not the range's {}; the file has {size}",
            want.unwrap_or_default()
        )));
    }
    t.journal(
        &live,
        "tool_call",
        json!({"tool": "fs_write", "input": {"path": q.path, "raw": true, "offset": start}, "size": wrote}),
    )
    .await;
    Ok(axum::Json(json!({"path": files::slash_path(&rel), "size": size})).into_response())
}

// ---- watches ----

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WatchReq {
    #[serde(default)]
    path: String,
    #[serde(default)]
    recursive: bool,
    /// 0 or absent: the server's longest.
    #[serde(default)]
    timeout_ms: Option<u64>,
}

/// Gives back an agent's watch slot when its stream ends.
struct WatchSlot(Arc<Live>);

impl Drop for WatchSlot {
    fn drop(&mut self) {
        self.0
            .watches
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// The contract answers a path that leaves the workspace with 400, as a bad request.
fn outside_is_bad(e: ApiErr) -> ApiErr {
    if e.1.code == "outside_workspace" {
        return ApiErr::new(StatusCode::BAD_REQUEST, "outside_workspace", e.1.message);
    }
    e
}

fn not_a_directory(path: &str) -> ApiErr {
    ApiErr::bad_request(format!("{path} is not a directory"))
}

/// `POST .../files/watch`: changes under a workspace directory as NDJSON, one [`WatchEvent`]
/// a line, until the client goes, the timeout passes or the agent stops; the last line is then
/// `{"type": "end", "reason"}`.
pub async fn watch(t: Target, body: Bytes) -> Result<Response, ApiErr> {
    use basera_platform::{PlatformError, WatchEnd, WatchEvent};
    use std::sync::atomic::Ordering;
    let req: WatchReq = parse("watch", body_json(&body)?)?;
    let rel = files::resolve(&req.path, None)
        .map_err(tools::fs_err)
        .map_err(outside_is_bad)?;
    let live = t.live().await?;
    tools::check_fs(&t.mgr, &live, &t.principal, "fs_watch", &rel, Access::READ).await?;
    let r2 = rel.clone();
    let is_dir = tools::fs_blocking(&live, move |dir| {
        let at = if r2.as_os_str().is_empty() {
            std::path::Path::new(".")
        } else {
            &r2
        };
        Ok(dir.metadata(at)?.is_dir())
    })
    .await
    .map_err(outside_is_bad)?;
    if !is_dir {
        return Err(not_a_directory(&req.path));
    }
    let (max, longest, max_depth) = t.mgr.watch_limits();
    let slot = WatchSlot(live.clone());
    if live.watches.fetch_add(1, Ordering::SeqCst) >= max {
        return Err(ApiErr::new(
            StatusCode::TOO_MANY_REQUESTS,
            "too_many_watches",
            format!("the agent already has {max} open watches"),
        ));
    }
    let mut events = live
        .runtime
        .watch(
            &live.worker,
            &live.workspace,
            &rel,
            req.recursive,
            max_depth,
        )
        .await
        .map_err(|e| match e {
            PlatformError::OutsideWorkspace(m) => {
                ApiErr::new(StatusCode::BAD_REQUEST, "outside_workspace", m)
            }
            PlatformError::Exhausted(m) => {
                ApiErr::new(StatusCode::TOO_MANY_REQUESTS, "too_many_watches", m)
            }
            PlatformError::Io(e) if e.kind() == std::io::ErrorKind::NotADirectory => {
                not_a_directory(&req.path)
            }
            e => tools::file_err(&live, e),
        })?;
    t.journal(
        &live,
        "tool_call",
        json!({"tool": "fs_watch", "input": {"path": req.path, "recursive": req.recursive}}),
    )
    .await;
    let timeout = match req.timeout_ms {
        None | Some(0) => longest,
        Some(ms) => Duration::from_millis(ms).min(longest),
    };
    let (tx, rx) = mpsc::channel(256);
    tokio::spawn(async move {
        let deadline = tokio::time::sleep(timeout);
        tokio::pin!(deadline);
        let reason = loop {
            tokio::select! {
                ev = events.recv() => match ev {
                    Some(WatchEvent::End { reason }) => break reason,
                    // A client that stops reading still ends at its deadline.
                    Some(ev) => tokio::select! {
                        sent = tx.send(ev) => if sent.is_err() { return },
                        _ = &mut deadline => break WatchEnd::Timeout,
                    },
                    // The sandbox went: suspended, deleted or dead.
                    None if live.suspending.load(Ordering::SeqCst)
                        && !live.deleting.load(Ordering::SeqCst) => break WatchEnd::Suspended,
                    None => break WatchEnd::Stopped,
                },
                _ = &mut deadline => break WatchEnd::Timeout,
                _ = tx.closed() => return,
            }
        };
        // Ended: its place and the runtime's watch go now, not once a slow client reads.
        drop(events);
        drop(slot);
        let _ = tx.send(WatchEvent::End { reason }).await;
    });
    Ok(ndjson(rx))
}

// ---- terminals ----

#[derive(Debug, Default, PartialEq, Eq)]
pub struct AttachQuery {
    /// The program; a shell when absent.
    command: Option<String>,
    /// Arguments, repeated: `arg=-l&arg=-c`.
    arg: Vec<String>,
    cwd: Option<String>,
    /// `KEY=VALUE`, repeated.
    env: Vec<String>,
    cols: Option<u16>,
    rows: Option<u16>,
    /// Reattach to a session, taking it over from any client it still has.
    session: Option<String>,
    /// Wait [`REATTACH_PERSISTENT`] for a client instead of [`REATTACH`].
    persistent: bool,
    /// `false`: no terminal; the program's stdio as binary pipes (see [`pipe_attach`]).
    pty: Option<bool>,
}

fn url_decode(s: &str) -> Result<String, ApiErr> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3])
                    .ok()
                    .and_then(|h| u8::from_str_radix(h, 16).ok())
                    .ok_or_else(|| ApiErr::bad_request("bad percent-encoding in the query"))?;
                out.push(hex);
                i += 2;
            }
            b'%' => return Err(ApiErr::bad_request("bad percent-encoding in the query")),
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8(out).map_err(|_| ApiErr::bad_request("the query is not UTF-8"))
}

fn flag(name: &str, v: &str) -> Result<bool, ApiErr> {
    match v {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(ApiErr::bad_request(format!("{name} must be true or false"))),
    }
}

/// A terminal's query: `arg` and `env` may repeat, which a plain query extractor can't hold.
pub fn attach_query(raw: Option<&str>) -> Result<AttachQuery, ApiErr> {
    let mut q = AttachQuery::default();
    for pair in raw.unwrap_or("").split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let v = url_decode(v)?;
        let num = |v: &str| {
            v.parse::<u16>()
                .map_err(|_| ApiErr::bad_request(format!("{k} must be a number")))
        };
        match url_decode(k)?.as_str() {
            "command" => q.command = Some(v),
            "arg" => q.arg.push(v),
            "env" => q.env.push(v),
            "cwd" => q.cwd = Some(v),
            "cols" => q.cols = Some(num(&v)?),
            "rows" => q.rows = Some(num(&v)?),
            "session" => q.session = Some(v),
            "persistent" => q.persistent = flag("persistent", &v)?,
            "pty" => q.pty = Some(flag("pty", &v)?),
            other => {
                return Err(ApiErr::bad_request(format!(
                    "unknown terminal option {other:?}"
                )));
            }
        }
    }
    Ok(q)
}

/// One terminal: its input, the output its next client replays, and how it ended.
struct Session {
    input: mpsc::Sender<PtyInput>,
    ring: Mutex<VecDeque<u8>>,
    live_out: broadcast::Sender<Bytes>,
    exit: watch::Receiver<Option<i32>>,
    attached: std::sync::atomic::AtomicBool,
    /// Bumped on every attach, so an old client's grace timer can tell it was replaced.
    attach_seq: std::sync::atomic::AtomicU64,
    /// The attach that owns the session; a client that no longer does lets go.
    owner: watch::Sender<u64>,
    /// How long it waits for a client.
    reattach: Duration,
}

type Sessions = Mutex<HashMap<String, Arc<Session>>>;

fn sessions() -> &'static Sessions {
    static S: std::sync::OnceLock<Sessions> = std::sync::OnceLock::new();
    S.get_or_init(Sessions::default)
}

fn session_key(t: &Target, id: &str) -> String {
    format!("{}/{}/{id}", t.tenant, t.agent)
}

fn find_session(t: &Target, id: &str) -> Option<Arc<Session>> {
    sessions().lock().ok()?.get(&session_key(t, id)).cloned()
}

fn session_id() -> Result<String, ApiErr> {
    let mut b = [0u8; 8];
    getrandom::fill(&mut b).map_err(|e| ApiErr::internal(e.to_string()))?;
    Ok(format!("{:016x}", u64::from_le_bytes(b)))
}

/// `GET .../attach` upgraded to a WebSocket. Binary frames carry the terminal's bytes both ways;
/// text frames carry control: `{"type": "resize", "cols", "rows"}` and
/// `{"type": "signal", "name": "INT"|"TERM"|"KILL"}` from the client, `{"type": "session", "id"}`
/// first and `{"type": "exit", "code"}` last from the server. A client that drops can come back
/// with `?session=` within five minutes (thirty with `persistent=true`) and gets the recent output
/// replayed; coming back takes the session over from a client it still has. `pty=false` is
/// [`pipe_attach`] instead.
pub async fn attach(t: Target, q: AttachQuery, ws: WebSocketUpgrade) -> Result<Response, ApiErr> {
    if q.pty == Some(false) {
        return pipe_attach(t, q, ws).await;
    }
    let live = t.live().await?;
    if !live.runtime.capabilities().pty {
        return Err(ApiErr::new(
            StatusCode::NOT_IMPLEMENTED,
            "unsupported",
            "terminals are not available on this agent's runtime",
        ));
    }
    // Refused as an answer, not after the upgrade, so a client sees why.
    if let Some(id) = &q.session
        && find_session(&t, id).is_none()
    {
        return Err(ApiErr::not_found(format!("no session {id}")));
    }
    Ok(ws.on_upgrade(move |socket| async move {
        serve_attach(t, live, q, socket).await;
    }))
}

async fn send_text(ws: &mut WebSocket, v: Value) -> bool {
    ws.send(Message::Text(v.to_string().into())).await.is_ok()
}

async fn serve_attach(t: Target, live: Arc<Live>, q: AttachQuery, mut ws: WebSocket) {
    let (id, session) = match attach_or_start(&t, &live, &q).await {
        Ok(s) => s,
        Err(e) => {
            let _ = send_text(&mut ws, error_event(&e)).await;
            let _ = ws.send(Message::Close(None)).await;
            return;
        }
    };
    let seq = session
        .attach_seq
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        + 1;
    session
        .attached
        .store(true, std::sync::atomic::Ordering::SeqCst);
    // Any earlier client lets go: its socket may be half open after a network change.
    session.owner.send_replace(seq);
    let mut owner = session.owner.subscribe();
    let mut exit = session.exit.clone();
    let hello = Message::Text(json!({"type": "session", "id": id}).to_string().into());
    if !attach_send(&mut ws, hello, &mut exit, &mut owner, seq).await {
        detach(&t, &id, &session, seq);
        return;
    }
    // Subscribe before replaying, so nothing written in between is lost.
    let mut out = session.live_out.subscribe();
    let replay: Vec<u8> = session
        .ring
        .lock()
        .map(|r| r.iter().copied().collect())
        .unwrap_or_default();
    if !replay.is_empty()
        && !attach_send(
            &mut ws,
            Message::Binary(replay.into()),
            &mut exit,
            &mut owner,
            seq,
        )
        .await
    {
        detach(&t, &id, &session, seq);
        return;
    }
    // It ended while no client was attached: there is nothing left to wait for.
    let ended = *exit.borrow_and_update();
    if let Some(code) = ended {
        last_frames(&mut ws, Vec::new(), code).await;
        return;
    }
    loop {
        tokio::select! {
            b = out.recv() => match b {
                // A client that stops reading lets go when the program ends or it is replaced.
                Ok(b) => {
                    if !attach_send(&mut ws, Message::Binary(b), &mut exit, &mut owner, seq).await {
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => {}
            },
            _ = async { let _ = exit.wait_for(Option::is_some).await; } => {
                // What the program wrote before it ended.
                let mut rest = Vec::new();
                while let Ok(b) = out.try_recv() {
                    rest.push(b);
                }
                let code = (*exit.borrow()).unwrap_or(255);
                // A client that missed the exit frame may reattach to read it.
                session.attached.store(false, std::sync::atomic::Ordering::SeqCst);
                last_frames(&mut ws, rest, code).await;
                return;
            }
            _ = async { let _ = owner.wait_for(|o| *o != seq).await; } => {
                let _ = tokio::time::timeout(END_WAIT, ws.send(Message::Close(None))).await;
                return;
            }
            m = ws.recv() => match m {
                Some(Ok(Message::Binary(b))) => {
                    t.mgr.stream_input(&live);
                    let _ = session.input.send(PtyInput::Data(b.to_vec())).await;
                }
                Some(Ok(Message::Text(txt))) => {
                    t.mgr.stream_input(&live);
                    control(&session, &txt).await
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            },
        }
    }
    detach(&t, &id, &session, seq);
}

/// Sends a terminal's frame. False when the client is gone; true, the frame perhaps unsent, once
/// the program ended or another client took over, so one that stops reading still lets go.
async fn attach_send(
    ws: &mut WebSocket,
    m: Message,
    exit: &mut watch::Receiver<Option<i32>>,
    owner: &mut watch::Receiver<u64>,
    seq: u64,
) -> bool {
    tokio::select! {
        // A frame the client takes now goes, even to a terminal that already ended.
        biased;
        r = ws.send(m) => r.is_ok(),
        _ = async { let _ = exit.wait_for(Option::is_some).await; } => true,
        _ = async { let _ = owner.wait_for(|o| *o != seq).await; } => true,
    }
}

/// A terminal's remaining output, its exit frame and the close, all within [`END_WAIT`].
async fn last_frames(ws: &mut WebSocket, rest: Vec<Bytes>, code: i32) {
    let by = tokio::time::Instant::now() + END_WAIT;
    let exit = Message::Text(json!({"type": "exit", "code": code}).to_string().into());
    let frames = rest
        .into_iter()
        .map(Message::Binary)
        .chain([exit, Message::Close(None)]);
    for m in frames {
        if !matches!(tokio::time::timeout_at(by, ws.send(m)).await, Ok(Ok(()))) {
            return;
        }
    }
}

async fn control(session: &Session, text: &str) {
    let Ok(v) = serde_json::from_str::<Value>(text) else {
        return;
    };
    let msg = match v["type"].as_str() {
        Some("resize") => {
            let (Some(cols), Some(rows)) = (v["cols"].as_u64(), v["rows"].as_u64()) else {
                return;
            };
            PtyInput::Resize(PtySize {
                cols: cols.clamp(1, 1000) as u16,
                rows: rows.clamp(1, 1000) as u16,
            })
        }
        // INT and QUIT are typed as the terminal's keys: the terminal then signals whatever
        // runs in the foreground, as Ctrl-C does. Signalling the program (a shell, which
        // ignores them) would stop nothing. The rest end the program and its group.
        Some("signal") => match v["name"].as_str() {
            Some("TERM") => PtyInput::Signal(Signal::Term),
            Some("KILL") => PtyInput::Signal(Signal::Kill),
            Some("HUP") => PtyInput::Signal(Signal::Hup),
            Some("QUIT") => PtyInput::Data(vec![0x1c]),
            _ => PtyInput::Data(vec![0x03]),
        },
        // Text input for clients that can't send binary frames.
        Some("input") => match v["data"].as_str() {
            Some(d) => PtyInput::Data(d.as_bytes().to_vec()),
            None => return,
        },
        _ => return,
    };
    let _ = session.input.send(msg).await;
}

/// The client went away: keep the session for its reattach window, then end it.
fn detach(t: &Target, id: &str, session: &Arc<Session>, seq: u64) {
    if session.attach_seq.load(std::sync::atomic::Ordering::SeqCst) != seq {
        // Taken over: the session is the newer client's.
        return;
    }
    session
        .attached
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let key = session_key(t, id);
    let s = session.clone();
    tokio::spawn(async move {
        tokio::time::sleep(s.reattach).await;
        let replaced = s.attach_seq.load(std::sync::atomic::Ordering::SeqCst) != seq;
        if replaced || s.attached.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        if let Ok(mut all) = sessions().lock() {
            all.remove(&key);
        }
        // Dropping the last input sender hangs the terminal up.
    });
}

async fn attach_or_start(
    t: &Target,
    live: &Arc<Live>,
    q: &AttachQuery,
) -> Result<(String, Arc<Session>), ApiErr> {
    if let Some(id) = &q.session {
        return find_session(t, id)
            .map(|s| (id.clone(), s))
            .ok_or_else(|| ApiErr::not_found(format!("no session {id}")));
    }
    let size = PtySize {
        cols: q.cols.unwrap_or(80).clamp(1, 1000),
        rows: q.rows.unwrap_or(24).clamp(1, 1000),
    };
    let (program, args) = match &q.command {
        Some(c) => (c.clone(), q.arg.clone()),
        None => basera_platform::default_shell(&q.arg),
    };
    let mut env = live.env();
    env.extend(q.env.iter().cloned());
    let spec = ExecSpec {
        program,
        args,
        env,
        cwd: q.cwd.clone().map(Into::into),
        stdin: None,
    };
    let handle = live
        .runtime
        .pty(&live.worker, &spec, size)
        .await
        .map_err(tools::platform_err)?;
    let id = session_id()?;
    let shown = q.command.as_deref().unwrap_or("(default shell)");
    t.journal(live, "pty_open", json!({"session": id, "program": shown, "args": q.arg, "cols": size.cols, "rows": size.rows})).await;
    let (live_out, _) = broadcast::channel(256);
    let (exit_tx, exit) = watch::channel(None);
    let session = Arc::new(Session {
        input: handle.input,
        ring: Mutex::new(VecDeque::new()),
        live_out,
        exit,
        attached: std::sync::atomic::AtomicBool::new(false),
        attach_seq: std::sync::atomic::AtomicU64::new(0),
        owner: watch::channel(0).0,
        reattach: if q.persistent {
            REATTACH_PERSISTENT
        } else {
            REATTACH
        },
    });
    let key = session_key(t, &id);
    if let Ok(mut all) = sessions().lock() {
        all.insert(key.clone(), session.clone());
    }
    let (s, t2, live2, id2) = (session.clone(), t.clone(), live.clone(), id.clone());
    let mut output = handle.output;
    let exit_rx = handle.exit;
    tokio::spawn(async move {
        let _program = live2.program();
        while let Some(b) = output.recv().await {
            live2.active();
            if let Ok(mut r) = s.ring.lock() {
                r.extend(&b);
                let over = r.len().saturating_sub(RING);
                r.drain(..over);
            }
            let _ = s.live_out.send(Bytes::from(b));
        }
        let code = exit_rx.await.unwrap_or(255);
        let _ = exit_tx.send(Some(code));
        t2.journal(
            &live2,
            "pty_close",
            json!({"session": id2, "exit_code": code}),
        )
        .await;
        // Kept so a client that missed the exit still sees how it ended.
        tokio::time::sleep(AFTER_EXIT).await;
        if let Ok(mut all) = sessions().lock() {
            all.remove(&key);
        }
    });
    Ok((id, session))
}

// ---- pipe attach and port tunnels ----

/// Largest WebSocket message a pipe attach or tunnel takes: input is a stream, so a client
/// never needs a bigger one, and each is held whole until it is written.
const MAX_STREAM_MESSAGE: usize = 64 * 1024;
/// Bytes read at once from a program's output or a tunnelled connection.
const STREAM_CHUNK: usize = 64 * 1024;
/// Messages waiting each way between the socket and a program or connection: with the one the
/// socket holds back, at most about 320 KiB of a stream's input and of its output.
const STREAM_QUEUE: usize = 4;
/// After the program exits, how long its output may stay silent before it counts as ended: a
/// background child it left may hold the pipes forever.
const PIPE_GRACE: Duration = Duration::from_millis(200);
/// How long a stream that must end (its program killed, its client not reading) still gets
/// for its last frames.
const END_WAIT: Duration = Duration::from_secs(1);
/// How long a tunnel that ended cleanly keeps writing what the client sent last to the agent.
const TUNNEL_DRAIN: Duration = Duration::from_secs(5);
/// Stream ids prefixing output frames.
const STDOUT: u8 = 1;
const STDERR: u8 = 2;

fn streams_unsupported(what: &'static str) -> ApiErr {
    tools::platform_err(basera_platform::PlatformError::Unsupported {
        what,
        platform: "this agent's runtime",
        hint: "use exec",
    })
}

/// How a send to a stream's client went.
enum Sent {
    Done,
    /// The client is gone, or didn't take the frame by the deadline.
    Gone,
    /// The stream must end, for this reason; the frame may not have gone.
    Ending(&'static str),
}

/// Sends `m` unless the stream must end first, or, with `by`, until then. A client that stops
/// reading must not hold a stream past its agent's suspend or delete.
async fn send_until(
    ws: &mut WebSocket,
    m: Message,
    ending: &mut crate::agents::Ending,
    by: Option<tokio::time::Instant>,
) -> Sent {
    match by {
        Some(at) => match tokio::time::timeout_at(at, ws.send(m)).await {
            Ok(Ok(())) => Sent::Done,
            _ => Sent::Gone,
        },
        None => tokio::select! {
            biased;
            r = ws.send(m) => if r.is_ok() { Sent::Done } else { Sent::Gone },
            why = ending.wait() => Sent::Ending(why),
        },
    }
}

/// `GET .../attach?pty=false&command=...`: the program's stdin, stdout and stderr as binary
/// frames, no terminal between. Client binary frames are stdin; `{"type": "eof"}` ends it and
/// `{"type": "signal", "name"}` signals the program's group. Server binary frames start with
/// the stream (1 stdout, 2 stderr); `{"type": "exit", "code"}` or `{"type": "exit", "signal"}`
/// comes last. Started before the upgrade, so a missing or refused program is a plain answer;
/// the client going away kills it.
async fn pipe_attach(t: Target, q: AttachQuery, ws: WebSocketUpgrade) -> Result<Response, ApiErr> {
    let program = q
        .command
        .clone()
        .ok_or_else(|| ApiErr::bad_request("pty=false needs a command"))?;
    if q.cols.is_some() || q.rows.is_some() || q.session.is_some() || q.persistent {
        return Err(ApiErr::bad_request(
            "cols, rows, session and persistent are terminal options; pty=false has no terminal",
        ));
    }
    // Held until the program runs, so a freeze can't land in the middle of starting it.
    let (live, setup) = t.live_busy().await?;
    if !live.runtime.capabilities().pipes {
        return Err(streams_unsupported("pipe attach"));
    }
    let spec = tools::exec_spec(
        program.clone(),
        Some(q.arg.clone()),
        Some(q.env.clone()),
        q.cwd.clone(),
        None,
        &live.env(),
    )?;
    let slot = live.open_stream(t.mgr.max_streams())?;
    let handle = match live.runtime.pipe(&live.worker, &spec).await {
        Ok(h) => h,
        Err(e) => {
            if matches!(e, basera_platform::PlatformError::PolicyDenied { .. }) {
                tools::denied("sandbox");
                t.journal(
                    &live,
                    "policy_denied",
                    json!({"tool": "attach", "program": program}),
                )
                .await;
            }
            return Err(tools::sandbox_err(&live, e));
        }
    };
    drop(setup);
    let running = live.program();
    t.journal(
        &live,
        "pipe_open",
        json!({"program": program, "args": q.arg}),
    )
    .await;
    Ok(ws
        .max_message_size(MAX_STREAM_MESSAGE)
        .max_frame_size(MAX_STREAM_MESSAGE)
        .on_upgrade(move |socket| async move {
            let _running = running;
            serve_pipe(t, live, handle, slot, socket).await
        }))
}

/// Copies one output stream into frames prefixed with `id`. Once the program has exited it
/// stops after [`PIPE_GRACE`] without output; the wait for the socket doesn't count.
async fn read_stream(
    mut r: Box<dyn tokio::io::AsyncRead + Send + Unpin>,
    id: u8,
    tx: mpsc::Sender<Bytes>,
    mut exited: watch::Receiver<bool>,
) {
    use tokio::io::AsyncReadExt;
    let mut buf = vec![0u8; STREAM_CHUNK + 1];
    buf[0] = id;
    loop {
        let read = if *exited.borrow() {
            match tokio::time::timeout(PIPE_GRACE, r.read(&mut buf[1..])).await {
                Ok(r) => r,
                Err(_) => return,
            }
        } else {
            tokio::select! {
                r = r.read(&mut buf[1..]) => r,
                _ = exited.wait_for(|e| *e) => continue,
            }
        };
        match read {
            Ok(0) | Err(_) => return,
            Ok(n) => {
                if tx.send(Bytes::copy_from_slice(&buf[..=n])).await.is_err() {
                    return;
                }
            }
        }
    }
}

/// Writes what arrives to `w`; `None`, or the sender going, ends it with a half-close. True
/// when everything sent reached `w`.
async fn write_input(
    mut w: impl tokio::io::AsyncWrite + Unpin,
    mut rx: mpsc::Receiver<Option<Bytes>>,
) -> bool {
    use tokio::io::AsyncWriteExt;
    while let Some(Some(b)) = rx.recv().await {
        if w.write_all(&b).await.is_err() {
            return false;
        }
    }
    w.shutdown().await.is_ok()
}

fn close(code: u16, reason: &str) -> Message {
    Message::Close(Some(axum::extract::ws::CloseFrame {
        code,
        reason: reason.into(),
    }))
}

/// What a client sent on a stream socket, for its input.
enum Incoming {
    Data(Bytes),
    Eof,
    Signal(Signal),
    Other,
    Gone,
}

fn incoming(m: Option<Result<Message, axum::Error>>) -> Incoming {
    match m {
        Some(Ok(Message::Binary(b))) => Incoming::Data(b),
        Some(Ok(Message::Text(t))) => {
            let v: Value = serde_json::from_str(&t).unwrap_or_default();
            match v["type"].as_str() {
                Some("eof") => Incoming::Eof,
                Some("signal") => v["name"]
                    .as_str()
                    .and_then(Signal::from_name)
                    .map_or(Incoming::Other, Incoming::Signal),
                _ => Incoming::Other,
            }
        }
        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => Incoming::Gone,
        Some(Ok(_)) => Incoming::Other,
    }
}

async fn serve_pipe(
    t: Target,
    live: Arc<Live>,
    h: basera_platform::PipeHandle,
    slot: crate::agents::StreamSlot,
    mut ws: WebSocket,
) {
    let opened = std::time::Instant::now();
    let basera_platform::PipeHandle {
        stdin,
        stdout,
        stderr,
        signals,
        mut exit,
    } = h;
    let (exited_tx, exited) = watch::channel(false);
    let (out_tx, mut out_rx) = mpsc::channel::<Bytes>(STREAM_QUEUE);
    let readers = [
        tokio::spawn(read_stream(stdout, STDOUT, out_tx.clone(), exited.clone())),
        tokio::spawn(read_stream(stderr, STDERR, out_tx, exited)),
    ];
    let (in_tx, in_rx) = mpsc::channel::<Option<Bytes>>(STREAM_QUEUE);
    let writer = tokio::spawn(write_input(stdin, in_rx));
    // A message the program's input can't take yet: the socket isn't read until it can.
    let mut pending: Option<Option<Bytes>> = None;
    let mut status = None;
    let mut out_done = false;
    let mut gone = false;
    // Why the stream must end, and until when its last frames may take.
    let mut ending: Option<(&'static str, tokio::time::Instant)> = None;
    let mut must_end = slot.ending();
    while !(out_done && status.is_some()) {
        let give_up = ending.map(|(_, at)| at);
        let mut end_now = None;
        tokio::select! {
            f = out_rx.recv(), if !out_done => match f {
                Some(b) => {
                    live.active();
                    match send_until(&mut ws, Message::Binary(b), &mut must_end, give_up).await {
                        Sent::Done => {}
                        Sent::Gone => {
                            gone = true;
                            break;
                        }
                        Sent::Ending(why) => end_now = Some(why),
                    }
                }
                None => out_done = true,
            },
            s = &mut exit, if status.is_none() => {
                status = Some(s.unwrap_or(basera_platform::ExitStatus::killed(9)));
                exited_tx.send_replace(true);
            }
            permit = in_tx.reserve(), if pending.is_some() => {
                // An input the program closed takes nothing more.
                if let Ok(p) = permit {
                    p.send(pending.take().flatten());
                } else {
                    pending = None;
                }
            }
            m = ws.recv(), if pending.is_none() => match incoming(m) {
                Incoming::Data(b) => {
                    t.mgr.stream_input(&live);
                    pending = Some(Some(b));
                }
                Incoming::Eof => {
                    t.mgr.stream_input(&live);
                    pending = Some(None);
                }
                Incoming::Signal(sig) => {
                    t.mgr.stream_input(&live);
                    let _ = signals.send(sig).await;
                }
                Incoming::Other => {}
                Incoming::Gone => {
                    gone = true;
                    break;
                }
            },
            why = must_end.wait(), if ending.is_none() => end_now = Some(why),
            _ = async { match give_up { Some(at) => tokio::time::sleep_until(at).await, None => std::future::pending().await } } => {
                status.get_or_insert(basera_platform::ExitStatus::killed(9));
                break;
            }
        }
        if let (Some(why), None) = (end_now, ending) {
            ending = Some((why, tokio::time::Instant::now() + END_WAIT));
            let _ = signals.send(Signal::Kill).await;
        }
    }
    for r in &readers {
        r.abort();
    }
    writer.abort();
    // Dropping the handle's sender kills the program if it still runs.
    drop(signals);
    let status = status.unwrap_or(basera_platform::ExitStatus::killed(9));
    if !gone {
        let by = ending.map_or_else(|| tokio::time::Instant::now() + END_WAIT, |(_, at)| at);
        let last = match status.signal {
            Some(n) => json!({"type": "exit", "signal": signal_label(n)}),
            None => json!({"type": "exit", "code": status.code}),
        };
        let bye = match ending {
            Some((why, _)) => close(1001, why),
            None => close(1000, ""),
        };
        for m in [Message::Text(last.to_string().into()), bye] {
            if !matches!(tokio::time::timeout_at(by, ws.send(m)).await, Ok(Ok(()))) {
                break;
            }
        }
    }
    let mut entry = json!({"exit_code": status.code, "ms": opened.elapsed().as_millis() as u64});
    if let Some(n) = status.signal {
        entry["signal"] = json!(signal_label(n));
    }
    t.journal(&live, "pipe_close", entry).await;
}

fn signal_label(n: i32) -> String {
    basera_platform::signal_name(n).map_or_else(|| n.to_string(), str::to_owned)
}

/// `GET .../display/vnc` upgraded to a WebSocket: the display's RFB, through the port tunnel
/// to its loopback-only VNC port. Refused before the upgrade unless the display is up.
pub async fn display_view(t: Target, ws: WebSocketUpgrade) -> Result<Response, ApiErr> {
    view_of(t, ws, None).await
}

/// A live view; with `link`, the one opened through that handoff's link, whose input passes
/// while that handoff is open, where an owner's passes only while the display is `shared`.
pub(crate) async fn view_of(
    t: Target,
    ws: WebSocketUpgrade,
    link: Option<&str>,
) -> Result<Response, ApiErr> {
    let live = t.live().await?;
    crate::agents::display::ready_for_view(&live).await?;
    let (views, idle) = t.mgr.display_views();
    let slot = live.open_view(t.mgr.max_streams(), views)?;
    let viewer = link
        .map(|secret| crate::agents::control::LinkViewer::take(&live, secret))
        .transpose()?;
    // noVNC asks for `binary`; a client that asks for nothing gets none.
    let ws = ws.protocols(["binary"]);
    open_tunnel(
        t,
        basera_api::display::VNC_PORT,
        ws,
        slot,
        Some((idle, viewer)),
    )
    .await
}

/// `GET .../ports/{port}/connect` upgraded to a WebSocket: a TCP connection to the port on the
/// agent's loopback, its bytes in binary frames both ways. The port needn't be exposed: like
/// exec, this is the owner's own access. Nothing listening is `502 port_closed` before the
/// upgrade. `{"type": "eof"}` is a half-close either way: from the client it shuts the
/// connection's write half, and the server sends it when the agent's side reads end of file.
/// Once both have, the server closes: 1000, or 1011 if bytes for the agent were dropped.
pub async fn tunnel(t: Target, port: u16, ws: WebSocketUpgrade) -> Result<Response, ApiErr> {
    if port == 0 {
        return Err(ApiErr::bad_request("port must be 1 to 65535"));
    }
    // Held until the connection is made, so a freeze can't land in the middle of it.
    let (live, _setup) = t.live_busy().await?;
    let slot = live.open_stream(t.mgr.max_streams())?;
    open_tunnel(t, port, ws, slot, None).await
}

/// A tunnel in `slot`; with `view_idle`, a live view of the display, closed after that long
/// without input.
async fn open_tunnel(
    t: Target,
    port: u16,
    ws: WebSocketUpgrade,
    slot: crate::agents::StreamSlot,
    view_idle: Option<(
        std::time::Duration,
        Option<crate::agents::control::LinkViewer>,
    )>,
) -> Result<Response, ApiErr> {
    let live = t.live().await?;
    if !live.runtime.capabilities().ports {
        return Err(streams_unsupported("port tunnels"));
    }
    let stream = live
        .runtime
        .connect_port(&live.worker, port)
        .await
        .map_err(|e| crate::ports::port_err(port, e))?;
    t.mgr
        .journal_queued(
            &live,
            "port_opened",
            &t.principal,
            json!({"port": port, "tunnel": true}),
        )
        .await;
    Ok(ws
        .max_message_size(MAX_STREAM_MESSAGE)
        .max_frame_size(MAX_STREAM_MESSAGE)
        .on_upgrade(move |socket| serve_tunnel(t, live, port, stream, slot, view_idle, socket)))
}

/// Resolves at `at`, or never without one.
async fn sleep_until_or_never(at: Option<tokio::time::Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// What a live view's client may do with the display.
struct View {
    rfb: crate::rfb::ClientFilter,
    idle: std::time::Duration,
    last_input: tokio::time::Instant,
    /// The handoff's person, when the view came through its link.
    link: Option<crate::agents::control::LinkViewer>,
}

async fn serve_tunnel(
    t: Target,
    live: Arc<Live>,
    port: u16,
    stream: Box<dyn basera_platform::PortStream>,
    slot: crate::agents::StreamSlot,
    view_idle: Option<(
        std::time::Duration,
        Option<crate::agents::control::LinkViewer>,
    )>,
    mut ws: WebSocket,
) {
    use tokio::io::AsyncReadExt;
    let opened = std::time::Instant::now();
    let mut view = view_idle.map(|(idle, link)| View {
        rfb: Default::default(),
        idle,
        last_input: tokio::time::Instant::now(),
        link,
    });
    let idle_at = |v: &Option<View>| v.as_ref().map(|v| v.last_input + v.idle);
    let (mut rd, wr) = tokio::io::split(stream);
    let (in_tx, in_rx) = mpsc::channel::<Option<Bytes>>(STREAM_QUEUE);
    let mut writer = tokio::spawn(write_input(wr, in_rx));
    let mut pending: Option<Option<Bytes>> = None;
    // Bytes from the client the agent's side would no longer take.
    let mut dropped = false;
    let mut buf = vec![0u8; STREAM_CHUNK];
    // Each side's "no more bytes from me"; once both have said it the tunnel closes.
    let (mut agent_eof, mut client_eof) = (false, false);
    let mut must_end = slot.ending();
    // None: both sides are done; Some(None): the client is gone; Some(Some(close)): end so.
    let last: Option<Option<Message>> = loop {
        if agent_eof && client_eof && pending.is_none() {
            break None;
        }
        let sent = tokio::select! {
            n = rd.read(&mut buf), if !agent_eof => match n {
                Ok(0) => {
                    agent_eof = true;
                    send_until(&mut ws, Message::Text(json!({"type": "eof"}).to_string().into()), &mut must_end, None).await
                }
                Ok(n) => {
                    // A live view's screen updates aren't the agent's work.
                    if view.is_none() {
                        live.active();
                    }
                    send_until(&mut ws, Message::Binary(Bytes::copy_from_slice(&buf[..n])), &mut must_end, None).await
                }
                Err(_) => break Some(Some(close(1011, "the connection to the agent broke"))),
            },
            permit = in_tx.reserve(), if pending.is_some() => {
                match permit {
                    Ok(p) => p.send(pending.take().flatten()),
                    Err(_) => dropped |= matches!(pending.take(), Some(Some(_))),
                }
                Sent::Done
            }
            m = ws.recv(), if pending.is_none() => match incoming(m) {
                Incoming::Data(b) if !client_eof => match view.as_mut() {
                    None => {
                        t.mgr.stream_input(&live);
                        pending = Some(Some(b));
                        Sent::Done
                    }
                    Some(v) => {
                        let allowed = match &v.link {
                            Some(l) => l.holds(),
                            None => live.holder() == basera_api::display::Holder::Shared,
                        };
                        match v.rfb.feed(&b, allowed) {
                            Ok(f) => {
                                if f.input {
                                    v.last_input = tokio::time::Instant::now();
                                    live.touch();
                                }
                                if !f.forward.is_empty() {
                                    pending = Some(Some(Bytes::from(f.forward)));
                                }
                                Sent::Done
                            }
                            Err(crate::rfb::Refused(why)) => {
                                break Some(Some(close(1003, &format!("not a VNC viewer's message: {why}"))));
                            }
                        }
                    }
                },
                Incoming::Eof if !client_eof => {
                    if view.is_none() {
                        t.mgr.stream_input(&live);
                    }
                    client_eof = true;
                    pending = Some(None);
                    Sent::Done
                }
                Incoming::Gone => Sent::Gone,
                _ => Sent::Done,
            },
            why = must_end.wait() => Sent::Ending(why),
            _ = sleep_until_or_never(idle_at(&view)) => {
                break Some(Some(close(4000, "no input for too long")));
            }
        };
        match sent {
            Sent::Done => {}
            Sent::Gone => break Some(None),
            Sent::Ending(why) => break Some(Some(close(1001, why))),
        }
    };
    let bye = match last {
        Some(m) => {
            writer.abort();
            m
        }
        None => {
            // The client's last bytes reach the agent, unless that takes too long.
            drop(in_tx);
            let drained = tokio::select! {
                r = &mut writer => r.unwrap_or(false),
                _ = tokio::time::sleep(TUNNEL_DRAIN) => false,
                _ = must_end.wait() => false,
            };
            writer.abort();
            Some(if drained && !dropped {
                close(1000, "")
            } else {
                close(1011, "not everything the client sent reached the agent")
            })
        }
    };
    if let Some(m) = bye {
        let _ = tokio::time::timeout(END_WAIT, ws.send(m)).await;
    }
    drop(rd);
    t.mgr
        .journal_queued(
            &live,
            "port_closed",
            &t.principal,
            json!({"port": port, "tunnel": true, "ms": opened.elapsed().as_millis() as u64}),
        )
        .await;
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn range(v: &str, size: u64) -> Result<Option<(u64, u64)>, ()> {
        byte_range(Some(&HeaderValue::from_str(v).unwrap()), size)
    }

    #[test]
    fn only_resumable_pieces_are_synced() {
        assert!(!synced(None), "a whole-file write is like fs_write");
        assert!(synced(Some((0, 99, Some(1000)))));
        assert!(synced(Some((100, 199, None))));
    }

    #[test]
    fn byte_ranges_follow_http() {
        assert_eq!(byte_range(None, 10), Ok(None));
        assert_eq!(range("bytes=0-4", 10), Ok(Some((0, 4))));
        assert_eq!(range("bytes=5-", 10), Ok(Some((5, 9))));
        assert_eq!(
            range("bytes=8-100", 10),
            Ok(Some((8, 9))),
            "clamped to the end"
        );
        assert_eq!(range("bytes=-3", 10), Ok(Some((7, 9))), "a suffix");
        assert_eq!(range("bytes=-30", 10), Ok(Some((0, 9))));
        assert_eq!(range("bytes=10-", 10), Err(()), "past the end");
        assert_eq!(range("bytes=-0", 10), Err(()));
        assert_eq!(range("bytes=-1", 0), Err(()));
        for ignored in [
            "bytes=0-1,4-5",
            "bytes=5-2",
            "items=0-1",
            "bytes=a-b",
            "bytes=0",
        ] {
            assert_eq!(range(ignored, 10), Ok(None), "{ignored}");
        }
    }

    #[test]
    fn content_ranges_name_a_span_inside_the_total() {
        let cr = |v: &str| content_range(&HeaderValue::from_str(v).unwrap());
        assert_eq!(cr("bytes 0-99/1000").unwrap(), (0, 99, Some(1000)));
        assert_eq!(cr("bytes 100-199/*").unwrap(), (100, 199, None));
        for bad in [
            "bytes 5-4/10",
            "bytes 0-10/10",
            "bytes 0-1",
            "0-1/2",
            "bytes x-1/2",
            "bytes */10",
        ] {
            assert!(cr(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn terminal_queries_repeat_args_and_decode() {
        let q = attach_query(Some(
            "command=bash&arg=-l&arg=-c&arg=echo%20hi+there&env=A%3D1&cols=100&rows=30",
        ))
        .unwrap();
        assert_eq!(q.command.as_deref(), Some("bash"));
        assert_eq!(q.arg, ["-l", "-c", "echo hi there"]);
        assert_eq!(q.env, ["A=1"]);
        assert_eq!((q.cols, q.rows), (Some(100), Some(30)));
        assert_eq!(attach_query(None).unwrap(), AttachQuery::default());
        assert!(attach_query(Some("cols=wide")).is_err());
        assert!(attach_query(Some("bogus=1")).is_err());
        assert!(attach_query(Some("arg=%zz")).is_err());
        assert!(attach_query(Some("arg=%4")).is_err());
        assert!(attach_query(Some("persistent=true")).unwrap().persistent);
        assert!(!attach_query(Some("persistent=false")).unwrap().persistent);
        assert!(attach_query(Some("persistent=yes")).is_err());
        assert_eq!(attach_query(Some("pty=false")).unwrap().pty, Some(false));
        assert_eq!(
            attach_query(None).unwrap().pty,
            None,
            "a terminal by default"
        );
        assert!(attach_query(Some("pty=no")).is_err());
    }

    #[test]
    fn signal_names_follow_linux() {
        assert_eq!(signal_label(9), "KILL");
        assert_eq!(signal_label(15), "TERM");
        assert_eq!(signal_label(40), "40", "a realtime signal has no name");
    }

    #[test]
    fn session_ids_differ() {
        assert_ne!(session_id().unwrap(), session_id().unwrap());
    }
}
