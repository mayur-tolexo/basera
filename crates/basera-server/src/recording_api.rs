//! Reading an agent's display recording: its steps, one frame, or all of it as a tar.

use crate::AppState;
use crate::error::ApiErr;
use crate::handlers::{ObjectPath, agents_of, blocking, held_here, journal_uid, kind, tenant_for};
use crate::principal::Principal;
use axum::Json;
use axum::extract::{Extension, Path, Query, State};
use axum::http::header;
use axum::response::{IntoResponse, Response};
use basera_api::recording::{STEP_EVENT, Step, frame_expiry, frame_id_ok};
use basera_store::StoredEvent;
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::PathBuf;

/// Journal entries read per page while looking for steps.
const SCAN: i64 = 500;
/// Pages one call reads at most, so a long journal with few steps answers in bounded time.
const MAX_SCANS: usize = 20;
const DEFAULT_STEPS: usize = 100;
const MAX_STEPS: usize = 1000;
/// Days a step without frames is listed, as for one with the default retention.
const FRAMELESS_DAYS: i64 = basera_api::recording::DEFAULT_RETAIN_DAYS as i64;

#[derive(Debug, Deserialize)]
pub struct RecordingQuery {
    /// The journal `seq` to continue after.
    #[serde(default)]
    after: i64,
    limit: Option<usize>,
    /// The uid of a deleted agent, whose recording is kept until it expires.
    uid: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct FramePath {
    group: String,
    version: String,
    plural: String,
    name: String,
    frame: String,
}

#[derive(Debug, Deserialize)]
pub struct UidQuery {
    uid: Option<String>,
}

/// A step as the API answers it: where it is in the journal and who made it.
fn item(e: &StoredEvent, today: &str) -> Option<Value> {
    if e.event_type != STEP_EVENT {
        return None;
    }
    let step: Step = serde_json::from_value(e.payload.clone()).ok()?;
    if expires(&step).as_str() < today {
        return None;
    }
    let mut v = serde_json::to_value(&step).ok()?;
    v["seq"] = json!(e.object_seq);
    v["principal"] = json!(e.principal);
    Some(v)
}

/// The day a step leaves the recording: when its last frame does.
fn expires(step: &Step) -> String {
    let days = [&step.before, &step.after]
        .into_iter()
        .flatten()
        .filter_map(|f| frame_expiry(&f.id).map(str::to_owned))
        .max();
    days.unwrap_or_else(|| {
        chrono::DateTime::parse_from_rfc3339(&step.at)
            .map(|t| {
                (t + chrono::Duration::days(FRAMELESS_DAYS))
                    .format("%Y-%m-%d")
                    .to_string()
            })
            .unwrap_or_default()
    })
}

fn today() -> String {
    chrono::Utc::now().format("%Y-%m-%d").to_string()
}

/// `(tenant, uid, frames dir)` of the agent a recording call names.
async fn target(
    s: &AppState,
    p: &Principal,
    o: &ObjectPath,
    uid: Option<String>,
) -> Result<(String, String, PathBuf), ApiErr> {
    held_here(s, p, &o.group, &o.version, &o.plural, &o.name).await?;
    let mgr = agents_of(s, &o.group, &o.version, &o.plural)?;
    let info = kind(s, &o.group, &o.version, &o.plural)?;
    let tenant = tenant_for(p, &info)?;
    let uid = journal_uid(s, &info, &tenant, &o.name, uid).await?;
    let dir = mgr.recording_dir(&tenant, &uid);
    Ok((tenant, uid, dir))
}

/// `GET .../recording`: the recorded steps after `after`, oldest first.
pub async fn steps(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
    Query(q): Query<RecordingQuery>,
) -> Result<Response, ApiErr> {
    let limit = q.limit.unwrap_or(DEFAULT_STEPS).clamp(1, MAX_STEPS);
    let (_, uid, _) = target(&s, &p, &o, q.uid).await?;
    let store = s.store.clone();
    let (items, next) = blocking(move || {
        let today = today();
        let (mut items, mut after) = (Vec::new(), q.after);
        for _ in 0..MAX_SCANS {
            let page = store.events_for_uid(&uid, after, SCAN)?;
            for e in &page {
                after = e.object_seq;
                if let Some(v) = item(e, &today) {
                    items.push(v);
                    if items.len() == limit {
                        return Ok((items, Some(after)));
                    }
                }
            }
            if (page.len() as i64) < SCAN {
                return Ok((items, None));
            }
        }
        Ok((items, Some(after)))
    })
    .await?;
    let mut body = json!({"items": items});
    if let Some(n) = next {
        body["continue"] = json!(n.to_string());
    }
    Ok(Json(body).into_response())
}

/// `GET .../recording/frames/{frame}`: one frame, until it expires.
pub async fn frame(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(f): Path<FramePath>,
    Query(q): Query<UidQuery>,
) -> Result<Response, ApiErr> {
    if !frame_id_ok(&f.frame) {
        return Err(ApiErr::bad_request("not a frame id"));
    }
    let o = ObjectPath {
        group: f.group,
        version: f.version,
        plural: f.plural,
        name: f.name,
    };
    let (_, _, dir) = target(&s, &p, &o, q.uid).await?;
    let id = f.frame;
    let bytes = blocking(move || {
        let (day, hash) = id.split_once('.').unwrap_or_default();
        if day < today().as_str() {
            return Ok(None);
        }
        match std::fs::read(dir.join(day).join(format!("{hash}.jpg"))) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(ApiErr::internal(e)),
        }
    })
    .await?
    .ok_or_else(|| ApiErr::not_found("no such frame, or it expired"))?;
    Ok((
        [
            (header::CONTENT_TYPE, "image/jpeg"),
            (header::CACHE_CONTROL, "private, max-age=86400, immutable"),
        ],
        bytes,
    )
        .into_response())
}

/// `GET .../recording/export`: a tar of `steps.jsonl` and `frames/<id>.jpg`, streamed.
pub async fn export(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
    Query(q): Query<UidQuery>,
) -> Result<Response, ApiErr> {
    let (_, uid, dir) = target(&s, &p, &o, q.uid).await?;
    let (tx, rx) = tokio::sync::mpsc::channel::<std::io::Result<axum::body::Bytes>>(8);
    let store = s.store.clone();
    let name = o.name.clone();
    tokio::task::spawn_blocking(move || {
        let err = tx.clone();
        if let Err(e) = write_export(&store, &uid, &dir, ChanWriter::new(tx)) {
            tracing::warn!(agent = %name, error = %e, "recording export cut short");
            let _ = err.blocking_send(Err(e));
        }
    });
    let body = axum::body::Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx));
    let file = format!("attachment; filename=\"{}-recording.tar\"", o.name);
    Ok((
        [
            (header::CONTENT_TYPE, "application/x-tar".to_owned()),
            (header::CONTENT_DISPOSITION, file),
        ],
        body,
    )
        .into_response())
}

fn write_export(
    store: &basera_store::Store,
    uid: &str,
    dir: &std::path::Path,
    out: ChanWriter,
) -> std::io::Result<()> {
    let io = |e: basera_store::StoreError| std::io::Error::other(e.to_string());
    let today = today();
    let (mut lines, mut frames) = (Vec::new(), std::collections::BTreeSet::new());
    let mut after = 0;
    loop {
        let page = store.events_for_uid(uid, after, SCAN).map_err(io)?;
        for e in &page {
            after = e.object_seq;
            if let Some(v) = item(e, &today) {
                for f in ["before", "after"] {
                    if let Some(id) = v[f]["id"].as_str() {
                        frames.insert(id.to_owned());
                    }
                }
                serde_json::to_writer(&mut lines, &v)?;
                lines.push(b'\n');
            }
        }
        if (page.len() as i64) < SCAN {
            break;
        }
    }
    let mut tar = tar::Builder::new(out);
    let mut header = tar::Header::new_gnu();
    header.set_size(lines.len() as u64);
    header.set_mode(0o644);
    header.set_mtime(chrono::Utc::now().timestamp().max(0) as u64);
    header.set_cksum();
    tar.append_data(&mut header, "steps.jsonl", lines.as_slice())?;
    for id in frames {
        let (day, hash) = id.split_once('.').unwrap_or_default();
        let path = dir.join(day).join(format!("{hash}.jpg"));
        // A frame that expired or was never stored is left out; its step still names it.
        if path.is_file() {
            tar.append_path_with_name(&path, format!("frames/{id}.jpg"))?;
        }
    }
    tar.into_inner()?.finish()
}

/// Writes in 64 KiB chunks to a response body.
struct ChanWriter {
    tx: tokio::sync::mpsc::Sender<std::io::Result<axum::body::Bytes>>,
    buf: Vec<u8>,
}

const CHUNK: usize = 64 << 10;

impl ChanWriter {
    fn new(tx: tokio::sync::mpsc::Sender<std::io::Result<axum::body::Bytes>>) -> Self {
        Self {
            tx,
            buf: Vec::with_capacity(CHUNK),
        }
    }

    fn send(&mut self) -> std::io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let chunk = std::mem::replace(&mut self.buf, Vec::with_capacity(CHUNK));
        self.tx
            .blocking_send(Ok(chunk.into()))
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "client went away"))
    }

    fn finish(mut self) -> std::io::Result<()> {
        self.send()
    }
}

impl std::io::Write for ChanWriter {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.buf.extend_from_slice(b);
        if self.buf.len() >= CHUNK {
            self.send()?;
        }
        Ok(b.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
