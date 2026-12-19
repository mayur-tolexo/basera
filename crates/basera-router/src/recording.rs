//! Display recordings in a cluster: chunks upload frames to the snapshot store through URLs the
//! router signs, and routers serve recordings from the journal chunks ship and from the store, so
//! a recording outlives the chunk that took it.

use crate::api::{agent_call, error, plain_name, store_error};
use crate::chunk_api::{ChunkPool, fenced, no_store};
use crate::state::{Principal, Router};
use axum::Json;
use axum::extract::{Extension, Path, Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use basera_api::recording::{STORE_PREFIX, Step, frame_id_ok, store_path};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;

/// How long an upload URL is good for.
const URL_TTL: Duration = Duration::from_secs(300);
/// Frames one upload call may ask URLs for.
const MAX_FRAMES: usize = 16;
const DEFAULT_STEPS: i64 = 100;
const MAX_STEPS: i64 = 1000;
/// Journal entries an export reads at a time.
const PAGE: i64 = 500;

/// Why an Agent or AgentClass spec's recording can't be kept here, if it can't.
pub(crate) fn refused(r: &Router, spec: &Value) -> Option<&'static str> {
    let on = spec["recording"]["display"].as_bool().unwrap_or(false);
    let c = r.config();
    (on && (!c.audit || c.snapshots.is_none()))
        .then_some("spec.recording needs the routers' audit trail and a snapshot store")
}

#[derive(Debug, Deserialize)]
pub struct Upload {
    tenant: String,
    name: String,
    uid: String,
    epoch: i64,
    frames: Vec<String>,
}

/// `POST /cluster/v1/recordings/upload`: URLs that upload these frames of an agent the chunk's
/// pool holds at that uid and epoch.
pub async fn upload(
    State(r): State<Router>,
    Extension(ChunkPool(pool)): Extension<ChunkPool>,
    Json(u): Json<Upload>,
) -> Response {
    let Some(store) = r.config().snapshots.clone() else {
        return no_store();
    };
    // A frame already expired would only be swept again.
    let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
    if u.frames.len() > MAX_FRAMES || u.frames.iter().any(|f| !frame_id_ok(f) || f[..10] < *today) {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid",
            format!("at most {MAX_FRAMES} ids of frames that haven't expired"),
        );
    }
    match r.store().agent(&u.tenant, &u.name).await {
        Ok(Some(row)) if row.uid == u.uid && row.epoch == u.epoch && row.pool == pool => {}
        Ok(_) => return fenced(),
        Err(e) => return store_error(e),
    }
    let mut urls = serde_json::Map::new();
    for id in &u.frames {
        let Some(path) = store_path(&u.tenant, &u.uid, id) else {
            continue;
        };
        match store.presign_put_file(&path, URL_TTL) {
            Ok(url) => {
                urls.insert(id.clone(), json!(url));
            }
            Err(e) => return error(StatusCode::BAD_GATEWAY, "snapshot_store", e.to_string()),
        }
    }
    Json(json!({"urls": urls})).into_response()
}

/// `GET .../agents/{name}/recording[/frames/{frame}|/export]`. Served here when the routers keep
/// recordings, else from the chunk holding the agent. Reading never wakes the agent.
pub(crate) async fn serve(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(params): Path<Vec<(String, String)>>,
    req: Request,
) -> Response {
    let get = |k: &str| params.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
    let Some(name) = get("name") else {
        return error(StatusCode::NOT_FOUND, "not_found", "no agent");
    };
    let frame = get("frame");
    if !plain_name(&name) || frame.as_deref().is_some_and(|f| !frame_id_ok(f)) {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_name",
            "bad agent or frame",
        );
    }
    let c = r.config();
    if !c.audit || c.snapshots.is_none() {
        // Kept only by chunks: read from the one holding the agent.
        return match r.route(&p.tenant, &name).await {
            Ok(Some(_)) => agent_call(State(r), Extension(p), Path(params), req).await,
            Ok(None) => error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("agent {name} holds no chunk to read its recording from"),
            ),
            Err(e) => store_error(e),
        };
    }
    let q = query(req.uri().query());
    let uid = match uid_of(&r, &p.tenant, &name, q.get("uid")).await {
        Ok(u) => u,
        Err(resp) => return *resp,
    };
    if let Some(id) = frame {
        return frame_of(r, p, params, req, &name, &uid, &id).await;
    }
    if req.uri().path().ends_with("/export") {
        return export(r, p.tenant.clone(), name, uid).await;
    }
    let after = q.get("after").and_then(|a| a.parse().ok()).unwrap_or(0);
    let limit = q
        .get("limit")
        .and_then(|l| l.parse().ok())
        .unwrap_or(DEFAULT_STEPS)
        .clamp(1, MAX_STEPS);
    match steps(&r, &p.tenant, &name, &uid, after, limit).await {
        Ok((items, next)) => {
            let mut body = json!({"items": items});
            if let Some(n) = next {
                body["continue"] = json!(n.to_string());
            }
            Json(body).into_response()
        }
        Err(e) => store_error(e),
    }
}

fn query(q: Option<&str>) -> std::collections::HashMap<String, String> {
    q.unwrap_or_default()
        .split('&')
        .filter_map(|kv| kv.split_once('='))
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

/// The cluster uid whose recording a call reads: the agent's, or `wanted` for a deleted one,
/// which must have recorded steps as this tenant's agent of this name.
async fn uid_of(
    r: &Router,
    tenant: &str,
    name: &str,
    wanted: Option<&String>,
) -> Result<String, Box<Response>> {
    match wanted {
        Some(uid) => match r.store().display_steps(tenant, name, uid, 0, 1).await {
            Ok(s) if !s.is_empty() => Ok(uid.clone()),
            Ok(_) => Err(Box::new(error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("no recording for uid {uid}"),
            ))),
            Err(e) => Err(Box::new(store_error(e))),
        },
        None => match r.store().agent(tenant, name).await {
            Ok(Some(row)) => Ok(row.uid),
            Ok(None) => Err(Box::new(error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("agent {name} not found; pass ?uid= for a deleted agent"),
            ))),
            Err(e) => Err(Box::new(store_error(e))),
        },
    }
}

/// Steps after journal id `after` that haven't expired, and the id to continue from.
async fn steps(
    r: &Router,
    tenant: &str,
    name: &str,
    uid: &str,
    mut after: i64,
    limit: i64,
) -> Result<(Vec<Value>, Option<i64>), basera_cluster::StoreError> {
    let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
    let mut items = Vec::new();
    loop {
        let page = r
            .store()
            .display_steps(tenant, name, uid, after, PAGE)
            .await?;
        for e in &page {
            after = e.cursor;
            let Ok(step) = serde_json::from_value::<Step>(e.detail.clone()) else {
                continue;
            };
            if step.expires() < today {
                continue;
            }
            let mut v = serde_json::to_value(&step).unwrap_or_default();
            v["seq"] = json!(e.cursor);
            v["principal"] = json!(e.principal);
            items.push(v);
            if items.len() as i64 == limit {
                return Ok((items, Some(after)));
            }
        }
        if (page.len() as i64) < PAGE {
            return Ok((items, None));
        }
    }
}

/// One frame from the store; one not uploaded yet comes from the chunk holding the agent.
async fn frame_of(
    r: Router,
    p: Principal,
    params: Vec<(String, String)>,
    req: Request,
    name: &str,
    uid: &str,
    id: &str,
) -> Response {
    let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
    let (Some(store), Some(path)) = (r.config().snapshots.clone(), store_path(&p.tenant, uid, id))
    else {
        return no_store();
    };
    if id[..10] < *today {
        return error(StatusCode::NOT_FOUND, "not_found", "that frame expired");
    }
    match store.read_file(&path).await {
        Ok(Some(bytes)) => jpeg(bytes),
        Ok(None) => match r.route(&p.tenant, name).await {
            Ok(Some(route)) if route.uid == uid => {
                agent_call(State(r), Extension(p), Path(params), req).await
            }
            Ok(_) => error(StatusCode::NOT_FOUND, "not_found", "no such frame"),
            Err(e) => store_error(e),
        },
        Err(e) => error(StatusCode::BAD_GATEWAY, "snapshot_store", e.to_string()),
    }
}

fn jpeg(bytes: Vec<u8>) -> Response {
    (
        [
            (header::CONTENT_TYPE, "image/jpeg"),
            (header::CACHE_CONTROL, "private, max-age=86400, immutable"),
        ],
        bytes,
    )
        .into_response()
}

/// `steps.jsonl` and every stored frame as a tar, written as it is read.
async fn export(r: Router, tenant: String, name: String, uid: String) -> Response {
    let (tx, rx) = tokio::sync::mpsc::channel::<std::io::Result<bytes::Bytes>>(8);
    let file = format!("attachment; filename=\"{name}-recording.tar\"");
    tokio::spawn(async move {
        if let Err(e) = write_export(&r, &tenant, &name, &uid, &tx).await {
            tracing::warn!(agent = %name, error = %e, "recording export cut short");
            let _ = tx.send(Err(e)).await;
        }
    });
    let body = axum::body::Body::from_stream(tokio_stream_of(rx));
    (
        [
            (header::CONTENT_TYPE, "application/x-tar".to_owned()),
            (header::CONTENT_DISPOSITION, file),
        ],
        body,
    )
        .into_response()
}

fn tokio_stream_of(
    mut rx: tokio::sync::mpsc::Receiver<std::io::Result<bytes::Bytes>>,
) -> impl futures_util::Stream<Item = std::io::Result<bytes::Bytes>> {
    futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx))
}

async fn write_export(
    r: &Router,
    tenant: &str,
    name: &str,
    uid: &str,
    tx: &tokio::sync::mpsc::Sender<std::io::Result<bytes::Bytes>>,
) -> std::io::Result<()> {
    let io = |e: basera_cluster::StoreError| std::io::Error::other(e.to_string());
    let send = |b: Vec<u8>| async move {
        tx.send(Ok(b.into()))
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "client went away"))
    };
    let (mut lines, mut frames) = (Vec::new(), std::collections::BTreeSet::new());
    let mut after = 0;
    loop {
        let (items, next) = steps(r, tenant, name, uid, after, PAGE).await.map_err(io)?;
        for v in &items {
            for f in ["before", "after"] {
                if let Some(id) = v[f]["id"].as_str() {
                    frames.insert(id.to_owned());
                }
            }
            serde_json::to_writer(&mut lines, v)?;
            lines.push(b'\n');
        }
        match next {
            Some(n) => after = n,
            None => break,
        }
    }
    send(entry("steps.jsonl", &lines)?).await?;
    let store = r.config().snapshots.clone();
    for id in frames {
        let (Some(store), Some(path)) = (&store, store_path(tenant, uid, &id)) else {
            continue;
        };
        // A frame that expired, or was never uploaded, is left out; its step still names it.
        if let Ok(Some(bytes)) = store.read_file(&path).await {
            send(entry(&format!("frames/{id}.jpg"), &bytes)?).await?;
        }
    }
    // Two empty blocks end an archive.
    send(vec![0; 1024]).await
}

/// One tar member: its header, its bytes, and padding to the next 512-byte block.
fn entry(path: &str, data: &[u8]) -> std::io::Result<Vec<u8>> {
    let mut h = tar::Header::new_gnu();
    h.set_path(path)?;
    h.set_size(data.len() as u64);
    h.set_mode(0o644);
    h.set_mtime(chrono::Utc::now().timestamp().max(0) as u64);
    h.set_cksum();
    let mut out = Vec::with_capacity(512 + data.len() + 512);
    out.extend_from_slice(h.as_bytes());
    out.extend_from_slice(data);
    out.resize(out.len().div_ceil(512) * 512, 0);
    Ok(out)
}

impl Router {
    /// Deletes the recorded frames of days that have passed, on the controller only: the store
    /// keeps them under their expiry day.
    pub(crate) fn spawn_recording_gc(&self) {
        let r = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(r.config().snapshot_gc_every).await;
                if r.leading() {
                    r.expire_recordings().await;
                }
            }
        });
    }

    /// One pass of [`Self::spawn_recording_gc`]; answers the files deleted.
    pub async fn expire_recordings(&self) -> u64 {
        let Some(store) = self.config().snapshots.clone() else {
            return 0;
        };
        let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
        let days = match store.list_dirs(STORE_PREFIX).await {
            Ok(d) => d,
            Err(e) => {
                tracing::debug!(error = %e, "recorded frames not listed");
                return 0;
            }
        };
        let mut deleted = 0;
        for day in days.into_iter().filter(|d| d.len() == 10 && *d < today) {
            match store.delete_dir(&format!("{STORE_PREFIX}{day}/")).await {
                Ok(n) => deleted += n,
                Err(e) => tracing::warn!(day = %day, error = %e, "expired frames not deleted"),
            }
        }
        deleted
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_tar_member_is_padded_to_whole_blocks() {
        let e = super::entry("steps.jsonl", b"abc").unwrap();
        assert_eq!(e.len(), 1024);
        let bytes = [e.as_slice(), &[0; 1024]].concat();
        let mut archive = tar::Archive::new(bytes.as_slice());
        let names: Vec<String> = archive
            .entries()
            .unwrap()
            .map(|e| e.unwrap().path().unwrap().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["steps.jsonl"]);
    }
}
