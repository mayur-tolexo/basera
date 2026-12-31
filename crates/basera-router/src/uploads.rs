//! Uploads in parts for chunks, which hold no store credentials: a grant the router signs for
//! one snapshot path lets a chunk start, fill and finish an upload of exactly that path.

use crate::api::error;
use crate::state::Router;
use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use basera_snapshot::{SnapshotError, SnapshotStore};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::Sha256;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Long enough to upload a large snapshot; a named snapshot's claim is held as long, so a
/// router that dies mid-snapshot blocks that agent's next one for this long.
pub const GRANT_TTL: Duration = Duration::from_secs(2 * 3600);
/// Each part asks for its own URL, so this only has to outlast one part.
const PART_URL_TTL: Duration = Duration::from_secs(15 * 60);
const MIN_PART: u64 = 64 << 20;
const MAX_PART: u64 = 5 << 30;
/// S3 takes up to 10 000 parts; sizing for 1 000 leaves room.
const TARGET_PARTS: u64 = 1000;
const MAX_PARTS: u64 = 10_000;

/// A grant to upload `path` in parts, when the store takes uploads in parts.
pub fn grant(r: &Router, path: &str) -> Option<String> {
    let cfg = r.config();
    let store = cfg.snapshots.as_ref()?;
    if !store.takes_parts() {
        return None;
    }
    sign(&key(&cfg.router_key), path, now() + GRANT_TTL.as_secs())
}

/// The size of each part of an upload of `size` bytes, in whole MiB.
pub fn part_size(size: u64) -> u64 {
    let p = size.div_ceil(TARGET_PARTS).max(MIN_PART);
    (p.div_ceil(1 << 20) << 20).min(MAX_PART)
}

fn key(router_key: &str) -> Vec<u8> {
    crate::pools::upload_key(router_key)
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

fn mac(key: &[u8], body: &str) -> Option<Hmac<Sha256>> {
    let mut m = <Hmac<Sha256> as KeyInit>::new_from_slice(key).ok()?;
    m.update(body.as_bytes());
    Some(m)
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    s.len()
        .is_multiple_of(2)
        .then(|| {
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
                .collect()
        })
        .flatten()
}

fn sign(key: &[u8], path: &str, expires: u64) -> Option<String> {
    let body = format!("{expires}.{}", hex(path.as_bytes()));
    let tag = hex(&mac(key, &body)?.finalize().into_bytes());
    Some(format!("{body}.{tag}"))
}

/// The path `token` grants, if it is genuine and unexpired.
fn verify(key: &[u8], token: &str, at: u64) -> Option<String> {
    let (body, tag) = token.rsplit_once('.')?;
    mac(key, body)?.verify_slice(&unhex(tag)?).ok()?;
    let (expires, path) = body.split_once('.')?;
    if expires.parse::<u64>().ok()? < at {
        return None;
    }
    String::from_utf8(unhex(path)?).ok()
}

fn granted(r: &Router, token: &str) -> Result<(Arc<dyn SnapshotStore>, String), Response> {
    let cfg = r.config();
    let Some(store) = cfg.snapshots.clone() else {
        return Err(crate::chunk_api::no_store());
    };
    let path = verify(&key(&cfg.router_key), token, now()).ok_or_else(|| {
        error(
            StatusCode::FORBIDDEN,
            "invalid_grant",
            "the upload grant is invalid or expired",
        )
    })?;
    Ok((store, path))
}

fn store_error(e: SnapshotError) -> Response {
    let status = match e {
        SnapshotError::Refused(_) => StatusCode::UNPROCESSABLE_ENTITY,
        _ => StatusCode::BAD_GATEWAY,
    };
    error(status, "snapshot_store", e.to_string())
}

fn upload_id(q: &Value) -> Result<&str, Response> {
    q["upload_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| error(StatusCode::BAD_REQUEST, "invalid", "upload_id is needed"))
}

/// `POST /cluster/v1/uploads/{grant}/start` `{size}`: an upload id and the part size to use.
pub async fn start(
    State(r): State<Router>,
    Path(token): Path<String>,
    Json(q): Json<Value>,
) -> Response {
    let (store, path) = match granted(&r, &token) {
        Ok(g) => g,
        Err(e) => return e,
    };
    let Some(size) = q["size"].as_u64() else {
        return error(StatusCode::BAD_REQUEST, "invalid", "size is needed");
    };
    if size.div_ceil(part_size(size)) > MAX_PARTS {
        return error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "too_large",
            "the snapshot is too large",
        );
    }
    match store.start_parts(&path).await {
        Ok(id) => Json(json!({"upload_id": id, "part_size": part_size(size)})).into_response(),
        Err(e) => store_error(e),
    }
}

/// `POST /cluster/v1/uploads/{grant}/part` `{upload_id, part}`: a URL for that part.
pub async fn part(
    State(r): State<Router>,
    Path(token): Path<String>,
    Json(q): Json<Value>,
) -> Response {
    let (store, path) = match granted(&r, &token) {
        Ok(g) => g,
        Err(e) => return e,
    };
    let id = match upload_id(&q) {
        Ok(id) => id,
        Err(e) => return e,
    };
    let Some(n) = q["part"].as_u64().filter(|n| (1..=MAX_PARTS).contains(n)) else {
        return error(StatusCode::BAD_REQUEST, "invalid", "part is 1 to 10000");
    };
    match store.presign_part(&path, id, n as u16, PART_URL_TTL) {
        Ok(url) => Json(json!({"url": url})).into_response(),
        Err(e) => store_error(e),
    }
}

/// `POST /cluster/v1/uploads/{grant}/complete` `{upload_id, etags}`: joins the parts.
pub async fn complete(
    State(r): State<Router>,
    Path(token): Path<String>,
    Json(q): Json<Value>,
) -> Response {
    let (store, path) = match granted(&r, &token) {
        Ok(g) => g,
        Err(e) => return e,
    };
    let id = match upload_id(&q) {
        Ok(id) => id,
        Err(e) => return e,
    };
    let etags: Option<Vec<String>> = q["etags"]
        .as_array()
        .and_then(|a| a.iter().map(|e| e.as_str().map(str::to_owned)).collect());
    let Some(etags) = etags.filter(|e| !e.is_empty() && e.len() as u64 <= MAX_PARTS) else {
        return error(StatusCode::BAD_REQUEST, "invalid", "etags are needed");
    };
    match store.finish_parts(&path, id, &etags).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => store_error(e),
    }
}

/// `POST /cluster/v1/uploads/{grant}/abort` `{upload_id}`: drops the upload and its parts.
pub async fn abort(
    State(r): State<Router>,
    Path(token): Path<String>,
    Json(q): Json<Value>,
) -> Response {
    let (store, path) = match granted(&r, &token) {
        Ok(g) => g,
        Err(e) => return e,
    };
    let id = match upload_id(&q) {
        Ok(id) => id,
        Err(e) => return e,
    };
    match store.abort_parts(&path, id).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => store_error(e),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn a_grant_names_one_path_until_it_expires() {
        let k = key("router secret");
        let t = sign(&k, "tenants/t/agents/u/1.tar", 1000).unwrap();
        assert_eq!(
            verify(&k, &t, 999).as_deref(),
            Some("tenants/t/agents/u/1.tar")
        );
        assert_eq!(verify(&k, &t, 1001), None, "expired");
        assert_eq!(verify(&key("another"), &t, 999), None, "another router key");
        let (body, tag) = t.rsplit_once('.').unwrap();
        let other = format!(
            "{}.{tag}",
            body.replace(
                &hex(b"tenants/t/agents/u/1.tar"),
                &hex(b"tenants/x/agents/v/1.tar")
            )
        );
        assert_eq!(verify(&k, &other, 999), None, "a path swapped in");
        assert_eq!(verify(&k, "junk", 0), None);
        assert_ne!(
            key("router secret"),
            crate::pools::blob_key("router secret")
        );
    }

    #[test]
    fn parts_stay_between_64_mib_and_5_gib_and_number_at_most_a_thousand() {
        assert_eq!(part_size(0), MIN_PART);
        assert_eq!(part_size(6 << 30), MIN_PART);
        let hundred_gb = 100_000_000_000u64;
        let p = part_size(hundred_gb);
        assert!(
            hundred_gb.div_ceil(p) <= TARGET_PARTS && p.is_multiple_of(1 << 20),
            "{p}"
        );
        assert_eq!(part_size(u64::MAX / 2), MAX_PART);
    }
}
