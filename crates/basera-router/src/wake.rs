//! Moving a suspended agent to a chunk with room: one compare-and-set claims it (epoch + 1,
//! room reserved), then the chunk creates it suspended, restores its snapshot and resumes it.
// Errors are responses ready to send; boxing them would only add noise.
#![allow(clippy::result_large_err)]

use crate::api::{error, store_error};
use crate::forward;
use crate::state::{AgentRoute, ChunkView, Principal, Router};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use basera_cluster::{AgentRow, Phase};
use basera_core::cluster;
use serde_json::{Value, json};
use std::time::{Duration, Instant};

const AGENTS: &str = "/apis/basera.dev/v1alpha1/agents";
/// How long a router waits for another router's move of the same agent.
const WAIT_FOR_OTHER: Duration = Duration::from_secs(30);
/// How long a move waits for the agent's newest snapshot to be recorded.
const WAIT_FOR_SNAPSHOT: Duration = Duration::from_secs(10);
/// How long a restore's download URL works.
const RESTORE_URL_TTL: Duration = Duration::from_secs(15 * 60);

/// `v` labelled with the agent's placement epoch and cluster uid, which its chunk sends back
/// with every snapshot so the record can be fenced.
pub(crate) fn with_placement(v: &Value, row: &AgentRow) -> Value {
    let mut v = v.clone();
    if !v["metadata"].is_object() {
        v["metadata"] = json!({});
    }
    if !v["metadata"]["labels"].is_object() {
        v["metadata"]["labels"] = json!({});
    }
    v["metadata"]["labels"][cluster::EPOCH_LABEL] = json!(row.epoch.to_string());
    v["metadata"]["labels"][cluster::UID_LABEL] = json!(row.uid);
    v
}

fn body(v: &Value) -> Vec<u8> {
    serde_json::to_vec(v).unwrap_or_default()
}

fn unavailable(message: impl Into<String>) -> Response {
    error(StatusCode::SERVICE_UNAVAILABLE, "wake_failed", message)
}

/// Moves `row` (Suspended) to a chunk with room and runs it, sending `desired` (the caller's
/// object, or the stored spec set to Running) as the final PUT. Returns where it now runs.
pub(crate) async fn move_and_start(
    r: &Router,
    p: &Principal,
    row: AgentRow,
    desired: Option<&Value>,
    headers: &HeaderMap,
) -> Result<(AgentRoute, Response), Response> {
    let name = row.name.clone();
    let need = row.need.clone();
    let mut seed = crate::api::seed();
    // A resume brings its own spec; a wake on call uses the stored one.
    let spec = desired.map_or(&row.spec, |d| &d["spec"]).clone();
    let class = crate::api::class_of(r, &p.tenant, &json!({ "spec": spec }))
        .await
        .map_err(store_error)?;
    let placement = crate::place::PlacementRequest {
        pools: vec![row.pool.clone()],
        need: need.clone(),
        selector: crate::place::selector_of(&spec, class.as_ref()),
        warm: None,
    };
    // A scaled pool below its max is growing: wait a little for its next chunk.
    let deadline = std::time::Instant::now() + r.config().capacity_wait;
    // A lost chunk back before it uploaded its newer copy would have that copy overwritten: the
    // one the agent was moved off, and one uploading its copy after the agent stopped waiting.
    let mut avoid: Vec<String> = row.moved_from.iter().cloned().collect();
    if row.lost_from.is_some() {
        match r.store().rescuing_from(&row.tenant, &row.uid).await {
            Ok(c) => avoid.extend(c),
            Err(e) => return Err(store_error(e)),
        }
    }
    let mut row = row;
    let mut checked = false;
    loop {
        let chunks: Vec<ChunkView> = r
            .chunks()
            .into_iter()
            .filter(|c| !avoid.contains(&c.id))
            .collect();
        let list = crate::place::place(
            &|p: &str| r.strategy_for(p),
            &placement,
            &chunks,
            chrono::Utc::now(),
            &mut |n| crate::api::next(&mut seed) % n,
        );
        if !list.is_empty() && !checked {
            row = wait_for_snapshot(r, p, row).await?;
            if row.snapshot_ref.is_none() {
                return Err(error(
                    StatusCode::INSUFFICIENT_STORAGE,
                    "insufficient_capacity",
                    format!("agent {name} has no room on its chunk and no snapshot to move with"),
                ));
            }
            checked = true;
        }
        for chunk_id in list {
            let Some(chunk) = r.chunk(&chunk_id) else {
                continue;
            };
            match r
                .store()
                .wake_move(&p.tenant, &name, row.version, &chunk_id)
                .await
            {
                Err(e) => return Err(store_error(e)),
                Ok(Some(moved)) => {
                    r.add_pending(&chunk_id, need.clone());
                    r.add_pending_disk(&chunk_id, need.disk_bytes);
                    // Moved off a lost chunk and not woken since: it wakes from a backup.
                    let from_backup = row.lost_from.is_some() && row.chunk_id.is_none();
                    match start_on(r, p, &chunk, moved, from_backup, desired, headers).await {
                        // The chunk had no room after all (its disk, say): try the next one.
                        Err(resp) if resp.status() == StatusCode::INSUFFICIENT_STORAGE => {
                            avoid.push(chunk_id.clone());
                            match r.store().agent(&p.tenant, &name).await {
                                Ok(Some(now)) if now.chunk_id.is_none() => row = now,
                                Ok(_) => return Err(resp),
                                Err(e) => return Err(store_error(e)),
                            }
                            continue;
                        }
                        done => return done,
                    }
                }
                Ok(None) => {
                    // Another router won, or this chunk had no room after all.
                    match r.store().agent(&p.tenant, &name).await {
                        Ok(Some(now)) if now.version != row.version => {
                            return wait_for_other(r, p, &name, desired, headers).await;
                        }
                        Ok(_) => continue,
                        Err(e) => return Err(store_error(e)),
                    }
                }
            }
        }
        if !r.may_grow(&placement.pools) || !r.wait_for_room(deadline).await {
            break;
        }
    }
    if !need.devices.is_empty() {
        return Err(crate::api::no_room(&need));
    }
    Err(error(
        StatusCode::INSUFFICIENT_STORAGE,
        "insufficient_capacity",
        format!("no chunk has room to wake agent {name}"),
    ))
}

async fn start_on(
    r: &Router,
    p: &Principal,
    chunk: &ChunkView,
    moved: AgentRow,
    from_backup: bool,
    desired: Option<&Value>,
    headers: &HeaderMap,
) -> Result<(AgentRoute, Response), Response> {
    let name = moved.name.clone();
    // The snapshot the move claimed, never one read before it.
    let snapshot = moved.snapshot_ref.clone().unwrap_or_default();
    let url = match &r.config().snapshots {
        Some(s) => match s.presign_get(
            &basera_snapshot::SnapshotRef(snapshot.clone()),
            RESTORE_URL_TTL,
        ) {
            Ok(u) => u,
            Err(e) => {
                undo(r, p, chunk, &moved).await;
                return Err(unavailable(format!("snapshot {snapshot}: {e}")));
            }
        },
        None => {
            undo(r, p, chunk, &moved).await;
            return Err(unavailable("the routers have no snapshot store configured"));
        }
    };
    let path = format!("{AGENTS}/{name}");
    let base = json!({
        "apiVersion": "basera.dev/v1alpha1",
        "kind": "Agent",
        "metadata": {"name": name},
        "spec": moved.spec,
    });
    let mut asleep = with_placement(&base, &moved);
    asleep["spec"]["state"] = json!("Suspended");
    let restore = json!({"snapshot": snapshot, "url": url});
    // Woken from a lost chunk's backup: its journal says how old the backup is. A query
    // parameter, which chunks older than this ignore.
    let restore_path = match moved.snapshot_seq {
        Some(seq) if from_backup => {
            format!("/cluster/v1/agents/{name}/restore?backup_taken_ms={seq}")
        }
        _ => format!("/cluster/v1/agents/{name}/restore"),
    };
    let mut running = with_placement(desired.unwrap_or(&base), &moved);
    running["spec"]["state"] = json!("Running");

    let steps: [(Method, String, &Value); 3] = [
        (Method::PUT, path.clone(), &asleep),
        (Method::POST, restore_path, &restore),
        (Method::PUT, path.clone(), &running),
    ];
    // Every step sends JSON, whatever the original request carried.
    let mut headers = headers.clone();
    headers.insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    let headers = &headers;
    let mut last = None;
    for (i, (method, url, v)) in steps.into_iter().enumerate() {
        match forward::send(r, chunk.into(), p, method, &url, headers, body(v)).await {
            Ok(resp) if resp.status().is_success() => {
                if i == 2 {
                    last = Some(resp);
                }
            }
            outcome => {
                tracing::warn!(agent = %name, chunk = %chunk.id, step = i, "wake failed");
                undo(r, p, chunk, &moved).await;
                return Err(match outcome {
                    Ok(resp) => resp,
                    Err(e) => unavailable(format!("{}: {e}", chunk.endpoint)),
                });
            }
        }
    }
    if let Err(e) = r
        .store()
        .set_phase(&p.tenant, &name, &[Phase::Starting], Phase::Running, false)
        .await
    {
        tracing::warn!(error = %e, "could not record the woken agent's phase");
    }
    let _ = r
        .store()
        .update_spec(&p.tenant, &name, &running["spec"], moved.need)
        .await;
    let route = AgentRoute {
        chunk_id: chunk.id.clone(),
        pool: chunk.pool.clone(),
        endpoint: chunk.endpoint.clone(),
        phase: Phase::Running,
        epoch: moved.epoch,
        uid: moved.uid.clone(),
    };
    r.remember(&p.tenant, &name, route.clone());
    Ok((route, last.unwrap_or_else(|| unavailable("no answer"))))
}

/// Gives `row`, moved off chunk `chunk_id` and not woken since, back to that chunk, which
/// reported holding its newer copy: claimed at a new epoch, then sent its current spec with the
/// new placement, so the chunk takes its own copy at that epoch. Nothing is restored. If the
/// chunk refuses, the agent is unlinked again, still waiting for that copy.
pub(crate) async fn adopt(r: &Router, row: AgentRow, chunk_id: &str) {
    if r.chunk(chunk_id).is_none() {
        let _ = r.refresh_chunks().await;
    }
    let Some(chunk) = r.chunk(chunk_id) else {
        return;
    };
    let adopted = match r
        .store()
        .adopt_copy(&row.tenant, &row.name, &row.uid, chunk_id)
        .await
    {
        Ok(Some(a)) => a,
        Ok(None) => return,
        Err(e) => {
            return tracing::warn!(agent = %row.name, error = %e, "could not adopt a chunk's copy");
        }
    };
    // The spec as the claim found it, never the one read before it.
    let base = json!({
        "apiVersion": "basera.dev/v1alpha1",
        "kind": "Agent",
        "metadata": {"name": adopted.name},
        "spec": adopted.spec,
    });
    // Its copy is asleep on the chunk: a freeze leaves it so.
    let to = match crate::api::phase_after(&base) {
        Phase::Paused => Phase::Suspended,
        to => to,
    };
    let held = to.holds_room().then(|| adopted.need.clone());
    if let Some(need) = &held {
        r.add_pending(chunk_id, need.clone());
    }
    let p = Principal {
        name: "controller".into(),
        tenant: row.tenant.clone(),
        platform_admin: true,
    };
    let mut headers = HeaderMap::new();
    headers.insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    let path = format!("{AGENTS}/{}", row.name);
    let sent = forward::send(
        r,
        (&chunk).into(),
        &p,
        Method::PUT,
        &path,
        &headers,
        body(&with_placement(&base, &adopted)),
    )
    .await;
    let finished = match sent {
        Ok(resp) if resp.status().is_success() => r
            .store()
            .finish_adopt(&row.tenant, &row.name, adopted.epoch, to)
            .await
            .unwrap_or(false),
        _ => false,
    };
    if finished {
        tracing::info!(agent = %row.name, chunk = %chunk_id, "its chunk came back with its newest copy: the agent is there again");
    } else {
        let _ = r
            .store()
            .abandon_start(&row.tenant, &row.name, adopted.epoch, "adopt failed")
            .await;
        if let Some(need) = held {
            r.add_pending(chunk_id, need.negated());
        }
    }
    r.forget(&row.tenant, &row.name);
}

/// A failed wake: Suspended with no chunk and its room released, keeping its snapshot, so the
/// next call wakes it again; and no half-made copy left on the chunk.
async fn undo(r: &Router, p: &Principal, chunk: &ChunkView, moved: &AgentRow) {
    if let Err(e) = r
        .store()
        .abandon_start(&p.tenant, &moved.name, moved.epoch, "start failed")
        .await
    {
        tracing::warn!(agent = %moved.name, error = %e, "could not record the failed wake");
    }
    r.add_pending(&chunk.id, moved.need.negated());
    r.add_pending_disk(&chunk.id, -moved.need.disk_bytes);
    let path = format!("{AGENTS}/{}", moved.name);
    let _ = forward::send(
        r,
        chunk.into(),
        p,
        Method::DELETE,
        &path,
        &HeaderMap::new(),
        "",
    )
    .await;
}

/// The agent's newest snapshot is still uploading: wait for it to be recorded, so a move never
/// restores an older one.
async fn wait_for_snapshot(r: &Router, p: &Principal, row: AgentRow) -> Result<AgentRow, Response> {
    let started = Instant::now();
    let mut row = row;
    while row.snapshot_pending {
        if started.elapsed() >= WAIT_FOR_SNAPSHOT {
            let mut resp = error(
                StatusCode::SERVICE_UNAVAILABLE,
                "snapshot_pending",
                format!(
                    "agent {}'s newest snapshot is still uploading; retry",
                    row.name
                ),
            );
            resp.headers_mut().insert(
                axum::http::header::RETRY_AFTER,
                axum::http::HeaderValue::from_static("2"),
            );
            return Err(resp);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        row = match r.store().agent(&p.tenant, &row.name).await {
            Ok(Some(now)) => now,
            Ok(None) => {
                return Err(error(StatusCode::NOT_FOUND, "not_found", "agent deleted"));
            }
            Err(e) => return Err(store_error(e)),
        };
    }
    Ok(row)
}

/// Another router is moving the agent: wait until it runs somewhere, then send this caller's
/// own object there, so its change is not lost.
async fn wait_for_other(
    r: &Router,
    p: &Principal,
    name: &str,
    desired: Option<&Value>,
    headers: &HeaderMap,
) -> Result<(AgentRoute, Response), Response> {
    let started = Instant::now();
    while started.elapsed() < WAIT_FOR_OTHER {
        match r.store().agent(&p.tenant, name).await {
            Ok(Some(row)) if row.phase == Phase::Running => {
                if let Some(c) = row.chunk_id.as_deref().and_then(|id| r.chunk(id)) {
                    let route = AgentRoute {
                        chunk_id: c.id,
                        pool: c.pool,
                        endpoint: c.endpoint,
                        phase: row.phase,
                        epoch: row.epoch,
                        uid: row.uid.clone(),
                    };
                    r.remember(&p.tenant, name, route.clone());
                    let Some(v) = desired else {
                        return Ok((route, axum::http::StatusCode::OK.into_response()));
                    };
                    let mut v = with_placement(v, &row);
                    v["spec"]["state"] = json!("Running");
                    let mut headers = headers.clone();
                    headers.insert(
                        axum::http::header::CONTENT_TYPE,
                        axum::http::HeaderValue::from_static("application/json"),
                    );
                    let path = format!("{AGENTS}/{name}");
                    return match forward::send(
                        r,
                        (&route).into(),
                        p,
                        Method::PUT,
                        &path,
                        &headers,
                        body(&v),
                    )
                    .await
                    {
                        Ok(resp) => {
                            let _ = r
                                .store()
                                .update_spec(&p.tenant, name, &v["spec"], row.need)
                                .await;
                            Ok((route, resp))
                        }
                        Err(e) => Err(unavailable(format!("{}: {e}", route.endpoint))),
                    };
                }
            }
            Ok(Some(row)) if row.phase == Phase::Suspended => {
                return Err(unavailable(format!("waking agent {name} failed; retry")));
            }
            Ok(_) => {}
            Err(e) => return Err(store_error(e)),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err(error(
        StatusCode::GATEWAY_TIMEOUT,
        "wake_timeout",
        format!("agent {name} did not wake in time"),
    ))
}
