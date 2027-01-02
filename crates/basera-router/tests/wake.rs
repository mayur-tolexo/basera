#![allow(clippy::unwrap_used)]
mod common;
use basera_cluster::ClusterStore;
use serde_json::json;
use std::time::Duration;

fn spec(state: &str) -> serde_json::Value {
    json!({"spec": {"state": state, "resources": {"memory": "2Gi"}}})
}

/// Calls again while the answer is 503, for up to 5 s, and returns the last answer: right after a
/// chunk is lost, a call can still reach it until the router stops routing there.
async fn past_lost_route<F: Future<Output = reqwest::Response>>(
    mut call: impl FnMut() -> F,
) -> reqwest::Response {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let resp = call().await;
        if resp.status() != 503 || std::time::Instant::now() >= deadline {
            return resp;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// An agent running on `chunk`, suspended there with a durable snapshot recorded.
async fn suspended_with_snapshot(h: &common::Harness, name: &str) -> String {
    assert_eq!(h.put("acme", name, spec("Running")).await.status(), 201);
    assert_eq!(h.put("acme", name, spec("Suspended")).await.status(), 200);
    common::record(&h.store, "acme", name, 1).await
}

#[tokio::test]
async fn a_read_of_an_agent_from_a_lost_chunk_never_wakes_it() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    suspended_with_snapshot(&h, "a").await;
    let lost = h.where_is("acme", "a").await;
    h.lose(&lost).await;
    h.router.refresh_chunks().await.unwrap();
    let resp = past_lost_route(|| async {
        h.http
            .get(h.url("a"))
            .bearer_auth(&h.tokens["acme"])
            .send()
            .await
            .unwrap()
    })
    .await;
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.json::<serde_json::Value>().await.unwrap()["spec"]["state"],
        "Suspended",
        "the owner's choice, read from the store"
    );
    let other = if lost == "c1" { "c2" } else { "c1" };
    assert!(h.chunk(other).restores().is_empty(), "a read is not a call");
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.phase, basera_cluster::Phase::Suspended);
    assert_eq!(row.spec["state"], "Suspended");
}

#[tokio::test]
async fn a_read_through_a_stale_route_never_wakes_an_agent() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    suspended_with_snapshot(&h, "a").await;
    let on = h.where_is("acme", "a").await;
    let read = || async {
        h.http
            .get(h.url("a"))
            .bearer_auth(&h.tokens["acme"])
            .send()
            .await
            .unwrap()
    };
    // Caches its route on this router.
    assert_eq!(read().await.status(), 200);
    // Released, as a rollout does, while this router still routes to its old chunk.
    h.store
        .exec_for_tests(
            "update agents set chunk_id = null, epoch = epoch + 1 where name = 'a'",
            &[],
        )
        .await
        .unwrap();
    h.chunk(&on)
        .fake
        .epochs
        .lock()
        .unwrap()
        .insert(("acme".into(), "a".into()), "released".into());
    // The change feed repairs the cache by now; plant the stale route so the chunk's 421 leads.
    tokio::time::sleep(Duration::from_millis(300)).await;
    h.router.remember(
        "acme",
        "a",
        basera_router::AgentRoute {
            chunk_id: on.clone(),
            pool: "default".into(),
            endpoint: h.chunk(&on).endpoint.clone(),
            phase: basera_cluster::Phase::Running,
            epoch: 1,
            uid: String::new(),
        },
    );
    let resp = read().await;
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.json::<serde_json::Value>().await.unwrap()["spec"]["state"],
        "Suspended"
    );
    assert!(
        h.chunk("c1").restores().is_empty() && h.chunk("c2").restores().is_empty(),
        "a read is not a call"
    );
}

#[tokio::test]
async fn resume_moves_to_a_chunk_with_room() {
    let Some(h) = common::harness(&[("c1", 2), ("c2", 2)]).await else {
        return;
    };
    let r = suspended_with_snapshot(&h, "a").await;
    let first = h.where_is("acme", "a").await;
    // Its old chunk fills up while it sleeps.
    let filler = basera_cluster::NewAgent {
        tenant: "acme".into(),
        name: "filler".into(),
        uid: "f".into(),
        pool: "default".into(),
        spec: json!({}),
        need: basera_cluster::Need {
            cpu_millis: 100,
            memory_bytes: 2 << 30,
            disk_bytes: 0,
            devices: Default::default(),
        },
    };
    assert!(matches!(
        h.store.place(&filler, &first).await.unwrap(),
        basera_cluster::Placed::Created(_)
    ));
    h.router.refresh_chunks().await.unwrap();
    let r2 = h.put("acme", "a", spec("Running")).await;
    assert_eq!(r2.status(), 200, "{:?}", r2.text().await);
    let now = h.where_is("acme", "a").await;
    assert_ne!(now, first, "moved");
    assert_eq!(
        h.chunk(&now).restores(),
        vec![("acme".into(), "a".into(), r)]
    );
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.phase, basera_cluster::Phase::Running);
    assert_eq!(
        h.chunk(&now)
            .fake
            .epochs
            .lock()
            .unwrap()
            .get(&("acme".into(), "a".into()))
            .cloned(),
        Some(row.epoch.to_string()),
        "the chunk was told the new epoch"
    );
}

#[tokio::test]
async fn a_tool_call_wakes_an_agent_from_a_lost_chunk() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    let r = suspended_with_snapshot(&h, "a").await;
    let lost = h.where_is("acme", "a").await;
    h.lose(&lost).await;
    h.router.refresh_chunks().await.unwrap();
    let resp = past_lost_route(|| h.call("acme", "a", "exec")).await;
    assert_eq!(resp.status(), 200);
    let other = if lost == "c1" { "c2" } else { "c1" };
    assert_eq!(
        resp.json::<serde_json::Value>().await.unwrap()["chunk"],
        other
    );
    assert_eq!(h.chunk(other).restores().len(), 1);
    assert_eq!(h.chunk(other).restores()[0].2, r);
}

#[tokio::test]
async fn concurrent_wakes_move_once() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4), ("c3", 4)]).await else {
        return;
    };
    suspended_with_snapshot(&h, "a").await;
    let lost = h.where_is("acme", "a").await;
    h.lose(&lost).await;
    h.router.refresh_chunks().await.unwrap();
    let second = h.second_router().await;
    // Both race to wake it; a pair that reached the lost chunk is sent again.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let statuses = loop {
        let (x, y) = tokio::join!(
            h.call("acme", "a", "exec"),
            second.call("acme", "a", "exec")
        );
        let s = (x.status(), y.status());
        if (s.0 != 503 && s.1 != 503) || std::time::Instant::now() >= deadline {
            break s;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(statuses, (reqwest::StatusCode::OK, reqwest::StatusCode::OK));
    let restores: usize = h.chunks.iter().map(|c| c.restores().len()).sum();
    assert_eq!(restores, 1, "moved once");
}

#[tokio::test]
async fn wake_on_call_can_be_turned_off() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    let class = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass",
        "metadata": {"name": "sleepy"}, "spec": {"wakeOnCall": false}});
    assert!(
        h.admin_put("agentclasses", "sleepy", class)
            .await
            .status()
            .is_success()
    );
    let body = |state: &str| json!({"spec": {"class": "sleepy", "state": state}});
    assert_eq!(
        h.put_with(&h.tokens["admin"], "a", body("Running"))
            .await
            .status(),
        201
    );
    assert_eq!(
        h.put_with(&h.tokens["admin"], "a", body("Suspended"))
            .await
            .status(),
        200
    );
    common::record(&h.store, "acme", "a", 1).await;
    let lost = h.where_is("acme", "a").await;
    h.lose(&lost).await;
    h.router.refresh_chunks().await.unwrap();
    let resp = past_lost_route(|| async {
        h.http
            .post(format!("{}/tools/exec", h.url("a")))
            .bearer_auth(&h.tokens["admin"])
            .json(&json!({}))
            .send()
            .await
            .unwrap()
    })
    .await;
    assert_eq!(resp.status(), 409);
    let restores: usize = h.chunks.iter().map(|c| c.restores().len()).sum();
    assert_eq!(restores, 0);
}

#[tokio::test]
async fn a_wake_sends_a_presigned_get_and_the_uid() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    suspended_with_snapshot(&h, "a").await;
    let lost = h.where_is("acme", "a").await;
    h.lose(&lost).await;
    h.router.refresh_chunks().await.unwrap();
    assert_eq!(h.call("acme", "a", "exec").await.status(), 200);
    let other = if lost == "c1" { "c2" } else { "c1" };
    let url = h.chunk(other).fake.restore_urls.lock().unwrap()[0].clone();
    assert!(url.starts_with("/cluster/v1/blobs/"), "{url}");
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    let uid = h.chunk(other).fake.uids.lock().unwrap()[&("acme".into(), "a".into())].clone();
    assert_eq!(uid, row.uid);
}

#[tokio::test]
async fn a_failed_wake_leaves_no_chunk_and_wakes_again() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    let r = suspended_with_snapshot(&h, "a").await;
    let lost = h.where_is("acme", "a").await;
    h.lose(&lost).await;
    h.router.refresh_chunks().await.unwrap();
    let other = if lost == "c1" { "c2" } else { "c1" };
    h.chunk(other)
        .fake
        .refuse_restore
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(!h.call("acme", "a", "exec").await.status().is_success());
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(
        (row.phase, row.chunk_id, row.snapshot_ref.as_deref()),
        (basera_cluster::Phase::Suspended, None, Some(r.as_str()))
    );
    assert_eq!(h.store_reserved(other).await, 0);
    h.chunk(other)
        .fake
        .refuse_restore
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(h.call("acme", "a", "exec").await.status(), 200);
}

#[tokio::test]
async fn a_move_waits_for_a_pending_snapshot() {
    let Some(h) = common::harness(&[("c1", 2), ("c2", 2)]).await else {
        return;
    };
    suspended_with_snapshot(&h, "a").await;
    // Resumed and suspended again: the newer snapshot hasn't been recorded.
    assert_eq!(h.put("acme", "a", spec("Running")).await.status(), 200);
    assert_eq!(h.put("acme", "a", spec("Suspended")).await.status(), 200);
    // Its chunk starts uploading the newer snapshot.
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    let f = basera_cluster::SnapshotFence {
        tenant: "acme".into(),
        name: "a".into(),
        uid: row.uid.clone(),
        epoch: row.epoch,
        seq: i64::MAX,
    };
    h.store.want_snapshot(&f, "default").await.unwrap();
    let first = h.where_is("acme", "a").await;
    let filler = basera_cluster::NewAgent {
        tenant: "acme".into(),
        name: "filler".into(),
        uid: "f".into(),
        pool: "default".into(),
        spec: json!({}),
        need: basera_cluster::Need {
            cpu_millis: 100,
            memory_bytes: 2 << 30,
            disk_bytes: 0,
            devices: Default::default(),
        },
    };
    h.store.place(&filler, &first).await.unwrap();
    h.router.refresh_chunks().await.unwrap();
    let store = h.store.clone();
    let recorder = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        common::record(&store, "acme", "a", i64::MAX).await
    });
    let started = std::time::Instant::now();
    let resp = h.put("acme", "a", spec("Running")).await;
    assert_eq!(resp.status(), 200, "{:?}", resp.text().await);
    assert!(started.elapsed() >= Duration::from_millis(400), "it waited");
    let newest = recorder.await.unwrap();
    let now = h.where_is("acme", "a").await;
    assert_eq!(h.chunk(&now).restores()[0].2, newest);
}

#[tokio::test]
async fn reading_a_recording_never_wakes_its_agent() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    suspended_with_snapshot(&h, "a").await;
    // Released: it holds no chunk, so a call that wakes it would place and restore it.
    assert_eq!(
        h.store.release_suspended(Duration::ZERO, 10).await.unwrap(),
        1
    );
    h.router.forget("acme", "a");
    let get = |path: &str| {
        h.http
            .get(format!(
                "{}/apis/basera.dev/v1alpha1/agents/a/{path}",
                h.base
            ))
            .bearer_auth(&h.tokens["acme"])
            .send()
    };
    for path in [
        "recording",
        "recording/export",
        "recording/frames/2027-01-01.0123456789abcdef0123456789abcdef",
    ] {
        get(path).await.unwrap();
    }
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.phase, basera_cluster::Phase::Suspended);
    assert!(h.chunk("c1").restores().is_empty(), "nothing restored it");
    let bad = get("recording/frames/..%2F..%2Fx").await.unwrap();
    assert_eq!(bad.status(), 400);
}
