#![allow(clippy::unwrap_used)]
mod common;
use basera_cluster::ClusterStore;
use serde_json::{Value, json};

fn running(mem: &str) -> Value {
    json!({"spec": {"state": "Running", "resources": {"memory": mem}}})
}

async fn post(h: &common::Harness, path: &str, body: Value) -> reqwest::Response {
    h.post_with(
        "acme",
        &format!("/apis/basera.dev/v1alpha1/agents/{path}"),
        body,
    )
    .await
}

async fn snapshots(h: &common::Harness, name: &str) -> Vec<Value> {
    let v: Value = h
        .http
        .get(format!("{}/snapshots", h.url(name)))
        .bearer_auth(&h.tokens["acme"])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    v["items"].as_array().cloned().unwrap_or_default()
}

/// The bytes the router's store holds at `snapshot_ref`, through a presigned download.
async fn stored(h: &common::Harness, snapshot_ref: &str) -> Option<Vec<u8>> {
    let store = h.router.config().snapshots.clone().unwrap();
    let url = store
        .presign_get(
            &basera_snapshot::SnapshotRef(snapshot_ref.to_owned()),
            std::time::Duration::from_secs(60),
        )
        .unwrap();
    let resp = h.http.get(format!("{}{url}", h.base)).send().await.unwrap();
    resp.status()
        .is_success()
        .then_some(resp.bytes().await.unwrap().to_vec())
}

#[tokio::test]
async fn snapshot_rollback_and_fork_move_through_presigned_urls() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    assert_eq!(h.put("acme", "a", running("1Gi")).await.status(), 201);
    let resp = post(&h, "a/snapshots", json!({"name": "s1"})).await;
    assert_eq!(resp.status(), 201);
    let info: Value = resp.json().await.unwrap();
    let bytes = common::snapshot_bytes("a", "s1");
    assert_eq!(info["snapshot"], "s1");
    assert_eq!(info["size"], bytes.len());
    assert_eq!(info["memory"], false);
    let chunk = h.where_is("acme", "a").await;
    assert_eq!(
        *h.chunk(&chunk).fake.snapshots.lock().unwrap(),
        vec![("acme".to_string(), "a".to_string(), "s1".to_string())]
    );
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    let named = h.store.named_snapshots("acme", &row.uid).await.unwrap();
    assert_eq!(named.len(), 1);
    assert!(
        named[0]
            .snapshot_ref
            .contains(&format!("named/acme/{}/s1.tar", row.uid))
    );
    assert_eq!(
        stored(&h, &named[0].snapshot_ref).await,
        Some(bytes.clone()),
        "uploaded"
    );
    assert_eq!(snapshots(&h, "a").await[0]["snapshot"], "s1");
    let again = post(&h, "a/snapshots", json!({"name": "s1"})).await;
    assert_eq!(again.status(), 409);
    assert_eq!(
        again.json::<Value>().await.unwrap()["code"],
        "snapshot_exists"
    );

    let resp = post(&h, "a/rollback", json!({"snapshot": "s1"})).await;
    assert_eq!(resp.status(), 200, "{:?}", resp.text().await);
    let rb = h.chunk(&chunk).fake.rollbacks.lock().unwrap().clone();
    assert_eq!(rb.len(), 1);
    assert_eq!((rb[0].1.as_str(), rb[0].2.as_str()), ("a", "s1"));
    assert_eq!(rb[0].3, bytes, "the chunk downloaded the snapshot it took");

    let fork = json!({"spec": {"state": "Running", "resources": {"memory": "1Gi"},
                               "from": {"agent": "a", "snapshot": "s1"}}});
    let resp = h.put("acme", "b", fork).await;
    assert_eq!(resp.status(), 201, "{:?}", resp.text().await);
    let b = h.store.agent("acme", "b").await.unwrap().unwrap();
    assert_ne!(b.uid, row.uid, "a fork is a new agent");
    assert_eq!(b.phase, basera_cluster::Phase::Running);
    let at = h.where_is("acme", "b").await;
    let puts: Vec<_> = h
        .chunk(&at)
        .fake
        .puts
        .lock()
        .unwrap()
        .iter()
        .filter(|(n, _)| n == "b")
        .map(|(_, s)| s.clone())
        .collect();
    assert_eq!(
        puts,
        ["Suspended", "Running"],
        "created asleep, restored, then woken"
    );
    let restores = h.chunk(&at).restores();
    assert_eq!(
        restores,
        vec![("acme".into(), "b".into(), named[0].snapshot_ref.clone())]
    );
    assert_eq!(
        *h.chunk(&at).fake.restore_sources.lock().unwrap(),
        vec![None],
        "a plain snapshot's fork sends what a chunk older than encryption accepts"
    );
    let url = h.chunk(&at).fake.restore_urls.lock().unwrap()[0].clone();
    let got = h.http.get(format!("{}{url}", h.base)).send().await.unwrap();
    assert_eq!(
        got.bytes().await.unwrap().to_vec(),
        bytes,
        "the fork gets the snapshot"
    );

    let gone = h
        .http
        .delete(format!("{}/snapshots/s1", h.url("a")))
        .bearer_auth(&h.tokens["acme"])
        .send()
        .await
        .unwrap();
    assert_eq!(gone.status(), 200);
    assert!(snapshots(&h, "a").await.is_empty());
    assert_eq!(
        stored(&h, &named[0].snapshot_ref).await,
        None,
        "its object went too"
    );

    let missing = json!({"spec": {"from": {"agent": "a", "snapshot": "s1"}}});
    assert_eq!(h.put("acme", "c", missing).await.status(), 404);
    assert!(
        h.store.agent("acme", "c").await.unwrap().is_none(),
        "nothing placed"
    );
}

#[tokio::test]
async fn a_fork_of_a_sealed_snapshot_opens_it_as_its_source() {
    let Some(h) = common::harness(&[("c1", 2), ("c2", 2)]).await else {
        return;
    };
    for c in &h.chunks {
        c.fake.seal.store(true, std::sync::atomic::Ordering::SeqCst);
    }
    assert_eq!(h.put("acme", "a", running("2Gi")).await.status(), 201);
    let resp = post(&h, "a/snapshots", json!({"name": "s1"})).await;
    assert_eq!(resp.status(), 201);
    let a = h.store.agent("acme", "a").await.unwrap().unwrap();
    let named = h.store.named_snapshots("acme", &a.uid).await.unwrap();
    assert!(named[0].sealed, "recorded as the chunk reported it");
    let fork = json!({"spec": {"state": "Running", "resources": {"memory": "2Gi"},
                               "from": {"agent": "a", "snapshot": "s1"}}});
    let resp = h.put("acme", "b", fork).await;
    assert_eq!(resp.status(), 201, "{:?}", resp.text().await);
    let at = h.where_is("acme", "b").await;
    assert_eq!(
        *h.chunk(&at).fake.restore_sources.lock().unwrap(),
        vec![Some(json!(a.uid))],
        "the new chunk opens the snapshot as the agent it was encrypted for"
    );
}

#[tokio::test]
async fn a_fork_lands_on_any_chunk_with_room() {
    let Some(h) = common::harness(&[("c1", 2), ("c2", 2)]).await else {
        return;
    };
    assert_eq!(h.put("acme", "a", running("2Gi")).await.status(), 201);
    let fork = json!({"spec": {"state": "Running", "resources": {"memory": "2Gi"},
                               "from": {"agent": "a"}}});
    let resp = h.put("acme", "b", fork).await;
    assert_eq!(resp.status(), 201, "{:?}", resp.text().await);
    assert_ne!(h.where_is("acme", "a").await, h.where_is("acme", "b").await);
    // Naming no snapshot took one of the source for the fork, and deleted it after.
    assert!(
        h.chunk(&h.where_is("acme", "a").await)
            .fake
            .snapshots
            .lock()
            .unwrap()
            .iter()
            .any(|s| s.2 == "fork-b")
    );
    assert!(snapshots(&h, "a").await.is_empty());
}

#[tokio::test]
async fn a_failed_fork_leaves_nothing_behind() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    assert_eq!(h.put("acme", "a", running("1Gi")).await.status(), 201);
    h.chunk("c1")
        .fake
        .refuse_restore
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let fork = json!({"spec": {"state": "Running", "resources": {"memory": "1Gi"}, "from": {"agent": "a"}}});
    let resp = h.put("acme", "b", fork.clone()).await;
    assert!(!resp.status().is_success());
    assert!(
        h.store.agent("acme", "b").await.unwrap().is_none(),
        "no row"
    );
    assert!(!h.chunk("c1").holds("acme", "b"), "no copy on the chunk");
    assert_eq!(
        h.store_reserved("c1").await,
        1 << 30,
        "only a's room is held"
    );
    assert!(
        snapshots(&h, "a").await.is_empty(),
        "the fork's snapshot of a is gone"
    );
    h.chunk("c1")
        .fake
        .refuse_restore
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        h.put("acme", "b", fork).await.status(),
        201,
        "and a retry works"
    );
}

#[tokio::test]
async fn another_tenant_sees_none_of_it() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    assert_eq!(h.put("acme", "a", running("1Gi")).await.status(), 201);
    assert_eq!(
        post(&h, "a/snapshots", json!({"name": "s1"}))
            .await
            .status(),
        201
    );
    let path = "/apis/basera.dev/v1alpha1/agents/a";
    let list = h
        .http
        .get(format!("{}{path}/snapshots", h.base))
        .bearer_auth(&h.tokens["globex"])
        .send()
        .await
        .unwrap();
    assert_eq!(list.status(), 404);
    let rb = h
        .post_with(
            "globex",
            &format!("{path}/rollback"),
            json!({"snapshot": "s1"}),
        )
        .await;
    assert_eq!(rb.status(), 404);
    let del = h
        .http
        .delete(format!("{}{path}/snapshots/s1", h.base))
        .bearer_auth(&h.tokens["globex"])
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), 404);
    let fork = json!({"spec": {"from": {"agent": "a", "snapshot": "s1"}}});
    assert_eq!(h.put("globex", "b", fork).await.status(), 404);
    assert_eq!(
        snapshots(&h, "a").await.len(),
        1,
        "still there for its owner"
    );
}

#[tokio::test]
async fn a_failed_snapshot_leaves_no_claim_and_keep_trims_the_oldest() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    let spec = json!({"spec": {"state": "Running", "snapshots": {"keep": 1}}});
    assert_eq!(h.put("acme", "a", spec).await.status(), 201);
    h.chunk("c1")
        .fake
        .refuse_snapshot
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let full = post(&h, "a/snapshots", json!({"name": "s1"})).await;
    assert_eq!(full.status(), 507, "the chunk's answer passes through");
    h.chunk("c1")
        .fake
        .refuse_snapshot
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        post(&h, "a/snapshots", json!({"name": "s1"}))
            .await
            .status(),
        201
    );
    assert_eq!(
        post(&h, "a/snapshots", json!({"name": "s2"}))
            .await
            .status(),
        201
    );
    let left: Vec<_> = snapshots(&h, "a")
        .await
        .iter()
        .map(|s| s["snapshot"].clone())
        .collect();
    assert_eq!(left, vec![json!("s2")]);
    let bad = post(&h, "a/snapshots", json!({"name": "Not OK"})).await;
    assert_eq!(bad.status(), 422);
    assert_eq!(
        post(&h, "nobody/snapshots", json!({"name": "s"}))
            .await
            .status(),
        404
    );

    // Deleting the agent deletes its snapshots.
    let uid = h.store.agent("acme", "a").await.unwrap().unwrap().uid;
    let r = h.store.named_snapshots("acme", &uid).await.unwrap()[0]
        .snapshot_ref
        .clone();
    assert_eq!(h.delete("acme", "a").await.status(), 200);
    assert!(
        h.store
            .named_snapshots("acme", &uid)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(stored(&h, &r).await, None);
}

#[tokio::test]
async fn a_files_only_snapshot_tells_its_chunk_and_others_say_nothing() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    let spec = json!({"spec": {"state": "Running"}});
    assert_eq!(h.put("acme", "a", spec).await.status(), 201);
    let files = post(&h, "a/snapshots", json!({"name": "files", "memory": false})).await;
    assert_eq!(files.status(), 201);
    let full = post(&h, "a/snapshots", json!({"name": "full"})).await;
    assert_eq!(full.status(), 201);
    assert_eq!(
        *h.chunk("c1").fake.snapshot_memory.lock().unwrap(),
        vec![Some(false), None],
        "only a files-only snapshot names the field, which an older chunk refuses"
    );
}

#[tokio::test]
async fn without_a_snapshot_store_named_snapshots_are_501() {
    let Some(h) = common::harness_cfg(&[("c1", 4)], |c| c.snapshots = None).await else {
        return;
    };
    assert_eq!(h.put("acme", "a", running("1Gi")).await.status(), 201);
    let resp = post(&h, "a/snapshots", json!({"name": "s1"})).await;
    assert_eq!(resp.status(), 501);
    assert_eq!(
        resp.json::<Value>().await.unwrap()["code"],
        "snapshots_unavailable"
    );
    let fork = json!({"spec": {"from": {"agent": "a", "snapshot": "s1"}}});
    assert_eq!(h.put("acme", "b", fork).await.status(), 501);
}

#[tokio::test]
async fn an_owner_suspended_agent_with_no_chunk_is_not_woken_for_a_snapshot() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    assert_eq!(h.put("acme", "a", running("1Gi")).await.status(), 201);
    let asleep = json!({"spec": {"state": "Suspended", "resources": {"memory": "1Gi"}}});
    assert_eq!(h.put("acme", "a", asleep).await.status(), 200);
    // Released by a scale-down, as ADR-043 does to sleeping agents.
    h.store
        .exec_for_tests(
            "update agents set chunk_id = null, epoch = epoch + 1 where name = 'a'",
            &[],
        )
        .await
        .unwrap();
    h.router.forget("acme", "a");
    let resp = post(&h, "a/snapshots", json!({"name": "s1"})).await;
    assert_eq!(resp.status(), 409);
    assert_eq!(
        resp.json::<Value>().await.unwrap()["code"],
        "agent_suspended"
    );
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.phase, basera_cluster::Phase::Suspended, "still asleep");
}

#[tokio::test]
async fn a_fork_without_a_snapshot_never_evicts_one_under_keep() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    let a = json!({"spec": {"state": "Running", "resources": {"memory": "1Gi"}, "snapshots": {"keep": 1}}});
    assert_eq!(h.put("acme", "a", a).await.status(), 201);
    assert_eq!(
        post(&h, "a/snapshots", json!({"name": "s1"}))
            .await
            .status(),
        201
    );
    let fork = json!({"spec": {"state": "Running", "resources": {"memory": "1Gi"}, "from": {"agent": "a"}}});
    let resp = h.put("acme", "b", fork).await;
    assert_eq!(resp.status(), 201, "{:?}", resp.text().await);
    let left: Vec<_> = snapshots(&h, "a")
        .await
        .iter()
        .map(|s| s["snapshot"].clone())
        .collect();
    assert_eq!(left, [json!("s1")]);
}

#[tokio::test]
async fn a_caller_hanging_up_mid_fork_leaves_no_snapshot_behind() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    assert_eq!(h.put("acme", "a", running("1Gi")).await.status(), 201);
    h.chunk("c1")
        .fake
        .slow_restore
        .store(1500, std::sync::atomic::Ordering::SeqCst);
    let fork = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent",
                      "spec": {"state": "Running", "resources": {"memory": "1Gi"}, "from": {"agent": "a"}}});
    let hung = h
        .http
        .put(h.url("b"))
        .bearer_auth(&h.tokens["acme"])
        .json(&fork)
        .timeout(std::time::Duration::from_millis(500))
        .send()
        .await;
    assert!(hung.is_err(), "the caller gave up first");
    for _ in 0..100 {
        if snapshots(&h, "a").await.is_empty() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("the fork's snapshot of a outlived its caller");
}

#[tokio::test]
async fn the_snapshot_tools_are_answered_by_the_router() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    assert_eq!(h.put("acme", "a", running("1Gi")).await.status(), 201);
    let resp = post(&h, "a/tools/snapshot_save", json!({"name": "t1"})).await;
    assert_eq!(resp.status(), 200, "{:?}", resp.text().await);
    let chunk = h.where_is("acme", "a").await;
    assert_eq!(
        *h.chunk(&chunk).fake.snapshots.lock().unwrap(),
        vec![("acme".to_string(), "a".to_string(), "t1".to_string())],
        "taken through the router's store, as the snapshot route does"
    );
    let list: Value = post(&h, "a/tools/snapshot_list", json!({}))
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(list["items"][0]["snapshot"], "t1");
    let resp = post(&h, "a/tools/snapshot_rollback", json!({"name": "t1"})).await;
    assert_eq!(resp.status(), 200, "{:?}", resp.text().await);
    assert_eq!(h.chunk(&chunk).fake.rollbacks.lock().unwrap().len(), 1);
    let bad = post(
        &h,
        "a/tools/snapshot_save",
        json!({"name": "t2", "extra": true}),
    )
    .await;
    assert_eq!(bad.status(), 422);
}

#[tokio::test]
async fn forks_make_copies_on_any_chunk_from_one_snapshot() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    assert_eq!(h.put("acme", "a", running("1Gi")).await.status(), 201);
    let resp = post(&h, "a/forks", json!({"count": 3})).await;
    assert_eq!(resp.status(), 201);
    let out: Value = resp.json().await.unwrap();
    for (i, a) in out["agents"].as_array().unwrap().iter().enumerate() {
        assert_eq!(a["name"], format!("a-{}", i + 1));
        assert!(a["error"].is_null(), "{out}");
        let row = h
            .store
            .agent("acme", &format!("a-{}", i + 1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.phase, basera_cluster::Phase::Running);
    }
    assert!(
        snapshots(&h, "a").await.is_empty(),
        "its own snapshot is gone"
    );
    let again = post(&h, "a/forks", json!({"count": 2})).await;
    assert_eq!(again.status(), 409);
}
