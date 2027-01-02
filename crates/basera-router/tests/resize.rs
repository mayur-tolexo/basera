#![allow(clippy::unwrap_used)]
mod common;
use basera_cluster::{ClusterStore, Phase};
use serde_json::json;
use std::time::Duration;

fn sized(memory: &str) -> serde_json::Value {
    json!({"spec": {"state": "Running", "resources": {"memory": memory}}})
}

#[tokio::test]
async fn a_resize_with_room_takes_it_on_the_same_chunk() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    assert_eq!(h.put("acme", "a", sized("1Gi")).await.status(), 201);
    assert_eq!(h.put("acme", "a", sized("3Gi")).await.status(), 200);
    assert_eq!(h.where_is("acme", "a").await, "c1");
    assert_eq!(h.store_reserved("c1").await, 3 << 30);
    assert_eq!(h.put("acme", "a", sized("2Gi")).await.status(), 200);
    assert_eq!(h.store_reserved("c1").await, 2 << 30);
}

#[tokio::test]
async fn without_a_snapshot_store_a_resize_with_no_room_is_refused() {
    let Some(h) = common::harness_cfg(&[("c1", 2)], |c| c.snapshots = None).await else {
        return;
    };
    assert_eq!(h.put("acme", "a", sized("1Gi")).await.status(), 201);
    let r = h.put("acme", "a", sized("3Gi")).await;
    assert_eq!(r.status(), 507);
    assert_eq!(
        r.json::<serde_json::Value>().await.unwrap()["code"],
        "insufficient_capacity"
    );
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(
        (row.need.memory_bytes, row.phase),
        (1 << 30, Phase::Running)
    );
    assert_eq!(h.store_reserved("c1").await, 1 << 30);
}

#[tokio::test]
async fn a_resize_with_no_room_moves_the_agent_to_a_chunk_that_has_it() {
    let Some(h) = common::harness(&[("c1", 2)]).await else {
        return;
    };
    assert_eq!(h.put("acme", "a", sized("1Gi")).await.status(), 201);
    h.add_chunk("c2", 8).await;
    // The chunk snapshots the agent once it is suspended there, as a real one does.
    let store = h.store.clone();
    let recorder = tokio::spawn(async move {
        for _ in 0..200 {
            let row = store.agent("acme", "a").await.unwrap().unwrap();
            if row.phase == Phase::Suspended && row.chunk_id.as_deref() == Some("c1") {
                return common::record(&store, "acme", "a", 7).await;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("the agent was never suspended to move it");
    });
    let r = h.put("acme", "a", sized("3Gi")).await;
    let status = r.status();
    assert!(status.is_success(), "{status}: {}", r.text().await.unwrap());
    recorder.await.unwrap();
    assert_eq!(h.where_is("acme", "a").await, "c2");
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.need.memory_bytes, 3 << 30);
    assert_eq!(h.store_reserved("c2").await, 3 << 30);
    assert_eq!(h.store_reserved("c1").await, 0);
}

#[tokio::test]
async fn env_values_are_kept_and_hidden_by_routers() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    let with = json!({"spec": {"state": "Running", "env": [{"name": "TOKEN", "value": "s3cret"}]}});
    assert_eq!(h.put("acme", "a", with).await.status(), 201);
    // Written back without the value, as a read returns it: the value is kept.
    let without = json!({"spec": {"state": "Running", "env": [{"name": "TOKEN"}]}});
    assert_eq!(h.put("acme", "a", without).await.status(), 200);
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.spec["env"][0]["value"], "s3cret");
    let listed = h.list("acme").await;
    assert_eq!(listed[0]["spec"]["env"], json!([{"name": "TOKEN"}]));
    // A new variable must bring its value.
    let bad = json!({"spec": {"state": "Running", "env": [{"name": "NEW"}]}});
    assert_eq!(h.put("acme", "b", bad).await.status(), 422);
}

#[tokio::test]
async fn a_frozen_agent_that_outgrows_its_chunk_stays_asleep_at_its_new_size() {
    let Some(h) = common::harness(&[("c1", 2)]).await else {
        return;
    };
    let frozen =
        |memory: &str| json!({"spec": {"state": "Frozen", "resources": {"memory": memory}}});
    assert_eq!(h.put("acme", "a", sized("1Gi")).await.status(), 201);
    assert_eq!(h.put("acme", "a", frozen("1Gi")).await.status(), 200);
    h.add_chunk("c2", 8).await;
    let r = h.put("acme", "a", frozen("3Gi")).await;
    assert_eq!(r.status(), 200);
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(
        (row.need.memory_bytes, row.phase, row.chunk_id.as_deref()),
        (3 << 30, Phase::Suspended, Some("c1")),
        "not woken elsewhere"
    );
    assert_eq!(h.store_reserved("c1").await, 0);
    assert_eq!(h.store_reserved("c2").await, 0);
}
