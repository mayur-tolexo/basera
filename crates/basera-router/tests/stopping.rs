#![allow(clippy::unwrap_used, clippy::panic)]
mod common;
use basera_cluster::{ChunkCapacity, ChunkRegistration, ClusterStore, Phase};
use serde_json::json;
use std::time::Duration;

async fn wait_phase(h: &common::Harness, name: &str, want: Phase) {
    for _ in 0..60 {
        if h.store.agent("acme", name).await.unwrap().map(|a| a.phase) == Some(want) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{name} never reached {want:?}");
}

/// c1's renewal as a stopping chunk sends it, through the router as a chunk does.
async fn stopping(h: &common::Harness) {
    use basera_cluster::Renew;
    // A stand-in renewal already under way would land after this one and clear `stopping`.
    h.stop_renewing("c1");
    let _quiet = h.chunk("c1").renewal.lock().await;
    basera_cluster::RouterClient::new(&h.base, "default", &common::pool_secret("default"))
        .unwrap()
        .renew(
            &ChunkRegistration {
                warm_wanted: serde_json::json!({}),
                stopping: true,
                id: "c1".into(),
                pool: "default".into(),
                endpoint: h.chunk("c1").endpoint.clone(),
                labels: json!({}),
                capacity: ChunkCapacity {
                    cpu_millis: 8000,
                    memory_bytes: 4 << 30,
                    cpu_overcommit: 1.0,
                    disk: None,
                    devices: Default::default(),
                },
                warm: json!({}),
            },
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    h.router.refresh_chunks().await.unwrap();
}

#[tokio::test]
async fn a_stopping_chunks_agents_wake_elsewhere_once_it_hands_them_on() {
    let Some(h) = common::harness(&[("c1", 4)]).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    h.put("acme", "b", json!({"spec": {"state": "Running"}}))
        .await;
    h.put("acme", "a", json!({"spec": {"state": "Suspended"}}))
        .await;
    wait_phase(&h, "a", Phase::Suspended).await;
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    let f = basera_cluster::SnapshotFence {
        tenant: "acme".into(),
        name: "a".into(),
        uid: row.uid,
        epoch: row.epoch,
        seq: 1,
    };
    h.store.want_snapshot(&f, "default").await.unwrap();
    assert!(
        h.store
            .record_snapshot(&f, "default", "local:a/1", true, true)
            .await
            .unwrap()
            .recorded
    );
    let _c2 = h.add_chunk("c2", 4).await;
    h.stop_renewing("c1");
    stopping(&h).await;
    let client =
        basera_cluster::RouterClient::new(&h.base, "default", &common::pool_secret("default"))
            .unwrap();
    assert!(
        !client
            .release(&basera_cluster::SnapshotFence {
                seq: 0,
                ..f.clone()
            })
            .await
            .unwrap(),
        "only the recorded snapshot is its final state"
    );
    assert!(
        client.release(&f).await.unwrap(),
        "handed on by its stopping chunk"
    );

    let placeable: Vec<String> = h.router.chunks().into_iter().map(|c| c.id).collect();
    assert_eq!(
        placeable,
        ["c2"],
        "nothing new is placed on a stopping chunk"
    );
    assert!(h.router.chunk("c1").is_some_and(|c| c.stopping));
    assert_eq!(
        h.store.agent("acme", "a").await.unwrap().unwrap().chunk_id,
        None
    );

    // b still runs on c1 while its chunk stops: calls still reach it there.
    assert!(h.call("acme", "b", "exec").await.status().is_success());
    assert_eq!(h.where_is("acme", "b").await, "c1");
    // a wakes on c2 from the snapshot c1 recorded.
    assert!(h.call("acme", "a", "exec").await.status().is_success());
    assert_eq!(h.where_is("acme", "a").await, "c2");
    // A create while c1 stops lands only on a live chunk, and its first call works.
    h.put("acme", "fresh", json!({"spec": {"state": "Running"}}))
        .await;
    assert_eq!(h.where_is("acme", "fresh").await, "c2");
    assert!(h.call("acme", "fresh", "exec").await.status().is_success());
}

#[tokio::test]
async fn a_create_while_the_only_chunk_stops_waits_for_its_replacement() {
    let Some(h) =
        common::harness_cfg(&[("c1", 4)], |c| c.capacity_wait = Duration::from_secs(10)).await
    else {
        return;
    };
    h.stop_renewing("c1");
    stopping(&h).await;
    let (created, _c2) = tokio::join!(
        h.put("acme", "fresh", json!({"spec": {"state": "Running"}})),
        async {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            h.add_chunk("c2", 4).await
        }
    );
    assert_eq!(
        created.status(),
        201,
        "waited for the new chunk instead of 507"
    );
    assert_eq!(h.where_is("acme", "fresh").await, "c2");
    assert!(h.call("acme", "fresh", "exec").await.status().is_success());
}

#[tokio::test]
async fn a_create_while_the_only_chunk_stops_fails_once_the_wait_is_over() {
    let Some(h) =
        common::harness_cfg(&[("c1", 4)], |c| c.capacity_wait = Duration::from_secs(2)).await
    else {
        return;
    };
    h.stop_renewing("c1");
    stopping(&h).await;
    let started = std::time::Instant::now();
    let r = h
        .put("acme", "fresh", json!({"spec": {"state": "Running"}}))
        .await;
    assert_eq!(r.status(), 507);
    assert!(
        started.elapsed() >= Duration::from_secs(2),
        "it waited first"
    );
}
