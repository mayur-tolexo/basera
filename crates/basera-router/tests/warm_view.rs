#![allow(clippy::unwrap_used)]
mod common;
use basera_cluster::{ChunkCapacity, ChunkRegistration, ClusterStore};
use serde_json::json;
use std::time::Duration;

const KEY: &str = "acme/default";

/// c1's lease, as the chunk renews it, saying `free` slots are free.
async fn report(h: &common::Harness, free: i64) {
    h.store
        .renew_chunk(
            &ChunkRegistration {
                warm_wanted: serde_json::json!({}),
                stopping: false,
                id: "c1".into(),
                pool: "default".into(),
                endpoint: h.chunk("c1").endpoint.clone(),
                labels: json!({}),
                capacity: ChunkCapacity {
                    cpu_millis: 8000,
                    memory_bytes: 8 << 30,
                    cpu_overcommit: 1.0,
                    disk: None,
                    devices: Default::default(),
                },
                warm: json!({ KEY: free }),
            },
            Duration::from_secs(30),
        )
        .await
        .unwrap();
}

fn free(h: &common::Harness) -> i64 {
    h.router
        .chunk("c1")
        .unwrap()
        .warm
        .get(KEY)
        .copied()
        .unwrap_or(0)
}

#[tokio::test]
async fn a_refresh_doesnt_hand_back_slots_this_router_just_took() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    h.stop_renewing("c1");
    report(&h, 3).await;
    h.router.refresh_chunks().await.unwrap();
    assert_eq!(free(&h), 3);
    h.router.take_warm("c1", KEY);
    h.router.take_warm("c1", KEY);
    // Mid-burst, the chunk's lease predates both placements: it still says 3.
    report(&h, 3).await;
    h.router.refresh_chunks().await.unwrap();
    assert_eq!(free(&h), 1, "slots this router placed on stay taken");
    // A lower count, from placements the view doesn't know of, still lands.
    report(&h, 0).await;
    h.router.refresh_chunks().await.unwrap();
    assert_eq!(free(&h), 0);
}

#[tokio::test]
async fn once_the_lease_has_caught_up_its_count_is_taken() {
    let Some(h) =
        common::harness_cfg(&[("c1", 8)], |c| c.refresh = Duration::from_millis(100)).await
    else {
        return;
    };
    h.stop_renewing("c1");
    report(&h, 2).await;
    h.router.refresh_chunks().await.unwrap();
    h.router.take_warm("c1", KEY);
    // The slot was claimed and refilled since: a later lease says 2 again.
    tokio::time::sleep(Duration::from_millis(500)).await;
    report(&h, 2).await;
    h.router.refresh_chunks().await.unwrap();
    assert_eq!(free(&h), 2);
}
