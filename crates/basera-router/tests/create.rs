#![allow(clippy::unwrap_used)]
mod common;
use serde_json::json;

#[tokio::test]
async fn creates_on_a_chunk_with_room_and_routes_calls_there() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    let r = h
        .put(
            "acme",
            "a",
            json!({"spec": {"state": "Running", "resources": {"memory": "3Gi"}}}),
        )
        .await;
    assert_eq!(r.status(), 201);
    let first = h
        .call("acme", "a", "exec")
        .await
        .json::<serde_json::Value>()
        .await
        .unwrap()["chunk"]
        .clone();
    // The 3 GiB agent left 1 GiB there: a 2 GiB agent must go to the other chunk.
    let r = h
        .put(
            "acme",
            "b",
            json!({"spec": {"state": "Running", "resources": {"memory": "2Gi"}}}),
        )
        .await;
    assert_eq!(r.status(), 201);
    let second = h
        .call("acme", "b", "exec")
        .await
        .json::<serde_json::Value>()
        .await
        .unwrap()["chunk"]
        .clone();
    assert_ne!(first, second);
}

#[tokio::test]
async fn a_refusing_chunk_is_skipped_and_keeps_nothing() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8)]).await else {
        return;
    };
    h.chunks[0]
        .fake
        .refuse_all
        .store(true, std::sync::atomic::Ordering::SeqCst);
    for i in 0..4 {
        let r = h
            .put(
                "acme",
                &format!("x{i}"),
                json!({"spec": {"state": "Running"}}),
            )
            .await;
        assert_eq!(r.status(), 201);
    }
    assert_eq!(h.chunks[0].count(), 0);
    assert_eq!(h.store_agents("acme").await, 4);
    assert_eq!(h.store_reserved("c1").await, 0);
}

#[tokio::test]
async fn full_cluster_is_507() {
    let Some(h) = common::harness(&[("c1", 1)]).await else {
        return;
    };
    let r = h
        .put(
            "acme",
            "big",
            json!({"spec": {"state": "Running", "resources": {"memory": "2Gi"}}}),
        )
        .await;
    assert_eq!(r.status(), 507);
    assert_eq!(h.store_agents("acme").await, 0);
}

#[tokio::test]
async fn concurrent_creates_make_one_agent() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8)]).await else {
        return;
    };
    let second = h.second_router().await;
    let body = json!({"spec": {"state": "Running", "resources": {"memory": "1Gi"}}});
    let (a, b) = tokio::join!(
        h.put("acme", "same", body.clone()),
        second.put("acme", "same", body)
    );
    assert!(
        a.status().is_success() && b.status().is_success(),
        "{} {}",
        a.status(),
        b.status()
    );
    assert_eq!(h.store_agents("acme").await, 1);
    let started: usize = h.chunks.iter().map(|c| c.count()).sum();
    assert_eq!(started, 1);
    assert_eq!(
        h.store_reserved("c1").await + h.store_reserved("c2").await,
        1 << 30
    );
}

#[tokio::test]
async fn unauthenticated_is_401() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let r = h.put_with("bsr_nope_x", "a", json!({"spec": {}})).await;
    assert_eq!(r.status(), 401);
}

#[tokio::test]
async fn pack_puts_agents_on_one_chunk_until_it_is_full() {
    let Some(h) = common::harness_cfg(&[("c1", 4), ("c2", 4)], |c| {
        c.plugins.placement = Some(basera_router::place::Strategy::Pack);
    })
    .await
    else {
        return;
    };
    let mut on = vec![];
    for i in 0..3 {
        let r = h
            .put(
                "acme",
                &format!("p{i}"),
                json!({"spec": {"state": "Running", "resources": {"memory": "1Gi"}}}),
            )
            .await;
        assert_eq!(r.status(), 201);
        on.push(h.where_is("acme", &format!("p{i}")).await);
    }
    assert!(on.iter().all(|c| *c == on[0]), "{on:?}");
}

#[tokio::test]
async fn a_selector_no_chunk_matches_is_507() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let r = h
        .put(
            "acme",
            "g",
            json!({"spec": {"state": "Running", "placement": {"selector": {"accel": "gpu"}}}}),
        )
        .await;
    assert_eq!(r.status(), 507);
    assert_eq!(h.store_agents("acme").await, 0);
}
