#![allow(clippy::unwrap_used)]
mod common;
use basera_cluster::{ClusterStore, SharedObject};
use serde_json::{Value, json};

const CHUNKS: [&str; 3] = ["c1", "c2", "c3"];

/// `id`'s lease renewal through the router, with `extra` fields; answers its warm shares.
async fn renew(h: &common::Harness, id: &str, extra: Value) -> Value {
    let mut body = json!({"id": id, "endpoint": h.chunk(id).endpoint, "labels": {},
           "capacity": {"cpuMillis": 8000, "memoryBytes": 8u64 << 30, "cpuOvercommit": 1.0},
           "ttlSeconds": 30});
    for (k, v) in extra.as_object().unwrap() {
        body[k] = v.clone();
    }
    let r = h
        .http
        .post(format!("{}/cluster/v1/lease", h.base))
        .header("x-basera-pool", "default")
        .header("x-basera-cluster-secret", common::pool_secret("default"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    r.json::<Value>().await.unwrap()["warmShares"].clone()
}

/// What every chunk is told to keep of acme/c, by chunk.
async fn split(h: &common::Harness) -> Vec<u64> {
    h.router.refresh_chunks().await.unwrap();
    let mut out = Vec::new();
    for id in CHUNKS {
        out.push(
            renew(h, id, json!({})).await["acme/c"]
                .as_u64()
                .unwrap_or(0),
        );
    }
    out
}

async fn class(h: &common::Harness, spec: Value, updated: chrono::DateTime<chrono::Utc>) {
    h.store
        .put_shared(&SharedObject {
            kind: basera_router::classes::CLASS_KIND.into(),
            tenant: "acme".into(),
            name: "c".into(),
            body: json!({"metadata": {"name": "c", "updatedAt": updated.to_rfc3339()},
                         "spec": spec}),
            version: 0,
        })
        .await
        .unwrap();
    h.router.classes_changed().await;
}

#[tokio::test]
async fn a_class_keeps_its_warm_pool_across_the_pool_not_on_every_chunk() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8), ("c3", 8)]).await else {
        return;
    };
    for id in CHUNKS {
        h.stop_renewing(id);
    }
    let now = chrono::Utc::now();
    class(&h, json!({"runtimeClass": "light", "warmPool": 2}), now).await;
    let shares = split(&h).await;
    assert_eq!(shares.iter().sum::<u64>(), 2, "{shares:?}");
    assert!(shares.iter().all(|n| *n <= 1), "{shares:?}");

    // A chunk that stops hands its share to another.
    let holder = CHUNKS[shares.iter().position(|n| *n == 1).unwrap()];
    renew(&h, holder, json!({"stopping": true})).await;
    h.router.refresh_chunks().await.unwrap();
    let mut left = 0;
    for id in CHUNKS.iter().filter(|c| **c != holder) {
        left += renew(&h, id, json!({}))
            .await
            .get("acme/c")
            .and_then(Value::as_u64)
            .unwrap_or(0);
    }
    assert_eq!(left, 2, "the other two keep both");
}

#[tokio::test]
async fn an_unwanted_class_keeps_none_until_a_chunk_sees_it_wanted() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8), ("c3", 8)]).await else {
        return;
    };
    for id in CHUNKS {
        h.stop_renewing(id);
    }
    let spec = json!({"runtimeClass": "light", "warmPool": 2, "warmIdleAfter": "1h"});
    let two_hours_ago = chrono::Utc::now() - chrono::Duration::hours(2);
    class(&h, spec.clone(), two_hours_ago).await;
    assert_eq!(
        split(&h).await,
        vec![0, 0, 0],
        "nobody wanted it for two hours"
    );

    // One chunk saw a create that could have taken a slot: the whole pool comes back.
    let now = chrono::Utc::now().timestamp_millis();
    renew(&h, "c2", json!({"warmWanted": {"acme/c": now}})).await;
    assert_eq!(split(&h).await.iter().sum::<u64>(), 2);

    // An edit is a fresh window too.
    renew(&h, "c2", json!({"warmWanted": {}})).await;
    class(&h, spec.clone(), two_hours_ago).await;
    assert_eq!(split(&h).await.iter().sum::<u64>(), 0);
    class(&h, spec, chrono::Utc::now()).await;
    assert_eq!(split(&h).await.iter().sum::<u64>(), 2);
}
