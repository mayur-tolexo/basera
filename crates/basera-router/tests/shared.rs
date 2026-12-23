#![allow(clippy::unwrap_used)]
mod common;
use basera_cluster::ClusterStore;
use serde_json::json;

#[tokio::test]
async fn classes_reach_every_chunk_including_new_ones() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let class = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass", "spec": {}});
    let r = h.admin_put("agentclasses", "fast", class).await;
    assert!(r.status().is_success(), "{}", r.status());
    assert!(h.chunks[0].has_object("agentclasses", "fast"));
    let c2 = h.add_chunk("c2", 8).await;
    h.router.push_pass().await;
    assert!(c2.has_object("agentclasses", "fast"));
    let r = h
        .http
        .delete(format!(
            "{}/apis/basera.dev/v1alpha1/agentclasses/fast",
            h.base
        ))
        .bearer_auth(&h.tokens["admin"])
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    assert!(!h.chunks[0].has_object("agentclasses", "fast"));
    assert!(h.store.shared().await.unwrap().is_empty());
}

#[tokio::test]
async fn tokens_are_managed_in_the_store() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let r = h
        .admin_post(
            "/tokens",
            json!({"name": "ci", "tenant": "acme", "ttlSeconds": 3600}),
        )
        .await;
    assert_eq!(r.status(), 201);
    let v: serde_json::Value = r.json().await.unwrap();
    let token = v["token"].as_str().unwrap().to_owned();
    assert_eq!(
        h.put_with(&token, "x", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    assert_eq!(
        h.post_with("acme", "/tokens", json!({"name": "y", "tenant": "acme"}))
            .await
            .status(),
        403
    );
    let id = v["id"].as_str().unwrap();
    let r = h
        .http
        .delete(format!("{}/tokens/{id}", h.base))
        .bearer_auth(&h.tokens["admin"])
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(
        h.put_with(&token, "y", json!({"spec": {}})).await.status(),
        401,
        "revoked at once"
    );
}

#[tokio::test]
async fn capacity_sums_the_chunks() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 8)]).await else {
        return;
    };
    let v: serde_json::Value = h.get_path("/capacity").await.json().await.unwrap();
    assert_eq!(v["chunks"].as_array().unwrap().len(), 2);
    assert_eq!(v["totals"]["memoryBytes"], 12i64 << 30);
}

#[tokio::test]
async fn placement_counts_the_class_resources_like_the_chunk() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let class = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass",
        "metadata": {"name": "big"}, "spec": {"resources": {"memory": "4Gi"}}});
    assert!(
        h.admin_put("agentclasses", "big", class)
            .await
            .status()
            .is_success()
    );
    let r = h
        .put_with(
            &h.tokens["admin"],
            "a",
            json!({"spec": {"class": "big", "state": "Running"}}),
        )
        .await;
    assert_eq!(r.status(), 201);
    assert_eq!(
        h.store_reserved("c1").await,
        4 << 30,
        "the class's memory, not the default"
    );
    // The agent's own resources still win, per field.
    let r = h
        .put_with(
            &h.tokens["admin"],
            "b",
            json!({"spec": {"class": "big", "state": "Running", "resources": {"memory": "1Gi"}}}),
        )
        .await;
    assert_eq!(r.status(), 201);
    assert_eq!(h.store_reserved("c1").await, 5 << 30);
}

#[tokio::test]
async fn a_class_put_through_the_router_applies_to_the_next_create() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    // The first create looks the class up before it exists, and the router remembers that.
    let spec = json!({"spec": {"class": "late", "state": "Running"}});
    let r = h.put_with(&h.tokens["admin"], "a", spec.clone()).await;
    assert_eq!(r.status(), 201);
    let before = h.store_reserved("c1").await;

    let class = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass",
        "metadata": {"name": "late"}, "spec": {"resources": {"memory": "3Gi"}}});
    assert!(
        h.admin_put("agentclasses", "late", class)
            .await
            .status()
            .is_success()
    );
    let r = h.put_with(&h.tokens["admin"], "b", spec).await;
    assert_eq!(r.status(), 201);
    assert_eq!(
        h.store_reserved("c1").await - before,
        3 << 30,
        "the new class, not the cached miss"
    );
}

#[tokio::test]
async fn deletes_reach_chunks_that_missed_them() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8)]).await else {
        return;
    };
    let class = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass", "metadata": {"name": "gone"}, "spec": {}});
    assert!(
        h.admin_put("agentclasses", "gone", class)
            .await
            .status()
            .is_success()
    );
    let c2 = &h.chunks[1];
    assert!(c2.has_object("agentclasses", "gone"));
    c2.fake
        .refuse_objects
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let r = h
        .http
        .delete(format!(
            "{}/apis/basera.dev/v1alpha1/agentclasses/gone",
            h.base
        ))
        .bearer_auth(&h.tokens["admin"])
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    assert!(
        c2.has_object("agentclasses", "gone"),
        "c2 missed the delete"
    );
    c2.fake
        .refuse_objects
        .store(false, std::sync::atomic::Ordering::SeqCst);
    h.router.push_pass().await;
    assert!(
        !c2.has_object("agentclasses", "gone"),
        "the next pass delivers it"
    );
}

#[tokio::test]
async fn a_bad_network_host_is_refused_at_the_router() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let net = json!({"net": [{"proto": "tcp", "port": 443, "host": "1.2.3.0/33"}]});
    let policy = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Policy", "spec": net});
    let r = h.admin_put("policies", "default", policy).await;
    assert_eq!(r.status(), 422);
    let class =
        json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass", "spec": {"policy": net}});
    assert_eq!(h.admin_put("agentclasses", "c", class).await.status(), 422);
    assert!(!h.chunks[0].has_object("agentclasses", "c"));
    let r = h.put("acme", "a", json!({"spec": {"policy": net}})).await;
    assert_eq!(r.status(), 422);
    let ok = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass",
        "spec": {"policy": {"net": [{"proto": "tcp", "port": 443, "host": "1.1.1.0/24"}]}}});
    assert!(
        h.admin_put("agentclasses", "c", ok)
            .await
            .status()
            .is_success()
    );
}
