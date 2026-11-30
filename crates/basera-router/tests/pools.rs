#![allow(clippy::unwrap_used)]
mod common;
use basera_cluster::{ClusterStore, PoolRow, Tenancy, TenantRow};
use serde_json::json;
use std::time::Duration;

fn dedicated(id: &str, tenant: &str) -> PoolRow {
    PoolRow {
        id: id.into(),
        tenancy: Tenancy::Dedicated,
        tenant: Some(tenant.into()),
        tiers: vec![],
    }
}

fn shared(id: &str, tiers: &[&str]) -> PoolRow {
    PoolRow {
        id: id.into(),
        tenancy: Tenancy::Shared,
        tenant: None,
        tiers: tiers.iter().map(|t| t.to_string()).collect(),
    }
}

const TTL: Duration = Duration::from_secs(30);

async fn chunk_of(h: &common::Harness, tenant: &str, name: &str) -> String {
    h.store
        .agent(tenant, name)
        .await
        .unwrap()
        .unwrap()
        .chunk_id
        .unwrap()
}

#[tokio::test]
async fn dedicated_tenant_lands_only_in_its_pool() {
    let Some(h) = common::harness_pools(
        &[("s1", 8, "default"), ("a1", 2, "org-a")],
        &[dedicated("org-a", "org-a")],
        TTL,
    )
    .await
    else {
        return;
    };
    for i in 0..3 {
        let r = h
            .put(
                "org-a",
                &format!("x{i}"),
                json!({"spec": {"state": "Running"}}),
            )
            .await;
        assert_eq!(r.status(), 201);
        assert_eq!(chunk_of(&h, "org-a", &format!("x{i}")).await, "a1");
    }
    // Other tenants never reach the dedicated pool, however empty it is.
    for i in 0..3 {
        let r = h
            .put(
                "acme",
                &format!("y{i}"),
                json!({"spec": {"state": "Running"}}),
            )
            .await;
        assert_eq!(r.status(), 201);
        assert_eq!(chunk_of(&h, "acme", &format!("y{i}")).await, "s1");
    }
    let row = h.store.agent("org-a", "x0").await.unwrap().unwrap();
    assert_eq!(row.pool, "org-a");
}

#[tokio::test]
async fn dedicated_full_is_507_even_with_shared_room() {
    let Some(h) = common::harness_pools(
        &[("s1", 64, "default"), ("a1", 1, "org-a")],
        &[dedicated("org-a", "org-a")],
        TTL,
    )
    .await
    else {
        return;
    };
    let r = h
        .put(
            "org-a",
            "big",
            json!({"spec": {"state": "Running", "resources": {"memory": "4Gi"}}}),
        )
        .await;
    assert_eq!(r.status(), 507);
    assert_eq!(h.store_agents("org-a").await, 0);
    assert_eq!(h.chunks[0].count(), 0, "never placed on the shared pool");
}

#[tokio::test]
async fn tenant_without_a_pool_is_403() {
    // Only a tiered shared pool: a tenant with no tier has nowhere to go.
    let Some(h) =
        common::harness_pools(&[("p1", 8, "paid")], &[shared("paid", &["paid"])], TTL).await
    else {
        return;
    };
    h.store.delete_pool("default").await.unwrap();
    h.router.refresh_chunks().await.unwrap();
    let r = h
        .put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    assert_eq!(r.status(), 403);
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(v["code"], "no_capacity_assigned");
    h.store
        .put_tenant(&TenantRow {
            id: "acme".into(),
            tier: "paid".into(),
        })
        .await
        .unwrap();
    h.router.refresh_chunks().await.unwrap();
    let r = h
        .put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    assert_eq!(r.status(), 201);
    assert_eq!(chunk_of(&h, "acme", "a").await, "p1");
}

#[tokio::test]
async fn chunks_get_their_own_pool_secret() {
    let Some(h) = common::harness_pools(
        &[("s1", 8, "default"), ("a1", 8, "org-a")],
        &[dedicated("org-a", "org-a")],
        TTL,
    )
    .await
    else {
        return;
    };
    // The stand-ins refuse any other secret, so success on both proves each got its own.
    assert_eq!(
        h.put("org-a", "x", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    assert_eq!(
        h.put("acme", "y", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    assert_eq!(h.call("org-a", "x", "exec").await.status(), 200);
    assert_ne!(common::pool_secret("org-a"), common::pool_secret("default"));
}

#[tokio::test]
async fn shared_kinds_skip_other_tenants_dedicated_pools() {
    let Some(h) = common::harness_pools(
        &[("s1", 8, "default"), ("a1", 8, "org-a")],
        &[dedicated("org-a", "org-a")],
        TTL,
    )
    .await
    else {
        return;
    };
    let r = h
        .http
        .put(format!(
            "{}/apis/basera.dev/v1alpha1/agentclasses/small",
            h.base
        ))
        .bearer_auth(&h.tokens["acme"])
        .json(
            &json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass",
                      "metadata": {"name": "small"}, "spec": {}}),
        )
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "{}", r.status());
    assert!(h.chunks[0].has_object("agentclasses", "small"));
    assert!(
        !h.chunks[1].has_object("agentclasses", "small"),
        "acme's class must not reach org-a's chunks"
    );
}

#[tokio::test]
async fn pool_admin_needs_platform_admin() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let body = json!({"tenancy": "dedicated", "tenant": "org-z"});
    let r = h
        .http
        .put(format!("{}/cluster/v1/pools/org-z", h.base))
        .bearer_auth(&h.tokens["acme"])
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    let r = h
        .http
        .put(format!("{}/cluster/v1/pools/org-z", h.base))
        .bearer_auth(&h.tokens["admin"])
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let pools: serde_json::Value = h.get_path("/cluster/v1/pools").await.json().await.unwrap();
    let ids: Vec<&str> = pools["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["id"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&"org-z"), "{ids:?}");
    let r = h
        .http
        .put(format!("{}/cluster/v1/tenants/acme", h.base))
        .bearer_auth(&h.tokens["admin"])
        .json(&json!({"tier": "paid"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let r = h
        .http
        .put(format!("{}/cluster/v1/pools/bad", h.base))
        .bearer_auth(&h.tokens["admin"])
        .json(&json!({"tenancy": "dedicated"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400, "a dedicated pool names its tenant");
}

#[tokio::test]
async fn a_dedicated_tenants_kinds_skip_shared_pools() {
    let Some(h) = common::harness_pools(
        &[("s1", 8, "default"), ("a1", 8, "org-a")],
        &[dedicated("org-a", "org-a")],
        TTL,
    )
    .await
    else {
        return;
    };
    let r = h
        .http
        .put(format!(
            "{}/apis/basera.dev/v1alpha1/agentclasses/mine",
            h.base
        ))
        .bearer_auth(&h.tokens["org-a"])
        .json(
            &json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass",
                      "metadata": {"name": "mine"}, "spec": {}}),
        )
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "{}", r.status());
    assert!(h.chunks[1].has_object("agentclasses", "mine"));
    assert!(
        !h.chunks[0].has_object("agentclasses", "mine"),
        "org-a's class reached the shared pool"
    );
}
