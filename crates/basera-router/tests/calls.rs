#![allow(clippy::unwrap_used)]
mod common;
use basera_cluster::ClusterStore as _;
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn stale_route_is_repaired_once() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8)]).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    h.call("acme", "a", "exec").await; // cache the route
    let from = h.where_is("acme", "a").await;
    let to = if from == "c1" { "c2" } else { "c1" };
    h.move_behind_the_routers_back("acme", "a", &from, to).await;
    // The change feed has repaired the cache by now; plant the stale route again so the
    // chunk's 421 is what must repair it.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let old = h.chunk(&from).endpoint.clone();
    h.router.remember(
        "acme",
        "a",
        basera_router::AgentRoute {
            chunk_id: from.clone(),
            pool: "default".into(),
            endpoint: old,
            phase: basera_cluster::Phase::Running,
            epoch: 1,
            uid: String::new(),
        },
    );
    let r = h.call("acme", "a", "exec").await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.json::<serde_json::Value>().await.unwrap()["chunk"], to);
}

#[tokio::test]
async fn a_call_finds_an_agent_on_a_chunk_this_router_has_not_read_yet() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    // Another router placed the agent on a chunk that joined after this one last read them.
    let c2 = common::stand_in("c2", 8).await;
    common::register_at(&h.store, "c2", &c2.endpoint, 8, Duration::from_secs(30)).await;
    common::place(&h.store, "acme", "a", "c2").await;
    c2.fake
        .agents
        .lock()
        .unwrap()
        .insert(("acme".into(), "a".into()), 1 << 30);
    let r = h.call("acme", "a", "exec").await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.json::<serde_json::Value>().await.unwrap()["chunk"], "c2");
}

#[tokio::test]
async fn a_handoff_link_reaches_the_agents_chunk_without_a_token() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8)]).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    let on = h.where_is("acme", "a").await;
    let r = h
        .http
        .get(format!("{}/handoffs/acme/a/s3cret/info", h.base))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(
        *h.chunk(&on).fake.handoffs.lock().unwrap(),
        ["/handoffs/acme/a/s3cret/info"],
        "sent on as asked, to the agent's chunk"
    );
    let r = h
        .http
        .get(format!("{}/handoffs/acme/nobody/s3cret", h.base))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
}

#[tokio::test]
async fn calls_follow_a_chunk_that_restarted_at_a_new_address() {
    // Keep the controller out: the restart must not be declared a loss meanwhile.
    let Some(h) =
        common::harness_full(&[("c1", 8, "default")], &[], Duration::from_secs(30), |c| {
            c.lost_after = Duration::from_secs(60)
        })
        .await
    else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    h.call("acme", "a", "exec").await; // cache the route
    // The chunk restarts under its id on a new address, with its agents (from its state dir).
    h.chunk("c1").stop();
    let back = h.add_chunk("c1", 8).await;
    back.fake
        .agents
        .lock()
        .unwrap()
        .insert(("acme".into(), "a".into()), 1 << 30);
    let r = h.call("acme", "a", "exec").await;
    assert_eq!(r.status(), 200);
    assert_eq!(
        back.fake.requests.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

#[tokio::test]
async fn dead_chunk_gets_nothing_new_and_fails_fast() {
    // Keep the controller out: losing the chunk would fail the agent (409), not 503.
    let Some(h) = common::harness_full(
        &[("c1", 8, "default"), ("c2", 8, "default")],
        &[],
        Duration::from_secs(30),
        |c| c.lost_after = Duration::from_secs(60),
    )
    .await
    else {
        return;
    };
    let created = h
        .put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    assert_eq!(created.status(), 201);
    let dead = h.where_is("acme", "a").await;
    // Its lease ends now, not after a short TTL a slow runner could also outlive for the others.
    h.stop_renewing(&dead);
    // Twice, a pause apart: a renewal already in flight can't bring the lease back.
    for _ in 0..2 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        h.store
            .exec_for_tests(
                "update chunks set lease_until = now() - interval '1 second' where id = $1",
                &[&dead],
            )
            .await
            .unwrap();
    }
    h.router.refresh_chunks().await.unwrap();
    let t = std::time::Instant::now();
    let r = h.call("acme", "a", "exec").await;
    assert_eq!(r.status(), 503);
    assert!(t.elapsed() < Duration::from_millis(200), "failed fast");
    for i in 0..5 {
        let name = format!("n{i}");
        assert_eq!(
            h.put("acme", &name, json!({"spec": {"state": "Running"}}))
                .await
                .status(),
            201
        );
        assert_ne!(h.where_is("acme", &name).await, dead);
    }
}

/// Calls `name` until a call succeeds, which leaves its route and token cached.
async fn warm(h: &common::Harness, name: &str) {
    let mut status = 0;
    for _ in 0..100 {
        status = h.call("acme", name, "exec").await.status().as_u16();
        if status == 200 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(status, 200, "{name} never answered");
}

#[tokio::test]
async fn tool_calls_survive_a_store_outage() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    warm(&h, "a").await;
    h.break_store();
    assert_eq!(h.call("acme", "a", "exec").await.status(), 200);
    assert_eq!(
        h.put("acme", "b", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        503
    );
}

#[tokio::test]
async fn calls_on_a_cached_route_survive_a_store_restart() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    warm(&h, "a").await;
    h.break_store();
    // Long enough for the change feed to end and a resubscribe to fail.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    for _ in 0..5 {
        assert_eq!(h.call("acme", "a", "exec").await.status(), 200);
    }
    h.down.store(false, std::sync::atomic::Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(h.call("acme", "a", "exec").await.status(), 200);
}

#[tokio::test]
async fn suspend_releases_and_resume_reserves_again() {
    let Some(h) = common::harness(&[("c1", 2)]).await else {
        return;
    };
    let spec = |state: &str| json!({"spec": {"state": state, "resources": {"memory": "2Gi"}}});
    assert_eq!(h.put("acme", "a", spec("Running")).await.status(), 201);
    assert_eq!(h.put("acme", "a", spec("Suspended")).await.status(), 200);
    assert_eq!(h.store_reserved("c1").await, 0);
    // While it's suspended, its room can go to another agent; then resuming finds no room.
    assert_eq!(h.put("acme", "b", spec("Running")).await.status(), 201);
    assert_eq!(h.put("acme", "a", spec("Running")).await.status(), 507);
    assert_eq!(h.delete("acme", "b").await.status(), 200);
    assert_eq!(h.put("acme", "a", spec("Running")).await.status(), 200);
    assert_eq!(h.store_reserved("c1").await, 2 << 30);
}

#[tokio::test]
async fn delete_frees_and_list_is_per_tenant() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    h.put("globex", "a", json!({"spec": {"state": "Running"}}))
        .await;
    assert_eq!(h.list("acme").await.len(), 1);
    assert_eq!(h.delete("acme", "a").await.status(), 200);
    assert_eq!(h.list("acme").await.len(), 0);
    assert_eq!(h.list("globex").await.len(), 1);
    assert_eq!(h.store_reserved("c1").await, 256 << 20);
    assert_eq!(h.call("acme", "a", "exec").await.status(), 404);
}

#[tokio::test]
async fn large_bodies_stream_through() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    let r = h.upload("acme", "a", vec![b'x'; 10 << 20]).await;
    assert_eq!(r.status(), 200);
    assert_eq!(
        r.json::<serde_json::Value>().await.unwrap()["bytes"],
        10 << 20
    );
}

#[tokio::test]
async fn a_large_call_after_a_move_is_retryable() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8)]).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    let from = h.where_is("acme", "a").await;
    let to = if from == "c1" { "c2" } else { "c1" };
    h.move_behind_the_routers_back("acme", "a", &from, to).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    h.router.remember(
        "acme",
        "a",
        basera_router::AgentRoute {
            chunk_id: from.clone(),
            pool: "default".into(),
            endpoint: h.chunk(&from).endpoint.clone(),
            phase: basera_cluster::Phase::Running,
            epoch: 1,
            uid: String::new(),
        },
    );
    let r = h.upload("acme", "a", vec![b'x'; 2 << 20]).await;
    assert_eq!(r.status(), 503);
    assert!(r.headers().contains_key("retry-after"));
    let r = h.upload("acme", "a", vec![b'x'; 2 << 20]).await;
    assert_eq!(r.status(), 200, "the retry goes to the new chunk");
}

#[tokio::test]
async fn a_store_outage_is_not_an_authentication_failure() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await; // caches acme's token
    tokio::time::sleep(Duration::from_millis(200)).await; // the create's notifications settle
    h.call("acme", "a", "exec").await; // caches the route
    let fresh = common::token(&h.store, "acme", false).await; // never seen by the router
    h.break_store();
    // An uncached token can't be checked: that's the store's fault, not the caller's.
    let r = h.put_with(&fresh, "b", json!({"spec": {}})).await;
    assert_eq!(r.status(), 503);
    // A token verified before keeps working past its cache TTL while the store is down.
    tokio::time::sleep(Duration::from_millis(100)).await; // past the harness's 50 ms cache TTL
    assert_eq!(h.call("acme", "a", "exec").await.status(), 200);
}

#[tokio::test]
async fn update_and_delete_follow_the_row_not_a_stale_route() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8)]).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    let at = h.where_is("acme", "a").await;
    let other = if at == "c1" { "c2" } else { "c1" };
    tokio::time::sleep(Duration::from_millis(200)).await;
    h.router.remember(
        "acme",
        "a",
        basera_router::AgentRoute {
            chunk_id: other.into(),
            pool: "default".into(),
            endpoint: h.chunk(other).endpoint.clone(),
            phase: basera_cluster::Phase::Running,
            epoch: 1,
            uid: String::new(),
        },
    );
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        200
    );
    assert!(
        !h.chunk(other).holds("acme", "a"),
        "no second copy on the stale chunk"
    );
    assert_eq!(h.delete("acme", "a").await.status(), 200);
    assert!(
        !h.chunk(&at).holds("acme", "a"),
        "deleted where it actually ran"
    );
}

#[tokio::test]
async fn an_agent_on_a_lost_chunk_can_still_be_deleted() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8)]).await else {
        return;
    };
    let created = h
        .put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    assert_eq!(created.status(), 201);
    let dead = h.where_is("acme", "a").await;
    // The verdict lands at once: no lease timing to race on a slow runner.
    h.lose(&dead).await;
    h.router.refresh_chunks().await.unwrap();
    assert_eq!(h.delete("acme", "a").await.status(), 200);
    assert_eq!(h.store_agents("acme").await, 0, "the name is free again");
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
}

#[tokio::test]
async fn a_lost_reply_to_create_leaves_one_agent_not_two() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8)]).await else {
        return;
    };
    for c in &h.chunks {
        c.fake
            .crash_after_put
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
    let r = h
        .put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    assert_eq!(r.status(), 503, "the outcome is unknown: retry");
    let started: usize = h.chunks.iter().map(|c| c.count()).sum();
    assert_eq!(started, 1, "not tried on a second chunk");
    // The retry finds the row and completes on the chunk that has the agent.
    for c in &h.chunks {
        c.fake
            .crash_after_put
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }
    assert!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status()
            .is_success()
    );
    let started: usize = h.chunks.iter().map(|c| c.count()).sum();
    assert_eq!(started, 1);
    assert_eq!(h.store_agents("acme").await, 1);
}

#[tokio::test]
async fn object_writes_are_capped_at_the_chunks_limit() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let big = "x".repeat(2 << 20);
    // Refused early: either the 413 is read, or the router closes while the body is still being
    // written. Both mean nothing was buffered or placed.
    let refused = |r: Result<reqwest::Response, reqwest::Error>| match r {
        Ok(r) => r.status() == 413,
        Err(e) => e.is_request() || e.is_body(),
    };
    let agent = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent",
        "spec": {"state": "Running"}, "pad": big});
    let r = h
        .http
        .put(h.url("a"))
        .bearer_auth(&h.tokens["acme"])
        .json(&agent)
        .send()
        .await;
    assert!(
        refused(r),
        "the router does not buffer what a chunk would refuse"
    );
    assert_eq!(h.store_agents("acme").await, 0);
    let class = json!({"kind": "AgentClass", "pad": big});
    let r = h
        .http
        .put(format!(
            "{}/apis/basera.dev/v1alpha1/agentclasses/c",
            h.base
        ))
        .bearer_auth(&h.tokens["admin"])
        .json(&class)
        .send()
        .await;
    assert!(refused(r));
}

#[tokio::test]
async fn an_agent_lost_without_a_snapshot_refuses_updates_like_calls() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    h.lose("c1").await;
    h.router.refresh_chunks().await.unwrap();
    let r = h
        .put("acme", "a", json!({"spec": {"state": "Suspended"}}))
        .await;
    assert_eq!(r.status(), 409);
    assert_eq!(
        r.json::<serde_json::Value>().await.unwrap()["code"],
        "agent_failed"
    );
}

async fn phase(h: &common::Harness, name: &str) -> basera_cluster::Phase {
    h.store.agent("acme", name).await.unwrap().unwrap().phase
}

fn last_put(h: &common::Harness) -> (String, String) {
    h.chunks[0]
        .fake
        .puts
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .clone()
}

#[tokio::test]
async fn a_frozen_agent_keeps_its_room_and_running_thaws_it_on_its_chunk() {
    let Some(h) = common::harness(&[("c1", 2)]).await else {
        return;
    };
    let spec = |state: &str| json!({"spec": {"state": state, "resources": {"memory": "2Gi"}}});
    assert_eq!(h.put("acme", "a", spec("Running")).await.status(), 201);
    assert_eq!(h.put("acme", "a", spec("Frozen")).await.status(), 200);
    assert_eq!(phase(&h, "a").await, basera_cluster::Phase::Paused);
    assert_eq!(h.store_reserved("c1").await, 2 << 30);
    assert_eq!(last_put(&h), ("a".into(), "Frozen".into()));
    // Still on its chunk: not a wake, just the PUT sent there.
    assert_eq!(h.put("acme", "a", spec("Running")).await.status(), 200);
    assert_eq!(phase(&h, "a").await, basera_cluster::Phase::Running);
    assert_eq!(last_put(&h), ("a".into(), "Running".into()));
    assert!(h.chunks[0].restores().is_empty());
    assert_eq!(h.store_reserved("c1").await, 2 << 30);
}

#[tokio::test]
async fn a_frozen_agent_its_chunk_suspends_gives_its_room_back_and_resumes_when_set_running() {
    let Some(h) = common::harness(&[("c1", 2)]).await else {
        return;
    };
    let spec = |state: &str| json!({"spec": {"state": state, "resources": {"memory": "2Gi"}}});
    assert_eq!(h.put("acme", "a", spec("Running")).await.status(), 201);
    assert_eq!(h.put("acme", "a", spec("Frozen")).await.status(), 200);
    common::record(&h.store, "acme", "a", 1).await;
    assert_eq!(phase(&h, "a").await, basera_cluster::Phase::Suspended);
    assert_eq!(h.store_reserved("c1").await, 0);
    assert_eq!(h.put("acme", "a", spec("Running")).await.status(), 200);
    assert_eq!(phase(&h, "a").await, basera_cluster::Phase::Running);
    assert_eq!(h.store_reserved("c1").await, 2 << 30);
    assert_eq!(last_put(&h), ("a".into(), "Running".into()));
}

#[tokio::test]
async fn freezing_an_asleep_agent_leaves_it_asleep() {
    let Some(h) = common::harness(&[("c1", 2)]).await else {
        return;
    };
    let spec = |state: &str| json!({"spec": {"state": state, "resources": {"memory": "1Gi"}}});
    assert_eq!(h.put("acme", "a", spec("Frozen")).await.status(), 201);
    assert_eq!(phase(&h, "a").await, basera_cluster::Phase::Suspended);
    assert_eq!(h.store_reserved("c1").await, 0);
    assert_eq!(h.put("acme", "b", spec("Running")).await.status(), 201);
    assert_eq!(h.put("acme", "b", spec("Suspended")).await.status(), 200);
    assert_eq!(h.put("acme", "b", spec("Frozen")).await.status(), 200);
    assert_eq!(phase(&h, "b").await, basera_cluster::Phase::Suspended);
    assert_eq!(h.store_reserved("c1").await, 0);
    // Released from its chunk, a call still doesn't wake it.
    h.store
        .exec_for_tests(
            "update agents set chunk_id = null where tenant = 'acme' and name = 'b'",
            &[],
        )
        .await
        .unwrap();
    h.router.forget("acme", "b");
    let r = h.call("acme", "b", "exec").await;
    assert_eq!(r.status(), 409);
    assert_eq!(
        r.json::<serde_json::Value>().await.unwrap()["code"],
        "agent_suspended"
    );
}

#[tokio::test]
async fn a_thaw_racing_its_chunks_suspend_puts_it_back_to_sleep_when_its_room_is_gone() {
    let Some(h) = common::harness(&[("c1", 2)]).await else {
        return;
    };
    let spec = |state: &str| json!({"spec": {"state": state, "resources": {"memory": "2Gi"}}});
    assert_eq!(h.put("acme", "a", spec("Running")).await.status(), 201);
    assert_eq!(h.put("acme", "a", spec("Frozen")).await.status(), 200);
    h.chunks[0]
        .fake
        .slow_put
        .store(300, std::sync::atomic::Ordering::SeqCst);
    let (thaw, ()) = tokio::join!(h.put("acme", "a", spec("Running")), async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        // Its chunk suspends it meanwhile, and another start takes the room it gave back.
        common::record(&h.store, "acme", "a", 1).await;
        let b = basera_cluster::NewAgent {
            tenant: "acme".into(),
            name: "b".into(),
            uid: "b-uid".into(),
            pool: "default".into(),
            spec: json!({"state": "Running"}),
            need: basera_cluster::Need {
                cpu_millis: 0,
                memory_bytes: 2 << 30,
                disk_bytes: 0,
                devices: Default::default(),
            },
        };
        assert!(matches!(
            h.store.place(&b, "c1").await.unwrap(),
            basera_cluster::Placed::Created(_)
        ));
    });
    assert_eq!(thaw.status(), 409);
    assert_eq!(last_put(&h), ("a".into(), "Suspended".into()));
    assert_eq!(phase(&h, "a").await, basera_cluster::Phase::Suspended);
}
