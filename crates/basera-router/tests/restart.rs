#![allow(clippy::unwrap_used, clippy::panic)]
//! A chunk restarting under its id while its lease holds: calls wait it out, reads don't.
mod common;
use basera_cluster::ClusterStore;
use serde_json::{Value, json};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

/// A harness whose router tries a refusing chunk again for `retry`; the controller stays out.
async fn harness(chunks: &[(&str, u64)], retry: Duration) -> Option<common::Harness> {
    common::harness_cfg(chunks, |c| {
        c.chunk_retry = retry;
        c.lost_after = Duration::from_secs(60);
    })
    .await
}

/// The chunk comes back under its id at a new address, holding agent `name`. Only the store
/// hears of it: the router must reread the chunks to find it.
async fn restart_later(
    h: &common::Harness,
    id: &str,
    name: &str,
    after: Duration,
) -> tokio::task::JoinHandle<common::StandIn> {
    let (store, id, name) = (h.store.clone(), id.to_owned(), name.to_owned());
    tokio::spawn(async move {
        tokio::time::sleep(after).await;
        let back = common::stand_in(&id, 8).await;
        back.fake
            .agents
            .lock()
            .unwrap()
            .insert(("acme".into(), name), 1 << 30);
        common::register_at(&store, &id, &back.endpoint, 8, Duration::from_secs(30)).await;
        back
    })
}

/// The chunk stops. A request racing the close of a kept-alive connection may have reached the
/// chunk, and is rightly not sent again; a real chunk takes seconds to come back, by when the
/// router's connections to it are long closed.
async fn stop(h: &common::Harness, id: &str) {
    h.chunk(id).stopped().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
}

async fn metric(h: &common::Harness, line: &str) -> u64 {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    let app = basera_router::scale::metrics(h.router.clone());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let text = h
        .http
        .get(format!("{base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    text.lines()
        .find_map(|l| l.strip_prefix(line)?.trim().parse().ok())
        .unwrap_or_else(|| panic!("no {line} in {text}"))
}

#[tokio::test]
async fn calls_wait_out_a_chunk_restart() {
    let Some(h) = harness(&[("c1", 8)], Duration::from_secs(5)).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    h.call("acme", "a", "exec").await; // cache the route
    stop(&h, "c1").await;
    let back = restart_later(&h, "c1", "a", Duration::from_millis(800)).await;
    let t = Instant::now();
    let r = h.call("acme", "a", "exec").await;
    assert_eq!(r.status(), 200);
    assert!(
        t.elapsed() >= Duration::from_millis(700),
        "{:?}",
        t.elapsed()
    );
    let back = back.await.unwrap();
    assert_eq!(back.fake.requests.load(Ordering::SeqCst), 1, "sent once");
    assert_eq!(
        metric(
            &h,
            "basera_cluster_chunk_retries_total{outcome=\"reached\"}"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn a_streamed_upload_waits_out_a_restart_with_its_body() {
    let Some(h) = harness(&[("c1", 8)], Duration::from_secs(5)).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    stop(&h, "c1").await;
    let back = restart_later(&h, "c1", "a", Duration::from_millis(500)).await;
    let r = h.upload("acme", "a", vec![b'x'; 4 << 20]).await;
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["bytes"], 4 << 20, "the whole body arrived");
    assert_eq!(v["chunk"], back.await.unwrap().id);
}

#[tokio::test]
async fn a_call_gives_up_when_the_window_ends() {
    let Some(h) = harness(&[("c1", 8)], Duration::from_millis(600)).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    h.chunk("c1").stopped().await;
    let t = Instant::now();
    let r = h.call("acme", "a", "exec").await;
    assert_eq!(r.status(), 503);
    assert_eq!(
        r.json::<Value>().await.unwrap()["code"],
        "chunk_unavailable"
    );
    let took = t.elapsed();
    assert!(
        took >= Duration::from_millis(300) && took < Duration::from_secs(2),
        "{took:?}"
    );
    assert_eq!(
        metric(
            &h,
            "basera_cluster_chunk_retries_total{outcome=\"gave_up\"}"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn a_call_stops_waiting_once_the_lease_ends() {
    let Some(h) = harness(&[("c1", 8)], Duration::from_secs(10)).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    h.chunk("c1").stopped().await;
    let store = h.store.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(400)).await;
        store
            .exec_for_tests(
                "update chunks set lease_until = now() - interval '1 second' where id = $1",
                &[&"c1"],
            )
            .await
            .unwrap();
    });
    let t = Instant::now();
    let r = h.call("acme", "a", "exec").await;
    assert_eq!(r.status(), 503);
    assert!(t.elapsed() < Duration::from_secs(3), "{:?}", t.elapsed());
}

#[tokio::test]
async fn a_request_the_chunk_may_have_received_is_never_sent_again() {
    let Some(h) = harness(&[("c1", 8)], Duration::from_secs(5)).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    let c1 = h.chunk("c1");
    let before = c1.fake.requests.load(Ordering::SeqCst);
    c1.fake.crash_after_put.store(true, Ordering::SeqCst);
    let t = Instant::now();
    let r = h
        .put(
            "acme",
            "a",
            json!({"spec": {"state": "Running", "env": [{"name": "X", "value": "1"}]}}),
        )
        .await;
    assert_eq!(r.status(), 503, "the outcome is unknown");
    assert!(t.elapsed() < Duration::from_secs(1), "not retried");
    assert_eq!(c1.fake.requests.load(Ordering::SeqCst), before + 1);
}

#[tokio::test]
async fn an_agent_read_answers_from_the_store_while_its_chunk_is_down() {
    let Some(h) = harness(&[("c1", 8)], Duration::from_secs(10)).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    let get = || async {
        let r = h.get_path("/apis/basera.dev/v1alpha1/agents/a").await;
        assert_eq!(r.status(), 200);
        r.json::<Value>().await.unwrap()
    };
    let live = get().await;
    assert_eq!(live["chunk"], "c1", "from the chunk");
    assert!(live["status"]["conditions"].is_null());

    h.chunk("c1").stopped().await;
    let t = Instant::now();
    let stale = get().await;
    assert!(
        t.elapsed() < Duration::from_secs(1),
        "no wait for the chunk"
    );
    assert_eq!(stale["metadata"]["name"], "a");
    assert_eq!(stale["status"]["phase"], "Running");
    assert_eq!(stale["status"]["chunk"], "c1");
    let c = &stale["status"]["conditions"][0];
    assert_eq!(c["type"], "ChunkReachable");
    assert_eq!(c["status"], "False");
    assert_eq!(c["reason"], "ChunkUnavailable");
    let since = c["lastTransitionTime"].as_str().unwrap().to_owned();
    chrono::DateTime::parse_from_rfc3339(&since).unwrap();
    // The list says the same of it.
    let listed = h.list("acme").await;
    assert_eq!(
        listed[0]["status"]["conditions"][0]["type"],
        "ChunkReachable"
    );

    // Its lease ends: still read from the store, not refused.
    h.store
        .exec_for_tests(
            "update chunks set lease_until = now() - interval '1 second' where id = $1",
            &[&"c1"],
        )
        .await
        .unwrap();
    h.router.refresh_chunks().await.unwrap();
    let lapsed = get().await;
    let at = |v: &str| chrono::DateTime::parse_from_rfc3339(v).unwrap();
    let lapsed_since = lapsed["status"]["conditions"][0]["lastTransitionTime"]
        .as_str()
        .unwrap();
    assert!(
        at(lapsed_since) <= at(&since),
        "since the earlier of the refusal and the lease's end"
    );
    assert!(metric(&h, "basera_cluster_stale_agent_reads_total").await >= 2);
    // Other calls still fail fast.
    assert_eq!(h.call("acme", "a", "exec").await.status(), 503);
}

#[tokio::test]
async fn a_call_to_a_chunk_not_yet_renewed_is_sent_again() {
    let Some(h) = harness(&[("c1", 8)], Duration::from_secs(5)).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    let c1 = h.chunk("c1");
    c1.fake.fenced.store(3, Ordering::SeqCst);
    let r = h.call("acme", "a", "exec").await;
    assert_eq!(r.status(), 200);
    assert_eq!(
        c1.fake.fenced.load(Ordering::SeqCst),
        0,
        "refused three times first"
    );
    // A read doesn't wait: the store answers it.
    c1.fake.fenced.store(1, Ordering::SeqCst);
    let v: Value = h
        .get_path("/apis/basera.dev/v1alpha1/agents/a")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(v["status"]["conditions"][0]["type"], "ChunkReachable");
}

#[tokio::test]
async fn an_agent_read_while_its_chunk_was_down_is_not_written_back() {
    let Some(h) = harness(&[("c1", 8)], Duration::from_secs(5)).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    stop(&h, "c1").await;
    let mut stale: Value = h
        .get_path("/apis/basera.dev/v1alpha1/agents/a")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(
        stale["metadata"]["resourceVersion"], "0",
        "matches no version"
    );
    let back = restart_later(&h, "c1", "a", Duration::ZERO)
        .await
        .await
        .unwrap();
    // `basera suspend` and port edits read, change and write the whole agent.
    stale["spec"]["state"] = json!("Suspended");
    let r = h.put("acme", "a", stale).await;
    assert_eq!(r.status(), 409);
    assert_eq!(
        r.json::<Value>().await.unwrap()["code"],
        "chunk_unreachable"
    );
    assert!(
        back.fake.puts.lock().unwrap().is_empty(),
        "nothing reached the chunk"
    );
}

#[tokio::test]
async fn a_failed_agent_reads_as_its_record() {
    let Some(h) = harness(&[("c1", 8)], Duration::from_secs(5)).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    h.lose("c1").await;
    h.router.refresh_chunks().await.unwrap();
    let r = h.get_path("/apis/basera.dev/v1alpha1/agents/a").await;
    assert_eq!(r.status(), 200, "readable, not 409 agent_failed");
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["status"]["phase"], "Failed");
    assert!(v["status"]["reason"].as_str().is_some(), "{v}");
    assert_eq!(v["status"]["conditions"][0]["type"], "ChunkReachable");
    // Calls still say why they can't run.
    assert_eq!(h.call("acme", "a", "exec").await.status(), 409);
}

#[tokio::test]
async fn a_lost_agent_reads_as_lost_and_says_since_when() {
    // The controller runs as usual: the chunk is declared lost soon after its lease ends.
    let Some(h) =
        common::harness_cfg(&[("c1", 8)], |c| c.chunk_retry = Duration::from_secs(5)).await
    else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    // The chunk keeps running but can't renew; twice, so a renewal in flight can't undo it.
    h.stop_renewing("c1");
    for _ in 0..2 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        h.store
            .exec_for_tests(
                "update chunks set lease_until = now() - interval '1 second' where id = $1",
                &[&"c1"],
            )
            .await
            .unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while h.store.agent("acme", "a").await.unwrap().unwrap().phase != basera_cluster::Phase::Lost {
        assert!(Instant::now() < deadline, "never Lost");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    h.router.refresh_chunks().await.unwrap();
    let r = h.get_path("/apis/basera.dev/v1alpha1/agents/a").await;
    assert_eq!(r.status(), 200, "readable, not 503 agent_lost");
    let v: Value = r.json().await.unwrap();
    assert_eq!(v["status"]["phase"], "Lost");
    let reason = v["status"]["reason"].as_str().unwrap();
    assert!(reason.starts_with("chunk c1 lost since "), "{reason}");
    assert_eq!(v["status"]["conditions"][0]["type"], "ChunkReachable");
    assert_eq!(v["status"]["conditions"][0]["status"], "False");
    assert_eq!(h.call("acme", "a", "exec").await.status(), 503);
}

#[tokio::test]
async fn an_agents_server_answering_503_is_reached_once_and_streamed() {
    let Some(h) = harness(&[("c1", 8)], Duration::from_secs(5)).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    let port = |rest: &str| format!("{}/ports/8000/proxy/{rest}", h.url("a"));
    let c1 = h.chunk("c1");
    let t = Instant::now();
    let r = h
        .http
        .post(port("unavailable"))
        .bearer_auth(&h.tokens["acme"])
        .body("once")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 503);
    assert_eq!(
        c1.fake.port_hits.load(Ordering::SeqCst),
        1,
        "never sent again"
    );
    assert!(t.elapsed() < Duration::from_secs(1));
    // An endless body passes through as it comes, never gathered first.
    let mut r = tokio::time::timeout(
        Duration::from_secs(5),
        h.http
            .get(port("endless"))
            .bearer_auth(&h.tokens["acme"])
            .send(),
    )
    .await
    .expect("headers before the body ends")
    .unwrap();
    assert_eq!(r.status(), 503);
    assert!(!r.chunk().await.unwrap().unwrap().is_empty());
}

#[tokio::test]
async fn a_stale_copy_on_another_chunk_is_never_reached() {
    let Some(h) = harness(&[("c1", 8), ("c2", 8)], Duration::from_secs(5)).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    let at = h.where_is("acme", "a").await;
    let old = if at == "c1" { "c2" } else { "c1" };
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    // The other chunk still holds a copy from an earlier placement of the same agent, and one
    // of another agent recreated under the name.
    let stale = h.chunk(old);
    let key = ("acme".to_owned(), "a".to_owned());
    stale
        .fake
        .agents
        .lock()
        .unwrap()
        .insert(key.clone(), 1 << 30);
    stale
        .fake
        .uids
        .lock()
        .unwrap()
        .insert(key.clone(), row.uid.clone());
    for (copy_epoch, copy_uid) in [
        ((row.epoch - 1).to_string(), row.uid.clone()),
        (row.epoch.to_string(), "another".to_owned()),
    ] {
        stale
            .fake
            .epochs
            .lock()
            .unwrap()
            .insert(key.clone(), copy_epoch);
        stale
            .fake
            .uids
            .lock()
            .unwrap()
            .insert(key.clone(), copy_uid);
        h.router.remember(
            "acme",
            "a",
            basera_router::AgentRoute {
                chunk_id: old.to_owned(),
                pool: "default".into(),
                endpoint: stale.endpoint.clone(),
                phase: basera_cluster::Phase::Running,
                epoch: row.epoch,
                uid: row.uid.clone(),
            },
        );
        let r = h.call("acme", "a", "exec").await;
        assert_eq!(r.status(), 200);
        assert_eq!(r.json::<Value>().await.unwrap()["chunk"], at, "re-resolved");
    }
}

#[tokio::test]
async fn a_call_cut_short_by_a_suspend_is_never_sent_again() {
    let Some(h) = harness(&[("c1", 8), ("c2", 8)], Duration::from_secs(5)).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    let at = h.where_is("acme", "a").await;
    let c = h.chunk(&at);
    *c.fake.suspended.lock().unwrap() = Some(false);
    let before: usize = h
        .chunks
        .iter()
        .map(|c| c.fake.requests.load(Ordering::SeqCst))
        .sum();
    let r = h.call("acme", "a", "exec").await;
    assert_eq!(r.status(), 409);
    let after: usize = h
        .chunks
        .iter()
        .map(|c| c.fake.requests.load(Ordering::SeqCst))
        .sum();
    assert_eq!(after, before + 1, "it may have run: sent once");
}

#[tokio::test]
async fn a_call_refused_before_running_goes_where_the_agent_is() {
    let Some(h) = harness(&[("c1", 8), ("c2", 8)], Duration::from_secs(5)).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    h.call("acme", "a", "exec").await; // cache the route
    let from = h.where_is("acme", "a").await;
    let to = if from == "c1" { "c2" } else { "c1" };
    h.move_behind_the_routers_back("acme", "a", &from, to).await;
    // The old chunk kept an asleep copy, which refuses before running anything.
    let old = h.chunk(&from);
    old.fake
        .agents
        .lock()
        .unwrap()
        .insert(("acme".into(), "a".into()), 0);
    *old.fake.suspended.lock().unwrap() = Some(true);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    h.router.remember(
        "acme",
        "a",
        basera_router::AgentRoute {
            chunk_id: from.clone(),
            pool: "default".into(),
            endpoint: old.endpoint.clone(),
            phase: basera_cluster::Phase::Running,
            epoch: row.epoch,
            uid: row.uid.clone(),
        },
    );
    let r = h.call("acme", "a", "exec").await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.json::<Value>().await.unwrap()["chunk"], to);
}

#[tokio::test]
async fn a_misdirected_call_wakes_an_agent_its_chunk_let_go() {
    let Some(h) = harness(&[("c1", 8)], Duration::from_secs(5)).await else {
        return;
    };
    h.put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    common::record(&h.store, "acme", "a", 1).await;
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    // Its chunk released it (asleep, with a snapshot and no chunk).
    h.chunk("c1").fake.agents.lock().unwrap().clear();
    h.store
        .exec_for_tests(
            "update agents set chunk_id = null, phase = 'Suspended' where tenant = 'acme' and name = 'a'",
            &[],
        )
        .await
        .unwrap();
    // A router that missed that still routes to the chunk; plant it after the change feed lands.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let c1 = h.chunk("c1");
    h.router.remember(
        "acme",
        "a",
        basera_router::AgentRoute {
            chunk_id: "c1".into(),
            pool: "default".into(),
            endpoint: c1.endpoint.clone(),
            phase: basera_cluster::Phase::Running,
            epoch: row.epoch,
            uid: row.uid.clone(),
        },
    );
    let r = h.call("acme", "a", "exec").await;
    assert_eq!(r.status(), 200, "woken, not 404");
}

#[tokio::test]
async fn a_create_on_a_chunk_not_yet_renewed_waits_for_it() {
    let Some(h) = harness(&[("c1", 8)], Duration::from_secs(5)).await else {
        return;
    };
    let c1 = h.chunk("c1");
    // Every chunk fenced at once, as after the store was away: the create waits, then lands.
    c1.fake.fenced.store(3, Ordering::SeqCst);
    let r = h
        .put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    assert_eq!(r.status(), 201);
    assert_eq!(
        c1.fake.fenced.load(Ordering::SeqCst),
        0,
        "refused three times first"
    );
    assert_eq!(h.call("acme", "a", "exec").await.status(), 200);
}

#[tokio::test]
async fn a_create_whose_chunk_stays_fenced_goes_to_another() {
    let Some(h) = harness(&[("c1", 8), ("c2", 8)], Duration::from_secs(1)).await else {
        return;
    };
    h.chunk("c1")
        .fake
        .fenced
        .store(usize::MAX, Ordering::SeqCst);
    for i in 0..4 {
        let name = format!("a{i}");
        let r = h
            .put("acme", &name, json!({"spec": {"state": "Running"}}))
            .await;
        assert_eq!(r.status(), 201, "{name}");
        assert_eq!(h.where_is("acme", &name).await, "c2", "{name}");
    }
}

#[tokio::test]
async fn a_create_no_chunk_will_take_while_fenced_says_so() {
    let Some(h) = harness(&[("c1", 8)], Duration::from_millis(300)).await else {
        return;
    };
    h.chunk("c1")
        .fake
        .fenced
        .store(usize::MAX, Ordering::SeqCst);
    let r = h
        .put("acme", "a", json!({"spec": {"state": "Running"}}))
        .await;
    assert_eq!(r.status(), 503, "a fenced chunk, not a full one");
    assert!(r.headers().contains_key(basera_core::cluster::FENCED));
    assert!(
        h.store.agent("acme", "a").await.unwrap().is_none(),
        "nothing left placed"
    );
}
