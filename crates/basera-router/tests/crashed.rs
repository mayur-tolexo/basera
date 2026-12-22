#![allow(clippy::unwrap_used, clippy::panic)]
//! An agent whose sandbox exited on its chunk: the listing shows it Failed, the store keeps it.
mod common;
use basera_cluster::{ClusterStore, Phase};
use serde_json::{Value, json};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

fn find<'a>(items: &'a [Value], name: &str) -> &'a Value {
    items
        .iter()
        .find(|a| a["metadata"]["name"] == name)
        .unwrap_or_else(|| panic!("no {name} in {items:?}"))
}

async fn two_running(h: &common::Harness) {
    for n in ["a", "b"] {
        let r = h
            .put("acme", n, json!({"spec": {"state": "Running"}}))
            .await;
        assert!(r.status().is_success(), "{}", r.status());
    }
}

fn crash(h: &common::Harness, name: &str, message: &str) {
    h.chunk("c1")
        .fake
        .failed
        .lock()
        .unwrap()
        .insert(("acme".into(), name.into()), message.into());
}

#[tokio::test]
async fn a_crashed_agent_lists_as_failed_with_its_chunks_message() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    two_running(&h).await;
    crash(&h, "a", "sandbox exited: exit status 1");
    let items = h.list("acme").await;
    let a = find(&items, "a");
    assert_eq!(a["status"]["phase"], "Failed", "{a}");
    assert_eq!(a["status"]["reason"], "sandbox exited: exit status 1");
    assert_eq!(a["status"]["message"], "sandbox exited: exit status 1");
    assert_eq!(a["status"]["chunk"], "c1");
    assert_eq!(find(&items, "b")["status"]["phase"], "Running");
    let row = h.store.agent("acme", "a").await.unwrap().unwrap();
    assert_eq!(row.phase, Phase::Running, "the store is left as it was");
}

#[tokio::test]
async fn agents_running_on_their_chunk_list_as_running() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    two_running(&h).await;
    let items = h.list("acme").await;
    assert_eq!(items.len(), 2);
    for a in &items {
        assert_eq!(a["status"]["phase"], "Running", "{a}");
    }
}

#[tokio::test]
async fn a_chunk_too_slow_to_list_leaves_the_stored_phase() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    two_running(&h).await;
    crash(&h, "a", "sandbox exited");
    h.chunk("c1").fake.slow_list.store(10_000, Ordering::SeqCst);
    let t = Instant::now();
    let items = h.list("acme").await;
    assert!(t.elapsed() < Duration::from_secs(5), "{:?}", t.elapsed());
    assert_eq!(find(&items, "a")["status"]["phase"], "Running");
}

#[tokio::test]
async fn a_stopped_chunk_leaves_the_stored_phase() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    two_running(&h).await;
    crash(&h, "a", "sandbox exited");
    h.chunk("c1").stopped().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let items = h.list("acme").await;
    assert_eq!(find(&items, "a")["status"]["phase"], "Running");
    assert_eq!(find(&items, "b")["status"]["phase"], "Running");
}

#[tokio::test]
async fn another_copy_failed_under_the_name_is_not_shown() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    two_running(&h).await;
    crash(&h, "a", "sandbox exited");
    h.chunk("c1")
        .fake
        .uids
        .lock()
        .unwrap()
        .insert(("acme".into(), "a".into()), "an-older-uid".into());
    let items = h.list("acme").await;
    assert_eq!(find(&items, "a")["status"]["phase"], "Running");
}
