#![allow(clippy::unwrap_used)]
mod common;
use basera_router::plugins::{FailMode, HookConfig, WebhookAdmission};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn running() -> Value {
    json!({"spec": {"state": "Running"}})
}

#[tokio::test]
async fn quotas_hold_across_chunks() {
    let Some(h) = common::harness(&[("c1", 8), ("c2", 8)]).await else {
        return;
    };
    let q = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Quota",
        "metadata": {"name": "default"}, "spec": {"maxAgents": 3, "maxRunning": 2}});
    assert!(
        h.admin_put("quotas", "default", q)
            .await
            .status()
            .is_success()
    );
    assert_eq!(h.put("acme", "a", running()).await.status(), 201);
    assert_eq!(h.put("acme", "b", running()).await.status(), 201);
    // A third running agent is over maxRunning wherever it would land.
    let r = h.put("acme", "c", running()).await;
    assert_eq!(r.status(), 403);
    assert_eq!(r.json::<Value>().await.unwrap()["code"], "admission_denied");
    assert_eq!(
        h.store_agents("acme").await,
        2,
        "a refused create leaves no row"
    );
    // Suspended agents don't count as running, but do count as agents.
    assert_eq!(
        h.put("acme", "c", json!({"spec": {"state": "Suspended"}}))
            .await
            .status(),
        201
    );
    assert_eq!(
        h.put("acme", "d", json!({"spec": {"state": "Suspended"}}))
            .await
            .status(),
        403
    );
    // Frozen at create is asleep too: it never starts.
    assert_eq!(h.delete("acme", "c").await.status(), 200);
    assert_eq!(
        h.put("acme", "c", json!({"spec": {"state": "Frozen"}}))
            .await
            .status(),
        201
    );
    // Starting c is over maxRunning until one stops.
    assert_eq!(h.put("acme", "c", running()).await.status(), 403);
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Suspended"}}))
            .await
            .status(),
        200
    );
    assert_eq!(h.put("acme", "c", running()).await.status(), 200);
    // Another tenant has no quota.
    for n in ["x", "y", "z"] {
        assert_eq!(h.put("globex", n, running()).await.status(), 201);
    }
}

/// An admission webhook that denies names starting with "deny-", after `delay`.
async fn webhook(delay: Duration) -> (String, Arc<AtomicUsize>, Arc<Mutex<Vec<Value>>>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen: Arc<Mutex<Vec<Value>>> = Arc::default();
    let (c, k) = (calls.clone(), seen.clone());
    let app = axum::Router::new().route(
        "/admit",
        axum::routing::post(move |axum::Json(v): axum::Json<Value>| {
            let (c, k) = (c.clone(), k.clone());
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                k.lock().unwrap().push(v.clone());
                tokio::time::sleep(delay).await;
                let name = v["request"]["name"].as_str().unwrap_or("").to_owned();
                let allowed = !name.starts_with("deny-");
                axum::Json(json!({"apiVersion": "basera.dev/v1", "kind": "AdmissionReview",
                    "response": {"allowed": allowed, "reason": "names starting with deny- are refused"}}))
            }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/admit", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (url, calls, seen)
}

fn hook(url: &str, timeout_ms: u64, fail: FailMode, cache_ms: u64) -> Arc<WebhookAdmission> {
    Arc::new(
        WebhookAdmission::new(
            url,
            HookConfig {
                timeout: Duration::from_millis(timeout_ms),
                fail_mode: fail,
                cache_ttl: Duration::from_millis(cache_ms),
            },
            vec![],
        )
        .unwrap(),
    )
}

#[tokio::test]
async fn a_webhook_allows_and_denies() {
    let (url, _, seen) = webhook(Duration::ZERO).await;
    let Some(h) = common::harness_cfg(&[("c1", 8)], |c| {
        c.plugins
            .admission
            .push(hook(&url, 2000, FailMode::Closed, 0));
    })
    .await
    else {
        return;
    };
    assert_eq!(h.put("acme", "ok", running()).await.status(), 201);
    let r = h.put("acme", "deny-me", running()).await;
    assert_eq!(r.status(), 403);
    let v: Value = r.json().await.unwrap();
    assert!(v["message"].as_str().unwrap().contains("deny-"), "{v}");
    assert_eq!(h.store_agents("acme").await, 1);
    let first = seen.lock().unwrap()[0].clone();
    assert_eq!(first["apiVersion"], "basera.dev/v1");
    assert_eq!(first["request"]["action"], "create");
    assert_eq!(first["request"]["tenant"], "acme");
}

#[tokio::test]
async fn a_hanging_webhook_follows_its_fail_mode_within_its_timeout() {
    let (url, _, _) = webhook(Duration::from_secs(30)).await;
    for (fail, want) in [(FailMode::Closed, 403), (FailMode::Open, 201)] {
        let Some(h) = common::harness_cfg(&[("c1", 8)], |c| {
            c.plugins.admission.push(hook(&url, 200, fail, 0));
        })
        .await
        else {
            return;
        };
        let started = std::time::Instant::now();
        assert_eq!(h.put("acme", "slow", running()).await.status(), want);
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "bounded by the timeout"
        );
        drop(h);
    }
}

#[tokio::test]
async fn webhook_answers_are_cached() {
    let (url, calls, _) = webhook(Duration::ZERO).await;
    let Some(h) = common::harness_cfg(&[("c1", 8)], |c| {
        c.plugins
            .admission
            .push(hook(&url, 2000, FailMode::Closed, 60_000));
    })
    .await
    else {
        return;
    };
    for _ in 0..3 {
        assert_eq!(h.put("acme", "deny-x", running()).await.status(), 403);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_tenant_cannot_delete_its_own_quota() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let q = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Quota",
        "metadata": {"name": "default"}, "spec": {"maxAgents": 1}});
    assert!(
        h.admin_put("quotas", "default", q)
            .await
            .status()
            .is_success()
    );
    let r = h
        .http
        .delete(format!(
            "{}/apis/basera.dev/v1alpha1/quotas/default",
            h.base
        ))
        .bearer_auth(&h.tokens["acme"])
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    assert_eq!(h.put("acme", "a", running()).await.status(), 201);
    assert_eq!(
        h.put("acme", "b", running()).await.status(),
        403,
        "the quota still holds"
    );
}

#[tokio::test]
async fn updating_an_agent_from_a_lost_chunk_is_not_a_create() {
    let Some(h) = common::harness(&[("c1", 4), ("c2", 4)]).await else {
        return;
    };
    let q = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Quota",
        "metadata": {"name": "default"}, "spec": {"maxAgents": 1}});
    assert!(
        h.admin_put("quotas", "default", q)
            .await
            .status()
            .is_success()
    );
    assert_eq!(h.put("acme", "a", running()).await.status(), 201);
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Suspended"}}))
            .await
            .status(),
        200
    );
    common::record(&h.store, "acme", "a", 1).await;
    let lost = h.where_is("acme", "a").await;
    h.lose(&lost).await;
    h.router.refresh_chunks().await.unwrap();
    assert_eq!(h.put("acme", "a", running()).await.status(), 200);
}

#[tokio::test]
async fn start_hooks_judge_agents_created_running() {
    let (url, calls, seen) = webhook(Duration::ZERO).await;
    let Some(h) = common::harness_cfg(&[("c1", 8)], |c| {
        c.plugins.admission.push(Arc::new(
            WebhookAdmission::new(
                &url,
                HookConfig {
                    timeout: Duration::from_secs(2),
                    fail_mode: FailMode::Closed,
                    cache_ttl: Duration::ZERO,
                },
                vec![basera_router::plugins::Action::Start],
            )
            .unwrap(),
        ));
    })
    .await
    else {
        return;
    };
    assert_eq!(h.put("acme", "deny-run", running()).await.status(), 403);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(seen.lock().unwrap()[0]["request"]["action"], "start");
    // Created suspended: nothing starts, the hook isn't asked.
    assert_eq!(
        h.put(
            "acme",
            "deny-asleep",
            json!({"spec": {"state": "Suspended"}})
        )
        .await
        .status(),
        201
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_chunk_back_under_its_id_takes_agents_again() {
    // A node's chunk restarted past its lease: declared lost, then renewing as itself again.
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    h.lose("c1").await;
    let back = h.add_chunk("c1", 8).await;
    assert_eq!(h.put("acme", "a", running()).await.status(), 201);
    assert!(back.holds("acme", "a"));
}
