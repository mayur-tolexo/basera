#![allow(clippy::unwrap_used, clippy::panic)]
//! Placement by accelerator class (RFC-0007): the router counts devices per class as chunks
//! report them, with no vendor logic, and answers 409 when no chunk has them free.
mod common;
use serde_json::{Value, json};
use std::time::Duration;

const GPU: &str = "nvidia.com/gpu";
const MODEL: &str = "basera.dev/accelerator.nvidia.com/gpu.model";

/// Gives chunk `i` `n` GPUs of `model`, and waits until the router has seen it.
async fn offer(h: &common::Harness, i: usize, n: i64, model: &str) {
    *h.chunks[i].fake.devices.lock().unwrap() = [(GPU.to_owned(), n)].into();
    *h.chunks[i].fake.labels.lock().unwrap() = Some(json!({ MODEL: model }));
    let id = h.chunks[i].id.clone();
    for _ in 0..100 {
        h.router.refresh_chunks().await.unwrap();
        if h.router
            .chunks()
            .iter()
            .any(|c| c.id == id && c.capacity.devices.get(GPU) == Some(&n))
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("chunk {id} never reported its devices");
}

fn gpu_agent(n: i64) -> Value {
    json!({"spec": {"state": "Running", "resources": {"accelerators": {GPU: n}}}})
}

async fn chunk_of(h: &common::Harness, name: &str) -> String {
    h.call("acme", name, "exec")
        .await
        .json::<Value>()
        .await
        .unwrap()["chunk"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn agents_go_to_chunks_with_free_devices_or_get_409() {
    let Some(h) = common::harness(&[("plain", 16), ("gpu", 16)]).await else {
        return;
    };
    offer(&h, 1, 1, "Model-A").await;
    let r = h.put("acme", "a", gpu_agent(1)).await;
    assert_eq!(r.status(), 201);
    assert_eq!(chunk_of(&h, "a").await, "gpu", "only that chunk has a GPU");

    let r = h.put("acme", "b", gpu_agent(1)).await;
    assert_eq!(r.status(), 409);
    let body: Value = r.json().await.unwrap();
    assert_eq!(body["code"], "accelerators_unavailable");
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("1 nvidia.com/gpu"),
        "{body}"
    );
    assert_eq!(
        h.store_agents("acme").await,
        1,
        "nothing kept of the refused one"
    );

    let r = h
        .put("acme", "c", json!({"spec": {"state": "Running"}}))
        .await;
    assert_eq!(
        r.status(),
        201,
        "agents without devices are placed as before"
    );

    let r = h.delete("acme", "a").await;
    assert!(r.status().is_success());
    h.router.refresh_chunks().await.unwrap();
    let r = h.put("acme", "b", gpu_agent(1)).await;
    assert_eq!(r.status(), 201);
    assert_eq!(chunk_of(&h, "b").await, "gpu");
}

#[tokio::test]
async fn a_model_label_picks_the_chunk() {
    let Some(h) = common::harness(&[("a100", 16), ("h100", 16)]).await else {
        return;
    };
    offer(&h, 0, 2, "Model-A").await;
    offer(&h, 1, 2, "Model-H").await;
    let mut want = gpu_agent(1);
    want["spec"]["placement"] = json!({"selector": {MODEL: "Model-H"}});
    for name in ["x", "y"] {
        assert_eq!(h.put("acme", name, want.clone()).await.status(), 201);
        assert_eq!(chunk_of(&h, name).await, "h100");
    }
    want["spec"]["placement"] = json!({"selector": {MODEL: "Model-Z"}});
    assert_eq!(h.put("acme", "z", want).await.status(), 409);
}

#[tokio::test]
async fn a_chunk_whose_devices_were_just_taken_is_skipped() {
    let Some(h) = common::harness(&[("g1", 16), ("g2", 16)]).await else {
        return;
    };
    offer(&h, 0, 1, "Model-A").await;
    offer(&h, 1, 1, "Model-A").await;
    *h.chunks[0].fake.free_devices.lock().unwrap() = Some(0);
    *h.chunks[1].fake.free_devices.lock().unwrap() = Some(0);
    assert_eq!(h.put("acme", "a", gpu_agent(1)).await.status(), 409);
    *h.chunks[1].fake.free_devices.lock().unwrap() = None;
    for i in 0..4 {
        let name = format!("try{i}");
        let r = h.put("acme", &name, gpu_agent(1)).await;
        assert_eq!(r.status(), 201, "the other chunk takes it");
        assert_eq!(chunk_of(&h, &name).await, "g2");
        assert!(h.delete("acme", &name).await.status().is_success());
        h.router.refresh_chunks().await.unwrap();
    }
}

#[tokio::test]
async fn bad_counts_are_refused_before_placement() {
    let Some(h) = common::harness(&[("gpu", 16)]).await else {
        return;
    };
    offer(&h, 0, 1, "Model-A").await;
    for n in [json!(-1), json!(0), json!("one")] {
        let r = h
            .put(
                "acme",
                "bad",
                json!({"spec": {"state": "Running", "resources": {"accelerators": {GPU: n}}}}),
            )
            .await;
        assert_eq!(r.status(), 422, "{n}");
    }
    assert_eq!(h.store_agents("acme").await, 0);
    assert_eq!(
        h.put("acme", "ok", gpu_agent(1)).await.status(),
        201,
        "the device is still free"
    );
}

#[tokio::test]
async fn a_tenant_quota_caps_devices_across_chunks() {
    let Some(h) = common::harness(&[("g1", 16), ("g2", 16)]).await else {
        return;
    };
    offer(&h, 0, 1, "Model-A").await;
    offer(&h, 1, 1, "Model-A").await;
    let q = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Quota",
        "metadata": {"name": "default"}, "spec": {"maxAccelerators": {GPU: 1}}});
    assert!(
        h.admin_put("quotas", "default", q)
            .await
            .status()
            .is_success()
    );
    assert_eq!(h.put("acme", "a", gpu_agent(1)).await.status(), 201);
    let r = h.put("acme", "b", gpu_agent(1)).await;
    assert_eq!(
        r.status(),
        403,
        "a second GPU is over the quota though one is free"
    );
    let body: Value = r.json().await.unwrap();
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("1 nvidia.com/gpu"),
        "{body}"
    );
    assert_eq!(
        h.put("acme", "c", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201,
        "agents without devices are not counted"
    );
}
