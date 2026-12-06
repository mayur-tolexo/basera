use super::*;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use basera_core::TenantId;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

fn owner(tenant: &str) -> Principal {
    Principal {
        name: "local:test".into(),
        tenant: Some(TenantId::new(tenant).unwrap()),
        platform_admin: true,
        cluster: false,
    }
}

fn app_with(store: Arc<Store>, p: Principal) -> Router {
    routes(store, p).unwrap()
}

fn app() -> (Router, Arc<Store>) {
    let store = Arc::new(Store::open_in_memory().unwrap());
    (app_with(store.clone(), owner("acme")), store)
}

async fn call(app: &Router, method: &str, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(
            body.map(|b| Body::from(b.to_string()))
                .unwrap_or_else(Body::empty),
        )
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

const AGENTS: &str = "/apis/basera.dev/v1alpha1/agents";

fn agent(name: &str, spec: Value) -> Value {
    json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": name}, "spec": spec})
}

#[tokio::test]
async fn discovery_lists_builtins() {
    let (app, _) = app();
    let (code, body) = call(&app, "GET", "/apis", None).await;
    assert_eq!(code, StatusCode::OK);
    let plurals: Vec<_> = body
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["plural"].as_str().unwrap())
        .collect();
    assert!(
        plurals.contains(&"agents") && plurals.contains(&"resourcedefinitions"),
        "{plurals:?}"
    );
}

#[tokio::test]
async fn agent_lifecycle_through_the_api() {
    let (app, _) = app();
    let (code, a) = call(
        &app,
        "PUT",
        &format!("{AGENTS}/r1"),
        Some(agent("r1", json!({"class": "py"}))),
    )
    .await;
    assert_eq!(code, StatusCode::CREATED, "{a}");
    assert_eq!(a["metadata"]["tenant"], "acme");
    assert_eq!(a["status"]["phase"], "Created");

    let (code, _) = call(
        &app,
        "PUT",
        &format!("{AGENTS}/r1"),
        Some(agent("r1", json!({"class": "py"}))),
    )
    .await;
    assert_eq!(code, StatusCode::OK);

    let (code, list) = call(&app, "GET", AGENTS, None).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(list["items"].as_array().unwrap().len(), 1);

    let st = |phase: &str| Some(json!({"status": {"phase": phase}}));
    let (code, body) = call(&app, "PUT", &format!("{AGENTS}/r1/status"), st("Running")).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    let (code, body) = call(&app, "PUT", &format!("{AGENTS}/r1/status"), st("Suspended")).await;
    assert_eq!(code, StatusCode::CONFLICT);
    assert_eq!(body["code"], "illegal_transition");
    let (code, body) = call(&app, "PUT", &format!("{AGENTS}/r1/status"), st("Napping")).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    let (code, _) = call(&app, "DELETE", &format!("{AGENTS}/r1"), None).await;
    assert_eq!(code, StatusCode::OK);
    let (code, _) = call(&app, "GET", &format!("{AGENTS}/r1"), None).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn bodies_are_checked() {
    let (app, _) = app();
    let cases = [
        (
            "tenant from body",
            json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "a", "tenant": "globex"}, "spec": {"class": "py"}}),
            StatusCode::FORBIDDEN,
            "tenant_mismatch",
        ),
        (
            "name mismatch",
            agent("other", json!({"class": "py"})),
            StatusCode::BAD_REQUEST,
            "invalid_request",
        ),
        (
            "unknown field",
            agent("a", json!({"class": "py", "gpu": true})),
            StatusCode::UNPROCESSABLE_ENTITY,
            "validation_failed",
        ),
        (
            "missing class",
            agent("a", json!({})),
            StatusCode::UNPROCESSABLE_ENTITY,
            "validation_failed",
        ),
        (
            "bad state",
            agent("a", json!({"class": "py", "state": "Sleeping"})),
            StatusCode::UNPROCESSABLE_ENTITY,
            "validation_failed",
        ),
        (
            "wrong kind",
            json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Pool", "metadata": {"name": "a"}}),
            StatusCode::BAD_REQUEST,
            "invalid_request",
        ),
    ];
    for (what, body, status, code) in cases {
        let (got, resp) = call(&app, "PUT", &format!("{AGENTS}/a"), Some(body)).await;
        assert_eq!(got, status, "{what}: {resp}");
        assert_eq!(resp["code"], code, "{what}");
    }
    let (got, resp) = call(
        &app,
        "PUT",
        &format!("{AGENTS}/Bad_Name"),
        Some(agent("Bad_Name", json!({"class": "py"}))),
    )
    .await;
    assert_eq!(got, StatusCode::BAD_REQUEST, "{resp}");
}

#[tokio::test]
async fn stale_resource_version_is_a_conflict() {
    let (app, _) = app();
    let (_, a) = call(
        &app,
        "PUT",
        &format!("{AGENTS}/r"),
        Some(agent("r", json!({"class": "py"}))),
    )
    .await;
    let rv = a["metadata"]["resourceVersion"]
        .as_str()
        .unwrap()
        .to_string();
    let mut b = agent("r", json!({"class": "go"}));
    b["metadata"]["resourceVersion"] = json!(rv);
    assert_eq!(
        call(&app, "PUT", &format!("{AGENTS}/r"), Some(b.clone()))
            .await
            .0,
        StatusCode::OK
    );
    let (code, body) = call(&app, "PUT", &format!("{AGENTS}/r"), Some(b)).await;
    assert_eq!(code, StatusCode::CONFLICT, "{body}");
}

#[tokio::test]
async fn tenants_are_separated() {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let acme = app_with(store.clone(), owner("acme"));
    let globex = app_with(store.clone(), owner("globex"));
    call(
        &acme,
        "PUT",
        &format!("{AGENTS}/r"),
        Some(agent("r", json!({"class": "py"}))),
    )
    .await;
    assert_eq!(
        call(&globex, "GET", &format!("{AGENTS}/r"), None).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(&globex, "GET", AGENTS, None).await.1["items"],
        json!([])
    );
    assert_eq!(
        call(&globex, "DELETE", &format!("{AGENTS}/r"), None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );

    let nobody = app_with(
        store,
        Principal {
            name: "x".into(),
            tenant: None,
            platform_admin: false,
            cluster: false,
        },
    );
    let (code, body) = call(&nobody, "GET", AGENTS, None).await;
    assert_eq!(
        (code, body["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("no_tenant"))
    );
    let (code, _) = call(
        &nobody,
        "GET",
        "/apis/basera.dev/v1alpha1/resourcedefinitions",
        None,
    )
    .await;
    assert_eq!(code, StatusCode::FORBIDDEN);
}

const RDS: &str = "/apis/basera.dev/v1alpha1/resourcedefinitions";

fn notebook_rd() -> Value {
    json!({
        "apiVersion": "basera.dev/v1alpha1", "kind": "ResourceDefinition",
        "metadata": {"name": "notebooks.example.com"},
        "spec": {"group": "example.com", "kind": "Notebook", "plural": "notebooks", "scope": "Tenant",
                 "versions": [{"name": "v1", "schema": {
                     "type": "object", "required": ["image"], "additionalProperties": false,
                     "properties": {"image": {"type": "string"}, "gpus": {"type": "integer", "minimum": 0}}}}]}
    })
}

fn notebook(name: &str, spec: Value) -> Value {
    json!({"apiVersion": "example.com/v1", "kind": "Notebook", "metadata": {"name": name}, "spec": spec})
}

#[tokio::test]
async fn resource_definitions_add_kinds_without_core_changes() {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let app = app_with(store.clone(), owner("acme"));
    let nb = "/apis/example.com/v1/notebooks";
    assert_eq!(call(&app, "GET", nb, None).await.0, StatusCode::NOT_FOUND);

    let (code, body) = call(
        &app,
        "PUT",
        &format!("{RDS}/notebooks.example.com"),
        Some(notebook_rd()),
    )
    .await;
    assert_eq!(code, StatusCode::CREATED, "{body}");

    let (code, body) = call(
        &app,
        "PUT",
        &format!("{nb}/n1"),
        Some(notebook("n1", json!({"image": "jupyter", "gpus": 1}))),
    )
    .await;
    assert_eq!(code, StatusCode::CREATED, "{body}");
    assert_eq!(body["metadata"]["tenant"], "acme");
    let (code, body) = call(
        &app,
        "PUT",
        &format!("{nb}/n2"),
        Some(notebook("n2", json!({"gpus": -1}))),
    )
    .await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        body["details"].as_array().unwrap().len(),
        2,
        "missing image and negative gpus: {body}"
    );

    // A new daemon over the same database still serves the kind.
    let reloaded = app_with(store, owner("acme"));
    assert_eq!(
        call(&reloaded, "GET", &format!("{nb}/n1"), None).await.0,
        StatusCode::OK
    );

    let (code, body) = call(
        &app,
        "DELETE",
        &format!("{RDS}/notebooks.example.com"),
        None,
    )
    .await;
    assert_eq!(
        (code, body["code"].as_str()),
        (StatusCode::CONFLICT, Some("in_use"))
    );
    call(&app, "DELETE", &format!("{nb}/n1"), None).await;
    assert_eq!(
        call(
            &app,
            "DELETE",
            &format!("{RDS}/notebooks.example.com"),
            None
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(call(&app, "GET", nb, None).await.0, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn bad_definitions_are_refused() {
    let (app, _) = app();
    let mut reserved = notebook_rd();
    reserved["metadata"]["name"] = json!("notebooks.basera.dev");
    reserved["spec"]["group"] = json!("basera.dev");
    let mut misnamed = notebook_rd();
    misnamed["metadata"]["name"] = json!("books.example.com");
    let mut bad_schema = notebook_rd();
    bad_schema["spec"]["versions"][0]["schema"] = json!({"type": 12});
    let mut bad_version = notebook_rd();
    bad_version["spec"]["versions"][0]["name"] = json!("latest");
    for (what, body) in [
        ("reserved group", reserved),
        ("name", misnamed),
        ("schema", bad_schema),
        ("version", bad_version),
    ] {
        let name = body["metadata"]["name"].as_str().unwrap().to_string();
        let (code, resp) = call(&app, "PUT", &format!("{RDS}/{name}"), Some(body)).await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{what}: {resp}");
    }

    call(
        &app,
        "PUT",
        &format!("{RDS}/notebooks.example.com"),
        Some(notebook_rd()),
    )
    .await;
    let mut dup_kind = notebook_rd();
    dup_kind["metadata"]["name"] = json!("nbs.example.com");
    dup_kind["spec"]["plural"] = json!("nbs");
    let (code, resp) = call(
        &app,
        "PUT",
        &format!("{RDS}/nbs.example.com"),
        Some(dup_kind),
    )
    .await;
    assert_eq!(
        code,
        StatusCode::CONFLICT,
        "same kind under a second plural: {resp}"
    );

    let tenant_only = app_with(
        Arc::new(Store::open_in_memory().unwrap()),
        Principal {
            platform_admin: false,
            cluster: false,
            ..owner("acme")
        },
    );
    let (code, _) = call(
        &tenant_only,
        "PUT",
        &format!("{RDS}/notebooks.example.com"),
        Some(notebook_rd()),
    )
    .await;
    assert_eq!(code, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn journal_outlives_the_object() {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let app = app_with(store.clone(), owner("acme"));
    let (_, a) = call(
        &app,
        "PUT",
        &format!("{AGENTS}/r"),
        Some(agent("r", json!({"class": "py"}))),
    )
    .await;
    let uid = a["metadata"]["uid"].as_str().unwrap().to_string();
    call(
        &app,
        "PUT",
        &format!("{AGENTS}/r/status"),
        Some(json!({"status": {"phase": "Running"}})),
    )
    .await;
    let (_, evs) = call(&app, "GET", &format!("{AGENTS}/r/events"), None).await;
    assert_eq!(evs["items"].as_array().unwrap().len(), 2);
    call(&app, "DELETE", &format!("{AGENTS}/r"), None).await;

    assert_eq!(
        call(&app, "GET", &format!("{AGENTS}/r/events"), None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    let (code, evs) = call(&app, "GET", &format!("{AGENTS}/r/events?uid={uid}"), None).await;
    assert_eq!(code, StatusCode::OK);
    let evs = evs["items"].clone();
    let types: Vec<_> = evs
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["type"].as_str().unwrap())
        .collect();
    assert_eq!(types, ["applied", "status", "deleted"]);
    let seqs: Vec<_> = evs
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["objectSeq"].as_i64().unwrap())
        .collect();
    assert_eq!(seqs, [1, 2, 3]);
    let (_, evs) = call(
        &app,
        "GET",
        &format!("{AGENTS}/r/events?uid={uid}&since=2"),
        None,
    )
    .await;
    assert_eq!(evs["items"].as_array().unwrap().len(), 1);

    let globex = app_with(store, owner("globex"));
    let (code, _) = call(
        &globex,
        "GET",
        &format!("{AGENTS}/r/events?uid={uid}"),
        None,
    )
    .await;
    assert_eq!(code, StatusCode::NOT_FOUND, "a uid does not cross tenants");
}

/// Reads SSE `data:` payloads until `n` arrive or the deadline passes.
async fn sse_data(body: Body, n: usize) -> Vec<Value> {
    let mut body = body;
    let mut buf = String::new();
    let mut out = vec![];
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while out.len() < n {
        let frame = tokio::time::timeout_at(deadline, body.frame())
            .await
            .expect("watch timed out");
        let Some(Ok(frame)) = frame else { break };
        if let Ok(data) = frame.into_data() {
            buf.push_str(&String::from_utf8_lossy(&data));
        }
        while let Some(end) = buf.find("\n\n") {
            let chunk: String = buf.drain(..end + 2).collect();
            for line in chunk.lines() {
                if let Some(d) = line.strip_prefix("data:") {
                    out.push(serde_json::from_str(d.trim()).unwrap());
                }
            }
        }
    }
    out
}

#[tokio::test]
async fn watch_streams_existing_then_live_changes() {
    let (app, _) = app();
    call(
        &app,
        "PUT",
        &format!("{AGENTS}/before"),
        Some(agent("before", json!({"class": "py"}))),
    )
    .await;
    let resp = app
        .clone()
        .oneshot(
            Request::get(format!("{AGENTS}?watch=true"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body();
    let writer = app.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        call(
            &writer,
            "PUT",
            &format!("{AGENTS}/after"),
            Some(agent("after", json!({"class": "py"}))),
        )
        .await;
        call(
            &writer,
            "PUT",
            &format!("{AGENTS}/after/status"),
            Some(json!({"status": {"phase": "Running"}})),
        )
        .await;
        call(&writer, "DELETE", &format!("{AGENTS}/after"), None).await;
    });
    let evs = sse_data(body, 4).await;
    let got: Vec<_> = evs
        .iter()
        .map(|e| {
            (
                e["type"].as_str().unwrap(),
                e["object"]["metadata"]["name"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        got,
        [
            ("ADDED", "before"),
            ("ADDED", "after"),
            ("MODIFIED", "after"),
            ("DELETED", "after")
        ]
    );
}

#[tokio::test]
async fn watch_from_a_version_replays_only_newer_writes() {
    let (app, _) = app();
    let (_, a) = call(
        &app,
        "PUT",
        &format!("{AGENTS}/a"),
        Some(agent("a", json!({"class": "py"}))),
    )
    .await;
    let rv = a["metadata"]["resourceVersion"]
        .as_str()
        .unwrap()
        .to_string();
    call(
        &app,
        "PUT",
        &format!("{AGENTS}/b"),
        Some(agent("b", json!({"class": "py"}))),
    )
    .await;
    let resp = app
        .clone()
        .oneshot(
            Request::get(format!("{AGENTS}?watch=true&resourceVersion={rv}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let evs = sse_data(resp.into_body(), 1).await;
    assert_eq!(evs[0]["object"]["metadata"]["name"], "b");
}

// Regression tests for the M1 review findings.

#[tokio::test]
async fn watch_without_version_streams_more_than_the_channel_holds() {
    let (app, store) = app();
    for i in 0..300 {
        let n = format!("a{i:03}");
        store
            .apply(basera_store::Apply {
                key: basera_store::Key {
                    tenant: "acme",
                    group: "basera.dev",
                    kind: "Agent",
                    name: &n,
                },
                api_version: "basera.dev/v1alpha1",
                spec: &json!({"class": "py"}),
                labels: &Default::default(),
                initial_status: json!({"phase": "Created"}),
                expected_rv: None,
                principal: "t",
                uid: None,
            })
            .unwrap();
    }
    let resp = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        app.clone().oneshot(
            Request::get(format!("{AGENTS}?watch=true"))
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .await
    .expect("watch must answer before its initial list is drained")
    .unwrap();
    assert_eq!(sse_data(resp.into_body(), 300).await.len(), 300);
}

#[tokio::test]
async fn lagging_watch_recovers_every_event_in_order() {
    let (app, _) = app();
    let resp = app
        .clone()
        .oneshot(
            Request::get(format!("{AGENTS}?watch=true&resourceVersion=0"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    // Not reading the body while writing more than the broadcast holds (1024) forces Lagged.
    for i in 0..1500 {
        let n = format!("l{i:04}");
        call(
            &app,
            "PUT",
            &format!("{AGENTS}/{n}"),
            Some(agent(&n, json!({"class": "py"}))),
        )
        .await;
    }
    let evs = sse_data(resp.into_body(), 1500).await;
    let names: Vec<_> = evs
        .iter()
        .map(|e| {
            e["object"]["metadata"]["name"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    let expected: Vec<_> = (0..1500).map(|i| format!("l{i:04}")).collect();
    assert_eq!(names, expected, "no gaps, no duplicates, in order");
}

#[tokio::test]
async fn definition_kind_and_scope_are_immutable() {
    let (app, _) = app();
    call(
        &app,
        "PUT",
        &format!("{RDS}/notebooks.example.com"),
        Some(notebook_rd()),
    )
    .await;
    let mut renamed = notebook_rd();
    renamed["spec"]["kind"] = json!("Laptop");
    let (code, body) = call(
        &app,
        "PUT",
        &format!("{RDS}/notebooks.example.com"),
        Some(renamed),
    )
    .await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    let mut rescoped = notebook_rd();
    rescoped["spec"]["scope"] = json!("Platform");
    let (code, _) = call(
        &app,
        "PUT",
        &format!("{RDS}/notebooks.example.com"),
        Some(rescoped),
    )
    .await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
    let mut v2 = notebook_rd();
    v2["spec"]["versions"][0]["schema"]["properties"]["gpus"] = json!({"type": "integer"});
    assert_eq!(
        call(
            &app,
            "PUT",
            &format!("{RDS}/notebooks.example.com"),
            Some(v2)
        )
        .await
        .0,
        StatusCode::OK,
        "schemas may evolve"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_definitions_of_one_kind_never_corrupt_startup_mt() {
    for _ in 0..50 {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let app = app_with(store.clone(), owner("acme"));
        let mut b = notebook_rd();
        b["metadata"]["name"] = json!("nbs.example.com");
        b["spec"]["plural"] = json!("nbs");
        let (app1, app2) = (app.clone(), app.clone());
        let a = tokio::spawn(async move {
            call(
                &app1,
                "PUT",
                &format!("{RDS}/notebooks.example.com"),
                Some(notebook_rd()),
            )
            .await
            .0
        });
        let b = tokio::spawn(async move {
            call(&app2, "PUT", &format!("{RDS}/nbs.example.com"), Some(b))
                .await
                .0
        });
        let codes = [a.await.unwrap(), b.await.unwrap()];
        assert!(
            codes.contains(&StatusCode::CREATED) && codes.contains(&StatusCode::CONFLICT),
            "{codes:?}"
        );
        let _ = routes(store, owner("acme")).expect("a restart still loads");
    }
}

#[tokio::test]
async fn malformed_resource_version_is_rejected() {
    let (app, _) = app();
    call(
        &app,
        "PUT",
        &format!("{AGENTS}/r"),
        Some(agent("r", json!({"class": "py"}))),
    )
    .await;
    let mut b = agent("r", json!({"class": "go"}));
    b["metadata"]["resourceVersion"] = json!("bogus");
    let (code, _) = call(&app, "PUT", &format!("{AGENTS}/r"), Some(b)).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    assert_eq!(
        call(&app, "GET", &format!("{AGENTS}/r"), None).await.1["spec"]["class"],
        "py"
    );
}

#[tokio::test]
async fn only_controllers_write_status() {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let tenant_only = app_with(
        store,
        Principal {
            platform_admin: false,
            cluster: false,
            ..owner("acme")
        },
    );
    call(
        &tenant_only,
        "PUT",
        &format!("{AGENTS}/r"),
        Some(agent("r", json!({"class": "py"}))),
    )
    .await;
    let (code, _) = call(
        &tenant_only,
        "PUT",
        &format!("{AGENTS}/r/status"),
        Some(json!({"status": {"phase": "Running", "worker": "someone-else"}})),
    )
    .await;
    assert_eq!(code, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn lists_and_journals_are_paginated() {
    let (app, _) = app();
    for n in ["a", "b", "c"] {
        call(
            &app,
            "PUT",
            &format!("{AGENTS}/{n}"),
            Some(agent(n, json!({"class": "py"}))),
        )
        .await;
    }
    let (_, p1) = call(&app, "GET", &format!("{AGENTS}?limit=2"), None).await;
    assert_eq!(p1["items"].as_array().unwrap().len(), 2);
    assert_eq!(p1["continue"], "b");
    let (_, p2) = call(&app, "GET", &format!("{AGENTS}?limit=2&continue=b"), None).await;
    assert_eq!(p2["items"][0]["metadata"]["name"], "c");
    assert!(p2.get("continue").is_none());
    assert_eq!(
        call(&app, "GET", &format!("{AGENTS}?limit=5000"), None)
            .await
            .0,
        StatusCode::BAD_REQUEST
    );

    call(
        &app,
        "PUT",
        &format!("{AGENTS}/a"),
        Some(agent("a", json!({"class": "go"}))),
    )
    .await;
    let (_, e1) = call(&app, "GET", &format!("{AGENTS}/a/events?limit=1"), None).await;
    assert_eq!(e1["continue"], "1");
    let (_, e2) = call(
        &app,
        "GET",
        &format!("{AGENTS}/a/events?since=1&limit=1"),
        None,
    )
    .await;
    assert_eq!(e2["items"][0]["objectSeq"], 2);
}

#[tokio::test]
async fn oversized_bodies_are_refused() {
    let (app, _) = app();
    let big = agent("r", json!({"class": "x".repeat(MAX_BODY + 1)}));
    let (code, body) = call(&app, "PUT", &format!("{AGENTS}/r"), Some(big)).await;
    assert_eq!(code, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        body["code"], "too_large",
        "answered in the API's JSON: {body}"
    );
}

#[tokio::test]
async fn a_bad_stored_definition_does_not_stop_startup() {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let mut bad = notebook_rd();
    bad["spec"]["versions"][0]["schema"] = json!({"type": 12});
    store
        .apply(basera_store::Apply {
            key: basera_store::Key {
                tenant: "",
                group: "basera.dev",
                kind: "ResourceDefinition",
                name: "notebooks.example.com",
            },
            api_version: "basera.dev/v1alpha1",
            spec: &bad["spec"],
            labels: &Default::default(),
            initial_status: json!({}),
            expected_rv: None,
            principal: "t",
            uid: None,
        })
        .unwrap();
    let app = app_with(store, owner("acme"));
    assert_eq!(
        call(&app, "GET", "/apis/example.com/v1/notebooks", None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(call(&app, "GET", AGENTS, None).await.0, StatusCode::OK);
}

mod remote_auth {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    async fn send(
        app: &axum::Router,
        method: &str,
        uri: &str,
        token: Option<&str>,
        body: Option<serde_json::Value>,
    ) -> (StatusCode, serde_json::Value) {
        let mut b = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json");
        if let Some(t) = token {
            b = b.header("authorization", format!("Bearer {t}"));
        }
        let req = b
            .body(
                body.map(|v| Body::from(v.to_string()))
                    .unwrap_or_else(Body::empty),
            )
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
        )
    }

    #[tokio::test]
    async fn tokens_gate_the_remote_api_and_scope_tenants() {
        let store = std::sync::Arc::new(basera_store::Store::open_in_memory().unwrap());
        let local = crate::routes(
            store.clone(),
            Principal {
                name: "local".into(),
                tenant: Some(basera_core::TenantId::new("acme").unwrap()),
                platform_admin: true,
                cluster: false,
            },
        )
        .unwrap();
        let remote = crate::routes_remote(store.clone(), None, None).unwrap();

        // The owner, on the socket, issues a token for tenant "beta".
        let (code, made) = send(
            &local,
            "POST",
            "/tokens",
            None,
            Some(serde_json::json!({"name": "ci", "tenant": "beta"})),
        )
        .await;
        assert_eq!(code, StatusCode::CREATED, "{made}");
        let token = made["token"].as_str().unwrap().to_string();
        assert!(token.starts_with("bsr_"));
        assert!(
            made.get("secretSha256").is_none(),
            "the hash is never returned"
        );

        assert_eq!(
            send(&remote, "GET", "/apis", None, None).await.0,
            StatusCode::UNAUTHORIZED
        );
        // The same token in X-Basera-Token, as a proxy that uses Authorization itself sends it.
        let req = Request::builder()
            .uri("/apis")
            .header("x-basera-token", token.as_str())
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            remote.clone().oneshot(req).await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(
            send(&remote, "GET", "/apis", Some("bsr_x_y"), None).await.0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            send(&remote, "GET", "/apis", Some(&token), None).await.0,
            StatusCode::OK
        );

        // acme's agent is invisible to beta's token, and beta's lands in beta.
        let agent = |n: &str| serde_json::json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": n}, "spec": {"class": "c"}});
        assert!(
            send(
                &local,
                "PUT",
                "/apis/basera.dev/v1alpha1/agents/a1",
                None,
                Some(agent("a1"))
            )
            .await
            .0
            .is_success()
        );
        assert_eq!(
            send(
                &remote,
                "GET",
                "/apis/basera.dev/v1alpha1/agents/a1",
                Some(&token),
                None
            )
            .await
            .0,
            StatusCode::NOT_FOUND
        );
        let (code, b1) = send(
            &remote,
            "PUT",
            "/apis/basera.dev/v1alpha1/agents/b1",
            Some(&token),
            Some(agent("b1")),
        )
        .await;
        assert!(code.is_success(), "{b1}");
        assert_eq!(b1["metadata"]["tenant"], "beta");
        // A tenant token can't manage tokens.
        assert_eq!(
            send(&remote, "GET", "/tokens", Some(&token), None).await.0,
            StatusCode::FORBIDDEN
        );

        let id = made["id"].as_str().unwrap();
        assert_eq!(
            send(&local, "DELETE", &format!("/tokens/{id}"), None, None)
                .await
                .0,
            StatusCode::OK
        );
        assert_eq!(
            send(&remote, "GET", "/apis", Some(&token), None).await.0,
            StatusCode::UNAUTHORIZED,
            "revoked"
        );
    }
}

fn tenant_user(tenant: &str) -> Principal {
    Principal {
        name: "token:user".into(),
        tenant: Some(TenantId::new(tenant).unwrap()),
        platform_admin: false,
        cluster: false,
    }
}

#[tokio::test]
async fn env_values_are_hidden_from_tenants_and_kept_on_rewrite() {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let user = app_with(store.clone(), tenant_user("acme"));
    let admin = app_with(store.clone(), owner("acme"));
    let spec = json!({"class": "py", "env": [{"name": "TOKEN", "value": "s3cret"}]});
    let (code, put) = call(
        &user,
        "PUT",
        &format!("{AGENTS}/r1"),
        Some(agent("r1", spec)),
    )
    .await;
    assert_eq!(code, StatusCode::CREATED, "{put}");
    assert_eq!(put["spec"]["env"], json!([{"name": "TOKEN"}]));
    let (_, got) = call(&user, "GET", &format!("{AGENTS}/r1"), None).await;
    assert_eq!(got["spec"]["env"], json!([{"name": "TOKEN"}]));
    let (_, list) = call(&user, "GET", AGENTS, None).await;
    assert_eq!(list["items"][0]["spec"]["env"], json!([{"name": "TOKEN"}]));
    // Writing back what a read returned keeps the stored value.
    let mut back = got.clone();
    back["spec"]["state"] = json!("Suspended");
    back["metadata"]
        .as_object_mut()
        .unwrap()
        .remove("resourceVersion");
    let (code, _) = call(&user, "PUT", &format!("{AGENTS}/r1"), Some(back)).await;
    assert_eq!(code, StatusCode::OK);
    let (_, full) = call(&admin, "GET", &format!("{AGENTS}/r1"), None).await;
    assert_eq!(full["spec"]["env"][0]["value"], "s3cret");
    assert_eq!(full["spec"]["state"], "Suspended");
}

#[tokio::test]
async fn env_needs_valid_unique_names_and_a_value() {
    let (app, _) = app();
    for (env, why) in [
        (json!([{"name": "1BAD", "value": "x"}]), "name"),
        (
            json!([{"name": "A", "value": "1"}, {"name": "A", "value": "2"}]),
            "twice",
        ),
        (json!([{"name": "NEW"}]), "value"),
    ] {
        let (code, body) = call(
            &app,
            "PUT",
            &format!("{AGENTS}/r2"),
            Some(agent("r2", json!({"class": "py", "env": env}))),
        )
        .await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{why}: {body}");
    }
}

#[tokio::test]
async fn registry_passwords_are_hidden_and_kept() {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let user = app_with(store.clone(), tenant_user("acme"));
    let admin = app_with(store.clone(), owner("acme"));
    let uri = "/apis/basera.dev/v1alpha1/registrycredentials/private";
    let cred = |spec: Value| {
        json!({"apiVersion": "basera.dev/v1alpha1", "kind": "RegistryCredential",
               "metadata": {"name": "private"}, "spec": spec})
    };
    let (code, put) = call(
        &user,
        "PUT",
        uri,
        Some(cred(
            json!({"registry": "r.example", "username": "u", "password": "p"}),
        )),
    )
    .await;
    assert_eq!(code, StatusCode::CREATED, "{put}");
    assert!(put["spec"].get("password").is_none());
    let (code, _) = call(
        &user,
        "PUT",
        uri,
        Some(cred(json!({"registry": "r.example", "username": "u2"}))),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let (_, full) = call(&admin, "GET", uri, None).await;
    assert_eq!(full["spec"]["password"], "p");
    assert_eq!(full["spec"]["username"], "u2");
}
