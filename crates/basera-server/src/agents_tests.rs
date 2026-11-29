//! Agent lifecycle and tools against a fake runtime, so they run on every OS. The real Light
//! tier is exercised by crates/basera-exec/tests/light.rs.

use crate::agents::{AgentManager, AgentsConfig};
use crate::{Principal, routes_with_agents};
use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use basera_core::{Checkpoint, Isolation, TenantId, Tier};
use basera_platform::*;
use basera_store::Store;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tower::ServiceExt;

#[derive(Default)]
struct Fake {
    isolation: Option<Isolation>,
    no_exec: bool,
    can_freeze: bool,
    created: Mutex<Vec<String>>,
    stopped: Mutex<Vec<String>>,
    frozen: Mutex<Vec<String>>,
}

#[async_trait]
impl Isolator for Fake {
    fn capabilities(&self) -> RuntimeCapabilities {
        RuntimeCapabilities {
            tier: Tier::Light,
            isolation: self.isolation.unwrap_or(Isolation::TenantBoundary),
            exec: !self.no_exec,
            processes: !self.no_exec,
            interpreter: true,
            egress: false,
            freeze: self.can_freeze,
            checkpoint: Checkpoint::FilesystemOnly,
            unavailable: None,
        }
    }
    async fn create(
        &self,
        agent: &AgentRef,
        workspace: &std::path::Path,
        _: &SandboxSpec,
    ) -> Result<WorkerId, PlatformError> {
        assert!(workspace.is_dir());
        self.created.lock().unwrap().push(agent.name.to_string());
        Ok(WorkerId(agent.uid.clone()))
    }
    async fn exec(
        &self,
        _: &WorkerId,
        spec: &ExecSpec,
        limits: ExecLimits,
        io: ExecIo,
    ) -> Result<ExecOutput, PlatformError> {
        let ExecIo { sink, mut signals } = io;
        match spec.program.as_str() {
            "echo" => {
                let line = format!("{}\n", spec.args.join(" "));
                if let Some(s) = &sink {
                    for part in line.as_bytes().chunks(3) {
                        let _ = s.send(Chunk::Stdout(part.to_vec())).await;
                    }
                }
                Ok(ExecOutput {
                    stdout: line,
                    ..Default::default()
                })
            }
            "serve" => {
                if let Some(s) = &sink {
                    let _ = s.send(Chunk::Stdout(b"listening\n".to_vec())).await;
                }
                tokio::select! {
                    _ = async { match signals.as_mut() { Some(r) => { r.recv().await; } None => std::future::pending().await } } => Ok(ExecOutput { exit_code: 143, ..Default::default() }),
                    _ = tokio::time::sleep(limits.timeout) => Ok(ExecOutput { timed_out: true, ..Default::default() }),
                }
            }
            "forbidden" => Ok(ExecOutput {
                exit_code: 125,
                setup_failure: Some(SetupFailure {
                    stage: "execve".into(),
                    errno: 13,
                    message: "Permission denied".into(),
                }),
                ..Default::default()
            }),
            other => Ok(ExecOutput {
                exit_code: 127,
                setup_failure: Some(SetupFailure {
                    stage: "execve".into(),
                    errno: 2,
                    message: format!("{other}: not found"),
                }),
                ..Default::default()
            }),
        }
    }
    async fn interpreter_run(
        &self,
        _: &WorkerId,
        ctx: &str,
        code: &str,
        _: Duration,
    ) -> Result<InterpreterOutput, PlatformError> {
        Ok(InterpreterOutput {
            stdout: format!("{ctx}:{code}\n"),
            ..Default::default()
        })
    }
    async fn stop(&self, w: &WorkerId) -> Result<(), PlatformError> {
        self.stopped.lock().unwrap().push(w.0.clone());
        Ok(())
    }
    async fn stats(&self, _: &WorkerId) -> Result<SandboxStats, PlatformError> {
        Ok(SandboxStats::default())
    }
    async fn freeze(&self, w: &WorkerId) -> Result<(), PlatformError> {
        self.frozen.lock().unwrap().push(w.0.clone());
        Ok(())
    }
    async fn thaw(&self, w: &WorkerId) -> Result<(), PlatformError> {
        self.frozen.lock().unwrap().retain(|x| x != &w.0);
        Ok(())
    }
}

struct Env {
    app: Router,
    fake: Arc<Fake>,
    store: Arc<Store>,
    state: tempfile::TempDir,
}

fn owner(t: &str) -> Principal {
    Principal {
        name: "local:test".into(),
        tenant: Some(TenantId::new(t).unwrap()),
        platform_admin: true,
    }
}

async fn env_with(fake: Fake, principal: Principal, idle: Duration) -> Env {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let state = tempfile::tempdir().unwrap();
    let fake = Arc::new(fake);
    let mut runtimes: HashMap<String, Arc<dyn Isolator>> = HashMap::new();
    runtimes.insert("fake".into(), fake.clone());
    let mgr = AgentManager::new(
        store.clone(),
        AgentsConfig {
            state_dir: state.path().to_path_buf(),
            owner_tenant: Some(TenantId::new("me").unwrap()),
            runtimes,
            reap_every: Duration::from_millis(50),
            default_idle: idle,
            default_suspend_after: Duration::from_secs(3600),
        },
    );
    mgr.run_background();
    let app = routes_with_agents(store.clone(), principal, Some(mgr)).unwrap();
    let e = Env {
        app,
        fake,
        store,
        state,
    };
    put(&e, "/apis/basera.dev/v1alpha1/runtimeclasses/fake", json!({"apiVersion": "basera.dev/v1alpha1", "kind": "RuntimeClass", "metadata": {"name": "fake"}, "spec": {"driver": "fake"}})).await;
    put(&e, "/apis/basera.dev/v1alpha1/agentclasses/default", json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass", "metadata": {"name": "default"}, "spec": {"runtimeClass": "fake"}})).await;
    e
}

async fn env() -> Env {
    env_with(Fake::default(), owner("me"), Duration::from_secs(600)).await
}

async fn call(e: &Env, method: &str, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(
            body.map(|b| Body::from(b.to_string()))
                .unwrap_or_else(Body::empty),
        )
        .unwrap();
    let resp = e.app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn put(e: &Env, uri: &str, body: Value) -> (StatusCode, Value) {
    call(e, "PUT", uri, Some(body)).await
}

const A: &str = "/apis/basera.dev/v1alpha1/agents";

async fn agent(e: &Env, name: &str, spec: Value) {
    let (code, body) = put(e, &format!("{A}/{name}"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": name}, "spec": spec})).await;
    assert!(code.is_success(), "{body}");
}

async fn tool(e: &Env, name: &str, tool: &str, input: Value) -> (StatusCode, Value) {
    call(e, "POST", &format!("{A}/{name}/tools/{tool}"), Some(input)).await
}

async fn phase(e: &Env, name: &str) -> String {
    call(e, "GET", &format!("{A}/{name}"), None).await.1["status"]["phase"]
        .as_str()
        .unwrap_or("")
        .to_string()
}

async fn journal_types(e: &Env, name: &str) -> Vec<String> {
    let (_, evs) = call(e, "GET", &format!("{A}/{name}/events?limit=1000"), None).await;
    evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["type"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn first_tool_call_starts_the_agent_and_is_journalled() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    assert_eq!(phase(&e, "a").await, "Created");
    let (code, out) = tool(
        &e,
        "a",
        "exec",
        json!({"program": "echo", "args": ["hi", "there"]}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{out}");
    assert_eq!(
        out,
        json!({"stdout": "hi there\n", "stderr": "", "exit_code": 0, "truncated": false})
    );
    assert_eq!(phase(&e, "a").await, "Running");
    assert_eq!(e.fake.created.lock().unwrap().as_slice(), ["a"]);
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(e.fake.created.lock().unwrap().len(), 1, "started once");
    let types = journal_types(&e, "a").await;
    assert!(
        types.ends_with(&["tool_call".into(), "tool_result".into()]),
        "{types:?}"
    );
}

#[tokio::test]
async fn class_and_runtime_must_exist() {
    let e = env().await;
    agent(&e, "a", json!({"class": "nope"})).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");
    let (code, _) = tool(&e, "ghost", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    agent(&e, "b", json!({"class": "default"})).await;
    let (code, _) = tool(&e, "b", "no_such_tool", json!({})).await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    let (code, out) = tool(&e, "b", "exec", json!({"program": "echo", "bogus": 1})).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{out}");
}

#[tokio::test]
async fn access_control_runtimes_serve_only_the_owner() {
    let fake = Fake {
        isolation: Some(Isolation::AccessControl),
        ..Default::default()
    };
    let e = env_with(fake, owner("visitor"), Duration::from_secs(600)).await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("single_tenant_runtime")),
        "{out}"
    );
    assert!(e.fake.created.lock().unwrap().is_empty());
}

#[tokio::test]
async fn idle_agents_park_and_wake_on_the_next_call() {
    let e = env_with(Fake::default(), owner("me"), Duration::from_millis(200)).await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    for _ in 0..40 {
        if phase(&e, "a").await == "Suspended" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(phase(&e, "a").await, "Suspended");
    assert_eq!(e.fake.stopped.lock().unwrap().len(), 1);
    let (code, _) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(phase(&e, "a").await, "Running");
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let phases: Vec<_> = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|x| x["type"] == "status")
        .map(|x| {
            x["payload"]["status"]["phase"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(
        phases,
        ["Running", "Suspending", "Suspended", "Resuming", "Running"]
    );
}

#[tokio::test]
async fn owner_suspend_refuses_calls_and_parks_a_running_agent() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    agent(&e, "a", json!({"class": "default", "state": "Suspended"})).await;
    for _ in 0..40 {
        if phase(&e, "a").await == "Suspended" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(phase(&e, "a").await, "Suspended");
    let (code, out) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::CONFLICT, Some("agent_suspended"))
    );
}

#[tokio::test]
async fn deleting_an_agent_scrubs_its_workspace() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(
        &e,
        "a",
        "fs_write",
        json!({"path": "notes.txt", "content": "secret"}),
    )
    .await;
    let uid = call(&e, "GET", &format!("{A}/a"), None).await.1["metadata"]["uid"]
        .as_str()
        .unwrap()
        .to_string();
    let ws = e.state.path().join("workspaces/me").join(&uid);
    assert!(ws.join("notes.txt").exists());
    call(&e, "DELETE", &format!("{A}/a"), None).await;
    for _ in 0..40 {
        if !ws.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(!ws.exists(), "workspace removed");
    agent(&e, "a", json!({"class": "default"})).await;
    let (_, out) = tool(&e, "a", "fs_exists", json!({"path": "notes.txt"})).await;
    assert_eq!(out["exists"], false, "a recreated agent starts empty");
}

#[tokio::test]
async fn file_tools_respect_the_tenant_policy() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, out) = tool(
        &e,
        "a",
        "fs_write",
        json!({"path": "src/main.py", "content": "print(1)\n"}),
    )
    .await;
    assert_eq!(
        (code, out["bytes_written"].as_i64()),
        (StatusCode::OK, Some(9)),
        "{out}"
    );
    assert_eq!(
        tool(
            &e,
            "a",
            "fs_read",
            json!({"path": "/workspace/src/main.py"})
        )
        .await
        .1["content"],
        "print(1)\n"
    );
    let (_, l) = tool(&e, "a", "fs_list", json!({"recursive": true})).await;
    let paths: Vec<_> = l["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["path"].as_str().unwrap())
        .collect();
    assert_eq!(paths, ["src", "src/main.py"]);
    assert_eq!(
        tool(
            &e,
            "a",
            "fs_move",
            json!({"source": "src/main.py", "destination": "app.py"})
        )
        .await
        .1["entry"]["path"],
        "app.py"
    );
    assert_eq!(
        tool(&e, "a", "fs_stat", json!({"path": "app.py"})).await.1["entry"]["type"],
        "file"
    );
    assert_eq!(
        tool(&e, "a", "fs_read", json!({"path": "../../etc/passwd"}))
            .await
            .0,
        StatusCode::FORBIDDEN
    );

    put(&e, "/apis/basera.dev/v1alpha1/policies/default", json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Policy", "metadata": {"name": "default"}, "spec": {"fs": [{"path": "/workspace", "access": ["read"]}]}})).await;
    agent(&e, "b", json!({"class": "default"})).await;
    let (code, out) = tool(&e, "b", "fs_write", json!({"path": "x", "content": "y"})).await;
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("policy_denied")),
        "{out}"
    );
    assert!(
        out["message"].as_str().unwrap().contains("tenant"),
        "names the layer: {out}"
    );
    assert!(
        journal_types(&e, "b")
            .await
            .contains(&"policy_denied".to_string())
    );
}

#[tokio::test]
async fn background_processes_log_and_die_on_request() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, p) = tool(
        &e,
        "a",
        "process_start",
        json!({"program": "serve", "args": ["--port", "8080"]}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{p}");
    let id = p["process_id"].as_str().unwrap().to_string();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (_, list) = tool(&e, "a", "process_list", json!({})).await;
    assert_eq!(list["processes"][0]["state"], "running");
    let (_, logs) = tool(&e, "a", "process_logs", json!({"process_id": id})).await;
    assert_eq!(logs["entries"][0]["data"], "listening\n");
    let (_, again) = tool(
        &e,
        "a",
        "process_logs",
        json!({"process_id": id, "cursor": logs["cursor"]}),
    )
    .await;
    assert!(
        again["entries"].as_array().unwrap().is_empty(),
        "the cursor skips what was read"
    );
    assert_eq!(
        tool(&e, "a", "process_kill", json!({"process_id": id}))
            .await
            .1["signalled"],
        true
    );
    let (_, done) = tool(
        &e,
        "a",
        "process_get",
        json!({"process_id": id, "wait": true}),
    )
    .await;
    assert_eq!(done["state"], "killed", "{done}");
    assert!(
        journal_types(&e, "a")
            .await
            .contains(&"process_exit".to_string())
    );
}

#[tokio::test]
async fn exec_failures_are_classified() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (code, out) = tool(&e, "a", "exec", json!({"program": "forbidden"})).await;
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("policy_denied"))
    );
    let (code, out) = tool(&e, "a", "exec", json!({"program": "missing"})).await;
    assert_eq!(
        (code, out["code"].as_str()),
        (StatusCode::NOT_FOUND, Some("exec_failed"))
    );
    assert!(
        journal_types(&e, "a")
            .await
            .contains(&"policy_denied".to_string())
    );
}

#[tokio::test]
async fn interpreter_contexts_and_generation() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (_, out) = tool(&e, "a", "interpreter_run", json!({"code": "1+1"})).await;
    assert_eq!(
        (
            out["stdout"].as_str(),
            out["end_reason"].as_str(),
            out["generation"].as_str()
        ),
        (Some("default:1+1\n"), Some("completed"), Some("1"))
    );
    let (_, out) = tool(
        &e,
        "a",
        "interpreter_run",
        json!({"code": "x", "context_id": "ml"}),
    )
    .await;
    assert_eq!(out["stdout"], "ml:x\n");
}

#[tokio::test]
async fn tool_list_follows_runtime_capabilities() {
    let e = env_with(
        Fake {
            no_exec: true,
            ..Default::default()
        },
        owner("me"),
        Duration::from_secs(600),
    )
    .await;
    agent(&e, "a", json!({"class": "default"})).await;
    let (_, out) = call(&e, "GET", &format!("{A}/a/tools"), None).await;
    let names: Vec<_> = out["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert!(
        names.contains(&"fs_read") && names.contains(&"interpreter_run"),
        "{names:?}"
    );
    assert!(
        !names.contains(&"exec") && !names.contains(&"process_start"),
        "{names:?}"
    );
    let (code, _) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::NOT_IMPLEMENTED);
}

#[tokio::test]
async fn exec_streams_output_then_the_result() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    let req = Request::post(format!("{A}/a/tools/exec?stream=true"))
        .body(Body::from(
            json!({"program": "echo", "args": ["streaming", "works"]}).to_string(),
        ))
        .unwrap();
    let resp = e.app.clone().oneshot(req).await.unwrap();
    let text = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    let msgs: Vec<Value> = text
        .lines()
        .filter_map(|l| l.strip_prefix("data:"))
        .map(|d| serde_json::from_str(d.trim()).unwrap())
        .collect();
    let streamed: String = msgs
        .iter()
        .filter(|m| m["type"] == "stdout")
        .map(|m| m["data"].as_str().unwrap())
        .collect();
    assert_eq!(streamed, "streaming works\n");
    assert!(msgs.len() > 2, "arrived in pieces");
    assert_eq!(msgs.last().unwrap()["type"], "result");
    assert_eq!(msgs.last().unwrap()["output"]["exit_code"], 0);
}

#[tokio::test]
async fn restart_marks_running_agents_suspended() {
    let e = env().await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(phase(&e, "a").await, "Running");
    let mut runtimes: HashMap<String, Arc<dyn Isolator>> = HashMap::new();
    runtimes.insert("fake".into(), Arc::new(Fake::default()));
    let fresh = AgentManager::new(
        e.store.clone(),
        AgentsConfig {
            state_dir: e.state.path().into(),
            owner_tenant: None,
            runtimes,
            reap_every: Duration::from_secs(60),
            default_idle: Duration::from_secs(60),
            default_suspend_after: Duration::from_secs(3600),
        },
    );
    fresh.recover().await;
    assert_eq!(phase(&e, "a").await, "Suspended");
}

async fn wait_phase(e: &Env, name: &str, want: &str) {
    for _ in 0..80 {
        if phase(e, name).await == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(phase(e, name).await, want);
}

#[tokio::test]
async fn idle_agents_freeze_then_thaw_without_a_new_sandbox() {
    let fake = Fake {
        can_freeze: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_millis(150)).await;
    agent(&e, "a", json!({"class": "default", "suspendAfter": "1h"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    wait_phase(&e, "a", "Frozen").await;
    assert_eq!(e.fake.frozen.lock().unwrap().len(), 1);
    assert!(
        e.fake.stopped.lock().unwrap().is_empty(),
        "frozen, not stopped"
    );
    let (code, _) = tool(&e, "a", "exec", json!({"program": "echo"})).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(phase(&e, "a").await, "Running");
    assert!(e.fake.frozen.lock().unwrap().is_empty(), "thawed");
    assert_eq!(
        e.fake.created.lock().unwrap().len(),
        1,
        "the same sandbox, not a new one"
    );
}

#[tokio::test]
async fn frozen_agents_are_suspended_after_suspend_after() {
    let fake = Fake {
        can_freeze: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_millis(100)).await;
    agent(&e, "a", json!({"class": "default", "suspendAfter": "1"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    wait_phase(&e, "a", "Frozen").await;
    for _ in 0..120 {
        if phase(&e, "a").await == "Suspended" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(phase(&e, "a").await, "Suspended");
    assert_eq!(e.fake.stopped.lock().unwrap().len(), 1);
    let (_, evs) = call(&e, "GET", &format!("{A}/a/events?limit=1000"), None).await;
    let phases: Vec<_> = evs["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|x| x["type"] == "status")
        .map(|x| {
            x["payload"]["status"]["phase"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(phases, ["Running", "Frozen", "Suspending", "Suspended"]);
}

#[tokio::test]
async fn restart_marks_frozen_agents_suspended() {
    let fake = Fake {
        can_freeze: true,
        ..Default::default()
    };
    let e = env_with(fake, owner("me"), Duration::from_millis(100)).await;
    agent(&e, "a", json!({"class": "default"})).await;
    tool(&e, "a", "exec", json!({"program": "echo"})).await;
    wait_phase(&e, "a", "Frozen").await;
    let mut runtimes: HashMap<String, Arc<dyn Isolator>> = HashMap::new();
    runtimes.insert("fake".into(), Arc::new(Fake::default()));
    let fresh = AgentManager::new(
        e.store.clone(),
        AgentsConfig {
            state_dir: e.state.path().into(),
            owner_tenant: None,
            runtimes,
            reap_every: Duration::from_secs(60),
            default_idle: Duration::from_secs(60),
            default_suspend_after: Duration::from_secs(3600),
        },
    );
    fresh.recover().await;
    assert_eq!(phase(&e, "a").await, "Suspended");
}

#[tokio::test]
async fn quotas_cap_agents_and_running_sandboxes() {
    let e = env().await;
    let q = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Quota", "metadata": {"name": "default"}, "spec": {"maxAgents": 2, "maxRunning": 1}});
    let (code, body) = put(&e, "/apis/basera.dev/v1alpha1/quotas/default", q).await;
    assert!(code.is_success(), "{body}");
    agent(&e, "a", json!({"class": "default"})).await;
    agent(&e, "b", json!({"class": "default"})).await;
    let (code, body) = put(&e, &format!("{A}/c"), json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": "c"}, "spec": {"class": "default"}})).await;
    assert_eq!(
        (code, body["code"].as_str()),
        (StatusCode::TOO_MANY_REQUESTS, Some("quota_exceeded")),
        "{body}"
    );
    // Updating an existing agent is never blocked by the count.
    agent(&e, "a", json!({"class": "default", "idleTimeout": "5m"})).await;

    assert_eq!(
        tool(&e, "a", "exec", json!({"program": "echo"})).await.0,
        StatusCode::OK
    );
    let (code, body) = tool(&e, "b", "exec", json!({"program": "echo"})).await;
    assert_eq!(
        (code, body["code"].as_str()),
        (StatusCode::TOO_MANY_REQUESTS, Some("quota_exceeded")),
        "{body}"
    );
}

#[tokio::test]
async fn only_platform_admins_set_quotas() {
    let tenant_user = Principal {
        name: "token:dev".into(),
        tenant: Some(TenantId::new("me").unwrap()),
        platform_admin: false,
    };
    let e = env_with(Fake::default(), tenant_user, Duration::from_secs(600)).await;
    let q = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Quota", "metadata": {"name": "default"}, "spec": {"maxAgents": 1000}});
    let (code, body) = put(&e, "/apis/basera.dev/v1alpha1/quotas/default", q).await;
    assert_eq!(
        (code, body["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("forbidden")),
        "{body}"
    );
}
