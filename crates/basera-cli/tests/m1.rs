#![cfg(unix)]
// Integration-test helpers live outside #[test] fns, where clippy does not apply its test allowances.
#![allow(clippy::unwrap_used)]
//! End to end: a real daemon app on a temporary socket, driven by the `basera` binary.

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

struct Daemon {
    dir: tempfile::TempDir,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Daemon {
    fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut config = baserad::config::Config::default();
        config.daemon.state_dir = dir.path().join("state");
        config.daemon.socket = dir.path().join("run/basera.sock");
        config.host.owner_tenant = Some(basera_core::TenantId::new("me").unwrap());
        let socket = config.daemon.socket.clone();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async move {
                let app = baserad::server::app(&config).unwrap();
                baserad::server::serve_unix(&config.daemon.socket, app, async move {
                    let _ = rx.await;
                })
                .await
                .unwrap();
            });
        });
        for _ in 0..1000 {
            if socket.exists() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        Daemon {
            dir,
            stop: Some(tx),
            thread: Some(thread),
        }
    }

    fn socket(&self) -> PathBuf {
        self.dir.path().join("run/basera.sock")
    }

    fn basera(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_basera"))
            .arg("--socket")
            .arg(self.socket())
            .args(args)
            .output()
            .unwrap()
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.basera(args);
        assert!(
            out.status.success(),
            "basera {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    fn write(&self, name: &str, yaml: &str) -> PathBuf {
        let p = self.dir.path().join(name);
        std::fs::write(&p, yaml).unwrap();
        p
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn s(p: &Path) -> &str {
    p.to_str().unwrap()
}

const FILE: &str = r#"
apiVersion: basera.dev/v1alpha1
kind: ResourceDefinition
metadata:
  name: notebooks.example.com
spec:
  group: example.com
  kind: Notebook
  plural: notebooks
  scope: Tenant
  versions:
    - name: v1
      schema:
        type: object
        required: [image]
        properties:
          image: {type: string}
---
apiVersion: example.com/v1
kind: Notebook
metadata:
  name: n1
spec:
  image: jupyter/base
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata:
  name: researcher
  labels: {team: search}
spec:
  class: python-dev
  policy:
    net:
      - {proto: tcp, port: 443, host: api.github.com}
"#;

#[test]
fn apply_get_events_delete() {
    let d = Daemon::start();
    let f = d.write("all.yaml", FILE);
    let out = d.ok(&["apply", "-f", s(&f)]);
    assert_eq!(
        out.lines().collect::<Vec<_>>(),
        [
            "resourcedefinition/notebooks.example.com created",
            "notebook/n1 created",
            "agent/researcher created"
        ]
    );
    assert!(
        d.ok(&["apply", "-f", s(&f)])
            .contains("agent/researcher applied")
    );

    let table = d.ok(&["get", "agents"]);
    assert!(
        table
            .lines()
            .any(|l| l.starts_with("researcher") && l.contains("Created")),
        "{table}"
    );
    let json: serde_json::Value =
        serde_json::from_str(&d.ok(&["get", "agent", "researcher", "-o", "json"])).unwrap();
    assert_eq!(json["metadata"]["tenant"], "me");
    assert_eq!(json["metadata"]["labels"]["team"], "search");
    assert!(
        d.ok(&["get", "notebooks.example.com", "-o", "yaml"])
            .contains("image: jupyter/base")
    );
    assert!(d.ok(&["api-resources"]).contains("notebooks"));

    let bad = d.write(
        "bad.yaml",
        "apiVersion: example.com/v1\nkind: Notebook\nmetadata: {name: n2}\nspec: {gpus: 2}\n",
    );
    let out = d.basera(&["apply", "-f", s(&bad)]);
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("validation_failed") && err.contains("image"),
        "{err}"
    );

    let ev = d.ok(&["events", "researcher"]);
    assert!(
        ev.lines()
            .nth(1)
            .is_some_and(|l| l.contains("applied") && l.contains("phase=Created")),
        "{ev}"
    );

    assert!(
        d.ok(&["delete", "agent", "researcher"])
            .contains("agent/researcher deleted")
    );
    assert!(!d.basera(&["get", "agent", "researcher"]).status.success());
    assert!(
        !d.basera(&["delete", "resourcedefinition", "notebooks.example.com"])
            .status
            .success(),
        "in use"
    );
}

#[test]
fn events_follow_streams_new_entries() {
    let d = Daemon::start();
    let v1 = d.write(
        "v1.yaml",
        "apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: r}\nspec: {class: a}\n",
    );
    let v2 = d.write(
        "v2.yaml",
        "apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: r}\nspec: {class: b}\n",
    );
    d.ok(&["apply", "-f", s(&v1)]);

    let mut child = Command::new(env!("CARGO_BIN_EXE_basera"))
        .arg("--socket")
        .arg(d.socket())
        .args(["events", "r", "--follow"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let header = lines.next().unwrap().unwrap();
    assert!(header.contains("SEQ"));
    assert!(
        lines.next().unwrap().unwrap().contains("applied"),
        "history first"
    );

    d.ok(&["apply", "-f", s(&v2)]);
    let live = lines.next().unwrap().unwrap();
    assert!(
        live.trim_start().starts_with('2') && live.contains("applied"),
        "{live}"
    );
    child.kill().unwrap();
    let _ = child.wait();
}

#[test]
fn clear_error_when_daemon_is_down() {
    let out = Command::new(env!("CARGO_BIN_EXE_basera"))
        .args(["--socket", "/nonexistent/basera.sock", "get", "agents"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("is it running?"));
}
