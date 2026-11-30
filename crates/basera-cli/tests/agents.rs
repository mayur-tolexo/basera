#![cfg(unix)]
// Integration-test helpers live outside #[test] fns, where clippy does not apply its test allowances.
#![allow(clippy::unwrap_used)]
//! The agent commands (`ls`, `status`, `suspend`, `resume`, `rm`, `run`) against a real daemon
//! app on a temporary socket, driven by the `basera` binary.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

struct Daemon {
    dir: tempfile::TempDir,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

/// `basera-exec`, built next to the `basera` binary by a workspace build.
fn exec_helper() -> Option<PathBuf> {
    let p = Path::new(env!("CARGO_BIN_EXE_basera"))
        .parent()?
        .join("basera-exec");
    p.exists().then_some(p)
}

impl Daemon {
    fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut config = baserad::config::Config::default();
        config.daemon.state_dir = dir.path().join("state");
        config.daemon.socket = dir.path().join("run/basera.sock");
        config.host.owner_tenant = Some(basera_core::TenantId::new("me").unwrap());
        config.light.allow_without_cgroup = true;
        // Containers that run tests as root (CI's privileged jobs) still get Light sandboxes.
        config.light.allow_root = true;
        config.light.exec_path = exec_helper();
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

    fn basera(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_basera"))
            .arg("--socket")
            .arg(self.dir.path().join("run/basera.sock"))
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

    fn write(&self, name: &str, body: &str) -> PathBuf {
        let p = self.dir.path().join(name);
        std::fs::write(&p, body).unwrap();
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

#[test]
fn ls_status_suspend_rm() {
    let d = Daemon::start();
    assert!(d.ok(&["ls"]).contains("no agents yet"));
    d.ok(&["new", "a1"]);
    d.ok(&["new", "a2"]);

    let table = d.ok(&["ls"]);
    let rows: Vec<&str> = table.lines().collect();
    assert!(
        rows[0].starts_with("NAME") && rows[0].contains("PHASE"),
        "{table}"
    );
    assert!(
        rows.iter()
            .any(|r| r.starts_with("a1 ") && r.contains("Created") && r.contains("default")),
        "{table}"
    );
    let json: serde_json::Value = serde_json::from_str(&d.ok(&["agents", "-o", "json"])).unwrap();
    assert_eq!(json.as_array().unwrap().len(), 2);

    let st = d.ok(&["status", "a1"]);
    assert!(st.contains("Phase:") && st.contains("Created"), "{st}");
    assert!(st.contains("Class:") && st.contains("default"), "{st}");
    assert!(st.contains("Recent events"), "{st}");
    let yaml = d.ok(&["status", "a1", "-o", "yaml"]);
    assert!(yaml.contains("kind: Agent"), "{yaml}");

    assert!(d.ok(&["suspend", "a1"]).contains("not running"));
    let a1: serde_json::Value =
        serde_json::from_str(&d.ok(&["get", "agent", "a1", "-o", "json"])).unwrap();
    assert_eq!(a1["spec"]["state"], "Suspended");
    assert_eq!(
        a1["spec"]["class"], "default",
        "the rest of the spec is kept"
    );
    // A suspended agent refuses calls until it is resumed.
    let refused = d.basera(&["exec", "a1", "--", "true"]);
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("suspended"));

    let out = d.ok(&["rm", "a1", "a2"]);
    assert!(
        out.contains("agent/a1 deleted") && out.contains("agent/a2 deleted"),
        "{out}"
    );
    assert!(d.ok(&["ls"]).contains("no agents yet"));
    let missing = d.basera(&["rm", "nope"]);
    assert!(!missing.status.success());
}

#[test]
fn run_refuses_unknown_extensions_before_touching_the_agent() {
    let d = Daemon::start();
    let f = d.write("data.xyz", "x");
    let out = d.basera(&["run", "demo", f.to_str().unwrap()]);
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--with") && err.contains(".py"), "{err}");
    assert!(
        d.ok(&["ls"]).contains("no agents yet"),
        "no agent was created"
    );
}

/// Light sandboxes need Linux and the `basera-exec` helper from a workspace build.
fn sandboxes(d: &Daemon) -> bool {
    if !cfg!(target_os = "linux") || exec_helper().is_none() {
        eprintln!("skipping: needs Linux and a built basera-exec");
        return false;
    }
    let probe = d.basera(&["exec", "probe", "--", "true"]);
    if !probe.status.success() {
        eprintln!(
            "skipping: this host cannot start Light sandboxes: {}",
            String::from_utf8_lossy(&probe.stderr)
        );
        return false;
    }
    true
}

#[test]
fn run_and_resume() {
    let d = Daemon::start();
    if !sandboxes(&d) {
        return;
    }
    let py = d.write(
        "args.py",
        "import sys\nprint('args', sys.argv[1:])\nsys.exit(3)\n",
    );
    let out = d.basera(&["run", "demo", py.to_str().unwrap(), "--", "a", "b"]);
    assert_eq!(out.status.code(), Some(3), "exit code propagates");
    assert!(String::from_utf8_lossy(&out.stdout).contains("args ['a', 'b']"));

    let sh = d.write("hi.sh", "echo \"hi $1 from $(basename \"$0\")\"\n");
    assert!(
        d.ok(&["run", "demo", sh.to_str().unwrap(), "--", "there"])
            .contains("hi there from hi.sh")
    );

    let any = d.write("tool", "print('via --with')\n");
    assert!(
        d.ok(&["run", "demo", any.to_str().unwrap(), "--with", "python3"])
            .contains("via --with")
    );

    let susp = d.ok(&["suspend", "demo"]);
    assert!(susp.contains("suspended in"), "{susp}");
    let res = d.ok(&["resume", "demo"]);
    assert!(res.contains("resumed in"), "{res}");
    assert!(d.ok(&["status", "demo"]).contains("Running"));
    assert!(
        d.ok(&["exec", "demo", "--", "cat", "hi.sh"])
            .contains("echo"),
        "files kept"
    );
}
