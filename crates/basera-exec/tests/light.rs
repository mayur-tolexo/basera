#![cfg(target_os = "linux")]
// Integration-test helpers live outside #[test] fns, where clippy does not apply its test allowances.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
//! Real Light-tier sandboxes. Each test skips with a reason when the host lacks Landlock or
//! unprivileged user and network namespaces (for example a default Docker container).

use basera_core::{
    AgentName, FsAccess::*, FsRule, NetProto, NetRule, PolicyLayer, PolicyLayers, TenantId,
};
use basera_linux::light::{LightConfig, LightRuntime};
use basera_platform::{
    AgentRef, ExecLimits, ExecOutput, ExecSpec, Isolator, SandboxSpec, WatchChange, WatchEnd,
    WatchEvent, WorkerId,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod pipes;

/// One interpreter cell, as the daemon runs it, with nothing streamed.
async fn cell(
    rt: &impl Isolator,
    worker: &WorkerId,
    context: &str,
    code: &str,
    timeout: Duration,
) -> Result<basera_platform::InterpreterOutput, basera_platform::PlatformError> {
    let req = basera_platform::InterpreterRequest {
        env: Vec::new(),
        context: context.into(),
        code: code.into(),
        envs: vec![],
        timeout,
        wait: true,
    };
    rt.interpreter_run(worker, &req, None).await
}

fn runtime() -> Option<Arc<LightRuntime>> {
    runtime_with(false)
}

fn runtime_with(trace: bool) -> Option<Arc<LightRuntime>> {
    let mut cfg = LightConfig::new(PathBuf::from(env!("CARGO_BIN_EXE_basera-exec")));
    // These tests must not move the test process between cgroups; light_cgroup.rs covers limits.
    cfg.cgroups = false;
    cfg.allow_without_cgroup = true;
    // These tests also run as root in a privileged container, on purpose.
    cfg.allow_root = true;
    cfg.trace = trace;
    let rt = LightRuntime::new(cfg);
    match rt.capabilities().unavailable {
        Some(why) => {
            eprintln!("SKIP: Light tier unavailable on this host: {why}");
            None
        }
        None => Some(Arc::new(rt)),
    }
}

fn rule(path: &str, access: &[basera_core::FsAccess]) -> FsRule {
    FsRule {
        path: path.into(),
        access: access.to_vec(),
    }
}

fn system_only() -> Vec<FsRule> {
    vec![
        rule("/usr", &[Read, Execute]),
        rule("/bin", &[Read, Execute]),
        rule("/lib", &[Read, Execute]),
        rule("/lib64", &[Read, Execute]),
        rule("/dev", &[Read, Write]),
        rule("/proc", &[Read]),
        rule("/tmp", &[Read, Write]),
    ]
}

struct Agent {
    rt: Arc<LightRuntime>,
    id: WorkerId,
    workspace: tempfile::TempDir,
    _run: tempfile::TempDir,
}

impl Agent {
    async fn start(
        rt: &Arc<LightRuntime>,
        name: &str,
        tenant: Option<Vec<FsRule>>,
        agent: Option<Vec<FsRule>>,
        net: Option<Vec<NetRule>>,
    ) -> Agent {
        let workspace = tempfile::tempdir().unwrap();
        let layers = basera_policy::validate(&PolicyLayers {
            platform: basera_policy::platform_default(),
            tenant: PolicyLayer {
                fs: tenant,
                net: net.clone(),
            },
            agent: PolicyLayer {
                fs: agent,
                net: None,
            },
        })
        .unwrap();
        let min_abi = if net.is_some() { 4 } else { 1 };
        let agent_ref = AgentRef {
            tenant: TenantId::new("me").unwrap(),
            name: AgentName::new(name).unwrap(),
            uid: format!("{name}-{}", std::process::id()),
        };
        let run = tempfile::tempdir().unwrap();
        let spec = SandboxSpec {
            layers,
            resources: Default::default(),
            min_landlock_abi: min_abi,
            egress_socket: None,
            transparent: None,
            ports_socket: Some(run.path().join("ports.sock")),
            image: None,
            root: false,
            background: false,
            accelerators: Default::default(),
            display: None,
            hostname: None,
        };
        let id = rt
            .create(&agent_ref, workspace.path(), &spec)
            .await
            .expect("create");
        Agent {
            rt: rt.clone(),
            id,
            workspace,
            _run: run,
        }
    }

    async fn sh(&self, script: &str) -> ExecOutput {
        self.run("sh", &["-c", script], ExecLimits::default()).await
    }

    async fn run(&self, program: &str, args: &[&str], limits: ExecLimits) -> ExecOutput {
        let spec = ExecSpec {
            program: program.into(),
            args: args.iter().map(|s| s.to_string()).collect(),
            env: vec![],
            cwd: None,
            stdin: None,
        };
        self.rt
            .exec(&self.id, &spec, limits, Default::default())
            .await
            .expect("exec")
    }

    async fn sh_with_stdin(&self, script: &str, stdin: String) -> ExecOutput {
        let spec = ExecSpec {
            program: "sh".into(),
            args: vec!["-c".into(), script.into()],
            stdin: Some(stdin),
            ..Default::default()
        };
        self.rt
            .exec(&self.id, &spec, ExecLimits::default(), Default::default())
            .await
            .expect("exec")
    }

    async fn stop(self) {
        self.rt.stop(&self.id).await.unwrap();
    }
}

/// A command sees signals as on a host: none ignored, so `yes | head -1` ends quietly.
#[tokio::test]
async fn commands_start_with_no_signal_ignored() {
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "sigign", None, None, None).await;
    let out = a.sh("grep SigIgn /proc/self/status; yes | head -1").await;
    assert!(
        out.stdout.contains("SigIgn:\t0000000000000000"),
        "{}",
        out.stdout
    );
    assert!(!out.stderr.contains("Broken pipe"), "{}", out.stderr);
    a.stop().await;
}

/// HUP and QUIT reach a program as themselves, so it can reload or dump instead of dying.
#[tokio::test]
async fn hup_and_quit_reach_the_program_as_themselves() {
    use basera_platform::{ExecIo, Signal};
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "signals", None, None, None).await;
    for (sig, name) in [(Signal::Hup, "hup"), (Signal::Quit, "quit")] {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let spec = ExecSpec {
            program: "sh".into(),
            args: vec![
                "-c".into(),
                "trap 'echo got-hup; exit 0' HUP; trap 'echo got-quit; exit 0' QUIT; while :; do sleep 0.05; done".into(),
            ],
            env: vec![],
            cwd: None,
            stdin: None,
        };
        let run = rt.exec(
            &a.id,
            &spec,
            ExecLimits::default(),
            ExecIo {
                sink: None,
                signals: Some(rx),
                started: None,
            },
        );
        let send = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            tx.send(sig).await.unwrap();
        };
        let (out, ()) = tokio::join!(run, send);
        let out = out.expect("exec");
        assert_eq!(out.stdout, format!("got-{name}\n"), "{out:?}");
    }
    a.stop().await;
}

#[tokio::test]
async fn stdin_reaches_the_program_whole_and_unread_input_does_not_hang() {
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "stdin", None, None, None).await;
    assert_eq!(
        a.sh_with_stdin("cat", "hello\n".into()).await.stdout,
        "hello\n"
    );
    let big = "x".repeat(basera_platform::MAX_STDIN);
    assert_eq!(
        a.sh_with_stdin("wc -c", big.clone()).await.stdout.trim(),
        basera_platform::MAX_STDIN.to_string(),
        "more than a pipe holds arrives whole"
    );
    let t = std::time::Instant::now();
    let out = a.sh_with_stdin("echo done", big).await;
    assert_eq!((out.stdout.as_str(), out.exit_code), ("done\n", 0));
    assert!(
        t.elapsed() < std::time::Duration::from_secs(10),
        "unread input doesn't hold the call"
    );
    assert_eq!(
        a.sh("cat").await.stdout,
        "",
        "without stdin a program reads end of input"
    );
    a.stop().await;
}

#[tokio::test]
async fn runs_programs_with_output_and_exit_code() {
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "basic", None, None, None).await;
    let out = a.sh("echo hi; echo err >&2; echo $HOME; pwd; exit 3").await;
    assert_eq!(out.stdout, "hi\n/workspace\n/workspace\n");
    assert_eq!(out.stderr, "err\n");
    assert_eq!(out.exit_code, 3);
    assert!(out.setup_failure.is_none());

    std::fs::write(a.workspace.path().join("from-host"), "data").unwrap();
    assert_eq!(
        a.sh("cat /workspace/from-host && echo out > /workspace/from-agent")
            .await
            .stdout,
        "data"
    );
    assert_eq!(
        std::fs::read_to_string(a.workspace.path().join("from-agent")).unwrap(),
        "out\n"
    );
    a.stop().await;
}

#[tokio::test]
async fn a_trace_reports_each_command_and_its_exit() {
    let Some(rt) = runtime_with(true) else { return };
    let a = Agent::start(&rt, "traced", None, None, None).await;
    let mut trace = rt.take_trace(&a.id).expect("a trace");
    assert!(rt.take_trace(&a.id).is_none(), "taken once");
    a.sh("exit 4").await;
    let next = |ev: Option<basera_platform::TraceEvent>| ev.expect("an event");
    let exec = next(
        tokio::time::timeout(Duration::from_secs(5), trace.recv())
            .await
            .unwrap(),
    );
    let basera_platform::TraceEvent::Exec { pid, program, args } = exec else {
        panic!("{exec:?}")
    };
    assert_eq!(
        (program.as_str(), args),
        ("sh", vec!["-c".to_owned(), "exit 4".to_owned()])
    );
    let exit = next(
        tokio::time::timeout(Duration::from_secs(5), trace.recv())
            .await
            .unwrap(),
    );
    assert_eq!(
        exit,
        basera_platform::TraceEvent::Exit { pid, exit_code: 4 }
    );
    a.stop().await;
}

#[tokio::test]
async fn host_paths_are_absent_inside() {
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "hidden", None, None, None).await;
    // The workspace's host path, /home and the daemon's usual paths do not exist inside.
    let host_ws = a.workspace.path().display().to_string();
    let out = a.sh(&format!("for p in {host_ws} /home /var/lib/basera /root; do test -e $p && echo VISIBLE:$p; done; true")).await;
    assert_eq!(out.stdout, "", "{out:?}");
    // /run/basera holds the agent's own ports socket, never the daemon's.
    let run = a
        .sh("test -S /run/basera/ports.sock && echo ports; test -e /run/basera/basera.sock && echo daemon; true")
        .await;
    assert_eq!(run.stdout, "ports\n", "{run:?}");
    assert_eq!(a.sh("hostname").await.stdout.trim(), "hidden");
    a.stop().await;
}

#[tokio::test]
async fn cannot_read_outside_granted_paths() {
    let Some(rt) = runtime() else { return };
    let mut tenant = system_only();
    tenant.push(rule("/workspace", &[Read, Write]));
    let a = Agent::start(&rt, "noread", Some(tenant), None, None).await;
    let out = a.sh("cat /etc/passwd").await;
    assert_ne!(out.exit_code, 0);
    assert!(out.stderr.contains("Permission denied"), "{out:?}");
    a.stop().await;
}

#[tokio::test]
async fn cannot_write_usr() {
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "nowrite", None, None, None).await;
    let out = a.sh("touch /usr/evil; echo > /usr/bin/evil").await;
    assert_ne!(out.exit_code, 0);
    assert!(
        a.sh("test -e /usr/evil || test -e /usr/bin/evil && echo FOUND")
            .await
            .stdout
            .is_empty()
    );
    a.stop().await;
}

#[tokio::test]
async fn agent_layer_cannot_widen_tenant_layer() {
    let Some(rt) = runtime() else { return };
    let mut tenant = system_only();
    tenant.push(rule("/workspace", &[Read]));
    let mut agent = system_only();
    agent.push(rule("/workspace", &[Read, Write]));
    let a = Agent::start(&rt, "narrow", Some(tenant), Some(agent), None).await;
    let out = a.sh("echo x > /workspace/f").await;
    assert_ne!(out.exit_code, 0);
    assert!(out.stderr.contains("Permission denied"), "{out:?}");
    assert!(!a.workspace.path().join("f").exists());
    a.stop().await;
}

#[tokio::test]
async fn cannot_connect_to_ungranted_port() {
    let Some(rt) = runtime() else { return };
    if !Path::new("/usr/bin/python3").exists() {
        eprintln!("SKIP: python3 not installed");
        return;
    }
    let net = vec![NetRule {
        proto: NetProto::Tcp,
        port: Some(8080),
        host: None,
        preset: None,
    }];
    let a = Agent::start(&rt, "ports", None, None, Some(net)).await;
    let script = r#"
import socket, threading
for port in (8080, 8081):
    srv = socket.socket(); srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", port)); srv.listen()
    threading.Thread(target=srv.accept, daemon=True).start()
for port in (8080, 8081):
    try:
        socket.create_connection(("127.0.0.1", port), timeout=2).close(); print(port, "ok")
    except OSError as e:
        print(port, "denied", e.errno)
"#;
    let out = a
        .run("python3", &["-c", script], ExecLimits::default())
        .await;
    assert!(out.stdout.contains("8080 ok"), "{out:?}");
    assert!(
        out.stdout.contains("8081 denied 13"),
        "EACCES from Landlock: {out:?}"
    );
    a.stop().await;
}

#[tokio::test]
async fn ten_parallel_execs_on_one_agent() {
    let Some(rt) = runtime() else { return };
    let a = Arc::new(Agent::start(&rt, "parallel", None, None, None).await);
    let t = Instant::now();
    let runs: Vec<_> = (0..10)
        .map(|i| {
            let a = a.clone();
            tokio::spawn(async move { (i, a.sh(&format!("sleep 0.3; echo {i}")).await) })
        })
        .collect();
    for r in runs {
        let (i, out) = r.await.unwrap();
        assert_eq!(out.stdout, format!("{i}\n"));
        assert_eq!(out.exit_code, 0);
    }
    assert!(
        t.elapsed() < Duration::from_secs(3),
        "ran concurrently, not one after another: {:?}",
        t.elapsed()
    );
    Arc::into_inner(a).unwrap().stop().await;
}

#[tokio::test]
async fn timeouts_kill_the_whole_process_group() {
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "timeout", None, None, None).await;
    let t = Instant::now();
    let limits = ExecLimits {
        timeout: Duration::from_millis(300),
        ..Default::default()
    };
    let out = a
        .run("sh", &["-c", "sleep 30 & sleep 30; echo never"], limits)
        .await;
    assert!(out.timed_out, "{out:?}");
    assert!(t.elapsed() < Duration::from_secs(5));
    // Killed processes are reaped by the agent's pid 1 a moment later; ignore zombies.
    let mut left = String::new();
    for _ in 0..40 {
        left = a
            .sh("ps -eo stat=,comm= | awk '$1 !~ /^Z/ && $2 == \"sleep\"' | wc -l")
            .await
            .stdout;
        if left.trim() == "0" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        left.trim(),
        "0",
        "the background sleep was killed with its group"
    );
    a.stop().await;
}

#[tokio::test]
async fn setup_failures_are_reported_apart_from_exit_codes() {
    let Some(rt) = runtime() else { return };
    let mut tenant = system_only();
    tenant.push(rule("/workspace", &[Read, Write]));
    let a = Agent::start(&rt, "setup", Some(tenant), None, None).await;
    let missing = a.run("no-such-program", &[], ExecLimits::default()).await;
    let f = missing.setup_failure.expect("missing program");
    assert_eq!((f.stage.as_str(), f.errno), ("execve", 2));
    assert!(!f.is_denial());

    std::fs::write(a.workspace.path().join("tool.sh"), "#!/bin/sh\necho ran\n").unwrap();
    std::fs::set_permissions(
        a.workspace.path().join("tool.sh"),
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    let denied = a
        .run("/workspace/tool.sh", &[], ExecLimits::default())
        .await;
    let f = denied
        .setup_failure
        .clone()
        .unwrap_or_else(|| panic!("execute was not granted on /workspace: {denied:?}"));
    assert!(f.is_denial(), "{f:?}");
    a.stop().await;
}

#[tokio::test]
async fn output_is_capped() {
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "cap", None, None, None).await;
    let limits = ExecLimits {
        max_output: 1000,
        ..Default::default()
    };
    let out = a
        .run("sh", &["-c", "head -c 5000 /dev/zero | tr '\\0' a"], limits)
        .await;
    assert_eq!(out.stdout.len(), 1000);
    assert!(out.truncated);
    a.stop().await;
}

#[tokio::test]
async fn interpreter_keeps_state() {
    let Some(rt) = runtime() else { return };
    if !Path::new("/usr/bin/python3").exists() {
        eprintln!("SKIP: python3 not installed");
        return;
    }
    let a = Agent::start(&rt, "kernel", None, None, None).await;
    let d = Duration::from_secs(10);
    assert_eq!(
        cell(&*rt, &a.id, "default", "x = 41", d)
            .await
            .unwrap()
            .stdout,
        ""
    );
    let sum = cell(&*rt, &a.id, "default", "x + 1", d).await.unwrap();
    assert_eq!(sum.results[0].data["text/plain"], "42", "{sum:?}");
    let err = cell(&*rt, &a.id, "default", "1/0", d).await.unwrap();
    let e = err.error.expect("error");
    assert_eq!(
        (e.name.as_str(), e.value.as_str()),
        ("ZeroDivisionError", "division by zero")
    );
    assert!(e.traceback.contains("ZeroDivisionError"));
    let other = cell(&*rt, &a.id, "other", "'x' in dir()", d).await.unwrap();
    assert_eq!(
        other.results[0].data["text/plain"], "False",
        "contexts are separate"
    );
    assert_eq!(
        cell(&*rt, &a.id, "default", "print(x)", d)
            .await
            .unwrap()
            .stdout,
        "41\n",
        "survives an exception"
    );
    a.stop().await;
}

/// Contexts of one agent run side by side, each with its own lock, working directory and
/// memory figure, up to a cap, and can be ended with or without removing them.
#[tokio::test]
async fn interpreter_contexts_run_in_parallel_and_can_be_managed() {
    use basera_platform::{InterpreterRequest, PlatformError};
    let Some(rt) = runtime() else { return };
    if !Path::new("/usr/bin/python3").exists() {
        eprintln!("SKIP: python3 not installed");
        return;
    }
    let a = Agent::start(&rt, "contexts", None, None, None).await;
    let d = Duration::from_secs(10);
    let req = |ctx: &str, code: &str, wait: bool| InterpreterRequest {
        env: Vec::new(),
        context: ctx.into(),
        code: code.into(),
        envs: vec![],
        timeout: d,
        wait,
    };

    // Two contexts sleeping a second each finish together.
    let (one, two) = (
        req("one", "import time\ntime.sleep(1)\n1", true),
        req("two", "import time\ntime.sleep(1)\n2", true),
    );
    let t = Instant::now();
    let (x, y) = tokio::join!(
        rt.interpreter_run(&a.id, &one, None),
        rt.interpreter_run(&a.id, &two, None),
    );
    assert_eq!((x.unwrap().results.len(), y.unwrap().results.len()), (1, 1));
    assert!(
        t.elapsed() < Duration::from_millis(1800),
        "ran in parallel: {:?}",
        t.elapsed()
    );

    // A busy context answers at once unless the caller waits.
    let (sleeping, quick) = (
        req("one", "import time\ntime.sleep(1)", true),
        req("one", "1", false),
    );
    let long = rt.interpreter_run(&a.id, &sleeping, None);
    let probe = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        rt.interpreter_run(&a.id, &quick, None).await
    };
    let (_, busy) = tokio::join!(long, probe);
    assert!(matches!(busy, Err(PlatformError::Busy(_))), "{busy:?}");

    // A context made with a working directory starts there; making it again is refused.
    std::fs::create_dir_all(a.workspace.path().join("sub")).unwrap();
    rt.interpreter_create(&a.id, "nb", Some(Path::new("/workspace/sub")))
        .await
        .unwrap();
    assert!(matches!(
        rt.interpreter_create(&a.id, "nb", None).await,
        Err(PlatformError::Exists(_))
    ));
    let cwd = rt
        .interpreter_run(&a.id, &req("nb", "import os\nos.getcwd()", true), None)
        .await
        .unwrap();
    assert_eq!(cwd.results[0].data["text/plain"], "'/workspace/sub'");

    // The list shows each context, idle, with its memory once it has run a cell.
    let list = rt.interpreter_contexts(&a.id).await.unwrap();
    let nb = list.iter().find(|c| c.id == "nb").unwrap();
    assert!(!nb.busy);
    assert_eq!(nb.cwd, Path::new("/workspace/sub"));
    assert!(nb.memory_bytes.unwrap_or(0) > 0, "{nb:?}");

    // Stopping without removing loses the state, and says so with a new generation, but
    // keeps the context and its directory.
    let kept = rt
        .interpreter_run(&a.id, &req("nb", "v = 1", true), None)
        .await
        .unwrap();
    assert_eq!(kept.generation.as_deref(), Some(nb.generation.as_str()));
    assert!(rt.interpreter_stop(&a.id, "nb", false).await.unwrap());
    let gone = rt
        .interpreter_run(&a.id, &req("nb", "'v' in dir()", true), None)
        .await
        .unwrap();
    assert_eq!(gone.results[0].data["text/plain"], "False");
    assert_ne!(gone.generation, kept.generation);
    let cwd = rt
        .interpreter_run(
            &a.id,
            &req(
                "nb",
                "os.getcwd() if 'os' in dir() else __import__('os').getcwd()",
                true,
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(cwd.results[0].data["text/plain"], "'/workspace/sub'");

    // Removing deletes it; an unknown one is false.
    assert!(rt.interpreter_stop(&a.id, "nb", true).await.unwrap());
    assert!(
        !rt.interpreter_contexts(&a.id)
            .await
            .unwrap()
            .iter()
            .any(|c| c.id == "nb")
    );
    assert!(!rt.interpreter_stop(&a.id, "nb", true).await.unwrap());

    // At most MAX_CONTEXTS: "one" and "two" exist, so 14 more fit and the next is refused.
    for i in 0..basera_platform::MAX_CONTEXTS - 2 {
        rt.interpreter_create(&a.id, &format!("c{i}"), None)
            .await
            .unwrap();
    }
    assert!(matches!(
        rt.interpreter_create(&a.id, "one-too-many", None).await,
        Err(PlatformError::Exhausted(_))
    ));
    assert!(matches!(
        rt.interpreter_run(&a.id, &req("one-too-many", "1", true), None)
            .await,
        Err(PlatformError::Exhausted(_))
    ));
    a.stop().await;
}

/// What a notebook shows, inside a sandbox: a cell's value after other statements, output from
/// child processes on fd 1 and 2, per-cell `envs`, and a timeout that interrupts the cell but
/// keeps the context.
#[tokio::test]
async fn interpreter_cells_show_values_capture_children_and_survive_a_timeout() {
    let Some(rt) = runtime() else { return };
    if !Path::new("/usr/bin/python3").exists() {
        eprintln!("SKIP: python3 not installed");
        return;
    }
    let a = Agent::start(&rt, "notebook", None, None, None).await;
    let d = Duration::from_secs(10);
    let out = cell(
        &*rt,
        &a.id,
        "default",
        "import os, subprocess\nos.system('echo child-out; echo child-err >&2')\nn = 6\nn * 7",
        d,
    )
    .await
    .unwrap();
    assert_eq!(out.stdout, "child-out\n", "{out:?}");
    assert_eq!(out.stderr, "child-err\n", "{out:?}");
    assert_eq!(out.results[0].data["text/plain"], "42");
    assert_eq!(out.execution_count, Some(1));

    let req = basera_platform::InterpreterRequest {
        env: Vec::new(),
        context: "default".into(),
        code: "os.environ['NB_VAR']".into(),
        envs: vec![("NB_VAR".into(), "set".into())],
        timeout: d,
        wait: true,
    };
    let out = rt.interpreter_run(&a.id, &req, None).await.unwrap();
    assert_eq!(out.results[0].data["text/plain"], "'set'");

    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let req = basera_platform::InterpreterRequest {
        env: Vec::new(),
        context: "default".into(),
        code: "import time\nprint('working')\ntime.sleep(60)".into(),
        envs: vec![],
        timeout: Duration::from_secs(1),
        wait: true,
    };
    let t = Instant::now();
    let out = rt.interpreter_run(&a.id, &req, Some(tx)).await.unwrap();
    assert!(out.timed_out, "{out:?}");
    assert_eq!(
        out.error.map(|e| e.name).as_deref(),
        Some("KeyboardInterrupt")
    );
    assert!(
        t.elapsed() < Duration::from_secs(5),
        "interrupted at the timeout"
    );
    // Output may arrive in pieces (`print` writes the text and its newline separately).
    let mut streamed = String::new();
    while let Ok(basera_platform::InterpreterEvent::Stdout(t)) = rx.try_recv() {
        streamed.push_str(&t);
    }
    assert_eq!(streamed, "working\n", "streamed as it happened");
    let kept = cell(&*rt, &a.id, "default", "n", d).await.unwrap();
    assert_eq!(
        kept.results[0].data["text/plain"], "6",
        "the context survived the timeout"
    );
    a.stop().await;
}

#[tokio::test]
async fn stopped_agents_are_gone() {
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "stopme", None, None, None).await;
    let id = a.id.clone();
    a.stop().await;
    let spec = ExecSpec {
        program: "true".into(),
        ..Default::default()
    };
    assert!(
        rt.exec(&id, &spec, ExecLimits::default(), Default::default())
            .await
            .is_err()
    );
}

/// Not an assertion: prints cold start (create + first exec of `true`) for the milestone report.
#[tokio::test]
async fn measure_cold_start() {
    let Some(rt) = runtime() else { return };
    let mut samples = vec![];
    for i in 0..15 {
        let t = Instant::now();
        let a = Agent::start(&rt, &format!("cold{i}"), None, None, None).await;
        let out = a.run("true", &[], ExecLimits::default()).await;
        samples.push(t.elapsed().as_secs_f64() * 1000.0);
        assert_eq!(out.exit_code, 0);
        a.stop().await;
    }
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let warm: Vec<f64> = {
        let a = Agent::start(&rt, "warm", None, None, None).await;
        let mut v = vec![];
        for _ in 0..30 {
            let t = Instant::now();
            a.run("true", &[], ExecLimits::default()).await;
            v.push(t.elapsed().as_secs_f64() * 1000.0);
        }
        a.stop().await;
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        v
    };
    eprintln!(
        "MEASURE light cold_start_p50_ms={:.1} p95_ms={:.1} exec_on_running_p50_ms={:.1} p95_ms={:.1}",
        samples[samples.len() / 2],
        samples[samples.len() * 95 / 100],
        warm[warm.len() / 2],
        warm[warm.len() * 95 / 100]
    );
}

#[tokio::test]
async fn interpreter_reports_why_python_cannot_start() {
    let Some(rt) = runtime() else { return };
    // Read but not execute on the system directories: python3 is refused at execve.
    let tenant = vec![
        rule("/usr", &[Read]),
        rule("/bin", &[Read]),
        rule("/lib", &[Read]),
        rule("/lib64", &[Read]),
        rule("/workspace", &[Read, Write]),
    ];
    let a = Agent::start(&rt, "nopython", Some(tenant), None, None).await;
    let err = cell(&*rt, &a.id, "default", "1", Duration::from_secs(10))
        .await
        .expect_err("python3 cannot run");
    assert!(err.to_string().contains("could not start python3"), "{err}");
    a.stop().await;
}

/// Frozen means paused with memory intact: a counting thread stops while frozen, and the
/// interpreter's variables are still there after thawing. Also prints thaw latency.
#[tokio::test]
async fn freeze_pauses_and_keeps_memory() {
    let Some(rt) = runtime() else { return };
    if !Path::new("/usr/bin/python3").exists() {
        eprintln!("SKIP: python3 not installed");
        return;
    }
    let a = Agent::start(&rt, "freezer", None, None, None).await;
    let d = Duration::from_secs(10);
    let run = |code: &'static str| {
        let (rt, id) = (rt.clone(), a.id.clone());
        async move { cell(&*rt, &id, "default", code, d).await.unwrap().stdout }
    };
    run("import threading, time\nn = [0]\ndef tick():\n    while True:\n        n[0] += 1\n        time.sleep(0.01)\nthreading.Thread(target=tick, daemon=True).start()\nsecret = 'kept'").await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let before: i64 = run("print(n[0])").await.trim().parse().unwrap();
    rt.freeze(&a.id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let t = Instant::now();
    rt.thaw(&a.id).await.unwrap();
    let thaw_ms = t.elapsed().as_secs_f64() * 1000.0;
    let after: i64 = run("print(n[0])").await.trim().parse().unwrap();
    // 500 ms frozen would be ~50 ticks if it kept running; allow a few for the reads.
    assert!(
        after - before < 20,
        "the thread kept running while frozen: {before} -> {after}"
    );
    assert_eq!(run("print(secret)").await, "kept\n", "memory survives");

    let mut samples = vec![];
    for _ in 0..20 {
        rt.freeze(&a.id).await.unwrap();
        let t = Instant::now();
        rt.thaw(&a.id).await.unwrap();
        let out = a.run("true", &[], ExecLimits::default()).await;
        samples.push(t.elapsed().as_secs_f64() * 1000.0);
        assert_eq!(out.exit_code, 0);
    }
    samples.sort_by(|a, b| a.total_cmp(b));
    eprintln!(
        "MEASURE light first_thaw_ms={thaw_ms:.3} thaw_plus_exec_p50_ms={:.2} p95_ms={:.2}",
        samples[10], samples[19]
    );
    a.stop().await;
}

/// A command that leaves a background child holding its stdout returns when the command itself
/// exits, with the output so far; the child keeps running.
#[tokio::test]
async fn exec_returns_when_a_background_child_holds_the_pipes() {
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "bgchild", None, None, None).await;
    let t = Instant::now();
    let out = a.sh("sleep 30 & echo started").await;
    assert!(
        t.elapsed() < Duration::from_secs(2),
        "returned after {:?}",
        t.elapsed()
    );
    assert_eq!((out.stdout.as_str(), out.exit_code), ("started\n", 0));
    assert_eq!(
        a.sh("ps -eo comm= | grep -c '^sleep$'").await.stdout.trim(),
        "1",
        "the child still runs"
    );
    a.stop().await;
}

/// Reads terminal output until it contains `want`, or fails after a few seconds.
async fn pty_until(h: &mut basera_platform::PtyHandle, want: &str) -> String {
    let mut got = String::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !got.contains(want) {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(left, h.output.recv()).await {
            Ok(Some(b)) => got.push_str(&String::from_utf8_lossy(&b)),
            Ok(None) => panic!("terminal closed before {want:?}: {got:?}"),
            Err(_) => panic!("no {want:?} in time: {got:?}"),
        }
    }
    got
}

#[tokio::test]
async fn terminals_echo_resize_and_report_the_exit() {
    use basera_platform::{PtyInput, PtySize};
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "pty", None, None, None).await;
    let spec = ExecSpec {
        program: "sh".into(),
        args: vec![],
        env: vec![],
        cwd: None,
        stdin: None,
    };
    let mut h = rt
        .pty(
            &a.id,
            &spec,
            PtySize {
                cols: 100,
                rows: 30,
            },
        )
        .await
        .expect("terminal");
    h.input
        .send(PtyInput::Data(
            b"[ -t 0 ] && echo is-a-tty; stty size; echo pty-$((1+2))\n".to_vec(),
        ))
        .await
        .unwrap();
    let got = pty_until(&mut h, "pty-3").await;
    assert!(
        got.contains("30 100"),
        "the size reached the terminal: {got:?}"
    );
    // A real terminal, though Light mounts no devpts, so ttyname(3) finds no path for it.
    assert!(got.contains("is-a-tty\r\n"), "a real terminal: {got:?}");
    h.input
        .send(PtyInput::Resize(PtySize {
            cols: 120,
            rows: 40,
        }))
        .await
        .unwrap();
    h.input
        .send(PtyInput::Data(b"stty size\n".to_vec()))
        .await
        .unwrap();
    pty_until(&mut h, "40 120").await;
    // ^C reaches the foreground job through the terminal, not as a signal we send.
    h.input
        .send(PtyInput::Data(b"sleep 30\n".to_vec()))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    h.input.send(PtyInput::Data(vec![3])).await.unwrap();
    h.input
        .send(PtyInput::Data(b"echo after-int\n".to_vec()))
        .await
        .unwrap();
    pty_until(&mut h, "after-int").await;
    h.input
        .send(PtyInput::Data(b"exit 7\n".to_vec()))
        .await
        .unwrap();
    while h.output.recv().await.is_some() {}
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), h.exit)
            .await
            .unwrap()
            .unwrap(),
        7
    );
    a.stop().await;
}

#[tokio::test]
async fn the_default_shell_is_bash_where_the_image_has_it() {
    use basera_platform::{PtyInput, PtySize};
    let Some(rt) = runtime() else { return };
    if !std::path::Path::new("/bin/bash").exists()
        && !std::path::Path::new("/usr/bin/bash").exists()
    {
        return eprintln!("SKIP: no bash on this host");
    }
    let a = Agent::start(&rt, "ptyshell", None, None, None).await;
    let (program, args) = basera_platform::default_shell(&[]);
    let spec = ExecSpec {
        program,
        args,
        env: vec![],
        cwd: None,
        stdin: None,
    };
    let mut h = rt
        .pty(&a.id, &spec, PtySize { cols: 80, rows: 24 })
        .await
        .expect("terminal");
    h.input
        .send(PtyInput::Data(
            b"echo shell-${BASH_VERSINFO[0]:-none}=; [ -t 0 ] && echo tty-$((40+2))\n".to_vec(),
        ))
        .await
        .unwrap();
    let got = pty_until(&mut h, "tty-42").await;
    assert!(!got.contains("shell-none="), "bash, not sh: {got:?}");
    assert!(
        got.contains("shell-5=") || got.contains("shell-4="),
        "{got:?}"
    );
    h.input
        .send(PtyInput::Data(b"exit 3\n".to_vec()))
        .await
        .unwrap();
    while h.output.recv().await.is_some() {}
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), h.exit)
            .await
            .unwrap()
            .unwrap(),
        3
    );
    a.stop().await;
}

#[tokio::test]
async fn a_terminal_for_a_missing_program_is_refused_up_front() {
    use basera_platform::PtySize;
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "ptymissing", None, None, None).await;
    let spec = ExecSpec {
        program: "/no/such/program".into(),
        args: vec![],
        env: vec![],
        cwd: None,
        stdin: None,
    };
    let err = rt
        .pty(&a.id, &spec, PtySize { cols: 80, rows: 24 })
        .await
        .expect_err("refused");
    assert!(
        matches!(err, basera_platform::PlatformError::NotFound(_)),
        "{err:?}"
    );
    a.stop().await;
}

#[tokio::test]
async fn a_server_inside_is_reached_through_its_port_and_a_closed_port_is_refused() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "ports", None, None, None).await;
    std::fs::write(a.workspace.path().join("index.html"), "from inside").unwrap();
    let out = a
        .sh("cd /workspace && (python3 -m http.server 8000 --bind 127.0.0.1 >/dev/null 2>&1 &)")
        .await;
    assert_eq!(out.exit_code, 0, "{}", out.stderr);
    let deadline = Instant::now() + Duration::from_secs(10);
    let body = loop {
        match rt.connect_port(&a.id, 8000).await {
            Ok(mut s) => {
                s.write_all(b"GET /index.html HTTP/1.0\r\n\r\n")
                    .await
                    .unwrap();
                let mut got = String::new();
                s.read_to_string(&mut got).await.unwrap();
                break got;
            }
            Err(basera_platform::PlatformError::Refused(_)) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("connect_port: {e}"),
        }
    };
    assert!(body.starts_with("HTTP/1.0 200"), "{body}");
    assert!(body.ends_with("from inside"), "{body}");
    let mut took = vec![];
    for _ in 0..20 {
        let t = Instant::now();
        let mut s = rt.connect_port(&a.id, 8000).await.unwrap();
        s.write_all(b"GET /index.html HTTP/1.0\r\n\r\n")
            .await
            .unwrap();
        let mut got = String::new();
        s.read_to_string(&mut got).await.unwrap();
        took.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    took.sort_by(f64::total_cmp);
    eprintln!(
        "MEASURE light port_get_p50_ms={:.2} p90_ms={:.2}",
        took[10], took[18]
    );
    let t = Instant::now();
    let err = rt.connect_port(&a.id, 9).await.err().expect("refused");
    assert!(
        matches!(err, basera_platform::PlatformError::Refused(_)),
        "{err}"
    );
    eprintln!("refusal took {:?}", t.elapsed());
    a.stop().await;
}

/// Files under /etc for a test, removed when dropped; `None` unless /etc is writable (root).
struct EtcFiles(PathBuf);

impl EtcFiles {
    fn new(tag: &str) -> Option<Self> {
        let d = PathBuf::from(format!("/etc/basera-test-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(d.join("pool")).ok()?;
        std::fs::write(d.join("pool/secret"), "pool-secret").ok()?;
        std::fs::write(d.join("token"), "admin-token").ok()?;
        std::fs::write(d.join("public.txt"), "public").ok()?;
        Some(Self(d))
    }
}

impl Drop for EtcFiles {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn hidden_host_paths_stay_out_of_the_sandbox() {
    let Some(etc) = EtcFiles::new("light") else {
        return eprintln!("SKIP: /etc is not writable here");
    };
    let mut cfg = LightConfig::new(PathBuf::from(env!("CARGO_BIN_EXE_basera-exec")));
    cfg.cgroups = false;
    cfg.allow_without_cgroup = true;
    cfg.allow_root = true;
    cfg.hidden = vec![etc.0.join("pool"), etc.0.join("token")];
    let rt = LightRuntime::new(cfg);
    if let Some(why) = rt.capabilities().unavailable {
        return eprintln!("SKIP: Light tier unavailable on this host: {why}");
    }
    let rt = Arc::new(rt);
    let a = Agent::start(&rt, "masked", None, None, None).await;
    let d = etc.0.display();
    let public = a.sh(&format!("cat {d}/public.txt")).await;
    assert_eq!(
        public.stdout, "public",
        "the rest of /etc is there: {public:?}"
    );
    let out = a
        .sh(&format!(
            "cat {d}/pool/secret {d}/token 2>/dev/null; ls -A {d}/pool"
        ))
        .await;
    assert!(
        !out.stdout.contains("secret") && !out.stdout.contains("token"),
        "{out:?}"
    );
    a.stop().await;
}

/// How deep a recursive watch goes, as the daemon's default has it.
const DEPTH: usize = 256;

/// Watch events until `want` arrives, the watch ends, or ten seconds pass.
async fn watched_until(
    events: &mut tokio::sync::mpsc::Receiver<WatchEvent>,
    want: &WatchEvent,
) -> Vec<WatchEvent> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut got = vec![];
    while !got.contains(want) {
        match tokio::time::timeout_at(deadline, events.recv()).await {
            Ok(Some(ev)) => got.push(ev),
            _ => break,
        }
    }
    got
}

/// Watch events until every one of `want` has come, in any order, or ten seconds pass: a
/// directory found by a scan reports its entries in the scan's order, not the order they were
/// made in.
async fn watched_all(
    events: &mut tokio::sync::mpsc::Receiver<WatchEvent>,
    want: &[WatchEvent],
) -> Vec<WatchEvent> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut got = vec![];
    while !want.iter().all(|w| got.contains(w)) {
        match tokio::time::timeout_at(deadline, events.recv()).await {
            Ok(Some(ev)) => got.push(ev),
            _ => break,
        }
    }
    got
}

fn changed(kind: fn(WatchChange) -> WatchEvent, path: &str, is_dir: bool) -> WatchEvent {
    kind(WatchChange {
        path: path.into(),
        is_dir,
    })
}

/// The daemon watches a Light agent's workspace on the host's kernel, which the agent shares:
/// its commands' changes and the API's, made on the host, both show.
#[tokio::test]
async fn a_watch_sees_the_agents_changes_and_the_daemons_and_ends_with_the_sandbox() {
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "watched", None, None, None).await;
    let ws = a.workspace.path().to_path_buf();
    std::fs::create_dir(ws.join("src")).unwrap();
    let mut events = rt
        .watch(&a.id, &ws, Path::new("src"), true, DEPTH)
        .await
        .unwrap();
    let out = a
        .sh("cd /workspace/src && echo hi > a.txt && mv a.txt c.txt && rm c.txt && mkdir -p new/deep && echo x > new/deep/b")
        .await;
    assert_eq!(out.exit_code, 0, "{out:?}");
    std::fs::write(ws.join("src/new/api.txt"), "from the daemon").unwrap();
    let wants = [
        changed(WatchEvent::Create, "src/a.txt", false),
        changed(WatchEvent::Write, "src/a.txt", false),
        changed(WatchEvent::Rename, "src/a.txt", false),
        changed(WatchEvent::Create, "src/c.txt", false),
        changed(WatchEvent::Remove, "src/c.txt", false),
        changed(WatchEvent::Create, "src/new", true),
        changed(WatchEvent::Create, "src/new/deep/b", false),
        changed(WatchEvent::Create, "src/new/api.txt", false),
    ];
    let got = watched_all(&mut events, &wants).await;
    for want in wants {
        assert!(got.contains(&want), "{want:?} missing from {got:?}");
    }

    let outside = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(outside.path(), ws.join("out")).unwrap();
    assert!(matches!(
        rt.watch(&a.id, &ws, Path::new("out"), false, DEPTH).await,
        Err(basera_platform::PlatformError::OutsideWorkspace(_))
    ));
    std::fs::write(outside.path().join("secret"), "s").unwrap();

    let id = a.id.clone();
    a.stop().await;
    let rest = watched_until(
        &mut events,
        &WatchEvent::End {
            reason: WatchEnd::Overflow,
        },
    )
    .await;
    assert!(
        !rest.iter().any(|e| matches!(e, WatchEvent::End { .. })),
        "{rest:?}"
    );
    assert!(
        rt.watch(&id, &ws, Path::new("src"), false, DEPTH)
            .await
            .is_err()
    );
}

/// A Light watch runs in the daemon: a tree an agent makes deeper than any watch follows ends
/// the watch with `overflow` instead of taking the daemon down, and the daemon keeps inotify
/// instances for its owner's own tools.
#[tokio::test]
async fn a_deep_tree_overflows_a_watch_and_the_host_caps_how_many_are_open() {
    let mut cfg = LightConfig::new(PathBuf::from(env!("CARGO_BIN_EXE_basera-exec")));
    cfg.cgroups = false;
    cfg.allow_without_cgroup = true;
    cfg.allow_root = true;
    cfg.max_watches = 2;
    let rt = LightRuntime::new(cfg);
    if let Some(why) = rt.capabilities().unavailable {
        return eprintln!("SKIP: Light tier unavailable on this host: {why}");
    }
    let rt = Arc::new(rt);
    let a = Agent::start(&rt, "deepwatch", None, None, None).await;
    let ws = a.workspace.path().to_path_buf();
    let deep = "import os\nfor _ in range(10000):\n    os.mkdir('d'); os.chdir('d')";
    let out = a
        .sh(&format!("cd /workspace && python3 -c \"{deep}\""))
        .await;
    assert_eq!(out.exit_code, 0, "{out:?}");
    let mut events = rt
        .watch(&a.id, &ws, Path::new(""), true, DEPTH)
        .await
        .unwrap();
    let overflow = WatchEvent::End {
        reason: WatchEnd::Overflow,
    };
    assert_eq!(
        watched_until(&mut events, &overflow).await.last(),
        Some(&overflow)
    );

    // Watching again on reading `overflow`, as a client should, finds its place free at once.
    let held = [
        rt.watch(&a.id, &ws, Path::new(""), false, DEPTH)
            .await
            .unwrap(),
        rt.watch(&a.id, &ws, Path::new(""), false, DEPTH)
            .await
            .unwrap(),
    ];
    assert!(matches!(
        rt.watch(&a.id, &ws, Path::new(""), false, DEPTH).await,
        Err(basera_platform::PlatformError::Exhausted(_))
    ));
    assert_eq!(events.recv().await, None);
    drop(held);
    let mut again = Err(basera_platform::PlatformError::Exhausted(String::new()));
    for _ in 0..100 {
        again = rt.watch(&a.id, &ws, Path::new(""), false, DEPTH).await;
        if again.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(again.is_ok(), "a watch that ends gives its place back");
    drop(again);
    let up = "import os\nfor _ in range(10000): os.chdir('d')\nfor _ in range(10000):\n    os.chdir('..'); os.rmdir('d')";
    let out = a.sh(&format!("cd /workspace && python3 -c \"{up}\"")).await;
    assert_eq!(out.exit_code, 0, "{out:?}");
    a.stop().await;
}

#[tokio::test]
async fn pipes_carry_binary_data_both_ways_with_backpressure() {
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "pipes", None, None, None).await;
    pipes::round_trips_binary_data(rt.as_ref(), &a.id, 50).await;
    pipes::a_reader_that_stops_stops_the_program(rt.as_ref(), &a.id).await;
    a.stop().await;
}

#[tokio::test]
async fn pipes_keep_streams_apart_report_exits_and_die_with_their_handle() {
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "pipe-codes", None, None, None).await;
    pipes::streams_codes_signals_and_input_end(rt.as_ref(), &a.id).await;
    pipes::dropping_the_handle_kills_the_program(rt.as_ref(), &a.id).await;
    pipes::quick_commands_report_their_exits(rt.as_ref(), &a.id).await;
    a.stop().await;
}

#[tokio::test]
async fn a_port_is_reached_only_on_the_agents_own_loopback() {
    let Some(rt) = runtime() else { return };
    let a = Agent::start(&rt, "loop-a", None, None, None).await;
    let b = Agent::start(&rt, "loop-b", None, None, None).await;
    pipes::ports_reach_only_the_agents_own_loopback(rt.as_ref(), &a.id, &b.id).await;
    pipes::a_half_close_reaches_the_server_inside(rt.as_ref(), &a.id).await;
    a.stop().await;
    b.stop().await;
}
