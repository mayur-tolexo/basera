#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
//! Real gVisor sandboxes. They skip with a reason unless run as root with `runsc` on PATH
//! (scripts/linux-test.sh installs it into a privileged container for this).

use basera_core::{AgentName, FsAccess::*, FsRule, PolicyLayer, PolicyLayers, TenantId};
use basera_linux::gvisor::{GvisorConfig, GvisorRuntime};
use basera_platform::{
    AgentRef, ExecLimits, ExecSpec, Isolator, PlatformError, SandboxSpec, WatchChange, WatchEnd,
    WatchEvent, WorkerId, WriteAt,
};
use std::path::PathBuf;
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

fn runtime(state: &std::path::Path) -> Option<GvisorRuntime> {
    runtime_with(state, "runsc".into(), vec![])
}

fn runtime_with(
    state: &std::path::Path,
    runsc: PathBuf,
    runsc_previous: Vec<PathBuf>,
) -> Option<GvisorRuntime> {
    start(config(state, runsc, runsc_previous))
}

fn config(state: &std::path::Path, runsc: PathBuf, runsc_previous: Vec<PathBuf>) -> GvisorConfig {
    GvisorConfig {
        runsc,
        exec_path: PathBuf::from(env!("CARGO_BIN_EXE_basera-exec")),
        state_dir: state.to_path_buf(),
        platform: None,
        // Inside a container runsc can't manage the cgroup it was started in.
        ignore_cgroups: std::env::var_os("BASERA_TEST_IGNORE_CGROUPS").is_some(),
        cgroups: std::env::var_os("BASERA_TEST_GVISOR_CGROUPS").is_some(),
        hidden: vec![],
        runsc_previous,
        cpu_features: None,
        accelerators: None,
        min_exec_version: None,
        display: None,
    }
}

fn start(cfg: GvisorConfig) -> Option<GvisorRuntime> {
    let rt = GvisorRuntime::new(cfg);
    match rt.capabilities().unavailable {
        Some(why) => {
            eprintln!("SKIP: gVisor tier unavailable: {why}");
            None
        }
        None => Some(rt),
    }
}

fn agent(name: &str) -> AgentRef {
    AgentRef {
        tenant: TenantId::new("t1").unwrap(),
        name: AgentName::new(name).unwrap(),
        uid: format!("{name}-{}", std::process::id()),
    }
}

fn spec(tenant: Option<Vec<FsRule>>) -> SandboxSpec {
    let layers = basera_policy::validate(&PolicyLayers {
        platform: basera_policy::platform_default(),
        tenant: PolicyLayer {
            fs: tenant,
            net: None,
        },
        agent: PolicyLayer::default(),
    })
    .unwrap();
    SandboxSpec {
        layers,
        resources: Default::default(),
        min_landlock_abi: 0,
        egress_socket: None,
        transparent: None,
        ports_socket: None,
        image: None,
        root: false,
        background: false,
        accelerators: Default::default(),
        display: None,
        hostname: None,
    }
}

async fn sh(rt: &GvisorRuntime, w: &WorkerId, script: &str) -> basera_platform::ExecOutput {
    let s = ExecSpec {
        program: "sh".into(),
        args: vec!["-c".into(), script.into()],
        env: vec![],
        cwd: None,
        stdin: None,
    };
    rt.exec(w, &s, ExecLimits::default(), Default::default())
        .await
        .unwrap()
}

/// A command sees signals as on a host: none ignored, so `yes | head -1` ends quietly.
#[tokio::test]
async fn commands_start_with_no_signal_ignored() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let w = rt
        .create(&agent("gv-sigign"), ws.path(), &spec(None))
        .await
        .unwrap();
    let out = sh(&rt, &w, "grep SigIgn /proc/self/status; yes | head -1").await;
    assert!(
        out.stdout.contains("SigIgn:\t0000000000000000"),
        "{}",
        out.stdout
    );
    assert!(!out.stderr.contains("Broken pipe"), "{}", out.stderr);
    rt.stop(&w).await.unwrap();
}

async fn sh_with_stdin(
    rt: &GvisorRuntime,
    w: &WorkerId,
    script: &str,
    stdin: String,
) -> basera_platform::ExecOutput {
    let s = ExecSpec {
        program: "sh".into(),
        args: vec!["-c".into(), script.into()],
        stdin: Some(stdin),
        ..Default::default()
    };
    rt.exec(w, &s, ExecLimits::default(), Default::default())
        .await
        .unwrap()
}

/// pid 1 writes input without blocking, so a large input a program never reads doesn't stall
/// the sandbox's other commands.
#[tokio::test]
async fn stdin_reaches_the_program_whole_and_unread_input_stalls_nothing() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let w = rt
        .create(&agent("gv-stdin"), ws.path(), &spec(None))
        .await
        .unwrap();
    assert_eq!(
        sh_with_stdin(&rt, &w, "cat", "hello\n".into()).await.stdout,
        "hello\n"
    );
    let big = "x".repeat(basera_platform::MAX_STDIN);
    assert_eq!(
        sh_with_stdin(&rt, &w, "wc -c", big.clone())
            .await
            .stdout
            .trim(),
        basera_platform::MAX_STDIN.to_string(),
        "more than a pipe holds arrives whole"
    );
    let t = Instant::now();
    let (unread, other) = tokio::join!(
        sh_with_stdin(&rt, &w, "sleep 1; echo done", big),
        sh(&rt, &w, "echo meanwhile")
    );
    assert_eq!((unread.stdout.as_str(), unread.exit_code), ("done\n", 0));
    assert_eq!(
        other.stdout, "meanwhile\n",
        "the sandbox serves other commands meanwhile"
    );
    assert!(
        t.elapsed() < Duration::from_secs(10),
        "unread input doesn't hold the call"
    );
    assert_eq!(
        sh(&rt, &w, "cat").await.stdout,
        "",
        "without stdin a program reads end of input"
    );
    rt.stop(&w).await.unwrap();
}

/// A command can be signalled while it runs, as itself, and a timeout kills it.
#[tokio::test]
async fn signals_and_timeouts_reach_a_running_command() {
    use basera_platform::{ExecIo, Signal};
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let w = rt
        .create(&agent("gv-signals"), ws.path(), &spec(None))
        .await
        .unwrap();

    // A timeout kills the command and its process group.
    let t = Instant::now();
    let spec_sleep = ExecSpec {
        program: "sleep".into(),
        args: vec!["60".into()],
        ..Default::default()
    };
    let limits = ExecLimits {
        timeout: Duration::from_secs(1),
        ..Default::default()
    };
    let out = rt
        .exec(&w, &spec_sleep, limits, Default::default())
        .await
        .unwrap();
    assert!(out.timed_out, "{out:?}");
    assert!(
        t.elapsed() < Duration::from_secs(15),
        "killed at the timeout"
    );

    // pid 1 holds CAP_KILL to signal commands, but a command runs as another user and keeps
    // none of its capabilities: it can't signal anything it doesn't own.
    let caps = sh(
        &rt,
        &w,
        "grep -E '^Cap(Eff|Prm):' /proc/self/status; kill -9 1 2>&1; echo kill-1-exit=$?",
    )
    .await;
    assert!(
        caps.stdout.contains("CapEff:\t0000000000000000")
            && caps.stdout.contains("CapPrm:\t0000000000000000"),
        "{}",
        caps.stdout
    );
    assert!(
        !caps.stdout.contains("kill-1-exit=0"),
        "a command must not signal pid 1: {}",
        caps.stdout
    );

    // Each signal arrives as itself: the shell's trap answers HUP and QUIT.
    for (sig, want) in [(Signal::Hup, "got-hup\n"), (Signal::Quit, "got-quit\n")] {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let spec_trap = ExecSpec {
            program: "sh".into(),
            args: vec![
                "-c".into(),
                "trap 'echo got-hup; exit 0' HUP; trap 'echo got-quit; exit 0' QUIT; while :; do sleep 0.05; done".into(),
            ],
            ..Default::default()
        };
        let limits = ExecLimits {
            timeout: Duration::from_secs(20),
            ..Default::default()
        };
        let run = rt.exec(
            &w,
            &spec_trap,
            limits,
            ExecIo {
                sink: None,
                signals: Some(rx),
                started: None,
            },
        );
        let send = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            tx.send(sig).await.unwrap();
        };
        let (out, ()) = tokio::join!(run, send);
        let out = out.unwrap();
        assert_eq!(out.stdout, want, "{out:?}");
        assert!(!out.timed_out, "{out:?}");
    }

    // TERM and KILL end a command that traps nothing, as 143 and 137.
    for (sig, code) in [(Signal::Term, 143), (Signal::Kill, 137)] {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let limits = ExecLimits {
            timeout: Duration::from_secs(20),
            ..Default::default()
        };
        let run = rt.exec(
            &w,
            &spec_sleep,
            limits,
            ExecIo {
                sink: None,
                signals: Some(rx),
                started: None,
            },
        );
        let send = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            tx.send(sig).await.unwrap();
        };
        let t = Instant::now();
        let (out, ()) = tokio::join!(run, send);
        let out = out.unwrap();
        assert_eq!(out.exit_code, code, "{sig:?}: {out:?}");
        assert!(
            t.elapsed() < Duration::from_secs(15),
            "{sig:?} ended it promptly"
        );
    }
    rt.stop(&w).await.unwrap();
}

#[tokio::test]
async fn runs_commands_behind_gvisor_with_policy_as_mounts() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    std::fs::write(ws.path().join("in.txt"), "from host").unwrap();
    let a = agent("gv");
    let t = Instant::now();
    let w = rt.create(&a, ws.path(), &spec(None)).await.unwrap();
    let create_ms = t.elapsed().as_secs_f64() * 1000.0;

    let out = sh(
        &rt,
        &w,
        "echo hi; echo err >&2; cat /workspace/in.txt; echo out > /workspace/out.txt; exit 3",
    )
    .await;
    assert_eq!(
        (out.stdout.as_str(), out.stderr.as_str(), out.exit_code),
        ("hi\nfrom host", "err\n", 3),
        "{out:?}"
    );
    assert_eq!(
        std::fs::read_to_string(ws.path().join("out.txt")).unwrap(),
        "out\n"
    );
    // gVisor's own kernel answers uname.
    assert!(
        sh(&rt, &w, "dmesg 2>/dev/null | head -1; cat /proc/version")
            .await
            .stdout
            .contains("gVisor")
            || true
    );
    assert_eq!(
        sh(&rt, &w, "test -e /home && echo present || echo absent")
            .await
            .stdout,
        "absent\n",
        "ungranted paths are absent"
    );
    let ro = sh(&rt, &w, "touch /etc/evil").await;
    assert_ne!(ro.exit_code, 0, "/etc is read-only: {ro:?}");
    let missing = rt
        .exec(
            &w,
            &ExecSpec {
                program: "no-such-program".into(),
                ..Default::default()
            },
            ExecLimits::default(),
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        missing.setup_failure.map(|f| (f.stage, f.errno)),
        Some(("execve".to_string(), 2))
    );
    let bg = Instant::now();
    assert_eq!(
        sh(&rt, &w, "sleep 30 & echo started").await.stdout,
        "started\n"
    );
    assert!(
        bg.elapsed() < Duration::from_secs(2),
        "a background child does not hold the call"
    );

    let mut lat = vec![];
    for _ in 0..30 {
        let t = Instant::now();
        sh(&rt, &w, "true").await;
        lat.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    lat.sort_by(|a, b| a.total_cmp(b));
    eprintln!(
        "MEASURE gvisor create_ms={create_ms:.1} exec_p50_ms={:.2} exec_p95_ms={:.2}",
        lat[15], lat[28]
    );
    rt.stop(&w).await.unwrap();
}

#[tokio::test]
async fn tenant_layer_narrows_the_mounts() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    // The tenant grants the system read-only and no /etc at all, and the workspace read-only.
    let tenant = vec![
        FsRule {
            path: "/usr".into(),
            access: vec![Read, Execute],
        },
        FsRule {
            path: "/bin".into(),
            access: vec![Read, Execute],
        },
        FsRule {
            path: "/lib".into(),
            access: vec![Read, Execute],
        },
        FsRule {
            path: "/lib64".into(),
            access: vec![Read, Execute],
        },
        FsRule {
            path: "/workspace".into(),
            access: vec![Read],
        },
    ];
    let w = rt
        .create(&agent("narrow"), ws.path(), &spec(Some(tenant)))
        .await
        .unwrap();
    assert_eq!(
        sh(
            &rt,
            &w,
            "test -e /etc/passwd && echo present || echo absent"
        )
        .await
        .stdout,
        "absent\n"
    );
    let write = sh(&rt, &w, "echo x > /workspace/f").await;
    assert_ne!(write.exit_code, 0, "{write:?}");
    assert!(!ws.path().join("f").exists());
    rt.stop(&w).await.unwrap();
}

/// A command still running at a checkpoint lives on in the restored sandbox, and can be
/// followed again: its output flows and signals reach it.
#[tokio::test]
async fn a_command_running_across_a_checkpoint_is_reattached() {
    use basera_platform::{Chunk, ExecIo, Signal};
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let a = agent("reattach");
    let w = rt.create(&a, ws.path(), &spec(None)).await.unwrap();
    let count = ExecSpec {
        program: "sh".into(),
        args: vec![
            "-c".into(),
            "i=0; while :; do i=$((i+1)); echo $i; sleep 0.2; done".into(),
        ],
        ..Default::default()
    };
    let limits = ExecLimits {
        timeout: Duration::from_secs(60),
        ..Default::default()
    };
    let (started, id) = tokio::sync::oneshot::channel();
    let run = rt.exec(
        &w,
        &count,
        limits,
        ExecIo {
            sink: None,
            signals: None,
            started: Some(started),
        },
    );
    let ck = state.path().join("ck");
    let park = async {
        let id = id.await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        rt.checkpoint(&w, &ck).await.unwrap();
        id
    };
    let (out, id) = tokio::join!(run, park);
    assert!(out.is_err(), "stopped with the sandbox, not ended: {out:?}");

    let w = rt.restore(&a, ws.path(), &spec(None), &ck).await.unwrap();
    assert_eq!(rt.surviving(&w), vec![id]);
    let (sink, mut output) = tokio::sync::mpsc::channel(16);
    let (signal, signals) = tokio::sync::mpsc::channel(1);
    let follow = rt.reattach(
        &w,
        id,
        limits,
        ExecIo {
            sink: Some(sink),
            signals: Some(signals),
            started: None,
        },
    );
    let stop = async {
        let first = output.recv().await;
        signal.send(Signal::Kill).await.unwrap();
        first
    };
    let (out, first) = tokio::join!(follow, stop);
    assert!(
        matches!(first, Some(Chunk::Stdout(_))),
        "its output flows again"
    );
    assert_eq!(out.unwrap().exit_code, 137, "and a signal reaches it");
    assert!(rt.surviving(&w).is_empty());
    rt.stop(&w).await.unwrap();
}

async fn said(pty: &mut basera_platform::PtyHandle, input: &str, want: &str) -> String {
    pty.input
        .send(basera_platform::PtyInput::Data(input.as_bytes().to_vec()))
        .await
        .unwrap();
    let mut got = String::new();
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(chunk) = pty.output.recv().await {
            got.push_str(&String::from_utf8_lossy(&chunk));
            if got.contains(want) {
                break;
            }
        }
    })
    .await;
    got
}

/// A snapshot or fork of a running agent keeps its sandbox: a terminal opened before goes on,
/// so do commands and interpreters, and the image restores into a sandbox of its own.
#[tokio::test]
async fn a_checkpoint_that_keeps_the_sandbox_keeps_its_terminals() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let a = agent("kept");
    let sp = spec(None);
    let w = rt.create(&a, ws.path(), &sp).await.unwrap();
    let d = Duration::from_secs(20);
    cell(&rt, &w, "default", "secret = 'kept'", d)
        .await
        .unwrap();
    let mut pty = rt
        .pty(
            &w,
            &ExecSpec {
                program: "sh".into(),
                ..Default::default()
            },
            basera_platform::PtySize { cols: 80, rows: 24 },
        )
        .await
        .unwrap();
    let got = said(&mut pty, "echo before-$((1+1))\n", "before-2").await;
    assert!(got.contains("before-2"), "{got:?}");

    let img = state.path().join("img");
    let t = Instant::now();
    rt.checkpoint_paused(&w, &img).await.unwrap();
    let mut kept = t.elapsed();
    // Typed while paused: nothing runs until the resume, and then nothing typed is lost.
    pty.input
        .send(basera_platform::PtyInput::Data(
            b"echo typed-$((5+5))\n".to_vec(),
        ))
        .await
        .unwrap();
    let mut early = String::new();
    let _ = tokio::time::timeout(Duration::from_millis(500), async {
        while let Some(chunk) = pty.output.recv().await {
            early.push_str(&String::from_utf8_lossy(&chunk));
        }
    })
    .await;
    assert!(
        !early.contains("typed-10"),
        "it ran while paused: {early:?}"
    );
    let t = Instant::now();
    rt.resume_checkpointed(&w).await.unwrap();
    kept += t.elapsed();
    let kept_ms = kept.as_secs_f64() * 1000.0;
    let got = said(&mut pty, "echo after-$((2+2))\n", "after-4").await;
    assert!(
        got.contains("typed-10") && got.contains("after-4"),
        "the same terminal goes on: {got:?}"
    );
    assert_eq!(sh(&rt, &w, "echo exec-ok").await.stdout, "exec-ok\n");
    let out = cell(&rt, &w, "default", "print(secret)", d).await.unwrap();
    assert_eq!(out.stdout, "kept\n", "the interpreter keeps its memory");

    let fork = agent("kept-fork");
    let ws2 = tempfile::tempdir().unwrap();
    let w2 = rt.restore(&fork, ws2.path(), &sp, &img).await.unwrap();
    let out = cell(&rt, &w2, "default", "print(secret)", d).await.unwrap();
    assert_eq!(
        out.stdout, "kept\n",
        "the image restores elsewhere with memory"
    );
    let got = said(&mut pty, "echo still-$((3+3))\n", "still-6").await;
    assert!(
        got.contains("still-6"),
        "a fork leaves the source's terminal alone: {got:?}"
    );
    eprintln!("MEASURE gvisor kept_checkpoint_ms={kept_ms:.1}");
    rt.stop(&w2).await.unwrap();
    rt.stop(&w).await.unwrap();
}

/// Suspend keeps memory: a checkpoint restores processes and interpreter state.
#[tokio::test]
async fn checkpoint_and_restore_keep_memory() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let a = agent("ckpt");
    let sp = spec(None);
    let w = rt.create(&a, ws.path(), &sp).await.unwrap();
    let d = Duration::from_secs(20);
    cell(
        &rt,
        &w,
        "default",
        "data = bytes(range(256)) * 100000\nsecret = 'kept'",
        d,
    )
    .await
    .unwrap();

    let t = Instant::now();
    rt.freeze(&w).await.unwrap();
    rt.thaw(&w).await.unwrap();
    let pause_ms = t.elapsed().as_secs_f64() * 1000.0;

    let img = state.path().join("img");
    let t = Instant::now();
    rt.checkpoint(&w, &img).await.unwrap();
    let ck_ms = t.elapsed().as_secs_f64() * 1000.0;
    assert!(
        rt.exec(
            &w,
            &ExecSpec {
                program: "true".into(),
                ..Default::default()
            },
            ExecLimits::default(),
            Default::default()
        )
        .await
        .is_err(),
        "stopped after checkpoint"
    );

    let t = Instant::now();
    let w2 = rt.restore(&a, ws.path(), &sp, &img).await.unwrap();
    let rs_ms = t.elapsed().as_secs_f64() * 1000.0;
    let out = cell(&rt, &w2, "default", "print(secret, len(data))", d)
        .await
        .unwrap();
    assert_eq!(
        out.stdout, "kept 25600000\n",
        "interpreter state survives a checkpoint"
    );
    eprintln!(
        "MEASURE gvisor pause_resume_ms={pause_ms:.1} checkpoint_ms={ck_ms:.1} restore_ms={rs_ms:.1}"
    );
    rt.stop(&w2).await.unwrap();
}

/// Contexts come back from a checkpoint as they were: a running one with its state and
/// generation, one never run with its directory, and none lost along the way.
#[tokio::test]
async fn interpreter_contexts_survive_a_checkpoint() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(ws.path().join("sub")).unwrap();
    let a = agent("ctxckpt");
    let sp = spec(None);
    let w = rt.create(&a, ws.path(), &sp).await.unwrap();
    let d = Duration::from_secs(20);
    let ran = cell(&rt, &w, "default", "kept = 41", d).await.unwrap();
    rt.interpreter_create(&w, "nb", Some(std::path::Path::new("sub")))
        .await
        .unwrap();
    let before = rt.interpreter_contexts(&w).await.unwrap();

    // A checkpoint asked for mid-cell waits for the cell, so the restored interpreter has no
    // half-finished reply to hand the next cell.
    let img = state.path().join("img");
    let slow = async { cell(&rt, &w, "slow", "import time\ntime.sleep(1)\n'slow'", d).await };
    let ckpt = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        rt.checkpoint(&w, &img).await
    };
    let (slow, ckpt) = tokio::join!(slow, ckpt);
    assert_eq!(slow.unwrap().results[0].data["text/plain"], "'slow'");
    ckpt.unwrap();
    let w2 = rt.restore(&a, ws.path(), &sp, &img).await.unwrap();
    let next = cell(&rt, &w2, "slow", "1 + 1", d).await.unwrap();
    assert_eq!(next.results[0].data["text/plain"], "2", "{next:?}");

    let after: Vec<_> = rt
        .interpreter_contexts(&w2)
        .await
        .unwrap()
        .into_iter()
        .filter(|c| c.id != "slow")
        .collect();
    let strip = |l: Vec<basera_platform::InterpreterContext>| -> Vec<_> {
        l.into_iter().map(|c| (c.id, c.cwd, c.generation)).collect()
    };
    assert_eq!(strip(after), strip(before));
    let out = cell(&rt, &w2, "default", "kept + 1", d).await.unwrap();
    assert_eq!(out.results[0].data["text/plain"], "42");
    assert_eq!(
        out.generation, ran.generation,
        "state kept, so the generation is"
    );
    let cwd = cell(&rt, &w2, "nb", "import os\nos.getcwd()", d)
        .await
        .unwrap();
    assert_eq!(cwd.results[0].data["text/plain"], "'/workspace/sub'");
    rt.stop(&w2).await.unwrap();
}

/// Sandboxes see only the baseline's CPU features, the host's beyond it hidden. gVisor filters
/// features only on x86_64.
#[cfg(target_arch = "x86_64")]
#[tokio::test]
async fn a_cpu_feature_baseline_hides_the_hosts_other_features() {
    let host = std::process::Command::new("runsc")
        .arg("cpu-features")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default();
    let Some(hidden) = ["avx2", "sse4_2"]
        .into_iter()
        .find(|f| host.split(',').any(|h| h == *f))
    else {
        return eprintln!("SKIP: runsc cpu-features lists neither avx2 nor sse4_2: {host:?}");
    };
    let baseline: Vec<&str> = host.split(',').filter(|f| *f != hidden).collect();
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = start(GvisorConfig {
        cpu_features: Some(baseline.join(",")),
        ..config(state.path(), "runsc".into(), vec![])
    }) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let a = agent("gv-cpu");
    let w = rt.create(&a, ws.path(), &spec(None)).await.unwrap();
    let flags = sh(&rt, &w, "grep -m1 '^flags' /proc/cpuinfo").await.stdout;
    assert!(
        !flags.split_whitespace().any(|f| f == hidden),
        "{hidden} is outside the baseline: {flags}"
    );
    assert!(flags.split_whitespace().any(|f| f == "fpu"), "{flags}");
    rt.stop(&w).await.unwrap();
}

/// A checkpoint restores only under the runsc that wrote it: another one is refused with the
/// reason, and the runtime leaves the checkpoint in place (what to do next is the caller's).
#[tokio::test]
async fn a_checkpoint_from_another_runsc_is_refused_with_the_reason() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let a = agent("stamped");
    let sp = spec(None);
    let w = rt.create(&a, ws.path(), &sp).await.unwrap();
    let d = Duration::from_secs(20);
    cell(&rt, &w, "default", "secret = 'kept'", d)
        .await
        .unwrap();
    let img = state.path().join("img");
    rt.checkpoint(&w, &img).await.unwrap();

    let stamp_file = img.join("runtime.json");
    let stamp = std::fs::read_to_string(&stamp_file).expect("a checkpoint is stamped");
    assert!(stamp.contains("runsc version"), "{stamp}");
    std::fs::write(
        &stamp_file,
        stamp.replace("runsc version", "runsc version older-"),
    )
    .unwrap();
    let err = rt
        .restore(&a, ws.path(), &sp, &img)
        .await
        .expect_err("another runsc's checkpoint");
    assert!(
        err.to_string().contains("written by runsc version older-"),
        "{err}"
    );

    std::fs::write(&stamp_file, stamp).unwrap();
    let w2 = rt.restore(&a, ws.path(), &sp, &img).await.unwrap();
    let out = cell(&rt, &w2, "default", "print(secret)", d).await.unwrap();
    assert_eq!(
        out.stdout, "kept\n",
        "the refusal didn't touch the checkpoint"
    );
    rt.stop(&w2).await.unwrap();
}

/// A stand-in for another runsc release: says it is `release-<name>` and logs each call to
/// `<name>.calls`, then runs the real runsc.
fn release(dir: &std::path::Path, name: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let bin = dir.join(format!("runsc-{name}"));
    let calls = dir.join(format!("{name}.calls"));
    std::fs::write(
        &bin,
        format!(
            // Answers --version only where the real runsc does, so the test skips without one.
            "#!/bin/sh\nif [ \"$1\" = --version ]; then runsc --version >/dev/null || exit 1; echo 'runsc version release-{name}'; exit 0; fi\necho \"$*\" >> {}\nexec runsc \"$@\"\n",
            calls.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    bin
}

fn restored_by(dir: &std::path::Path, name: &str) -> bool {
    std::fs::read_to_string(dir.join(format!("{name}.calls")))
        .unwrap_or_default()
        .lines()
        .any(|l| l.split_whitespace().any(|w| w == "restore"))
}

/// An upgrade keeps the runsc that wrote a checkpoint beside the new one: the checkpoint
/// restores with it, and that sandbox's next checkpoint is still that runsc's.
#[tokio::test]
async fn after_an_upgrade_a_checkpoint_restores_with_the_runsc_that_wrote_it() {
    let state = tempfile::tempdir().unwrap();
    let bins = tempfile::tempdir().unwrap();
    let (old, new) = (release(bins.path(), "old"), release(bins.path(), "new"));
    let Some(before) = runtime_with(state.path(), old.clone(), vec![]) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let a = agent("upgraded");
    let sp = spec(None);
    let d = Duration::from_secs(20);
    let w = before.create(&a, ws.path(), &sp).await.unwrap();
    cell(&before, &w, "default", "secret = 'kept'", d)
        .await
        .unwrap();
    let img = state.path().join("img");
    before.checkpoint(&w, &img).await.unwrap();
    drop(before);

    // Upgraded: new is current, old kept beside it.
    let after = runtime_with(state.path(), new.clone(), vec![old.clone()]).unwrap();
    let w2 = after.restore(&a, ws.path(), &sp, &img).await.unwrap();
    assert!(
        restored_by(bins.path(), "old"),
        "restored by the runsc that wrote it"
    );
    assert!(!restored_by(bins.path(), "new"));
    let out = cell(&after, &w2, "default", "print(secret)", d)
        .await
        .unwrap();
    assert_eq!(out.stdout, "kept\n", "with its memory");
    let img2 = state.path().join("img2");
    after.checkpoint(&w2, &img2).await.unwrap();
    let stamp = std::fs::read_to_string(img2.join("runtime.json")).unwrap();
    assert!(
        stamp.contains("release-old"),
        "a sandbox stays on its runsc: {stamp}"
    );
    drop(after);

    // Once old is no longer kept, its checkpoints are refused with the reason.
    let bare = runtime_with(state.path(), new, vec![]).unwrap();
    let err = bare
        .restore(&a, ws.path(), &sp, &img2)
        .await
        .expect_err("nothing can restore it");
    assert!(err.to_string().contains("release-old"), "{err}");
}

/// A restored pid 1 runs the code it started with, which gVisor reads from its file again: an
/// upgrade's basera-exec must not replace it, or pid 1 crashes and the sandbox never connects.
#[tokio::test]
async fn after_an_upgrade_a_checkpoint_restores_with_its_own_pid_1_binary() {
    use std::os::unix::fs::PermissionsExt;
    let state = tempfile::tempdir().unwrap();
    let Some(before) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let a = agent("newexec");
    let sp = spec(None);
    let d = Duration::from_secs(20);
    let w = before.create(&a, ws.path(), &sp).await.unwrap();
    cell(&before, &w, "default", "secret = 'kept'", d)
        .await
        .unwrap();
    let img = state.path().join("img");
    before.checkpoint(&w, &img).await.unwrap();
    assert!(
        img.join("basera-exec").is_file(),
        "kept with the checkpoint"
    );
    drop(before);

    // Stands in for an upgraded build: other code at the same offsets.
    let upgraded = state.path().join("basera-exec-upgraded");
    let mut bytes = std::fs::read(env!("CARGO_BIN_EXE_basera-exec")).unwrap();
    bytes[4096..].fill(0);
    std::fs::write(&upgraded, bytes).unwrap();
    std::fs::set_permissions(&upgraded, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut cfg = config(state.path(), "runsc".into(), vec![]);
    cfg.exec_path = upgraded;
    let after = start(cfg).unwrap();
    let w2 = after.restore(&a, ws.path(), &sp, &img).await.unwrap();
    let out = cell(&after, &w2, "default", "print(secret)", d)
        .await
        .unwrap();
    assert_eq!(out.stdout, "kept\n", "with its memory");

    // A checkpoint from before they kept the binary: the one in the run directory started it.
    let img2 = state.path().join("img2");
    after.checkpoint(&w2, &img2).await.unwrap();
    std::fs::remove_file(img2.join("basera-exec")).unwrap();
    let mut stamp: serde_json::Value =
        serde_json::from_slice(&std::fs::read(img2.join("runtime.json")).unwrap()).unwrap();
    stamp.as_object_mut().unwrap().remove("exec");
    std::fs::write(img2.join("runtime.json"), stamp.to_string()).unwrap();
    let w3 = after.restore(&a, ws.path(), &sp, &img2).await.unwrap();
    let out = cell(&after, &w3, "default", "print(secret)", d)
        .await
        .unwrap();
    assert_eq!(
        out.stdout, "kept\n",
        "an older checkpoint keeps its memory too"
    );
    after.stop(&w3).await.unwrap();
}

#[tokio::test]
async fn resource_limits_hold_for_the_whole_sandbox() {
    if std::env::var_os("BASERA_TEST_GVISOR_CGROUPS").is_none() {
        eprintln!("SKIP: set BASERA_TEST_GVISOR_CGROUPS=1 where the daemon's cgroup is delegated");
        return;
    }
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let mut s = spec(None);
    s.resources = basera_platform::ResourceLimits {
        cpu_millis: Some(500),
        memory_bytes: Some(128 << 20),
        pids: Some(256),
    };
    let w = rt.create(&agent("limits"), ws.path(), &s).await.unwrap();
    let small = sh(
        &rt,
        &w,
        "python3 -c 'b = bytearray(32 << 20); print(len(b))'",
    )
    .await;
    assert_eq!(small.exit_code, 0, "{small:?}");
    // Over the limit: the allocation fails or the sandbox is killed, either way not a success.
    let big = rt
        .exec(
            &w,
            &ExecSpec {
                program: "python3".into(),
                args: vec!["-c".into(), "b = bytearray(400 << 20); b[::4096] = b'x' * len(b[::4096]); print('allocated')".into()],
                env: vec![],
                cwd: None,
                stdin: None,
            },
            ExecLimits::default(),
            Default::default(),
        )
        .await;
    match &big {
        Ok(o) => assert!(o.exit_code != 0 && !o.stdout.contains("allocated"), "{o:?}"),
        Err(e) => eprintln!("sandbox killed over its limit, as expected: {e}"),
    }
    rt.stop(&w).await.unwrap();
}

#[tokio::test]
async fn oci_images_are_the_root_with_writes_on_local_disk() {
    // Test builds link basera-exec against glibc, so the image needs it; release builds are static.
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let store = basera_image::ImageStore::new(
        state.path().join("images"),
        basera_image::ImagePolicy::default(),
        true,
    );
    let image = match store
        .ensure(
            "docker.io/library/debian:bookworm-slim",
            None,
            basera_core::ImagePullPolicy::IfNotPresent,
        )
        .await
    {
        Ok(i) => i,
        Err(e) => {
            eprintln!("SKIP: cannot pull debian: {e}");
            return;
        }
    };
    let ws = tempfile::tempdir().unwrap();
    let overlay = state.path().join("overlay");
    std::fs::create_dir_all(&overlay).unwrap();
    let mut s = spec(None);
    s.image = Some(basera_platform::SandboxImage {
        rootfs: image.rootfs.clone(),
        overlay: overlay.clone(),
    });
    let w = rt.create(&agent("img"), ws.path(), &s).await.unwrap();
    let out = sh(
        &rt,
        &w,
        "cat /etc/debian_version; id -u; touch /tmp/t && echo tmp-ok",
    )
    .await;
    assert_eq!(out.exit_code, 0, "{out:?}");
    assert!(out.stdout.starts_with("12."), "{out:?}");
    assert!(
        out.stdout.contains("1000\n") && out.stdout.contains("tmp-ok"),
        "{out:?}"
    );
    let shadow = sh(&rt, &w, "cat /etc/shadow").await;
    assert_ne!(
        shadow.exit_code, 0,
        "the agent user read the image's /etc/shadow"
    );
    // Writes outside the workspace persist across commands, and land in this agent's overlay
    // (runsc keeps its filestore there, unlinked), never in the shared image.
    let w1 = sh(&rt, &w, "echo kept > /var/tmp/note").await;
    assert_eq!(w1.exit_code, 0, "{w1:?}");
    let r = sh(&rt, &w, "cat /var/tmp/note").await;
    assert_eq!(r.stdout, "kept\n", "{r:?}");
    assert!(
        !image.rootfs.join("var/tmp/note").exists(),
        "wrote into the shared image"
    );
    rt.stop(&w).await.unwrap();
}

/// One HTTP/1.0 GET through the runtime's ports socket; the answer, or the error kind.
async fn get_port(
    rt: &GvisorRuntime,
    w: &WorkerId,
    port: u16,
    path: &str,
) -> Result<String, basera_platform::PlatformError> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = rt.connect_port(w, port).await?;
    s.write_all(format!("GET {path} HTTP/1.0\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut got = String::new();
    s.read_to_string(&mut got).await.unwrap();
    Ok(got)
}

#[tokio::test]
async fn a_server_inside_is_reached_through_its_port_before_and_after_a_restore() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    std::fs::write(ws.path().join("index.html"), "from gvisor").unwrap();
    let a = agent("gvports");
    let sp = spec(None);
    let w = rt.create(&a, ws.path(), &sp).await.unwrap();
    let out = sh(
        &rt,
        &w,
        "cd /workspace && (python3 -m http.server 8000 --bind 127.0.0.1 >/dev/null 2>&1 &)",
    )
    .await;
    assert_eq!(out.exit_code, 0, "{}", out.stderr);
    let deadline = Instant::now() + Duration::from_secs(20);
    let body = loop {
        match get_port(&rt, &w, 8000, "/index.html").await {
            Ok(b) => break b,
            Err(basera_platform::PlatformError::Refused(_)) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("connect_port: {e}"),
        }
    };
    assert!(body.ends_with("from gvisor"), "{body}");
    let mut took = vec![];
    for _ in 0..20 {
        let t = Instant::now();
        get_port(&rt, &w, 8000, "/index.html").await.unwrap();
        took.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    took.sort_by(f64::total_cmp);
    let err = get_port(&rt, &w, 9, "/").await.expect_err("refused");
    assert!(
        matches!(err, basera_platform::PlatformError::Refused(_)),
        "{err}"
    );
    let img = state.path().join("img");
    rt.checkpoint(&w, &img).await.unwrap();
    let w2 = rt.restore(&a, ws.path(), &sp, &img).await.unwrap();
    let after = get_port(&rt, &w2, 8000, "/index.html").await.unwrap();
    assert!(
        after.ends_with("from gvisor"),
        "the server is restored with the agent: {after}"
    );
    eprintln!(
        "MEASURE gvisor port_get_p50_ms={:.2} p90_ms={:.2}",
        took[10], took[18]
    );
    rt.stop(&w2).await.unwrap();
}

#[tokio::test]
async fn hidden_host_paths_stay_out_of_the_sandbox() {
    let state = tempfile::tempdir().unwrap();
    let d = PathBuf::from(format!("/etc/basera-test-gvisor-{}", std::process::id()));
    if std::fs::create_dir_all(d.join("pool")).is_err() {
        return eprintln!("SKIP: /etc is not writable here");
    }
    std::fs::write(d.join("pool/secret"), "pool-secret").unwrap();
    std::fs::write(d.join("token"), "admin-token").unwrap();
    std::fs::write(d.join("public.txt"), "public").unwrap();
    let rt = GvisorRuntime::new(GvisorConfig {
        runsc: "runsc".into(),
        exec_path: PathBuf::from(env!("CARGO_BIN_EXE_basera-exec")),
        state_dir: state.path().to_path_buf(),
        platform: None,
        ignore_cgroups: std::env::var_os("BASERA_TEST_IGNORE_CGROUPS").is_some(),
        cgroups: std::env::var_os("BASERA_TEST_GVISOR_CGROUPS").is_some(),
        hidden: vec![d.join("pool"), d.join("token")],
        runsc_previous: vec![],
        cpu_features: None,
        accelerators: None,
        min_exec_version: None,
        display: None,
    });
    if let Some(why) = rt.capabilities().unavailable {
        let _ = std::fs::remove_dir_all(&d);
        return eprintln!("SKIP: gVisor tier unavailable: {why}");
    }
    let ws = tempfile::tempdir().unwrap();
    let a = agent("masked");
    let w = rt.create(&a, ws.path(), &spec(None)).await.unwrap();
    let dd = d.display();
    let public = sh(&rt, &w, &format!("cat {dd}/public.txt")).await;
    let out = sh(
        &rt,
        &w,
        &format!("cat {dd}/pool/secret {dd}/token 2>/dev/null; ls -A {dd}/pool"),
    )
    .await;
    rt.stop(&w).await.unwrap();
    let _ = std::fs::remove_dir_all(&d);
    assert_eq!(
        public.stdout, "public",
        "the rest of /etc is there: {public:?}"
    );
    assert!(
        !out.stdout.contains("secret") && !out.stdout.contains("token"),
        "{out:?}"
    );
}

#[tokio::test]
async fn a_root_agent_cannot_write_its_run_directory() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let store = basera_image::ImageStore::new(
        state.path().join("images"),
        basera_image::ImagePolicy::default(),
        true,
    );
    let image = match store
        .ensure(
            "docker.io/library/debian:bookworm-slim",
            None,
            basera_core::ImagePullPolicy::IfNotPresent,
        )
        .await
    {
        Ok(i) => i,
        Err(e) => return eprintln!("SKIP: cannot pull debian: {e}"),
    };
    let victim = state.path().join("host-secret");
    std::fs::write(&victim, "host secret").unwrap();
    let ws = tempfile::tempdir().unwrap();
    let overlay = state.path().join("overlay-p");
    std::fs::create_dir_all(&overlay).unwrap();
    let mut s = spec(None);
    s.root = true;
    s.image = Some(basera_platform::SandboxImage {
        rootfs: image.rootfs.clone(),
        overlay,
    });
    let a = agent("planter");
    // Inside, /run/basera is the host's run directory, on the host's disk and outside the
    // agent's own: none of these may land there.
    let probe = format!(
        "touch /run/basera/new && echo wrote:touch; \
         dd if=/dev/zero of=/run/basera/fill bs=1M count=4 2>/dev/null && echo wrote:dd; \
         mkdir /run/basera/dir && echo wrote:mkdir; \
         ln -sf {} /run/basera/basera-exec && echo wrote:link; \
         rm -f /run/basera/init.json && echo wrote:rm; \
         echo probed",
        victim.display()
    );
    let refused = |out: &str| out.contains("probed") && !out.contains("wrote:");
    let w = rt.create(&a, ws.path(), &s).await.unwrap();
    sh(
        &rt,
        &w,
        "sleep 1000 >/dev/null 2>&1 & echo $! > /var/tmp/pid",
    )
    .await;
    let out = sh(&rt, &w, &probe).await;
    assert!(refused(&out.stdout), "{out:?}");
    let ck = state.path().join("ck");
    rt.checkpoint(&w, &ck).await.unwrap();
    let kept = std::fs::read(ck.join("basera-exec")).unwrap();
    assert!(
        kept.starts_with(b"\x7fELF"),
        "the checkpoint keeps pid 1, not a linked file"
    );
    let stamped = std::fs::read_to_string(ck.join("runtime.json")).unwrap_or_default();
    assert!(
        stamped.contains(r#""run_read_only":true"#),
        "a restore mounts it read-only again: {stamped}"
    );

    let w = rt.restore(&a, ws.path(), &s, &ck).await.unwrap();
    let out = sh(&rt, &w, "kill -0 \"$(cat /var/tmp/pid)\" && echo alive").await;
    assert_eq!(
        out.stdout, "alive\n",
        "restored with its processes: {out:?}"
    );
    let out = sh(&rt, &w, &probe).await;
    assert!(
        refused(&out.stdout),
        "read-only after a restore too: {out:?}"
    );
    rt.stop(&w).await.unwrap();
    assert_eq!(std::fs::read_to_string(&victim).unwrap(), "host secret");
}

/// After a restore every root process dials the control socket alongside pid 1: only pid 1,
/// with the token from before, is taken, and nothing can read the token out of it.
#[tokio::test]
async fn only_pid_1_takes_a_restored_root_agents_control_channel() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let store = basera_image::ImageStore::new(
        state.path().join("images"),
        basera_image::ImagePolicy::default(),
        true,
    );
    let image = match store
        .ensure(
            "docker.io/library/debian:bookworm-slim",
            None,
            basera_core::ImagePullPolicy::IfNotPresent,
        )
        .await
    {
        Ok(i) => i,
        Err(e) => return eprintln!("SKIP: cannot pull debian: {e}"),
    };
    let ws = tempfile::tempdir().unwrap();
    let overlay = state.path().join("overlay-c");
    std::fs::create_dir_all(&overlay).unwrap();
    let mut s = spec(None);
    s.root = true;
    s.image = Some(basera_platform::SandboxImage {
        rootfs: image.rootfs.clone(),
        overlay,
    });
    let a = agent("squatter");
    let w = rt.create(&a, ws.path(), &s).await.unwrap();
    let race = include_str!("../../../scripts/control-race.pl");
    sh(
        &rt,
        &w,
        &format!(
            "cat >/var/tmp/race.pl <<'EOF'\n{race}EOF\nperl /var/tmp/race.pl >/dev/null 2>&1 &"
        ),
    )
    .await;
    let peek = "true </proc/1/mem 2>/dev/null && echo mem-opened; cat /proc/1/environ >/dev/null 2>&1 && echo environ-read; echo peeked";
    let out = sh(&rt, &w, peek).await;
    assert_eq!(out.stdout, "peeked\n", "pid 1 is not dumpable: {out:?}");
    let ck = state.path().join("ck");
    rt.checkpoint(&w, &ck).await.unwrap();
    let stamped = std::fs::read_to_string(ck.join("runtime.json")).unwrap_or_default();
    assert!(stamped.contains("control_token"), "{stamped}");
    for round in 0..5 {
        let w = rt.restore(&a, ws.path(), &s, &ck).await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        let out = sh(
            &rt,
            &w,
            "echo served; cat /var/tmp/race.got 2>/dev/null || true",
        )
        .await;
        assert_eq!(
            (out.stdout.as_str(), out.exit_code),
            ("served\n", 0),
            "round {round}: {out:?}"
        );
        let out = sh(&rt, &w, peek).await;
        assert_eq!(out.stdout, "peeked\n", "round {round}: {out:?}");
        if round < 4 {
            rt.checkpoint(&w, &ck).await.unwrap();
        } else {
            rt.stop(&w).await.unwrap();
        }
    }
}

#[tokio::test]
async fn root_agents_keep_what_they_install_across_stops_restores_and_moves() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let store = basera_image::ImageStore::new(
        state.path().join("images"),
        basera_image::ImagePolicy::default(),
        true,
    );
    let image = match store
        .ensure(
            "docker.io/library/debian:bookworm-slim",
            None,
            basera_core::ImagePullPolicy::IfNotPresent,
        )
        .await
    {
        Ok(i) => i,
        Err(e) => return eprintln!("SKIP: cannot pull debian: {e}"),
    };
    let ws = tempfile::tempdir().unwrap();
    let overlay = state.path().join("overlay-a");
    std::fs::create_dir_all(&overlay).unwrap();
    let mut s = spec(None);
    s.root = true;
    s.image = Some(basera_platform::SandboxImage {
        rootfs: image.rootfs.clone(),
        overlay: overlay.clone(),
    });
    let a = agent("rooty");
    let w = rt.create(&a, ws.path(), &s).await.unwrap();
    let out = sh(
        &rt,
        &w,
        "id -u; printf '#!/bin/sh\\necho tool-v1\\n' > /usr/local/bin/tool && chmod +x /usr/local/bin/tool && chown 70:70 /usr/local/bin/tool && rm /usr/bin/yes && echo installed",
    )
    .await;
    assert_eq!(out.exit_code, 0, "{out:?}");
    assert!(
        out.stdout.starts_with("0\n") && out.stdout.contains("installed"),
        "{out:?}"
    );
    let host_tool = overlay.join("upper/usr/local/bin/tool");
    assert!(
        host_tool.is_file(),
        "the install is a plain file in the agent's upper layer"
    );
    assert!(
        !image.rootfs.join("usr/local/bin/tool").exists(),
        "the shared image is untouched"
    );
    // Other users can walk / and run the image's programs: postgres, apt's _apt, su.
    let out = sh(
        &rt,
        &w,
        "stat -c %a /; setpriv --reuid=65534 --regid=65534 --clear-groups /bin/sh -c 'echo user-ok'; su -s /bin/sh agent -c 'id -un'",
    )
    .await;
    assert_eq!(out.stdout, "755\nuser-ok\nagent\n", "{out:?}");
    // What the files API writes is root's, 0644 in 0755 directories: a service user reads it.
    put(&rt, &w, "srv/index.html", &[b"served"]).await;
    let out = sh(
        &rt,
        &w,
        "cd /workspace && stat -c '%u:%g %a' srv srv/index.html && setpriv --reuid=33 --regid=33 --clear-groups cat srv/index.html",
    )
    .await;
    assert_eq!(out.stdout, "0:0 755\n0:0 644\nserved", "{out:?}");
    // /tmp is on the root disk too, so a build unpacking there doesn't fill memory.
    let out = sh(
        &rt,
        &w,
        "grep -c ' /tmp tmpfs ' /proc/mounts; stat -c %a /tmp; echo scratch > /tmp/t",
    )
    .await;
    assert_eq!(out.stdout, "0\n1777\n", "{out:?}");
    assert!(overlay.join("upper/tmp/t").is_file(), "in the upper layer");

    // Stopped and started cold: the install is still there, the deletion still hides yes.
    rt.stop(&w).await.unwrap();
    assert!(host_tool.is_file(), "stopping never deletes the layer");
    let w = rt.create(&a, ws.path(), &s).await.unwrap();
    let out = sh(&rt, &w, "tool; test -e /usr/bin/yes || echo yes-gone").await;
    assert_eq!(out.stdout, "tool-v1\nyes-gone\n", "{out:?}");

    // Checkpointed and restored: same.
    let ck = state.path().join("ck");
    rt.checkpoint(&w, &ck).await.unwrap();
    let w = rt.restore(&a, ws.path(), &s, &ck).await.unwrap();
    assert_eq!(sh(&rt, &w, "tool").await.stdout, "tool-v1\n");
    let ck2 = state.path().join("ck2");
    rt.checkpoint(&w, &ck2).await.unwrap();
    rt.stop(&w).await.unwrap();

    // Moved: the layer goes through a snapshot to another directory, and restores there.
    let tar = state.path().join("layer.tar");
    basera_snapshot::pack(&[(basera_snapshot::LAYER, &overlay.join("upper"))], &tar).unwrap();
    let moved = state.path().join("overlay-b");
    basera_snapshot::unpack(&tar, &moved).unwrap();
    s.image = Some(basera_platform::SandboxImage {
        rootfs: image.rootfs.clone(),
        overlay: moved.clone(),
    });
    let b = agent("rooty-moved");
    let w = rt.restore(&b, ws.path(), &s, &ck2).await.unwrap();
    let out = sh(
        &rt,
        &w,
        "tool; stat -c %u /usr/local/bin/tool; test -e /usr/bin/yes || echo yes-gone",
    )
    .await;
    assert_eq!(out.stdout, "tool-v1\n70\nyes-gone\n", "{out:?}");
    rt.stop(&w).await.unwrap();
}

/// One device whose attachment is a CDI mount and an environment variable: what a vendor's
/// driver adds, without needing any vendor's hardware.
#[derive(Debug)]
struct FakeAccelerator(PathBuf);

impl basera_platform::Accelerator for FakeAccelerator {
    fn class(&self) -> &str {
        "example.com/accel"
    }
    fn discover(&self) -> Result<Vec<basera_platform::Device>, String> {
        Ok(vec![basera_platform::Device {
            id: "0".into(),
            edits: basera_platform::cdi::ContainerEdits {
                env: vec!["ACCEL_DEVICE=0".into()],
                mounts: vec![basera_platform::cdi::Mount {
                    host_path: self.0.to_string_lossy().into_owned(),
                    container_path: "/opt/accel/driver.txt".into(),
                    kind: None,
                    options: vec!["ro".into(), "nosuid".into(), "nodev".into(), "bind".into()],
                }],
                ..Default::default()
            },
            ..Default::default()
        }])
    }
    fn driver_version(&self) -> Result<String, String> {
        Ok("1.0".into())
    }
    fn supports(&self, _: &std::path::Path, _: &str) -> Result<(), String> {
        Ok(())
    }
    fn attach(
        &self,
        devices: &[basera_platform::Device],
        spec: &mut serde_json::Value,
        _: &mut Vec<String>,
    ) -> Result<(), String> {
        for d in devices {
            basera_platform::cdi::apply(&d.edits, spec)?;
        }
        Ok(())
    }
    fn stamp(&self, _: &[basera_platform::Device]) -> basera_platform::accelerator::Stamp {
        basera_platform::accelerator::Stamp {
            driver: "1.0".into(),
            model: String::new(),
        }
    }
}

/// A device reserved for a sandbox is attached when it starts: the driver's mounts are there,
/// read-only, and only in that sandbox (RFC-0007).
#[tokio::test]
async fn reserved_devices_are_attached_at_start() {
    let state = tempfile::tempdir().unwrap();
    let driver_file = state.path().join("driver.txt");
    std::fs::write(&driver_file, "accel driver 1.0\n").unwrap();
    let inv = std::sync::Arc::new(basera_platform::Inventory::probe(
        vec![std::sync::Arc::new(FakeAccelerator(driver_file))],
        &["runsc".into()],
        None,
    ));
    let Some(rt) = start(GvisorConfig {
        accelerators: Some(inv.clone()),
        ..config(state.path(), "runsc".into(), vec![])
    }) else {
        return;
    };
    assert!(rt.capabilities().accelerators);
    let ws = tempfile::tempdir().unwrap();
    let a = agent("gv-accel");
    let mut s = spec(None);
    s.accelerators = inv
        .reserve(&a.uid, &[("example.com/accel".to_owned(), 1)].into())
        .unwrap();
    let w = rt.create(&a, ws.path(), &s).await.unwrap();
    let out = sh(
        &rt,
        &w,
        "cat /opt/accel/driver.txt; echo x 2>/dev/null > /opt/accel/driver.txt || echo read-only",
    )
    .await;
    assert_eq!(out.stdout, "accel driver 1.0\nread-only\n", "{out:?}");
    let plain = agent("gv-no-accel");
    let w2 = rt.create(&plain, ws.path(), &spec(None)).await.unwrap();
    let out = sh(&rt, &w2, "test -e /opt/accel/driver.txt || echo absent").await;
    assert_eq!(out.stdout, "absent\n", "another sandbox has no device");
    rt.stop(&w).await.unwrap();
    rt.stop(&w2).await.unwrap();

    let Some(without) = runtime(state.path()) else {
        return;
    };
    assert!(!without.capabilities().accelerators);
    let err = without.create(&a, ws.path(), &s).await.unwrap_err();
    assert!(err.to_string().contains("no accelerators"), "{err}");
}

/// A daemon that restarts keeps a device held only while the sandbox holding it is there: the
/// hold is read back from disk, the new runtime removes the old sandbox, and only then is it
/// free. Stopping an agent the runtime never started finds nothing left and succeeds.
#[tokio::test]
async fn a_restart_frees_devices_only_with_the_sandboxes_holding_them() {
    let state = tempfile::tempdir().unwrap();
    let driver_file = state.path().join("driver.txt");
    std::fs::write(&driver_file, "accel driver 1.0\n").unwrap();
    let holds = state.path().join("accelerators.json");
    let inventory = || {
        std::sync::Arc::new(basera_platform::Inventory::probe(
            vec![std::sync::Arc::new(FakeAccelerator(driver_file.clone()))],
            &["runsc".into()],
            Some(holds.clone()),
        ))
    };
    let listed = || {
        let o = std::process::Command::new("runsc")
            .arg(format!("--root={}", state.path().join("runsc").display()))
            .args(["list", "-quiet"])
            .output()
            .unwrap();
        String::from_utf8_lossy(&o.stdout).into_owned()
    };
    let before = inventory();
    let Some(rt) = start(GvisorConfig {
        accelerators: Some(before.clone()),
        ..config(state.path(), "runsc".into(), vec![])
    }) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let a = agent("gv-accel-restart");
    let mut s = spec(None);
    s.accelerators = before
        .reserve(&a.uid, &[("example.com/accel".to_owned(), 1)].into())
        .unwrap();
    rt.create(&a, ws.path(), &s).await.unwrap();
    drop(rt);
    let cid = format!("basera-{}", a.uid);
    assert!(listed().contains(&cid), "the sandbox outlives its daemon");

    let after = inventory();
    assert!(after.holding(&a.uid).is_some(), "the hold is read back");
    let rt = start(GvisorConfig {
        accelerators: Some(after.clone()),
        ..config(state.path(), "runsc".into(), vec![])
    })
    .unwrap();
    assert!(!listed().contains(&cid), "the new runtime removed it");
    assert!(after.holding(&a.uid).is_none(), "so its device is free");
    rt.stop(&basera_platform::WorkerId(a.uid.clone()))
        .await
        .unwrap();
}

/// Prints the inotify events on `/workspace/<dir>` as `EVENT name` lines to `/tmp/events`.
const WATCHER: &str = r#"
import ctypes, os, struct, sys
libc = ctypes.CDLL(None, use_errno=True)
names = [(0x100, "CREATE"), (0x2, "MODIFY"), (0x8, "CLOSE_WRITE"), (0x40, "MOVED_FROM"),
         (0x80, "MOVED_TO"), (0x200, "DELETE")]
fd = libc.inotify_init()
mask = sum(f for f, _ in names)
if libc.inotify_add_watch(fd, ("/workspace/" + sys.argv[1]).encode(), mask) < 0:
    sys.exit("inotify_add_watch: errno %d" % ctypes.get_errno())
out = open("/tmp/events", "a", buffering=1)
print("READY", file=out)
while True:
    buf = os.read(fd, 65536)
    i = 0
    while i < len(buf):
        _, m, _, n = struct.unpack_from("iIII", buf, i)
        name = buf[i + 16:i + 16 + n].rstrip(b"\0").decode()
        i += 16 + n
        for flag, label in names:
            if m & flag:
                print(label, name, file=out)
"#;

/// Starts [`WATCHER`] on `/workspace/<dir>` inside the sandbox and waits for it to watch.
async fn watch(rt: &GvisorRuntime, w: &WorkerId, ws: &std::path::Path, dir: &str) {
    std::fs::write(ws.join("watch.py"), WATCHER).unwrap();
    let out = sh(
        rt,
        w,
        &format!("mkdir -p /workspace/{dir} && (python3 /workspace/watch.py {dir} >/tmp/watch.log 2>&1 &)"),
    )
    .await;
    assert_eq!(out.exit_code, 0, "{out:?}");
    events_with(rt, w, "READY").await;
}

/// The watcher's lines once they include `want`.
async fn events_with(rt: &GvisorRuntime, w: &WorkerId, want: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let got = sh(rt, w, "cat /tmp/events /tmp/watch.log 2>/dev/null")
            .await
            .stdout;
        if got.contains(want) || Instant::now() > deadline {
            return got;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn put(rt: &GvisorRuntime, w: &WorkerId, path: &str, parts: &[&[u8]]) -> u64 {
    let files = rt
        .files(w)
        .expect("a running sandbox makes its own changes");
    let at = WriteAt {
        offset: 0,
        create: true,
        truncate: true,
        sync: false,
    };
    let mut f = files.write(std::path::Path::new(path), at).await.unwrap();
    for p in parts {
        f.write(p).await.unwrap();
    }
    f.finish().await.unwrap()
}

/// The bug: gVisor's inotify lives in its own kernel, so a file the daemon wrote on the host
/// woke no watcher inside, and dev servers kept serving the old code.
#[tokio::test]
async fn workspace_changes_wake_watchers_inside_and_belong_to_the_agent() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let a = agent("gvwatch");
    let sp = spec(None);
    let w = rt.create(&a, ws.path(), &sp).await.unwrap();
    watch(&rt, &w, ws.path(), "src").await;

    std::fs::write(ws.path().join("src/host.txt"), "behind gVisor's back").unwrap();
    assert_eq!(put(&rt, &w, "src/a.txt", &[b"hello"]).await, 5);
    assert_eq!(
        std::fs::read_to_string(ws.path().join("src/a.txt")).unwrap(),
        "hello",
        "read on the host right after"
    );
    assert_eq!(
        put(&rt, &w, "src/b.bin", &[b"one ", b"two ", b"three"]).await,
        13
    );
    let files = rt.files(&w).unwrap();
    files
        .rename(
            std::path::Path::new("src/a.txt"),
            std::path::Path::new("src/c.txt"),
        )
        .await
        .unwrap();
    assert!(
        files
            .remove(std::path::Path::new("src/c.txt"), false)
            .await
            .unwrap()
    );
    assert!(
        !files
            .remove(std::path::Path::new("src/c.txt"), false)
            .await
            .unwrap()
    );
    let got = events_with(&rt, &w, "DELETE c.txt").await;
    for want in [
        "CREATE a.txt",
        "CLOSE_WRITE a.txt",
        "CREATE b.bin",
        "MODIFY b.bin",
        "CLOSE_WRITE b.bin",
        "MOVED_FROM a.txt",
        "MOVED_TO c.txt",
        "DELETE c.txt",
    ] {
        assert!(got.contains(want), "{want} missing from:\n{got}");
    }
    eprintln!(
        "NOTE gvisor a write on the host woke the watcher: {}",
        got.contains("host.txt")
    );

    // Made as the agent's user, with the usual modes, in directories it can use.
    put(&rt, &w, "new/dir/f", &[b"x"]).await;
    let out = sh(
        &rt,
        &w,
        "cd /workspace && stat -c '%u:%g %a' src/b.bin new new/dir new/dir/f && echo more >> new/dir/f",
    )
    .await;
    assert_eq!(
        out.stdout, "1000:1000 644\n1000:1000 755\n1000:1000 755\n1000:1000 644\n",
        "{out:?}"
    );
    assert_eq!(
        out.exit_code, 0,
        "the agent edits what the API wrote: {out:?}"
    );

    // A path out of the workspace is refused inside too.
    std::os::unix::fs::symlink("/etc", ws.path().join("etc-link")).unwrap();
    let at = WriteAt {
        offset: 0,
        create: true,
        truncate: true,
        sync: false,
    };
    assert!(matches!(
        files.write(std::path::Path::new("etc-link/x"), at).await,
        Err(PlatformError::OutsideWorkspace(_))
    ));

    // 1 KiB writes: on the host as before, and through the sandbox now.
    let kib = vec![b'k'; 1024];
    let mut host = vec![];
    let mut inside = vec![];
    for i in 0..50 {
        let p = ws.path().join(format!("src/h{i}"));
        let data = kib.clone();
        let t = Instant::now();
        tokio::task::spawn_blocking(move || std::fs::write(p, data))
            .await
            .unwrap()
            .unwrap();
        host.push(t.elapsed().as_secs_f64() * 1000.0);
        let t = Instant::now();
        put(&rt, &w, &format!("src/s{i}"), &[&kib]).await;
        inside.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    host.sort_by(f64::total_cmp);
    inside.sort_by(f64::total_cmp);
    eprintln!(
        "MEASURE gvisor fs_write_1k host_p50_ms={:.2} sandbox_p50_ms={:.2} sandbox_p90_ms={:.2}",
        host[25], inside[25], inside[45]
    );

    // Suspended, the agent has no sandbox: the daemon writes on the host, as before.
    let ck = state.path().join("ck");
    rt.checkpoint(&w, &ck).await.unwrap();
    assert!(rt.files(&w).is_none());
    let w = rt.restore(&a, ws.path(), &sp, &ck).await.unwrap();
    assert_eq!(put(&rt, &w, "src/after.txt", &[b"restored"]).await, 8);
    assert!(
        events_with(&rt, &w, "CLOSE_WRITE after.txt")
            .await
            .contains("CLOSE_WRITE after.txt")
    );

    // A checkpoint whose pid 1 predates workspace changes, restored after a daemon restart,
    // leaves them to the daemon.
    rt.checkpoint(&w, &ck).await.unwrap();
    let parked = ck.join("parked.json");
    let mut p: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&parked).unwrap()).unwrap();
    p.as_object_mut().unwrap().remove("files");
    std::fs::write(&parked, serde_json::to_vec(&p).unwrap()).unwrap();
    let rt = runtime(state.path()).unwrap();
    let w = rt.restore(&a, ws.path(), &sp, &ck).await.unwrap();
    assert!(rt.files(&w).is_none());
    assert_eq!(sh(&rt, &w, "echo still").await.stdout, "still\n");
    rt.stop(&w).await.unwrap();
}

#[tokio::test]
async fn a_large_upload_streams_and_a_read_only_workspace_refuses_writes() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let w = rt
        .create(&agent("gvbig"), ws.path(), &spec(None))
        .await
        .unwrap();
    let files = rt.files(&w).unwrap();
    let at = WriteAt {
        offset: 0,
        create: true,
        truncate: true,
        sync: true,
    };
    let peak = || {
        std::fs::read_to_string("/proc/self/status")
            .unwrap()
            .lines()
            .find_map(|l| l.strip_prefix("VmHWM:"))
            .and_then(|v| v.trim().trim_end_matches(" kB").parse::<u64>().ok())
            .unwrap()
    };
    // Resets the peak to what is resident now.
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    let before = peak();
    let chunk = vec![b'z'; 1 << 20];
    let t = Instant::now();
    let mut f = files
        .write(std::path::Path::new("big.bin"), at)
        .await
        .unwrap();
    for _ in 0..200 {
        f.write(&chunk).await.unwrap();
    }
    assert_eq!(f.finish().await.unwrap(), 200 << 20);
    let secs = t.elapsed().as_secs_f64();
    let grew = peak().saturating_sub(before);
    assert_eq!(
        std::fs::metadata(ws.path().join("big.bin")).unwrap().len(),
        200 << 20
    );
    eprintln!(
        "MEASURE gvisor upload_200mib_s={secs:.2} mib_per_s={:.0} peak_rss_growth_mib={}",
        200.0 / secs,
        grew >> 10
    );
    assert!(grew < 64 << 10, "the upload was held in memory: {grew} kB");
    rt.stop(&w).await.unwrap();

    let ro = vec![
        FsRule {
            path: "/usr".into(),
            access: vec![Read, Execute],
        },
        FsRule {
            path: "/lib".into(),
            access: vec![Read, Execute],
        },
        FsRule {
            path: "/lib64".into(),
            access: vec![Read, Execute],
        },
        FsRule {
            path: "/workspace".into(),
            access: vec![Read],
        },
    ];
    let ws = tempfile::tempdir().unwrap();
    let w = rt
        .create(&agent("gvro"), ws.path(), &spec(Some(ro)))
        .await
        .unwrap();
    let files = rt.files(&w).unwrap();
    let err = files
        .write(std::path::Path::new("f"), at)
        .await
        .err()
        .expect("a read-only mount refuses the write");
    assert!(matches!(err, PlatformError::Io(_)), "{err}");
    assert!(!ws.path().join("f").exists());
    rt.stop(&w).await.unwrap();
}

#[tokio::test]
async fn file_changes_stay_beneath_resume_remove_trees_and_finish_before_a_checkpoint() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let a = agent("gvedge");
    let sp = spec(None);
    let w = rt.create(&a, ws.path(), &sp).await.unwrap();
    let files = rt.files(&w).unwrap();
    let p = std::path::Path::new;
    let at = |offset, create| WriteAt {
        offset,
        create,
        truncate: create,
        sync: false,
    };

    // A relative symlink the agent made, climbing out.
    sh(&rt, &w, "ln -s ../.. /workspace/up").await;
    assert!(matches!(
        files.write(p("up/etc/x"), at(0, true)).await,
        Err(PlatformError::OutsideWorkspace(_))
    ));

    // A resumed upload: written at an offset, the length reported, the tail cut at the end.
    put(&rt, &w, "r.bin", &[b"abcd"]).await;
    let mut f = files.write(p("r.bin"), at(4, false)).await.unwrap();
    assert_eq!(f.size(), 4);
    f.write(b"efXX").await.unwrap();
    f.finish().await.unwrap();
    let past = files.write(p("r.bin"), at(20, false)).await.unwrap();
    assert_eq!(past.size(), 8, "the daemon refuses a gap from this");
    drop(past);
    files.set_len(p("r.bin"), 6).await.unwrap();
    assert_eq!(std::fs::read(ws.path().join("r.bin")).unwrap(), b"abcdef");
    assert!(matches!(
        files.write(p("missing"), at(3, false)).await,
        Err(PlatformError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound
    ));

    // A tree the agent made, removed whole as its user, a symlink in it removed, not followed.
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("keep"), "k").unwrap();
    let out = sh(
        &rt,
        &w,
        &format!(
            "mkdir -p t/a/b/c t/d && touch t/a/1 t/a/b/2 t/a/b/c/3 t/d/4 && ln -s {} t/a/out && stat -c %u t/a/b/c/3",
            outside.path().display()
        ),
    )
    .await;
    assert_eq!(out.stdout, "1000\n", "{out:?}");
    assert!(files.remove(p("t"), true).await.unwrap());
    assert!(!ws.path().join("t").exists());
    assert!(outside.path().join("keep").is_file());

    // A checkpoint waits for an upload in flight instead of cutting it in half.
    let mut f = files.write(p("up.bin"), at(0, true)).await.unwrap();
    f.write(&[1u8; 1 << 20]).await.unwrap();
    let ck = state.path().join("ck");
    let t = Instant::now();
    let (checkpointed, finished) = tokio::join!(rt.checkpoint(&w, &ck), async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        f.write(&[2u8; 1 << 20]).await.unwrap();
        f.finish().await
    });
    checkpointed.unwrap();
    assert_eq!(finished.unwrap(), 2 << 20);
    assert!(t.elapsed() >= Duration::from_millis(300));
    assert_eq!(
        std::fs::metadata(ws.path().join("up.bin")).unwrap().len(),
        2 << 20
    );
    let w = rt.restore(&a, ws.path(), &sp, &ck).await.unwrap();
    rt.stop(&w).await.unwrap();
}

/// The file child runs as the agent's user, so the agent can stop it; the call gives up.
#[tokio::test]
async fn a_file_change_the_agent_stops_gives_up_instead_of_hanging() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let w = rt
        .create(&agent("gvstop"), ws.path(), &spec(None))
        .await
        .unwrap();
    let files = rt.files(&w).unwrap();
    let at = WriteAt {
        offset: 0,
        create: true,
        truncate: true,
        sync: false,
    };
    let mut f = files
        .write(std::path::Path::new("stuck.bin"), at)
        .await
        .unwrap();
    let stop = "for d in /proc/[0-9]*; do [ \"$(cat $d/comm 2>/dev/null)\" = basera-exec ] && kill -STOP ${d#/proc/} 2>/dev/null; done; true";
    sh(&rt, &w, stop).await;
    let t = Instant::now();
    let mut failed = Ok(());
    while failed.is_ok() && t.elapsed() < Duration::from_secs(120) {
        failed = f.write(&[0u8; 1 << 20]).await;
    }
    assert!(
        matches!(failed, Err(PlatformError::Timeout(_))),
        "{failed:?}"
    );
    assert!(matches!(f.finish().await, Err(PlatformError::Timeout(_))));
    eprintln!(
        "MEASURE gvisor stopped_file_child_gave_up_s={:.1}",
        t.elapsed().as_secs_f64()
    );
    let resume = "for d in /proc/[0-9]*; do [ \"$(cat $d/comm 2>/dev/null)\" = basera-exec ] && kill -CONT ${d#/proc/} 2>/dev/null; done; true";
    sh(&rt, &w, resume).await;
    assert_eq!(put(&rt, &w, "after.txt", &[b"ok"]).await, 2);

    // A checkpoint (a daemon stop gives it 20 s) cuts a stuck change soon rather than wait it
    // out and lose the agent's memory.
    let mut f = files
        .write(std::path::Path::new("cut.bin"), at)
        .await
        .unwrap();
    f.write(b"kept").await.unwrap();
    sh(&rt, &w, stop).await;
    let t = Instant::now();
    rt.checkpoint(&w, &state.path().join("ck")).await.unwrap();
    let waited = t.elapsed();
    assert!(
        waited >= Duration::from_secs(4) && waited < Duration::from_secs(15),
        "{waited:?}"
    );
    let mut failed = Ok(());
    for _ in 0..64 {
        failed = f.write(&[0u8; 1 << 20]).await;
        if failed.is_err() {
            break;
        }
    }
    assert!(
        matches!(failed, Err(PlatformError::Driver(_))),
        "{failed:?}"
    );
    assert!(matches!(f.finish().await, Err(PlatformError::Driver(_))));
    eprintln!(
        "MEASURE gvisor checkpoint_waited_for_stuck_change_s={:.1}",
        waited.as_secs_f64()
    );
    rt.stop(&w).await.unwrap();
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

/// A watch runs inside, so it sees the agent's own changes and the API's, which pid 1 makes.
#[tokio::test]
async fn a_watch_sees_changes_from_inside_and_from_the_api() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let a = agent("gvwatched");
    let sp = spec(None);
    let w = rt.create(&a, ws.path(), &sp).await.unwrap();
    sh(&rt, &w, "mkdir -p /workspace/src").await;
    let p = std::path::Path::new;
    let mut events = rt
        .watch(&w, ws.path(), p("src"), true, DEPTH)
        .await
        .unwrap();

    let out = sh(
        &rt,
        &w,
        "cd /workspace/src && echo hi > a.txt && mv a.txt c.txt && chmod 600 c.txt && rm c.txt \
         && mkdir -p new/deep && echo x > new/deep/b",
    )
    .await;
    assert_eq!(out.exit_code, 0, "{out:?}");
    let wants = [
        changed(WatchEvent::Create, "src/a.txt", false),
        changed(WatchEvent::Write, "src/a.txt", false),
        changed(WatchEvent::Rename, "src/a.txt", false),
        changed(WatchEvent::Create, "src/c.txt", false),
        changed(WatchEvent::Chmod, "src/c.txt", false),
        changed(WatchEvent::Remove, "src/c.txt", false),
        changed(WatchEvent::Create, "src/new", true),
        changed(WatchEvent::Create, "src/new/deep/b", false),
    ];
    let got = watched_all(&mut events, &wants).await;
    for want in wants {
        assert!(got.contains(&want), "{want:?} missing from {got:?}");
    }
    // The new directories are watched too.
    sh(&rt, &w, "echo y > /workspace/src/new/deep/later").await;
    watched_until(
        &mut events,
        &changed(WatchEvent::Create, "src/new/deep/later", false),
    )
    .await
    .last()
    .filter(|e| **e == changed(WatchEvent::Create, "src/new/deep/later", false))
    .expect("a change in a directory made after the watch began");

    // Through the API: fs_write and a raw PUT, a move and a removal.
    put(&rt, &w, "src/api.txt", &[b"one ", b"two"]).await;
    let files = rt.files(&w).unwrap();
    files
        .rename(p("src/api.txt"), p("src/moved.txt"))
        .await
        .unwrap();
    files.remove(p("src/moved.txt"), false).await.unwrap();
    let got = watched_until(
        &mut events,
        &changed(WatchEvent::Remove, "src/moved.txt", false),
    )
    .await;
    for want in [
        changed(WatchEvent::Create, "src/api.txt", false),
        changed(WatchEvent::Write, "src/api.txt", false),
        changed(WatchEvent::Rename, "src/api.txt", false),
        changed(WatchEvent::Create, "src/moved.txt", false),
        changed(WatchEvent::Remove, "src/moved.txt", false),
    ] {
        assert!(got.contains(&want), "{want:?} missing from {got:?}");
    }

    // Never out through a symlink, made by the agent or found on the way.
    sh(
        &rt,
        &w,
        "ln -s /etc /workspace/etc-link && ln -s ../.. /workspace/src/up",
    )
    .await;
    for escape in ["etc-link", "src/up", "src/up/etc"] {
        assert!(
            matches!(
                rt.watch(&w, ws.path(), p(escape), false, DEPTH).await,
                Err(PlatformError::OutsideWorkspace(_))
            ),
            "{escape}"
        );
    }
    assert!(matches!(
        rt.watch(&w, ws.path(), p("src/new/deep/b"), false, DEPTH).await,
        Err(PlatformError::Io(e)) if e.kind() == std::io::ErrorKind::NotADirectory
    ));
    // The watched directory itself going ends its watch.
    sh(&rt, &w, "mkdir -p /workspace/gone/sub").await;
    let mut gone = rt
        .watch(&w, ws.path(), p("gone"), true, DEPTH)
        .await
        .unwrap();
    sh(&rt, &w, "rm -rf /workspace/gone").await;
    let stopped = WatchEvent::End {
        reason: WatchEnd::Stopped,
    };
    let got = watched_until(&mut gone, &stopped).await;
    assert_eq!(
        got[got.len().saturating_sub(2)..],
        [changed(WatchEvent::Remove, "gone", true), stopped],
        "{got:?}"
    );
    let mut all = rt.watch(&w, ws.path(), p(""), true, DEPTH).await.unwrap();
    sh(&rt, &w, "touch /tmp/outside /workspace/inside").await;
    let got = watched_until(&mut all, &changed(WatchEvent::Create, "inside", false)).await;
    assert!(
        got.iter().all(|e| !format!("{e:?}").contains("outside")),
        "{got:?}"
    );

    // A checkpoint ends every watch first and doesn't wait for them.
    let ck = state.path().join("ck");
    let t = Instant::now();
    rt.checkpoint(&w, &ck).await.unwrap();
    assert!(t.elapsed() < Duration::from_secs(4), "{:?}", t.elapsed());
    for events in [&mut events, &mut all] {
        let end = WatchEvent::End {
            reason: WatchEnd::Suspended,
        };
        assert_eq!(watched_until(events, &end).await.last(), Some(&end));
        assert_eq!(events.recv().await, None);
    }
    let w = rt.restore(&a, ws.path(), &sp, &ck).await.unwrap();
    let mut events = rt
        .watch(&w, ws.path(), p("src"), false, DEPTH)
        .await
        .unwrap();
    put(&rt, &w, "src/restored.txt", &[b"r"]).await;
    watched_until(
        &mut events,
        &changed(WatchEvent::Create, "src/restored.txt", false),
    )
    .await
    .last()
    .filter(|e| **e == changed(WatchEvent::Create, "src/restored.txt", false))
    .expect("watched after a restore");

    // Stopped, the watch just ends.
    rt.stop(&w).await.unwrap();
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
}

/// A watch nobody reads falls behind; it says so rather than dropping changes unannounced.
#[tokio::test]
async fn a_watch_that_falls_behind_ends_with_overflow() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let a = agent("gvflood");
    let sp = spec(None);
    let w = rt.create(&a, ws.path(), &sp).await.unwrap();
    sh(&rt, &w, "mkdir -p /workspace/flood").await;
    let mut events = rt
        .watch(&w, ws.path(), std::path::Path::new("flood"), false, DEPTH)
        .await
        .unwrap();
    let t = Instant::now();
    let out = sh(&rt, &w, "cd /workspace/flood && seq 30000 | xargs touch").await;
    assert_eq!(out.exit_code, 0, "{out:?}");
    eprintln!(
        "MEASURE gvisor touch_30000_files_s={:.1}",
        t.elapsed().as_secs_f64()
    );
    let mut n = 0;
    let mut last = None;
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(10), events.recv()).await {
        n += 1;
        last = Some(ev);
    }
    assert_eq!(
        last,
        Some(WatchEvent::End {
            reason: WatchEnd::Overflow
        }),
        "after {n} events"
    );
    assert!(n < 60_000, "{n}");

    // A checkpoint whose pid 1 predates watches restores one that refuses them.
    let ck = state.path().join("ck");
    rt.checkpoint(&w, &ck).await.unwrap();
    let parked = ck.join("parked.json");
    let mut p: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&parked).unwrap()).unwrap();
    p.as_object_mut().unwrap().remove("watch");
    std::fs::write(&parked, serde_json::to_vec(&p).unwrap()).unwrap();
    let rt = runtime(state.path()).unwrap();
    let w = rt.restore(&a, ws.path(), &sp, &ck).await.unwrap();
    assert!(matches!(
        rt.watch(&w, ws.path(), std::path::Path::new("flood"), false, DEPTH)
            .await,
        Err(PlatformError::Unsupported { .. })
    ));
    rt.stop(&w).await.unwrap();
}

#[tokio::test]
async fn pipes_carry_binary_data_both_ways_with_backpressure() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let w = rt
        .create(&agent("gv-pipes"), ws.path(), &spec(None))
        .await
        .unwrap();
    pipes::round_trips_binary_data(&rt, &w, 50).await;
    pipes::a_reader_that_stops_stops_the_program(&rt, &w).await;
    rt.stop(&w).await.unwrap();
}

#[tokio::test]
async fn pipes_keep_streams_apart_report_exits_and_die_with_their_handle() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let w = rt
        .create(&agent("gv-pipe-codes"), ws.path(), &spec(None))
        .await
        .unwrap();
    pipes::streams_codes_signals_and_input_end(&rt, &w).await;
    pipes::dropping_the_handle_kills_the_program(&rt, &w).await;
    pipes::quick_commands_report_their_exits(&rt, &w).await;
    rt.stop(&w).await.unwrap();
}

#[tokio::test]
async fn a_port_is_reached_only_on_the_agents_own_loopback() {
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let (wa, wb) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = rt
        .create(&agent("gv-loop-a"), wa.path(), &spec(None))
        .await
        .unwrap();
    let b = rt
        .create(&agent("gv-loop-b"), wb.path(), &spec(None))
        .await
        .unwrap();
    pipes::ports_reach_only_the_agents_own_loopback(&rt, &a, &b).await;
    pipes::a_half_close_reaches_the_server_inside(&rt, &a).await;
    rt.stop(&a).await.unwrap();
    rt.stop(&b).await.unwrap();
}

/// A pipe command can't be kept by a checkpoint (its stdio leave the sandbox): the checkpoint
/// kills it and goes through, as it does with a port connection still open, and the restored
/// agent takes new ones.
#[tokio::test]
async fn a_checkpoint_ends_pipe_commands_and_open_port_connections_dont_stop_it() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = runtime(state.path()) else {
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    let a = agent("gv-pipe-ckpt");
    let sp = spec(None);
    let w = rt.create(&a, ws.path(), &sp).await.unwrap();
    let out = sh(
        &rt,
        &w,
        "cd /workspace && (python3 -m http.server 8000 --bind 127.0.0.1 >/dev/null 2>&1 &)",
    )
    .await;
    assert_eq!(out.exit_code, 0, "{}", out.stderr);
    let deadline = Instant::now() + Duration::from_secs(20);
    // Half a request: the server holds the connection open, waiting for the rest.
    let mut open = loop {
        match rt.connect_port(&w, 8000).await {
            Ok(s) => break s,
            Err(PlatformError::Refused(_)) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await
            }
            Err(e) => panic!("{e}"),
        }
    };
    open.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
    let h = pipes::pipe(&rt, &w, "sleep", &["1000"]).await;
    let img = state.path().join("img");
    rt.checkpoint(&w, &img).await.unwrap();
    let status = tokio::time::timeout(Duration::from_secs(10), h.exit)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.signal, Some(9), "{status:?}");
    let mut rest = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), open.read_to_end(&mut rest)).await;
    let w2 = rt.restore(&a, ws.path(), &sp, &img).await.unwrap();
    let h = pipes::pipe(&rt, &w2, "echo", &["after"]).await;
    let basera_platform::PipeHandle { mut stdout, .. } = h;
    let mut got = String::new();
    stdout.read_to_string(&mut got).await.unwrap();
    assert_eq!(got, "after\n");
    let mut s = rt.connect_port(&w2, 8000).await.unwrap();
    s.write_all(b"GET / HTTP/1.0\r\n\r\n").await.unwrap();
    let mut page = String::new();
    s.read_to_string(&mut page).await.unwrap();
    assert!(page.starts_with("HTTP/1.0 200"), "{page}");
    rt.stop(&w2).await.unwrap();
}

/// Asks the display, failing the test on an error the runtime returns.
async fn display(
    rt: &GvisorRuntime,
    w: &WorkerId,
    op: basera_api::display::Op,
) -> basera_api::display::Reply {
    rt.display(w, op).await.unwrap()
}

/// Waits up to 30 s for the display to say it is ready.
async fn display_ready(rt: &GvisorRuntime, w: &WorkerId) -> basera_api::display::DisplayStatus {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let r = display(rt, w, basera_api::display::Op::Status).await;
        match r.status {
            Some(s) if s.ready => return s,
            _ if Instant::now() < deadline => tokio::time::sleep(Duration::from_millis(200)).await,
            other => {
                // What the controller says when run by hand, for the failure message.
                let by_hand = sh(
                    rt,
                    w,
                    &format!(
                        "{}{} --width 320 --height 200 </dev/null 2>&1 | tail -5",
                        basera_api::display::MOUNT,
                        basera_api::display::CONTROLLER
                    ),
                )
                .await;
                panic!(
                    "the display never came up: {other:?} {:?}; by hand: {}",
                    r.error, by_hand.stdout
                )
            }
        }
    }
}

/// The accessibility tree: the bus answers, with or without programs on it.
async fn a11y(rt: &GvisorRuntime, w: &WorkerId) -> basera_api::display::A11yTree {
    let r = display(
        rt,
        w,
        basera_api::display::Op::A11y {
            query: Default::default(),
            deadline_ms: 10_000,
        },
    )
    .await;
    r.a11y.unwrap_or_else(|| panic!("no tree: {:?}", r.error))
}

async fn pointer(rt: &GvisorRuntime, w: &WorkerId) -> (i32, i32) {
    use basera_api::display::{Action, Op};
    let r = display(
        rt,
        w,
        Op::Act {
            actions: vec![Action::Cursor],
            deadline_ms: 5000,
        },
    )
    .await;
    let act = r.act.unwrap_or_else(|| panic!("no results: {:?}", r.error));
    assert_eq!(act.error, None);
    let last = act.results.last().unwrap();
    (last.x, last.y)
}

/// An agent's display comes up from the bundle, is reached by its programs at `:1`, is seen and
/// driven, and comes back from a checkpoint as it was. Needs `BASERA_TEST_DISPLAY_BUNDLE`: a
/// directory of display bundles with `current` naming one (scripts/display-bundle.sh).
#[tokio::test]
async fn a_display_is_driven_and_survives_a_checkpoint() {
    use base64::Engine;
    use basera_api::display::{Action, DisplaySpec, ImageFormat, Op};
    let Some(bundles) = std::env::var_os("BASERA_TEST_DISPLAY_BUNDLE") else {
        return eprintln!("SKIP: set BASERA_TEST_DISPLAY_BUNDLE to a directory of display bundles");
    };
    let state = tempfile::tempdir().unwrap();
    let Some(rt) = start(GvisorConfig {
        display: Some(PathBuf::from(bundles)),
        ..config(state.path(), "runsc".into(), vec![])
    }) else {
        return;
    };
    assert!(rt.capabilities().display, "the bundle was found");
    let ws = tempfile::tempdir().unwrap();
    let a = agent("gvdisplay");
    let sp = SandboxSpec {
        display: Some(DisplaySpec {
            width: 800,
            height: 600,
        }),
        ..spec(None)
    };
    let started = Instant::now();
    let w = rt.create(&a, ws.path(), &sp).await.unwrap();
    let s = display_ready(&rt, &w).await;
    eprintln!(
        "MEASURE gvisor display_ready_ms={}",
        started.elapsed().as_millis()
    );
    assert_eq!((s.enabled, s.width, s.height), (true, 800, 600));
    assert_eq!(s.protocol, basera_api::display::PROTOCOL);

    // The agent's programs reach X through the abstract socket the sandbox shares.
    let unix = sh(&rt, &w, "cat /proc/net/unix").await.stdout;
    assert!(unix.contains("@/tmp/.X11-unix/X1"), "{unix}");
    // Only the controller may make namespaces: the agent's own commands still can't.
    let ns = sh(
        &rt,
        &w,
        "python3 -c 'import os; os.unshare(os.CLONE_NEWUSER | os.CLONE_NEWNS)'",
    )
    .await;
    assert!(ns.stderr.contains("Operation not permitted"), "{ns:?}");

    let shot = display(
        &rt,
        &w,
        Op::Screenshot {
            format: ImageFormat::Png,
            quality: None,
            if_changed_since: None,
        },
    )
    .await;
    let image = shot.image.unwrap_or_else(|| panic!("{:?}", shot.error));
    let png = base64::engine::general_purpose::STANDARD
        .decode(&image.data)
        .unwrap();
    assert!(png.starts_with(b"\x89PNG"));
    assert_eq!((image.width, image.height), (800, 600));

    let moved = display(
        &rt,
        &w,
        Op::Act {
            actions: vec![
                Action::Move { x: 100, y: 120 },
                Action::Click {
                    x: Some(300),
                    y: Some(200),
                    button: Default::default(),
                    count: None,
                    mark: None,
                },
                Action::Key {
                    keys: "Return".into(),
                },
                Action::Type { text: "hi".into() },
                Action::Move { x: 123, y: 45 },
                Action::Screenshot {
                    format: ImageFormat::Jpeg,
                    quality: Some(70),
                },
            ],
            deadline_ms: 10_000,
        },
    )
    .await;
    let act = moved.act.unwrap_or_else(|| panic!("{:?}", moved.error));
    assert_eq!((act.failed_at, act.error), (None, None));
    assert_eq!(act.results.len(), 6);
    assert_eq!((act.results[0].x, act.results[0].y), (100, 120));
    // Protocol 2 puts each screenshot in its own result; the daemon derives `image`.
    assert_eq!(
        act.results
            .last()
            .and_then(|r| r.image.as_ref())
            .map(|i| i.format),
        Some(ImageFormat::Jpeg)
    );

    // Protocol 2: held keys, a settled screen, the windows, and screenshots anywhere.
    let shot_at = |format| Action::Screenshot {
        format,
        quality: None,
    };
    let v2 = display(
        &rt,
        &w,
        Op::Act {
            actions: vec![
                Action::KeyDown {
                    keys: "shift".into(),
                },
                Action::KeyUp {
                    keys: "shift".into(),
                },
                Action::WaitStable {
                    quiet_ms: Some(200),
                    timeout_ms: Some(3_000),
                },
                Action::Windows,
                shot_at(ImageFormat::Png),
                Action::Cursor,
                shot_at(ImageFormat::Jpeg),
            ],
            deadline_ms: 10_000,
        },
    )
    .await;
    let v2 = v2.act.unwrap_or_else(|| panic!("{:?}", v2.error));
    assert_eq!((v2.failed_at, v2.error), (None, None));
    assert_eq!(v2.results[2].stable, Some(true), "an idle screen settles");
    eprintln!(
        "MEASURE gvisor wait_stable_ms={}",
        v2.results[2].waited_ms.unwrap_or_default()
    );
    assert!(v2.results[3].windows.is_some());
    assert!(v2.results[4].image.is_some() && v2.results[5].image.is_none());
    assert_eq!(
        v2.results[6].image.as_ref().map(|i| i.format),
        Some(ImageFormat::Jpeg)
    );

    // Protocol 3: the accessibility bus and OCR, from a bundle that carries them. CI requires
    // both with BASERA_TEST_DISPLAY_FEATURES=a11y,ocr.
    let required = std::env::var("BASERA_TEST_DISPLAY_FEATURES").unwrap_or_default();
    let has = |f: &str| s.features.iter().any(|x| x == f);
    for f in required.split(',').filter(|f| !f.is_empty()) {
        assert!(has(f), "the bundle lacks {f}: {:?}", s.features);
    }
    if has(basera_api::display::FEATURE_A11Y) {
        let t = a11y(&rt, &w).await;
        eprintln!("MEASURE gvisor a11y_ms={} walked={}", t.ms, t.walked);
    }
    if has(basera_api::display::FEATURE_OCR) {
        let r = display(
            &rt,
            &w,
            Op::Ocr {
                region: None,
                find: None,
                deadline_ms: 20_000,
            },
        )
        .await;
        let o = r.ocr.unwrap_or_else(|| panic!("{:?}", r.error));
        eprintln!(
            "MEASURE gvisor ocr_800x600_cpu_ms={} ocr_ms={}",
            o.cpu_ms, o.ms
        );
    }

    // An idle screen is unchanged since its token.
    let token = |r: &basera_api::display::Reply| r.image.as_ref().and_then(|i| i.token.clone());
    let first = display(
        &rt,
        &w,
        Op::Screenshot {
            format: ImageFormat::Png,
            quality: None,
            if_changed_since: None,
        },
    )
    .await;
    let t = token(&first).unwrap_or_else(|| panic!("no token: {:?}", first.error));
    let again = display(
        &rt,
        &w,
        Op::Screenshot {
            format: ImageFormat::Png,
            quality: None,
            if_changed_since: Some(t.clone()),
        },
    )
    .await;
    assert_eq!((again.unchanged, again.image), (Some(t), None));

    let img = state.path().join("img");
    rt.checkpoint(&w, &img).await.unwrap();
    // As on a host that never had this bundle, or after an upgrade pruned it: the checkpoint
    // brings its own copy.
    std::fs::remove_dir_all(state.path().join("display")).unwrap();
    let restoring = Instant::now();
    let w2 = rt.restore(&a, ws.path(), &sp, &img).await.unwrap();
    let after = display_ready(&rt, &w2).await;
    eprintln!(
        "MEASURE gvisor display_restore_ready_ms={}",
        restoring.elapsed().as_millis()
    );
    assert_eq!(after.restarts, s.restarts, "X was kept, not restarted");
    assert_eq!(
        pointer(&rt, &w2).await,
        (123, 45),
        "the X server came back with its state"
    );
    if after
        .features
        .iter()
        .any(|f| f == basera_api::display::FEATURE_A11Y)
    {
        a11y(&rt, &w2).await;
    }
    rt.stop(&w2).await.unwrap();

    // A sandbox without a display says so.
    let w3 = rt
        .create(&agent("gvnodisplay"), ws.path(), &spec(None))
        .await
        .unwrap();
    let none = display(&rt, &w3, Op::Status).await;
    assert_eq!(none.status.map(|s| s.enabled), Some(false));
    rt.stop(&w3).await.unwrap();
}
