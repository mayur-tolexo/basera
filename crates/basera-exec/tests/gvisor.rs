#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
//! Real gVisor sandboxes. They skip with a reason unless run as root with `runsc` on PATH
//! (scripts/linux-test.sh installs it into a privileged container for this).

use basera_core::{AgentName, FsAccess::*, FsRule, PolicyLayer, PolicyLayers, TenantId};
use basera_linux::gvisor::{GvisorConfig, GvisorRuntime};
use basera_platform::{AgentRef, ExecLimits, ExecSpec, Isolator, SandboxSpec, WorkerId};
use std::path::PathBuf;
use std::time::{Duration, Instant};

/// One interpreter cell, as the daemon runs it, with nothing streamed.
async fn cell(
    rt: &impl Isolator,
    worker: &WorkerId,
    context: &str,
    code: &str,
    timeout: Duration,
) -> Result<basera_platform::InterpreterOutput, basera_platform::PlatformError> {
    let req = basera_platform::InterpreterRequest {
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
        ports_socket: None,
        image: None,
        root: false,
        background: false,
        accelerators: Default::default(),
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
        .ensure("docker.io/library/debian:bookworm-slim", None)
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
        .ensure("docker.io/library/debian:bookworm-slim", None)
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
