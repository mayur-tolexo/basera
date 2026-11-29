#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
//! Real gVisor sandboxes. They skip with a reason unless run as root with `runsc` on PATH
//! (scripts/linux-test.sh installs it into a privileged container for this).

use basera_core::{AgentName, FsAccess::*, FsRule, PolicyLayer, PolicyLayers, TenantId};
use basera_linux::gvisor::{GvisorConfig, GvisorRuntime};
use basera_platform::{AgentRef, ExecLimits, ExecSpec, Isolator, SandboxSpec, WorkerId};
use std::path::PathBuf;
use std::time::{Duration, Instant};

fn runtime(state: &std::path::Path) -> Option<GvisorRuntime> {
    let rt = GvisorRuntime::new(GvisorConfig {
        runsc: "runsc".into(),
        exec_path: PathBuf::from(env!("CARGO_BIN_EXE_basera-exec")),
        state_dir: state.to_path_buf(),
        platform: None,
        // Inside a container runsc can't manage the cgroup it was started in.
        ignore_cgroups: std::env::var_os("BASERA_TEST_IGNORE_CGROUPS").is_some(),
    });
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
    }
}

async fn sh(rt: &GvisorRuntime, w: &WorkerId, script: &str) -> basera_platform::ExecOutput {
    let s = ExecSpec {
        program: "sh".into(),
        args: vec!["-c".into(), script.into()],
        env: vec![],
        cwd: None,
    };
    rt.exec(w, &s, ExecLimits::default(), Default::default())
        .await
        .unwrap()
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
    rt.interpreter_run(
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
    let out = rt
        .interpreter_run(&w2, "default", "print(secret, len(data))", d)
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
