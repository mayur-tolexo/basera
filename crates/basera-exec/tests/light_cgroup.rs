#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
//! Resource limits with a delegated cgroup. Taking over the cgroup moves this test process, so
//! these tests live in their own binary. They skip unless the host delegates a cgroup v2 subtree
//! (scripts/linux-test.sh provides one with --cgroupns=private).

use basera_core::{AgentName, PolicyLayers, TenantId};
use basera_linux::light::{LightConfig, LightRuntime};
use basera_platform::{AgentRef, ExecLimits, ExecSpec, Isolator, ResourceLimits, SandboxSpec};
use std::path::PathBuf;
use std::time::Instant;

fn runtime() -> Option<LightRuntime> {
    let mut cfg = LightConfig::new(PathBuf::from(env!("CARGO_BIN_EXE_basera-exec")));
    cfg.cgroups = true;
    cfg.allow_without_cgroup = false;
    cfg.allow_root = true;
    let rt = LightRuntime::new(cfg);
    match rt.capabilities().unavailable {
        Some(why) => {
            eprintln!("SKIP: Light tier unavailable: {why}");
            None
        }
        None => Some(rt),
    }
}

#[tokio::test]
async fn memory_cpu_and_pid_limits_hold() {
    let Some(rt) = runtime() else { return };
    let ws = tempfile::tempdir().unwrap();
    let layers = basera_policy::validate(&PolicyLayers {
        platform: basera_policy::platform_default(),
        ..Default::default()
    })
    .unwrap();
    let spec = SandboxSpec {
        layers,
        resources: ResourceLimits {
            cpu_millis: Some(500),
            memory_bytes: Some(64 << 20),
            pids: Some(64),
        },
        min_landlock_abi: 1,
        egress_socket: None,
        transparent: None,
        ports_socket: None,
        image: None,
        root: false,
        background: false,
        accelerators: Default::default(),
        display: None,
        hostname: None,
    };
    let agent = AgentRef {
        tenant: TenantId::new("me").unwrap(),
        name: AgentName::new("limited").unwrap(),
        uid: format!("lim-{}", std::process::id()),
    };
    let id = match rt.create(&agent, ws.path(), &spec).await {
        Ok(id) => id,
        Err(e) if e.to_string().contains("cgroup") => {
            eprintln!("SKIP: no delegated cgroup: {e}");
            return;
        }
        Err(e) => panic!("{e}"),
    };
    let sh = |script: &str| ExecSpec {
        program: "sh".into(),
        args: vec!["-c".into(), script.into()],
        ..Default::default()
    };

    let cg = rt
        .exec(
            &id,
            &sh("cat /proc/self/cgroup"),
            ExecLimits::default(),
            Default::default(),
        )
        .await
        .unwrap();
    assert!(cg.stdout.contains("agent-"), "runs in its own leaf: {cg:?}");

    // 200 MiB of touched memory under a 64 MiB limit: the kernel's OOM killer ends it.
    let big = rt
        .exec(
            &id,
            &sh("python3 -c 'x = bytearray(200 << 20); print(len(x))'"),
            ExecLimits::default(),
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(big.exit_code, 137, "SIGKILL from the OOM killer: {big:?}");
    let small = rt
        .exec(
            &id,
            &sh("python3 -c 'x = bytearray(16 << 20); print(len(x))'"),
            ExecLimits::default(),
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(small.exit_code, 0, "{small:?}");

    let forks = rt
        .exec(
            &id,
            &sh("for i in $(seq 200); do sleep 1 & done; wait"),
            ExecLimits::default(),
            Default::default(),
        )
        .await
        .unwrap();
    assert!(
        !forks.stderr.is_empty(),
        "pids.max stops a fork loop: {forks:?}"
    );

    // The cgroup freezer: a frozen agent's processes don't run, then resume.
    let t = Instant::now();
    rt.freeze(&id).await.unwrap();
    let freeze_ms = t.elapsed().as_secs_f64() * 1000.0;
    let t = Instant::now();
    rt.thaw(&id).await.unwrap();
    let thaw_ms = t.elapsed().as_secs_f64() * 1000.0;
    let ok = rt
        .exec(
            &id,
            &sh("echo thawed"),
            ExecLimits::default(),
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(ok.stdout, "thawed\n");
    eprintln!("MEASURE cgroup freeze_ms={freeze_ms:.3} thaw_ms={thaw_ms:.3}");

    rt.stop(&id).await.unwrap();
}
