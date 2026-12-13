use std::process::Command;

#[test]
fn doctor_json_reports_every_probe() {
    let out = Command::new(env!("CARGO_BIN_EXE_basera"))
        .args(["doctor", "--json"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: basera_platform::HostReport = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report.os, std::env::consts::OS);
    for name in basera_platform::probe::PROBE_NAMES {
        assert!(report.probe(name).is_some(), "missing {name}");
    }
}

/// `doctor --accelerators` on a host with one GPU in its CDI specs and a runsc that supports
/// another driver: it says so and exits 1, and a target driver that runsc supports passes.
#[cfg(target_os = "linux")]
#[test]
fn doctor_checks_accelerators_against_runsc_and_a_target_driver() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let p = |n: &str| dir.path().join(n);
    std::fs::create_dir(p("cdi")).unwrap();
    std::fs::write(
        p("cdi/nvidia.yaml"),
        "cdiVersion: 0.5.0\nkind: nvidia.com/gpu\ndevices:\n- name: \"0\"\n  containerEdits:\n    deviceNodes: [{path: /dev/nvidia0, type: c, major: 195, minor: 0}]\n",
    )
    .unwrap();
    std::fs::write(p("version"), "550.54.15\n").unwrap();
    std::fs::write(
        p("runsc"),
        "#!/bin/sh\ncase \"$1\" in --version) echo 'runsc version release-test';; nvproxy) echo 550.54.20;; esac\n",
    )
    .unwrap();
    std::fs::set_permissions(p("runsc"), std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(
        p("basera.toml"),
        format!(
            "[gvisor]\nrunsc = \"{}\"\nrunsc_previous = []\n[accelerators]\ncdi_dirs = [\"{}\"]\nnvidia.driver_version_file = \"{}\"\n",
            p("runsc").display(),
            p("cdi").display(),
            p("version").display()
        ),
    )
    .unwrap();
    let doctor = |extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_basera"))
            .args(["doctor", "--accelerators", "--json", "--config"])
            .arg(p("basera.toml"))
            .args(extra)
            .env("NVIDIA_VISIBLE_DEVICES", "0")
            .output()
            .unwrap()
    };
    let out = doctor(&[]);
    assert_eq!(
        out.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v[0]["class"], "nvidia.com/gpu");
    assert_eq!(v[0]["devices"].as_array().unwrap().len(), 1);
    assert_eq!(v[0]["driver"], "550.54.15");
    assert_eq!(
        v[0]["runsc"][0]["refused"],
        "driver 550.54.15 is not supported by runsc release-test"
    );
    let out = doctor(&["--driver", "550.54.20"]);
    assert!(
        out.status.success(),
        "a driver upgrade to a supported version"
    );
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(v[0]["runsc"][0]["refused"].is_null(), "{v}");
}
