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
