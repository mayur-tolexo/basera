//! Backends for operating systems Basera does not support yet. They compile everywhere and
//! fail every call with a message naming the planned mechanism.

use crate::driver::*;
use crate::probe::{HostReport, PROBE_NAMES, Probe, ProbeStatus};
use async_trait::async_trait;
use basera_core::{Checkpoint, Isolation, PolicyLayers, Tier};
use std::path::{Path, PathBuf};

const PLATFORM: &str = std::env::consts::OS;

fn planned(what: &'static str) -> &'static str {
    match (PLATFORM, what) {
        ("macos", "fs policy") => "planned: Seatbelt (XNU Sandbox) profiles",
        ("macos", _) => "planned: Apple Virtualization framework",
        ("windows", "fs policy") => "planned: AppContainer",
        ("windows", _) => "planned: Hyper-V or WSL2",
        _ => "Phase 1 supports Linux only",
    }
}

fn unsupported<T>(what: &'static str) -> Result<T, PlatformError> {
    Err(PlatformError::Unsupported {
        what,
        platform: PLATFORM,
        hint: planned(what),
    })
}

#[derive(Debug, Default)]
pub struct StubIsolator;

#[async_trait]
impl Isolator for StubIsolator {
    fn capabilities(&self) -> RuntimeCapabilities {
        RuntimeCapabilities {
            tier: Tier::Microvm,
            isolation: Isolation::TenantBoundary,
            exec: false,
            processes: false,
            interpreter: false,
            egress: false,
            transparent_egress: false,
            freeze: false,
            images: false,
            pty: false,
            pipes: false,
            ports: false,
            accelerators: false,
            display: false,
            checkpoint: Checkpoint::None,
            unavailable: Some(planned("sandboxes").into()),
        }
    }
    async fn create(
        &self,
        _: &AgentRef,
        _: &Path,
        _: &SandboxSpec,
    ) -> Result<WorkerId, PlatformError> {
        unsupported("sandboxes")
    }
    async fn exec(
        &self,
        _: &WorkerId,
        _: &ExecSpec,
        _: ExecLimits,
        _: ExecIo,
    ) -> Result<ExecOutput, PlatformError> {
        unsupported("sandboxes")
    }
    async fn interpreter_run(
        &self,
        _: &WorkerId,
        _: &InterpreterRequest,
        _: Option<InterpreterSink>,
    ) -> Result<InterpreterOutput, PlatformError> {
        unsupported("sandboxes")
    }
    async fn stop(&self, _: &WorkerId) -> Result<(), PlatformError> {
        unsupported("sandboxes")
    }
    async fn stats(&self, _: &WorkerId) -> Result<SandboxStats, PlatformError> {
        unsupported("sandboxes")
    }
}

#[derive(Debug, Default)]
pub struct StubSnapshotter;

#[async_trait]
impl Snapshotter for StubSnapshotter {
    fn capabilities(&self) -> Checkpoint {
        Checkpoint::None
    }
    async fn checkpoint(&self, _: &AgentRef, _: &WorkerId) -> Result<SnapshotRef, PlatformError> {
        unsupported("snapshots")
    }
    async fn restore(&self, _: &SnapshotRef, _: &WorkerId) -> Result<(), PlatformError> {
        unsupported("snapshots")
    }
}

#[derive(Debug, Default)]
pub struct StubNetPolicy;

#[async_trait]
impl NetPolicy for StubNetPolicy {
    fn capabilities(&self) -> NetPolicyCapabilities {
        NetPolicyCapabilities {
            default_deny: false,
            port_rules: false,
            host_rules: false,
        }
    }
    async fn attach(&self, _: &AgentRef, _: &PolicyLayers) -> Result<(), PlatformError> {
        unsupported("network policy")
    }
    async fn detach(&self, _: &AgentRef) -> Result<(), PlatformError> {
        unsupported("network policy")
    }
}

#[derive(Debug, Default)]
pub struct StubFsPolicy;

#[async_trait]
impl FsPolicy for StubFsPolicy {
    fn capabilities(&self) -> FsPolicyCapabilities {
        FsPolicyCapabilities {
            landlock_abi: None,
            stacked_layers: false,
        }
    }
    async fn apply(&self, _: &AgentRef, _: &PolicyLayers) -> Result<(), PlatformError> {
        unsupported("fs policy")
    }
    async fn mount_workspace(&self, _: &AgentRef) -> Result<PathBuf, PlatformError> {
        unsupported("fs policy")
    }
    async fn scrub(&self, _: &WorkerId) -> Result<(), PlatformError> {
        unsupported("fs policy")
    }
}

#[cfg(unix)]
fn kernel_release() -> String {
    // SAFETY: uname fills a caller-owned struct; release is NUL-terminated on success.
    unsafe {
        let mut u: libc::utsname = std::mem::zeroed();
        if libc::uname(&mut u) != 0 {
            return "unknown".into();
        }
        std::ffi::CStr::from_ptr(u.release.as_ptr())
            .to_string_lossy()
            .into_owned()
    }
}

#[cfg(not(unix))]
fn kernel_release() -> String {
    "unknown".into()
}

pub fn host_report() -> HostReport {
    HostReport {
        os: PLATFORM.into(),
        arch: std::env::consts::ARCH.into(),
        kernel: kernel_release(),
        probes: PROBE_NAMES
            .iter()
            .map(|n| Probe::new(n, ProbeStatus::Unsupported, "Linux-only in Phase 1"))
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stubs_fail_with_unsupported() {
        let err = StubIsolator.stop(&WorkerId("w".into())).await.unwrap_err();
        assert!(matches!(err, PlatformError::Unsupported { .. }), "{err}");
        let err = StubFsPolicy.scrub(&WorkerId("w".into())).await.unwrap_err();
        assert!(err.to_string().contains(PLATFORM), "{err}");
    }

    #[test]
    fn stub_report_lists_every_probe() {
        let r = host_report();
        for n in PROBE_NAMES {
            assert_eq!(
                r.probe(n).map(|p| p.status),
                Some(ProbeStatus::Unsupported),
                "{n}"
            );
        }
    }
}
