//! The seam between Basera's core and the operating system. The core only talks to the
//! traits here; each OS crate implements them, and [`stub`] covers the rest.

pub mod driver;
pub mod probe;
pub mod stub;

pub use driver::{
    AgentRef, ExecOutput, ExecSpec, FsPolicy, FsPolicyCapabilities, Isolator, NetPolicy,
    NetPolicyCapabilities, PlatformError, RuntimeCapabilities, SandboxStats, SnapshotRef,
    Snapshotter, WorkerId,
};
pub use probe::{HostReport, Probe, ProbeStatus};
