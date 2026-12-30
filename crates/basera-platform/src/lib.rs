//! The seam between Basera's core and the operating system. The core only talks to the
//! traits here; each OS crate implements them, and [`stub`] covers the rest.

pub mod accelerator;
pub mod cdi;
pub mod driver;
pub mod kernel;
pub mod mounts;
pub mod probe;
pub mod stub;

pub use accelerator::{Accelerator, Device, Held, Inventory};
pub use basera_policy::wire::{WatchChange, WatchEnd, WatchEvent};
pub use driver::{
    AgentRef, Chunk, ExecIo, ExecLimits, ExecOutput, ExecSpec, ExitStatus, FileWriter, FsPolicy,
    FsPolicyCapabilities, INTERRUPT_GRACE, InterpreterContext, InterpreterError, InterpreterEvent,
    InterpreterOutput, InterpreterRequest, InterpreterResult, InterpreterSink, Isolator,
    MAX_CELL_OUTPUT, MAX_COMMAND, MAX_CONTEXTS, MAX_STDIN, NetPolicy, NetPolicyCapabilities,
    PipeHandle, PlatformError, PortStream, PtyHandle, PtyInput, PtySize, Resized, ResourceLimits,
    RuntimeCapabilities, SandboxImage, SandboxSpec, SandboxStats, SetupFailure, Signal,
    SnapshotRef, Snapshotter, TraceEvent, TransparentNet, WorkerId, WorkspaceFiles, WriteAt,
    default_shell, short_hostname, signal_name,
};
pub use probe::{HostReport, Probe, ProbeStatus};
