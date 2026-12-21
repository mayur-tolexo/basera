//! A skeleton sandbox driver. Copy this crate, fill in the four places marked `YOUR ISOLATION`,
//! and register it in `crates/baserad/src/bootstrap.rs` (see `README.md` next to this file).
//!
//! It compiles and runs as is, and refuses every sandbox: `capabilities()` reports it unavailable
//! and `create` fails closed, so an agent pointed at it gets a clear error instead of running
//! without isolation.

use async_trait::async_trait;
use basera_core::{Checkpoint, Isolation, Tier};
use basera_platform::{
    AgentRef, ExecIo, ExecLimits, ExecOutput, ExecSpec, InterpreterOutput, Isolator, PlatformError,
    RuntimeCapabilities, SandboxSpec, SandboxStats, WorkerId,
};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// What the driver keeps per running sandbox. Add your handle here: a pid, a VM id, a URL.
#[derive(Debug)]
struct Worker {
    agent: AgentRef,
    workspace: PathBuf,
}

/// The driver. One instance serves every agent of its runtime class.
#[derive(Debug, Default)]
pub struct ExampleRuntime {
    workers: Mutex<HashMap<WorkerId, Worker>>,
}

impl ExampleRuntime {
    fn with_worker<T>(
        &self,
        id: &WorkerId,
        f: impl FnOnce(&Worker) -> T,
    ) -> Result<T, PlatformError> {
        let workers = self
            .workers
            .lock()
            .map_err(|_| PlatformError::Driver("worker table poisoned".into()))?;
        workers
            .get(id)
            .map(f)
            .ok_or_else(|| PlatformError::NotFound(id.0.clone()))
    }
}

/// YOUR ISOLATION (2 of 4): start a sandbox with `workspace` at /workspace, enforcing all three
/// of `spec.layers` and `spec.resources`. Anything you can't enforce is an error, never skipped.
fn start_sandbox(
    agent: &AgentRef,
    workspace: &Path,
    spec: &SandboxSpec,
) -> Result<(), PlatformError> {
    let _ = (agent, workspace, spec);
    Err(PlatformError::Driver(
        "the example runtime cannot start sandboxes yet".into(),
    ))
}

#[async_trait]
impl Isolator for ExampleRuntime {
    fn capabilities(&self) -> RuntimeCapabilities {
        RuntimeCapabilities {
            tier: Tier::Microvm,
            // Report what the boundary really is: AccessControl if agents share the host kernel.
            isolation: Isolation::TenantBoundary,
            exec: true,
            processes: false,
            // false keeps `interpreter_run` out of the agents' tool list.
            interpreter: false,
            // false: the sandbox must then have no network at all.
            egress: false,
            transparent_egress: false,
            freeze: false,
            images: false,
            // false: agents get no terminal (`attach`).
            pty: false,
            // false: `attach?pty=false` answers 501 (`pipe` is never called).
            pipes: false,
            // false: an agent's shared ports answer 501 (`connect_port` is never called).
            ports: false,
            // false: agents asking for `resources.accelerators` are refused.
            accelerators: false,
            display: false,
            checkpoint: Checkpoint::None,
            // YOUR ISOLATION (1 of 4): probe the host and return None once it works here.
            unavailable: Some(
                "the example runtime is a skeleton: implement create, exec and stop".into(),
            ),
        }
    }

    async fn create(
        &self,
        agent: &AgentRef,
        workspace: &Path,
        spec: &SandboxSpec,
    ) -> Result<WorkerId, PlatformError> {
        start_sandbox(agent, workspace, spec)?;
        let id = WorkerId(format!("{}-{}", agent.name, agent.uid));
        self.workers
            .lock()
            .map_err(|_| PlatformError::Driver("worker table poisoned".into()))?
            .insert(
                id.clone(),
                Worker {
                    agent: agent.clone(),
                    workspace: workspace.to_owned(),
                },
            );
        Ok(id)
    }

    async fn exec(
        &self,
        worker: &WorkerId,
        spec: &ExecSpec,
        limits: ExecLimits,
        io: ExecIo,
    ) -> Result<ExecOutput, PlatformError> {
        let (agent, workspace) =
            self.with_worker(worker, |w| (w.agent.clone(), w.workspace.clone()))?;
        // YOUR ISOLATION (3 of 4): run `spec.program` inside the sandbox. Stream output to
        // `io.sink`, honour `io.signals`, kill the whole process tree at `limits.timeout`, and
        // cap each stream at `limits.max_output` (setting `truncated`). A program that never
        // started is `setup_failure`, not an error; a non-zero exit is just `exit_code`.
        let _ = (agent, workspace, spec, limits, io);
        Err(PlatformError::Driver(
            "the example runtime cannot run programs yet".into(),
        ))
    }

    async fn interpreter_run(
        &self,
        _worker: &WorkerId,
        _req: &basera_platform::InterpreterRequest,
        _sink: Option<basera_platform::InterpreterSink>,
    ) -> Result<InterpreterOutput, PlatformError> {
        Err(PlatformError::Unsupported {
            what: "interpreter",
            platform: "the example runtime",
            hint: "use exec with python3",
        })
    }

    async fn stop(&self, worker: &WorkerId) -> Result<(), PlatformError> {
        let removed = self
            .workers
            .lock()
            .map_err(|_| PlatformError::Driver("worker table poisoned".into()))?
            .remove(worker);
        // YOUR ISOLATION (4 of 4): tear the sandbox down; nothing it started may survive. Stopping
        // one that is already gone succeeds, because the daemon may stop it twice after a crash.
        let _ = removed;
        Ok(())
    }

    async fn stats(&self, worker: &WorkerId) -> Result<SandboxStats, PlatformError> {
        self.with_worker(worker, |_| SandboxStats::default())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use basera_platform::ResourceLimits;
    use basera_policy::Layers;

    fn agent() -> AgentRef {
        AgentRef {
            tenant: basera_core::TenantId::new("acme").unwrap(),
            name: basera_core::AgentName::new("a1").unwrap(),
            uid: "u1".into(),
        }
    }

    fn spec() -> SandboxSpec {
        SandboxSpec {
            layers: Layers::default(),
            resources: ResourceLimits::default(),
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

    #[test]
    fn a_skeleton_says_it_is_unavailable() {
        let caps = ExampleRuntime::default().capabilities();
        assert!(caps.unavailable.unwrap().contains("skeleton"));
    }

    #[tokio::test]
    async fn create_fails_closed_and_unknown_workers_are_not_found() {
        let rt = ExampleRuntime::default();
        assert!(
            rt.create(&agent(), Path::new("/tmp"), &spec())
                .await
                .is_err()
        );
        let ghost = WorkerId("ghost".into());
        let exec = rt
            .exec(
                &ghost,
                &ExecSpec::default(),
                ExecLimits::default(),
                ExecIo::default(),
            )
            .await;
        assert!(matches!(exec, Err(PlatformError::NotFound(_))));
        assert!(rt.stop(&ghost).await.is_ok());
    }
}
