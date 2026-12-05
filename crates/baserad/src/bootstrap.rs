//! What makes a fresh daemon usable with no setup: the runtimes this host supports, a
//! `RuntimeClass` for each with its capabilities in status, and a `default` AgentClass for the
//! host owner.

use crate::config::Config;
use async_trait::async_trait;
use basera_api::GROUP;
use basera_core::{Checkpoint, Isolation, Tier};
use basera_platform::{
    AgentRef, ExecIo, ExecLimits, ExecOutput, ExecSpec, InterpreterOutput, Isolator, PlatformError,
    RuntimeCapabilities, SandboxSpec, SandboxStats, WorkerId,
};
use basera_store::{Apply, Key, Store};
use serde_json::json;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const LIGHT: &str = "light";
pub const GVISOR: &str = "gvisor";

/// Stands in for a driver this host cannot run, so callers get the reason instead of a
/// missing-driver error.
#[derive(Debug)]
pub struct Unavailable(pub String);

#[async_trait]
impl Isolator for Unavailable {
    fn capabilities(&self) -> RuntimeCapabilities {
        RuntimeCapabilities {
            tier: Tier::Light,
            isolation: Isolation::AccessControl,
            exec: true,
            processes: true,
            interpreter: true,
            egress: true,
            freeze: false,
            images: false,
            pty: false,
            ports: false,
            checkpoint: Checkpoint::FilesystemOnly,
            unavailable: Some(self.0.clone()),
        }
    }
    async fn create(
        &self,
        _: &AgentRef,
        _: &Path,
        _: &SandboxSpec,
    ) -> Result<WorkerId, PlatformError> {
        Err(PlatformError::Driver(self.0.clone()))
    }
    async fn exec(
        &self,
        _: &WorkerId,
        _: &ExecSpec,
        _: ExecLimits,
        _: ExecIo,
    ) -> Result<ExecOutput, PlatformError> {
        Err(PlatformError::Driver(self.0.clone()))
    }
    async fn interpreter_run(
        &self,
        _: &WorkerId,
        _: &basera_platform::InterpreterRequest,
        _: Option<basera_platform::InterpreterSink>,
    ) -> Result<InterpreterOutput, PlatformError> {
        Err(PlatformError::Driver(self.0.clone()))
    }
    async fn stop(&self, _: &WorkerId) -> Result<(), PlatformError> {
        Ok(())
    }
    async fn stats(&self, _: &WorkerId) -> Result<SandboxStats, PlatformError> {
        Ok(SandboxStats::default())
    }
}

/// `basera-exec` next to the running `baserad`, which is how releases and `cargo build` lay
/// them out.
pub fn default_exec_path() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|d| d.join("basera-exec")))
        .unwrap_or_else(|| PathBuf::from("basera-exec"))
}

#[cfg(target_os = "linux")]
pub fn runtimes(config: &Config) -> HashMap<String, Arc<dyn Isolator>> {
    use basera_linux::light::{LightConfig, LightRuntime};
    let mut cfg = LightConfig::new(
        config
            .light
            .exec_path
            .clone()
            .unwrap_or_else(default_exec_path),
    );
    cfg.cgroups = config.light.cgroups;
    cfg.allow_without_cgroup = config.light.allow_without_cgroup;
    cfg.allow_root = config.light.allow_root;
    cfg.trace = config.light.trace;
    cfg.hidden = config.hidden_paths();
    let light = LightRuntime::new(cfg);
    if let Some(why) = basera_platform::Isolator::capabilities(&light).unavailable {
        tracing::warn!(reason = %why, "the Light tier is unavailable on this host");
    }
    use basera_linux::gvisor::{GvisorConfig, GvisorRuntime};
    let gvisor = GvisorRuntime::new(GvisorConfig {
        runsc: config.gvisor.runsc.clone(),
        exec_path: config
            .light
            .exec_path
            .clone()
            .unwrap_or_else(default_exec_path),
        state_dir: config.daemon.state_dir.join("gvisor"),
        platform: config.gvisor.platform.clone(),
        cgroups: config.gvisor.cgroups,
        ignore_cgroups: config.gvisor.ignore_cgroups,
        hidden: config.hidden_paths(),
        runsc_previous: config.gvisor.runsc_previous(),
        cpu_features: config.gvisor.cpu_features.clone(),
    });
    if let Some(why) = basera_platform::Isolator::capabilities(&gvisor).unavailable {
        tracing::info!(reason = %why, "the gVisor tier is unavailable on this host");
    }
    HashMap::from([
        (LIGHT.to_string(), Arc::new(light) as Arc<dyn Isolator>),
        (GVISOR.to_string(), Arc::new(gvisor) as Arc<dyn Isolator>),
    ])
}

#[cfg(not(target_os = "linux"))]
pub fn runtimes(_: &Config) -> HashMap<String, Arc<dyn Isolator>> {
    let why = format!(
        "the Light tier needs a Linux kernel and this is {}; run baserad in a Linux VM or the Docker image (see the README)",
        std::env::consts::OS
    );
    HashMap::from([(
        LIGHT.to_string(),
        Arc::new(Unavailable(why)) as Arc<dyn Isolator>,
    )])
}

fn ensure(
    store: &Store,
    tenant: &str,
    kind: &str,
    name: &str,
    spec: serde_json::Value,
) -> anyhow::Result<()> {
    let key = Key {
        tenant,
        group: GROUP,
        kind,
        name,
    };
    if store.get(key)?.is_none() {
        store.apply(Apply {
            key,
            api_version: "basera.dev/v1alpha1",
            spec: &spec,
            labels: &Default::default(),
            initial_status: json!({}),
            expected_rv: None,
            principal: "bootstrap",
            uid: None,
        })?;
        tracing::info!(kind, name, tenant, "created default");
    }
    Ok(())
}

/// Light where it can run; on a root daemon (a gVisor host) the default class uses gvisor.
fn default_runtime(runtimes: &HashMap<String, Arc<dyn Isolator>>) -> &'static str {
    let ok = |name: &str| {
        runtimes
            .get(name)
            .is_some_and(|r| r.capabilities().unavailable.is_none())
    };
    if !ok(LIGHT) && ok(GVISOR) {
        GVISOR
    } else {
        LIGHT
    }
}

pub fn ensure_defaults(
    store: &Store,
    runtimes: &HashMap<String, Arc<dyn Isolator>>,
    config: &Config,
) -> anyhow::Result<()> {
    for (driver, rt) in runtimes {
        ensure(store, "", "RuntimeClass", driver, json!({"driver": driver}))?;
        // Status always reflects this host and this binary, so rewrite it on every start.
        let status = json!({"capabilities": rt.capabilities()});
        store.update_status(
            Key {
                tenant: "",
                group: GROUP,
                kind: "RuntimeClass",
                name: driver,
            },
            status,
            None,
            "bootstrap",
            |_, _| Ok(()),
        )?;
    }
    if let Some(owner) = &config.host.owner_tenant {
        ensure(
            store,
            owner.as_str(),
            "AgentClass",
            "default",
            json!({"runtimeClass": default_runtime(runtimes), "idleTimeout": config.agents.idle_timeout}),
        )?;
    }
    Ok(())
}
