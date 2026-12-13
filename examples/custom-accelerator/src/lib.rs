//! A skeleton accelerator driver (RFC-0007). Copy this crate, fill in the three places marked
//! `YOUR VENDOR`, and register it in `accelerator_drivers()` in `crates/baserad/src/bootstrap.rs`
//! (see `README.md` next to this file).
//!
//! It works as is for any device class described by CDI specs: it finds the devices of its kind,
//! attaches them with their CDI edits, and offers them only under the driver versions you list.
//! Basera's router, API and capacity counting need nothing else: they see a class and a count.

use basera_platform::accelerator::{Accelerator, Device, Stamp};
use basera_platform::cdi;
use serde_json::Value;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct ExampleConfig {
    /// The class agents ask for, which is also the CDI `kind` of its specs.
    pub class: String,
    /// Where the host or a device plugin writes CDI specs.
    pub cdi_dirs: Vec<PathBuf>,
    /// Holds the host's driver version.
    pub driver_version_file: PathBuf,
}

/// The driver. One instance serves every device of its class on the host.
#[derive(Debug)]
pub struct ExampleAccelerator {
    cfg: ExampleConfig,
}

impl ExampleAccelerator {
    pub fn new(cfg: ExampleConfig) -> Self {
        Self { cfg }
    }
}

/// YOUR VENDOR (1 of 3): the driver versions gVisor's proxy for your devices supports under
/// `runsc`. NVIDIA's driver asks `runsc nvproxy list-supported-drivers`. Never offer a device
/// under a driver the proxy wasn't built for: its ioctl interface is the isolation boundary.
fn proxy_supports(runsc: &Path, driver: &str) -> Result<(), String> {
    const SUPPORTED: &[&str] = &["1.0.0"];
    if SUPPORTED.contains(&driver) {
        Ok(())
    } else {
        Err(format!(
            "driver {driver} is not supported by {}",
            runsc.display()
        ))
    }
}

/// YOUR VENDOR (2 of 3): the global runsc flags that turn your proxy on, such as
/// `--nvproxy` or `--tpuproxy`.
const PROXY_FLAGS: &[&str] = &["--example-proxy"];

impl Accelerator for ExampleAccelerator {
    fn class(&self) -> &str {
        &self.cfg.class
    }

    fn discover(&self) -> Result<Vec<Device>, String> {
        let specs = cdi::load(&self.cfg.cdi_dirs)?;
        Ok(specs
            .iter()
            .filter(|s| s.kind == self.cfg.class)
            .flat_map(|s| {
                s.devices.iter().map(|d| Device {
                    id: d.name.clone(),
                    // YOUR VENDOR (3 of 3): the model and memory chunks label themselves with,
                    // so `placement.selector` can pick a model.
                    model: d.annotations.get("basera.dev/model").cloned(),
                    memory: d.annotations.get("basera.dev/memory").cloned(),
                    edits: s.container_edits.merged(&d.container_edits),
                })
            })
            .collect())
    }

    fn driver_version(&self) -> Result<String, String> {
        let f = &self.cfg.driver_version_file;
        std::fs::read_to_string(f)
            .map(|v| v.trim().to_owned())
            .map_err(|e| format!("no driver loaded ({}: {e})", f.display()))
    }

    fn supports(&self, runsc: &Path, driver: &str) -> Result<(), String> {
        proxy_supports(runsc, driver)
    }

    fn attach(
        &self,
        devices: &[Device],
        spec: &mut Value,
        args: &mut Vec<String>,
    ) -> Result<(), String> {
        for d in devices {
            cdi::apply(&d.edits, spec)?;
        }
        for f in PROXY_FLAGS {
            if !args.iter().any(|a| a == f) {
                args.push((*f).to_owned());
            }
        }
        Ok(())
    }

    fn stamp(&self, devices: &[Device]) -> Stamp {
        Stamp {
            driver: self.driver_version().unwrap_or_default(),
            model: devices
                .first()
                .and_then(|d| d.model.clone())
                .unwrap_or_default(),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use basera_platform::Inventory;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    const SPEC: &str = r#"{
      "cdiVersion": "0.6.0",
      "kind": "example.com/npu",
      "devices": [
        {"name": "npu0", "annotations": {"basera.dev/model": "NPU-1"},
         "containerEdits": {"deviceNodes": [{"path": "/dev/npu0", "type": "c", "major": 240, "minor": 0}]}}
      ],
      "containerEdits": {"env": ["NPU_RUNTIME=1"]}
    }"#;

    fn host(driver: &str) -> (tempfile::TempDir, Inventory) {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("cdi")).unwrap();
        std::fs::write(dir.path().join("cdi/npu.json"), SPEC).unwrap();
        std::fs::write(dir.path().join("version"), driver).unwrap();
        let driver = ExampleAccelerator::new(ExampleConfig {
            class: "example.com/npu".into(),
            cdi_dirs: vec![dir.path().join("cdi")],
            driver_version_file: dir.path().join("version"),
        });
        let inv = Inventory::probe(
            vec![Arc::new(driver)],
            &["/usr/local/bin/runsc".into()],
            None,
        );
        (dir, inv)
    }

    fn one() -> BTreeMap<String, u32> {
        [("example.com/npu".to_owned(), 1)].into()
    }

    #[test]
    fn an_agent_gets_the_device_and_a_second_is_refused() {
        let (_dir, inv) = host("1.0.0");
        assert_eq!(inv.offered()["example.com/npu"], 1);
        assert_eq!(
            inv.labels()["basera.dev/accelerator.example.com/npu.model"],
            "NPU-1"
        );
        let held = inv.reserve("agent-a", &one()).unwrap();
        let (mut spec, mut args) = (serde_json::json!({"process": {"env": []}}), Vec::new());
        inv.attach(&held, &mut spec, &mut args).unwrap();
        assert_eq!(spec["linux"]["devices"][0]["path"], "/dev/npu0");
        assert_eq!(spec["process"]["env"][0], "NPU_RUNTIME=1");
        assert_eq!(args, ["--example-proxy"]);
        assert!(
            inv.reserve("agent-b", &one()).is_err(),
            "one device, one agent"
        );
        inv.release("agent-a");
        assert!(inv.reserve("agent-b", &one()).is_ok());
    }

    #[test]
    fn an_unsupported_driver_offers_nothing_and_says_why() {
        let (_dir, inv) = host("2.0.0");
        assert!(inv.offered().is_empty());
        let status = &inv.status()[0];
        assert_eq!(status.unavailable, 1);
        assert_eq!(
            status.condition.as_ref().unwrap().reason,
            "driver 2.0.0 is not supported by /usr/local/bin/runsc"
        );
    }
}
