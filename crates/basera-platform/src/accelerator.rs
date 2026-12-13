//! Accelerators (RFC-0007): devices the host gave the daemon, handed out whole and by class to
//! the agents that ask for them. One [`Accelerator`] driver per vendor finds the devices and
//! attaches them to a sandbox; the [`Inventory`] reserves specific devices per agent, so a device
//! is never in two sandboxes, and says which classes this host can't offer and why.

use crate::cdi;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// Device ids by class, as an agent holds them.
pub type Held = BTreeMap<String, Vec<String>>;

/// The label prefix chunks carry per class, so `placement.selector` picks a model:
/// `basera.dev/accelerator.<class>.model` and `.memory`.
pub const LABEL_PREFIX: &str = "basera.dev/accelerator.";

/// One device a driver found.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Device {
    /// Unique within its class on this host, e.g. a CDI device name (`0`).
    pub id: String,
    /// The product, label-safe: `NVIDIA-H100-80GB-HBM3`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Device memory as a quantity, e.g. `81559Mi`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<String>,
    /// What attaching it adds to a sandbox: its own edits and those of its CDI spec.
    #[serde(default)]
    pub edits: cdi::ContainerEdits,
}

/// What a memory checkpoint of a sandbox holding devices of one class must match to restore.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stamp {
    pub driver: String,
    pub model: String,
}

/// One vendor's devices on the gVisor tier. A new vendor is one more implementation, registered
/// in `baserad`'s bootstrap; nothing else in Basera knows any vendor.
pub trait Accelerator: Send + Sync + std::fmt::Debug {
    /// The class it serves, as agents ask for it: `nvidia.com/gpu`.
    fn class(&self) -> &str;
    /// The devices the host gave this daemon that it may hand out.
    fn discover(&self) -> Result<Vec<Device>, String>;
    /// The host's driver version, as the compatibility lists name it.
    fn driver_version(&self) -> Result<String, String>;
    /// `Ok` when `runsc` can drive devices under driver `driver`, else why not.
    fn supports(&self, runsc: &Path, driver: &str) -> Result<(), String>;
    /// `Ok` when `runsc` can drive this host's devices, else why not.
    fn compatible(&self, runsc: &Path) -> Result<(), String> {
        self.supports(runsc, &self.driver_version()?)
    }
    /// Adds what `devices` need to a sandbox's OCI spec, and to the global flags of the runsc
    /// that starts it.
    fn attach(
        &self,
        devices: &[Device],
        spec: &mut Value,
        args: &mut Vec<String>,
    ) -> Result<(), String>;
    /// What a checkpoint of a sandbox holding `devices` must match to restore.
    fn stamp(&self, devices: &[Device]) -> Stamp;
}

/// Why a class is offered with a warning, or not at all.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Condition {
    /// `DriverAging` (offered on the previous runsc) or `AcceleratorsUnavailable`.
    #[serde(rename = "type")]
    pub kind: String,
    pub reason: String,
}

pub const DRIVER_AGING: &str = "DriverAging";
pub const UNAVAILABLE: &str = "AcceleratorsUnavailable";

/// One class on this host, as `/capacity`, the RuntimeClass status and `basera doctor` show it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClassStatus {
    pub class: String,
    /// Devices found.
    pub devices: usize,
    pub free: usize,
    pub used: usize,
    /// Found but not offered: no runsc here can drive them.
    pub unavailable: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<String>,
    /// The runsc sandboxes with these devices start with, when it isn't the current one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runsc: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<Condition>,
}

#[derive(Debug)]
struct Class {
    driver: Arc<dyn Accelerator>,
    devices: Vec<Device>,
    /// Offered on this runsc instead of the current one.
    runsc: Option<PathBuf>,
    offered: bool,
    condition: Option<Condition>,
}

/// The devices of every class on this host, and which agent holds which.
#[derive(Debug, Default)]
pub struct Inventory {
    classes: Vec<Class>,
    /// By agent uid.
    held: Mutex<BTreeMap<String, Held>>,
    /// Where `held` is kept, so a restarted daemon knows which devices a sandbox it couldn't
    /// remove still holds.
    file: Option<PathBuf>,
}

impl Inventory {
    /// Finds each driver's devices and the first of `runsc` that drives them: the current one,
    /// then the ones kept for older checkpoints, newest first. `file` keeps who holds what.
    pub fn probe(
        drivers: Vec<Arc<dyn Accelerator>>,
        runsc: &[PathBuf],
        file: Option<PathBuf>,
    ) -> Self {
        let mut classes: Vec<Class> = drivers
            .into_iter()
            .map(|driver| {
                let devices = match driver.discover() {
                    Ok(d) => d,
                    Err(why) => {
                        return Class {
                            driver,
                            devices: Vec::new(),
                            runsc: None,
                            offered: false,
                            condition: Some(Condition {
                                kind: UNAVAILABLE.into(),
                                reason: why,
                            }),
                        };
                    }
                };
                let (runsc, offered, condition) = if devices.is_empty() {
                    (None, false, None)
                } else {
                    choose_runsc(driver.as_ref(), runsc)
                };
                Class {
                    driver,
                    devices,
                    runsc,
                    offered,
                    condition,
                }
            })
            .collect();
        // Who holds what can't be known: offer nothing rather than a device a sandbox may have.
        let held = match file.as_deref().map(read_held).transpose() {
            Ok(held) => held.unwrap_or_default(),
            Err(why) => {
                for c in classes.iter_mut().filter(|c| !c.devices.is_empty()) {
                    c.offered = false;
                    c.condition = Some(Condition {
                        kind: UNAVAILABLE.into(),
                        reason: why.clone(),
                    });
                }
                BTreeMap::new()
            }
        };
        Self {
            classes,
            held: Mutex::new(held),
            file,
        }
    }

    /// Each class with devices or a condition.
    pub fn status(&self) -> Vec<ClassStatus> {
        let held = self.held.lock().map(|h| h.clone()).unwrap_or_default();
        self.classes
            .iter()
            .filter(|c| !c.devices.is_empty() || c.condition.is_some())
            .map(|c| {
                let class = c.driver.class();
                let used = c
                    .devices
                    .iter()
                    .filter(|d| holder(&held, class, &d.id).is_some())
                    .count();
                let (free, unavailable) = if c.offered {
                    (c.devices.len() - used, 0)
                } else {
                    (0, c.devices.len() - used)
                };
                ClassStatus {
                    class: class.to_owned(),
                    devices: c.devices.len(),
                    free,
                    used,
                    unavailable,
                    model: c.devices.first().and_then(|d| d.model.clone()),
                    memory: c.devices.first().and_then(|d| d.memory.clone()),
                    runsc: c.runsc.clone(),
                    condition: c.condition.clone(),
                }
            })
            .collect()
    }

    /// Devices offered by class: what a chunk reports to the cluster.
    pub fn offered(&self) -> BTreeMap<String, i64> {
        self.classes
            .iter()
            .filter(|c| c.offered)
            .map(|c| (c.driver.class().to_owned(), c.devices.len() as i64))
            .collect()
    }

    /// `basera.dev/accelerator.<class>.model` and `.memory` for each class offered, from its
    /// first device: a chunk's devices of one class are expected to be one model.
    pub fn labels(&self) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        for c in self.classes.iter().filter(|c| c.offered) {
            let Some(d) = c.devices.first() else { continue };
            let class = c.driver.class();
            if let Some(m) = &d.model {
                out.insert(format!("{LABEL_PREFIX}{class}.model"), m.clone());
            }
            if let Some(m) = &d.memory {
                out.insert(format!("{LABEL_PREFIX}{class}.memory"), m.clone());
            }
        }
        out
    }

    /// Whether `want` could be reserved now, without reserving it; `Err` says why not.
    pub fn check(&self, uid: &str, want: &BTreeMap<String, u32>) -> Result<(), String> {
        let held = self.held.lock().map_err(|_| "lock poisoned".to_owned())?;
        self.pick(&held, uid, want).map(|_| ())
    }

    /// Reserves `want` for agent `uid`, all of it or nothing. Devices the agent already holds
    /// are kept first: a sandbox from before a restart may still have them.
    /// A hold that can't be written down is refused: after a restart it would be forgotten.
    pub fn reserve(&self, uid: &str, want: &BTreeMap<String, u32>) -> Result<Held, String> {
        let mut held = self.held.lock().map_err(|_| "lock poisoned".to_owned())?;
        let picked = self.pick(&held, uid, want)?;
        let before = held.insert(uid.to_owned(), picked.clone());
        if let Err(e) = self.save(&held) {
            match before {
                Some(b) => held.insert(uid.to_owned(), b),
                None => held.remove(uid),
            };
            return Err(e);
        }
        Ok(picked)
    }

    /// Gives back what agent `uid` holds, once its sandbox is gone.
    pub fn release(&self, uid: &str) {
        self.put_back(uid, None);
    }

    /// Makes agent `uid` hold `previous` again (nothing when `None`): what it held before a
    /// start that didn't happen.
    pub fn put_back(&self, uid: &str, previous: Option<Held>) {
        let Ok(mut held) = self.held.lock() else {
            return;
        };
        let changed = match previous {
            Some(p) => held.insert(uid.to_owned(), p.clone()) != Some(p),
            None => held.remove(uid).is_some(),
        };
        if changed && let Err(e) = self.save(&held) {
            tracing::warn!(error = %e, "accelerator holds not written");
        }
    }

    /// What agent `uid` holds, if anything.
    pub fn holding(&self, uid: &str) -> Option<Held> {
        self.held.lock().ok().and_then(|h| h.get(uid).cloned())
    }

    /// What agent `uid` holds.
    pub fn held(&self, uid: &str) -> Held {
        self.held
            .lock()
            .ok()
            .and_then(|h| h.get(uid).cloned())
            .unwrap_or_default()
    }

    /// Keeps only the holds of agents for which `keep` is true: after a restart, those whose
    /// sandboxes are still there.
    pub fn retain(&self, keep: impl Fn(&str) -> bool) {
        if let Ok(mut held) = self.held.lock() {
            let before = held.len();
            held.retain(|uid, _| keep(uid));
            if held.len() != before
                && let Err(e) = self.save(&held)
            {
                tracing::warn!(error = %e, "accelerator holds not written");
            }
        }
    }

    /// The runsc a sandbox holding `held` must start with: `None` for the current one.
    pub fn runsc_for(&self, held: &Held) -> Result<Option<PathBuf>, String> {
        let mut chosen: Option<Option<PathBuf>> = None;
        for class in held.keys() {
            let c = self.class(class)?;
            match &chosen {
                Some(r) if *r != c.runsc => {
                    return Err("these devices need different runsc releases".into());
                }
                _ => chosen = Some(c.runsc.clone()),
            }
        }
        Ok(chosen.flatten())
    }

    /// Adds every device in `held` to a sandbox's OCI spec and runsc flags.
    pub fn attach(
        &self,
        held: &Held,
        spec: &mut Value,
        args: &mut Vec<String>,
    ) -> Result<(), String> {
        for (class, ids) in held {
            let c = self.class(class)?;
            let devices = devices_of(c, ids)?;
            c.driver.attach(&devices, spec, args)?;
        }
        Ok(())
    }

    /// The environment the devices in `held` give the sandbox's commands, as `KEY=VALUE`: the
    /// sandbox's own pid 1 gets it from the spec, but commands start with an environment of
    /// their own.
    pub fn env(&self, held: &Held) -> Vec<String> {
        let mut env: Vec<String> = Vec::new();
        for (class, ids) in held {
            let Ok(c) = self.class(class) else { continue };
            for d in c.devices.iter().filter(|d| ids.contains(&d.id)) {
                for e in &d.edits.env {
                    let key = e.split('=').next().unwrap_or_default();
                    env.retain(|x| x.split('=').next() != Some(key));
                    env.push(e.clone());
                }
            }
        }
        env
    }

    /// What a checkpoint of a sandbox holding `held` must match, by class.
    pub fn stamps(&self, held: &Held) -> Result<BTreeMap<String, Stamp>, String> {
        held.iter()
            .map(|(class, ids)| {
                let c = self.class(class)?;
                Ok((class.clone(), c.driver.stamp(&devices_of(c, ids)?)))
            })
            .collect()
    }

    fn class(&self, class: &str) -> Result<&Class, String> {
        self.classes
            .iter()
            .find(|c| c.driver.class() == class)
            .ok_or_else(|| format!("this host has no {class} devices"))
    }

    fn pick(
        &self,
        held: &BTreeMap<String, Held>,
        uid: &str,
        want: &BTreeMap<String, u32>,
    ) -> Result<Held, String> {
        let mut out = Held::new();
        for (class, n) in want {
            let n = *n as usize;
            let c = self.class(class)?;
            if c.devices.is_empty() {
                return Err(match &c.condition {
                    Some(cond) => cond.reason.clone(),
                    None => format!("this host has no {class} devices"),
                });
            }
            if !c.offered {
                let why = c.condition.as_ref().map_or("", |c| c.reason.as_str());
                return Err(format!(
                    "this host's {class} devices are unavailable: {why}"
                ));
            }
            if n > c.devices.len() {
                return Err(format!(
                    "this host has {} {class}; the agent asks for {n}",
                    c.devices.len()
                ));
            }
            let mut ids: Vec<String> = c
                .devices
                .iter()
                .filter(|d| holder(held, class, &d.id) == Some(uid))
                .map(|d| d.id.clone())
                .take(n)
                .collect();
            let free = c
                .devices
                .iter()
                .filter(|d| holder(held, class, &d.id).is_none())
                .map(|d| d.id.clone());
            let free_count = free.clone().count();
            ids.extend(free.take(n - ids.len()));
            if ids.len() < n {
                return Err(format!(
                    "{free_count} of this host's {} {class} are free; the agent asks for {n}",
                    c.devices.len()
                ));
            }
            out.insert(class.clone(), ids);
        }
        Ok(out)
    }

    fn save(&self, held: &BTreeMap<String, Held>) -> Result<(), String> {
        let Some(file) = &self.file else {
            return Ok(());
        };
        let tmp = file.with_extension("tmp");
        serde_json::to_vec(held)
            .map_err(std::io::Error::other)
            .and_then(|b| std::fs::write(&tmp, b))
            .and_then(|()| std::fs::rename(&tmp, file))
            .map_err(|e| {
                format!(
                    "can't record which agents hold accelerators in {}: {e}",
                    file.display()
                )
            })
    }
}

/// The holds kept in `file`: none when it doesn't exist yet, an error when it can't be read.
fn read_held(file: &Path) -> Result<BTreeMap<String, Held>, String> {
    match std::fs::read(file) {
        Ok(b) => serde_json::from_slice(&b).map_err(|e| {
            format!(
                "{} can't be read ({e}), so which devices sandboxes hold is unknown: fix or \
                 remove it once no sandbox runs",
                file.display()
            )
        }),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
        Err(e) => Err(format!("{}: {e}", file.display())),
    }
}

/// The agent holding device `id` of `class`, if any.
fn holder<'a>(held: &'a BTreeMap<String, Held>, class: &str, id: &str) -> Option<&'a str> {
    held.iter()
        .find(|(_, h)| h.get(class).is_some_and(|ids| ids.iter().any(|i| i == id)))
        .map(|(uid, _)| uid.as_str())
}

fn devices_of(c: &Class, ids: &[String]) -> Result<Vec<Device>, String> {
    ids.iter()
        .map(|id| {
            c.devices
                .iter()
                .find(|d| &d.id == id)
                .cloned()
                .ok_or_else(|| format!("{} device {id} is gone", c.driver.class()))
        })
        .collect()
}

/// The first of `runsc` that drives `driver`'s devices: the current one, or one kept beside it
/// (offered with `DriverAging`, since the next upgrade drops it); none offers nothing.
fn choose_runsc(
    driver: &dyn Accelerator,
    runsc: &[PathBuf],
) -> (Option<PathBuf>, bool, Option<Condition>) {
    let Some((current, previous)) = runsc.split_first() else {
        return (
            None,
            false,
            Some(Condition {
                kind: UNAVAILABLE.into(),
                reason: "no runsc on this host to drive them".into(),
            }),
        );
    };
    let why = match driver.compatible(current) {
        Ok(()) => return (None, true, None),
        Err(why) => why,
    };
    let mut reasons = vec![why.clone()];
    for p in previous {
        match driver.compatible(p) {
            Ok(()) => {
                return (
                    Some(p.clone()),
                    true,
                    Some(Condition {
                        kind: DRIVER_AGING.into(),
                        reason: format!(
                            "{why}; sandboxes with these devices run on {}, which the next upgrade may drop: upgrade the driver",
                            p.display()
                        ),
                    }),
                );
            }
            Err(w) => reasons.push(w),
        }
    }
    (
        None,
        false,
        Some(Condition {
            kind: UNAVAILABLE.into(),
            reason: reasons.join("; "),
        }),
    )
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use serde_json::json;

    /// `n` devices; `supported` is the runsc paths that drive them.
    #[derive(Debug)]
    struct Fake {
        n: usize,
        supported: Vec<PathBuf>,
        broken: bool,
    }

    impl Accelerator for Fake {
        fn class(&self) -> &str {
            "example.com/accel"
        }
        fn discover(&self) -> Result<Vec<Device>, String> {
            if self.broken {
                return Err("cannot read the CDI specs".into());
            }
            Ok((0..self.n)
                .map(|i| Device {
                    id: i.to_string(),
                    model: Some("Model-X".into()),
                    memory: Some("16Gi".into()),
                    edits: cdi::ContainerEdits {
                        env: vec![format!("ACCEL_{i}=1")],
                        ..Default::default()
                    },
                })
                .collect())
        }
        fn driver_version(&self) -> Result<String, String> {
            Ok("1.2.3".into())
        }
        fn supports(&self, runsc: &Path, driver: &str) -> Result<(), String> {
            if self.supported.iter().any(|p| p == runsc) {
                Ok(())
            } else {
                Err(format!(
                    "driver {driver} is not supported by {}",
                    runsc.display()
                ))
            }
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
            args.push("--accelproxy".into());
            Ok(())
        }
        fn stamp(&self, devices: &[Device]) -> Stamp {
            Stamp {
                driver: "1.2.3".into(),
                model: devices
                    .first()
                    .and_then(|d| d.model.clone())
                    .unwrap_or_default(),
            }
        }
    }

    const CLASS: &str = "example.com/accel";

    fn inventory(n: usize, supported: &[&str], file: Option<PathBuf>) -> Inventory {
        Inventory::probe(
            vec![Arc::new(Fake {
                n,
                supported: supported.iter().map(PathBuf::from).collect(),
                broken: false,
            })],
            &["/new/runsc".into(), "/old/runsc".into()],
            file,
        )
    }

    fn want(n: u32) -> BTreeMap<String, u32> {
        [(CLASS.to_owned(), n)].into()
    }

    #[test]
    fn devices_are_reserved_whole_and_never_twice() {
        let inv = inventory(2, &["/new/runsc"], None);
        let a = inv.reserve("a", &want(1)).unwrap();
        assert_eq!(a[CLASS], ["0"]);
        let b = inv.reserve("b", &want(1)).unwrap();
        assert_eq!(b[CLASS], ["1"]);
        let why = inv.reserve("c", &want(1)).unwrap_err();
        assert!(why.contains("0 of this host's 2"), "{why}");
        assert!(inv.check("c", &want(1)).is_err());
        let s = &inv.status()[0];
        assert_eq!((s.devices, s.free, s.used, s.unavailable), (2, 0, 2, 0));
        inv.release("a");
        assert_eq!(inv.reserve("c", &want(1)).unwrap()[CLASS], ["0"]);
        assert!(inv.held("a").is_empty());
    }

    #[test]
    fn a_reservation_is_all_or_nothing_and_keeps_what_the_agent_holds() {
        let inv = inventory(2, &["/new/runsc"], None);
        inv.reserve("a", &want(1)).unwrap();
        assert!(inv.reserve("b", &want(2)).is_err());
        assert!(inv.held("b").is_empty(), "nothing taken on a refusal");
        assert_eq!(
            inv.reserve("a", &want(2)).unwrap()[CLASS],
            ["0", "1"],
            "its own device first, then a free one"
        );
        let why = inv.reserve("a", &want(3)).unwrap_err();
        assert!(why.contains("has 2"), "{why}");
    }

    #[test]
    fn unknown_classes_are_refused_with_the_reason() {
        let inv = inventory(1, &["/new/runsc"], None);
        let why = inv
            .reserve("a", &[("other.com/tpu".to_owned(), 1)].into())
            .unwrap_err();
        assert_eq!(why, "this host has no other.com/tpu devices");
        let empty = inventory(0, &["/new/runsc"], None);
        assert!(
            empty
                .reserve("a", &want(1))
                .unwrap_err()
                .contains("no example.com/accel")
        );
        assert!(empty.status().is_empty(), "nothing to report");
        assert!(empty.offered().is_empty());
    }

    #[test]
    fn the_newest_runsc_that_drives_the_devices_is_chosen() {
        let current = inventory(1, &["/new/runsc", "/old/runsc"], None);
        assert_eq!(current.status()[0].condition, None);
        assert_eq!(
            current
                .runsc_for(&current.reserve("a", &want(1)).unwrap())
                .unwrap(),
            None
        );

        let aging = inventory(1, &["/old/runsc"], None);
        let s = &aging.status()[0];
        let c = s.condition.as_ref().unwrap();
        assert_eq!(c.kind, DRIVER_AGING);
        assert!(
            c.reason.contains("/new/runsc") && c.reason.contains("/old/runsc"),
            "{c:?}"
        );
        let held = aging.reserve("a", &want(1)).unwrap();
        assert_eq!(aging.runsc_for(&held).unwrap(), Some("/old/runsc".into()));
        assert_eq!(aging.offered()[CLASS], 1);

        let none = inventory(2, &[], None);
        let s = &none.status()[0];
        assert_eq!((s.free, s.unavailable), (0, 2));
        let c = s.condition.as_ref().unwrap();
        assert_eq!(c.kind, UNAVAILABLE);
        assert!(
            c.reason.contains("not supported by /new/runsc") && c.reason.contains("/old/runsc"),
            "{c:?}"
        );
        assert!(none.offered().is_empty(), "nothing offered to the cluster");
        let why = none.reserve("a", &want(1)).unwrap_err();
        assert!(
            why.contains("unavailable") && why.contains("/old/runsc"),
            "{why}"
        );
    }

    #[test]
    fn a_driver_that_cannot_discover_says_why() {
        let inv = Inventory::probe(
            vec![Arc::new(Fake {
                n: 1,
                supported: vec![],
                broken: true,
            })],
            &["/new/runsc".into()],
            None,
        );
        let s = &inv.status()[0];
        assert_eq!(s.devices, 0);
        assert_eq!(
            s.condition.as_ref().unwrap().reason,
            "cannot read the CDI specs"
        );
        assert_eq!(
            inv.reserve("a", &want(1)).unwrap_err(),
            "cannot read the CDI specs"
        );
        let no_runsc = Inventory::probe(
            vec![Arc::new(Fake {
                n: 1,
                supported: vec![],
                broken: false,
            })],
            &[],
            None,
        );
        assert!(
            no_runsc.status()[0]
                .condition
                .as_ref()
                .unwrap()
                .reason
                .contains("no runsc")
        );
    }

    #[test]
    fn attach_applies_each_device_and_the_flags() {
        let inv = inventory(2, &["/new/runsc"], None);
        let held = inv.reserve("a", &want(2)).unwrap();
        let (mut spec, mut args) = (json!({"process": {"env": []}}), Vec::new());
        inv.attach(&held, &mut spec, &mut args).unwrap();
        assert_eq!(spec["process"]["env"], json!(["ACCEL_0=1", "ACCEL_1=1"]));
        assert_eq!(
            inv.env(&held),
            ["ACCEL_0=1", "ACCEL_1=1"],
            "commands get it too"
        );
        assert_eq!(args, ["--accelproxy"]);
        let gone: Held = [(CLASS.to_owned(), vec!["9".to_owned()])].into();
        assert!(
            inv.attach(&gone, &mut spec, &mut args)
                .unwrap_err()
                .contains("9 is gone")
        );
    }

    #[test]
    fn stamps_name_the_driver_and_model_per_class() {
        let inv = inventory(1, &["/new/runsc"], None);
        let held = inv.reserve("a", &want(1)).unwrap();
        assert_eq!(
            inv.stamps(&held).unwrap()[CLASS],
            Stamp {
                driver: "1.2.3".into(),
                model: "Model-X".into()
            }
        );
    }

    #[test]
    fn labels_name_each_offered_class_model_and_memory() {
        let inv = inventory(1, &["/new/runsc"], None);
        let l = inv.labels();
        assert_eq!(
            l["basera.dev/accelerator.example.com/accel.model"],
            "Model-X"
        );
        assert_eq!(l["basera.dev/accelerator.example.com/accel.memory"], "16Gi");
        assert!(
            inventory(1, &[], None).labels().is_empty(),
            "not offered: no labels"
        );
    }

    #[test]
    fn an_unreadable_record_of_holds_offers_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("accelerators.json");
        std::fs::write(&file, "{not json").unwrap();
        let inv = inventory(2, &["/new/runsc"], Some(file));
        assert!(inv.offered().is_empty());
        let s = &inv.status()[0];
        assert_eq!((s.free, s.unavailable), (0, 2));
        assert!(
            s.condition
                .as_ref()
                .unwrap()
                .reason
                .contains("can't be read")
        );
        assert!(inv.reserve("a", &want(1)).is_err());
    }

    #[test]
    fn a_hold_that_cannot_be_written_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("gone/accelerators.json");
        let inv = inventory(1, &["/new/runsc"], Some(file));
        let why = inv.reserve("a", &want(1)).unwrap_err();
        assert!(why.contains("can't record"), "{why}");
        assert!(inv.holding("a").is_none(), "nothing held");
    }

    #[test]
    fn a_start_that_failed_puts_back_what_the_agent_held() {
        let inv = inventory(2, &["/new/runsc"], None);
        let before = inv.reserve("a", &want(1)).unwrap();
        let previous = inv.holding("a");
        inv.reserve("a", &want(2)).unwrap();
        inv.put_back("a", previous);
        assert_eq!(inv.held("a"), before, "the earlier hold, not nothing");
        inv.put_back("a", None);
        assert!(inv.holding("a").is_none());
    }

    #[test]
    fn holds_survive_a_restart_until_their_sandboxes_are_gone() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("accelerators.json");
        let inv = inventory(2, &["/new/runsc"], Some(file.clone()));
        inv.reserve("a", &want(1)).unwrap();
        inv.reserve("b", &want(1)).unwrap();
        drop(inv);
        let again = inventory(2, &["/new/runsc"], Some(file.clone()));
        assert_eq!(again.held("a")[CLASS], ["0"], "read back after a restart");
        assert_eq!(again.status()[0].used, 2);
        again.retain(|uid| uid == "b");
        assert!(again.held("a").is_empty(), "its sandbox is gone");
        assert_eq!(again.reserve("c", &want(1)).unwrap()[CLASS], ["0"]);
        let third = inventory(2, &["/new/runsc"], Some(file));
        assert_eq!(third.held("b")[CLASS], ["1"]);
        assert_eq!(third.held("c")[CLASS], ["0"]);
    }
}
