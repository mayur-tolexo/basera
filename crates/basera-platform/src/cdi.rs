//! The part of the Container Device Interface (CDI) that attaching a device needs: reading the
//! specs a host or a device plugin wrote, and applying a device's container edits (device nodes,
//! mounts, environment and hooks) to an OCI spec. No maintained Rust crate covers it, and the
//! subset is small; `intelRdt` and `additionalGids` are left out, since no accelerator driver
//! here uses them.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// One CDI spec file: the devices of one kind (`vendor.com/class`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Spec {
    pub cdi_version: String,
    pub kind: String,
    pub devices: Vec<SpecDevice>,
    /// Edits every device of the spec needs, applied once however many are attached.
    pub container_edits: ContainerEdits,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SpecDevice {
    pub name: String,
    pub annotations: BTreeMap<String, String>,
    pub container_edits: ContainerEdits,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ContainerEdits {
    /// `KEY=VALUE`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub env: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub device_nodes: Vec<DeviceNode>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<Mount>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub hooks: Vec<Hook>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct DeviceNode {
    /// Where the node appears in the sandbox.
    pub path: String,
    /// The node on the host, when it differs from `path`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_path: Option<String>,
    /// `c`, `b` or `p`; read from the host node when unset, as are `major` and `minor`.
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub major: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub minor: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_mode: Option<u32>,
    /// cgroup access, `rwm` when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub permissions: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gid: Option<u32>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Mount {
    pub host_path: String,
    pub container_path: String,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Hook {
    /// The OCI hook it runs as: `createContainer`, `prestart`, `poststop`, ...
    pub hook_name: String,
    pub path: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub env: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<i64>,
}

impl ContainerEdits {
    /// `self`, then what `other` adds that `self` doesn't already have.
    pub fn merged(&self, other: &ContainerEdits) -> ContainerEdits {
        fn union<T: Clone + PartialEq>(a: &[T], b: &[T]) -> Vec<T> {
            let mut out = a.to_vec();
            out.extend(b.iter().filter(|x| !a.contains(x)).cloned());
            out
        }
        ContainerEdits {
            env: union(&self.env, &other.env),
            device_nodes: union(&self.device_nodes, &other.device_nodes),
            mounts: union(&self.mounts, &other.mounts),
            hooks: union(&self.hooks, &other.hooks),
        }
    }
}

/// Every spec in `dirs`, as `.json`, `.yaml` or `.yml` files. A device named in a later
/// directory replaces one of the same kind and name in an earlier one, as CDI orders
/// `/etc/cdi` before `/var/run/cdi`. A missing directory holds nothing; an unreadable spec is
/// an error, since the devices it lists would silently vanish.
pub fn load(dirs: &[PathBuf]) -> Result<Vec<Spec>, String> {
    let mut specs: Vec<Spec> = Vec::new();
    for dir in dirs {
        let Ok(entries) = std::fs::read_dir(dir) else {
            continue;
        };
        let mut files: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                matches!(
                    p.extension().and_then(|e| e.to_str()),
                    Some("json" | "yaml" | "yml")
                )
            })
            .collect();
        files.sort();
        for f in files {
            let spec = read(&f)?;
            for s in &mut specs {
                if s.kind == spec.kind {
                    s.devices
                        .retain(|d| !spec.devices.iter().any(|n| n.name == d.name));
                }
            }
            specs.push(spec);
        }
    }
    Ok(specs)
}

/// One spec file.
pub fn read(path: &Path) -> Result<Spec, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let parsed = if path.extension().is_some_and(|e| e == "json") {
        serde_json::from_str(&text).map_err(|e| e.to_string())
    } else {
        yaml_serde::from_str(&text).map_err(|e| e.to_string())
    };
    parsed.map_err(|e| format!("CDI spec {}: {e}", path.display()))
}

/// Applies `edits` to the OCI spec `spec`. Applying the same edits twice changes nothing, so
/// the edits shared by several devices of one spec land once.
pub fn apply(edits: &ContainerEdits, spec: &mut Value) -> Result<(), String> {
    for e in &edits.env {
        let key = e.split('=').next().unwrap_or_default();
        let env = array(&mut spec["process"]["env"])?;
        env.retain(|v| v.as_str().is_none_or(|s| s.split('=').next() != Some(key)));
        env.push(json!(e));
    }
    for n in &edits.device_nodes {
        let (kind, major, minor) = node_identity(n)?;
        let devices = array(&mut spec["linux"]["devices"])?;
        if devices.iter().any(|d| d["path"] == n.path.as_str()) {
            continue;
        }
        let mut d = json!({"path": n.path, "type": kind, "major": major, "minor": minor});
        if let Some(m) = n.file_mode {
            d["fileMode"] = json!(m);
        }
        if let Some(u) = n.uid {
            d["uid"] = json!(u);
        }
        if let Some(g) = n.gid {
            d["gid"] = json!(g);
        }
        devices.push(d);
        array(&mut spec["linux"]["resources"]["devices"])?.push(json!({
            "allow": true, "type": kind, "major": major, "minor": minor,
            "access": n.permissions.as_deref().unwrap_or("rwm"),
        }));
    }
    for m in &edits.mounts {
        let mounts = array(&mut spec["mounts"])?;
        if mounts
            .iter()
            .any(|x| x["destination"] == m.container_path.as_str())
        {
            continue;
        }
        mounts.push(json!({
            "destination": m.container_path,
            "source": m.host_path,
            "type": m.kind.as_deref().unwrap_or("bind"),
            "options": m.options,
        }));
    }
    for h in &edits.hooks {
        let mut hook = json!({"path": h.path});
        if !h.args.is_empty() {
            hook["args"] = json!(h.args);
        }
        if !h.env.is_empty() {
            hook["env"] = json!(h.env);
        }
        if let Some(t) = h.timeout {
            hook["timeout"] = json!(t);
        }
        let hooks = array(&mut spec["hooks"][h.hook_name.as_str()])?;
        if !hooks.contains(&hook) {
            hooks.push(hook);
        }
    }
    Ok(())
}

/// The array at `v`, made one if it is anything else.
fn array(v: &mut Value) -> Result<&mut Vec<Value>, String> {
    if !v.is_array() {
        *v = json!([]);
    }
    v.as_array_mut()
        .ok_or_else(|| "the OCI spec is not an object".to_owned())
}

/// A node's type, major and minor: as the spec gives them, else from the node on the host.
fn node_identity(n: &DeviceNode) -> Result<(String, i64, i64), String> {
    if let (Some(k), Some(major), Some(minor)) = (&n.kind, n.major, n.minor) {
        return Ok((k.clone(), major, minor));
    }
    let host = n.host_path.as_deref().unwrap_or(&n.path);
    let (kind, major, minor) = stat_node(Path::new(host))?;
    Ok((
        n.kind.clone().unwrap_or(kind),
        n.major.unwrap_or(major),
        n.minor.unwrap_or(minor),
    ))
}

#[cfg(unix)]
fn stat_node(path: &Path) -> Result<(String, i64, i64), String> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    let m = std::fs::metadata(path).map_err(|e| format!("device node {}: {e}", path.display()))?;
    let t = m.file_type();
    let kind = if t.is_char_device() {
        "c"
    } else if t.is_block_device() {
        "b"
    } else if t.is_fifo() {
        "p"
    } else {
        return Err(format!("{} is not a device node", path.display()));
    };
    let (major, minor) = split_dev(m.rdev());
    Ok((kind.to_owned(), major, minor))
}

#[cfg(not(unix))]
fn stat_node(path: &Path) -> Result<(String, i64, i64), String> {
    Err(format!(
        "device node {}: device nodes need a Unix host",
        path.display()
    ))
}

/// Linux's `dev_t` as (major, minor).
#[cfg(unix)]
fn split_dev(dev: u64) -> (i64, i64) {
    let major = ((dev >> 8) & 0xfff) | ((dev >> 32) & !0xfff);
    let minor = (dev & 0xff) | ((dev >> 12) & !0xff);
    (major as i64, minor as i64)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    const NVIDIA_YAML: &str = r#"
cdiVersion: 0.5.0
kind: nvidia.com/gpu
devices:
- name: "0"
  containerEdits:
    deviceNodes:
    - path: /dev/nvidia0
      type: c
      major: 195
      minor: 0
containerEdits:
  env:
  - NVIDIA_VISIBLE_DEVICES=void
  deviceNodes:
  - path: /dev/nvidiactl
    type: c
    major: 195
    minor: 255
  hooks:
  - hookName: createContainer
    path: /usr/bin/nvidia-cdi-hook
    args: [nvidia-cdi-hook, update-ldcache, --folder, /usr/lib/x86_64-linux-gnu]
  mounts:
  - hostPath: /usr/lib/x86_64-linux-gnu/libcuda.so.550.54.15
    containerPath: /usr/lib/x86_64-linux-gnu/libcuda.so.550.54.15
    options: [ro, nosuid, nodev, bind]
"#;

    #[test]
    fn yaml_and_json_specs_are_read_and_later_directories_win() {
        let etc = tempfile::tempdir().unwrap();
        let run = tempfile::tempdir().unwrap();
        std::fs::write(etc.path().join("nvidia.yaml"), NVIDIA_YAML).unwrap();
        std::fs::write(etc.path().join("notes.txt"), "not a spec").unwrap();
        std::fs::write(
            run.path().join("override.json"),
            r#"{"cdiVersion":"0.6.0","kind":"nvidia.com/gpu","devices":[{"name":"0","annotations":{"basera.dev/model":"X"},"containerEdits":{}}]}"#,
        )
        .unwrap();
        let specs = load(&[etc.path().into(), run.path().into(), "/no/such/dir".into()]).unwrap();
        assert_eq!(specs.len(), 2);
        assert!(specs[0].devices.is_empty(), "replaced by the later one");
        assert_eq!(specs[0].container_edits.mounts.len(), 1);
        assert_eq!(specs[1].devices[0].annotations["basera.dev/model"], "X");

        std::fs::write(run.path().join("broken.yaml"), "kind: [").unwrap();
        let err = load(&[run.path().into()]).unwrap_err();
        assert!(err.contains("broken.yaml"), "{err}");
    }

    #[test]
    fn edits_become_oci_devices_mounts_env_and_hooks_once() {
        let spec: Spec = yaml_serde::from_str(NVIDIA_YAML).unwrap();
        let edits = spec
            .container_edits
            .merged(&spec.devices[0].container_edits);
        let mut oci = json!({"process": {"env": ["PATH=/bin", "NVIDIA_VISIBLE_DEVICES=all"]}, "mounts": [{"destination": "/proc"}]});
        apply(&edits, &mut oci).unwrap();
        apply(&edits, &mut oci).unwrap();
        assert_eq!(
            oci["process"]["env"],
            json!(["PATH=/bin", "NVIDIA_VISIBLE_DEVICES=void"]),
            "a key is replaced, not repeated"
        );
        let devices = oci["linux"]["devices"].as_array().unwrap();
        assert_eq!(devices.len(), 2);
        assert_eq!(
            devices[1],
            json!({"path": "/dev/nvidia0", "type": "c", "major": 195, "minor": 0})
        );
        assert_eq!(
            oci["linux"]["resources"]["devices"][1],
            json!({"allow": true, "type": "c", "major": 195, "minor": 0, "access": "rwm"})
        );
        let mounts = oci["mounts"].as_array().unwrap();
        assert_eq!(mounts.len(), 2);
        assert_eq!(mounts[1]["type"], "bind");
        assert_eq!(
            mounts[1]["options"],
            json!(["ro", "nosuid", "nodev", "bind"])
        );
        assert_eq!(oci["hooks"]["createContainer"].as_array().unwrap().len(), 1);
        assert_eq!(
            oci["hooks"]["createContainer"][0]["args"][1],
            "update-ldcache"
        );
    }

    #[test]
    fn merging_keeps_shared_edits_once() {
        let a = ContainerEdits {
            env: vec!["A=1".into()],
            ..Default::default()
        };
        let b = ContainerEdits {
            env: vec!["A=1".into(), "B=2".into()],
            ..Default::default()
        };
        assert_eq!(a.merged(&b).env, ["A=1", "B=2"]);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_node_without_numbers_is_read_from_the_host() {
        let n = DeviceNode {
            path: "/dev/null".into(),
            ..Default::default()
        };
        assert_eq!(node_identity(&n).unwrap(), ("c".into(), 1, 3));
        let missing = DeviceNode {
            path: "/dev/nvidia-not-here".into(),
            ..Default::default()
        };
        assert!(
            node_identity(&missing)
                .unwrap_err()
                .contains("nvidia-not-here")
        );
    }
}
