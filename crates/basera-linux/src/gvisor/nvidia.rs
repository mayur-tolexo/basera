//! NVIDIA GPUs on the gVisor tier (RFC-0007), through gVisor's nvproxy. Devices come from the
//! CDI specs the host or a device plugin wrote; a host driver works only if the runsc in use
//! lists its exact version, so compatibility is checked before any device is offered.

use basera_platform::accelerator::{Accelerator, Device, Stamp};
use basera_platform::cdi::{self, ContainerEdits, Mount};
use serde_json::Value;
use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

pub const CLASS: &str = "nvidia.com/gpu";
/// CDI device annotations that name a device's model and memory where `nvidia-smi` can't.
pub const MODEL_ANNOTATION: &str = "basera.dev/model";
pub const MEMORY_ANNOTATION: &str = "basera.dev/memory";
/// The driver capabilities a sandbox may use: compute and `nvidia-smi`, nothing graphical.
const CAPABILITIES: &str = "compute,utility";
/// How long `nvidia-smi` and runsc may take to answer: a wedged driver can hang them.
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// Mounts that lead to host daemons rather than files, which `--host-uds=open` would let a
/// sandbox talk to: the persistence daemon, MPS and the fabric manager.
const IPC_PATHS: &[&str] = &["nvidia-persistenced", "nvidia-mps", "nvidia-fabricmanager"];

#[derive(Debug, Clone)]
pub struct NvidiaConfig {
    /// Where CDI specs are read, a later directory overriding an earlier one.
    pub cdi_dirs: Vec<PathBuf>,
    /// The devices this daemon may hand out: `all`, or CDI device names, indexes or UUIDs. With
    /// `all`, only the devices its allocation names, or every one when it owns the host.
    pub devices: Vec<String>,
    /// Holds the loaded driver's version.
    pub driver_version_file: PathBuf,
    /// The host's device nodes: a device whose node isn't here wasn't given to this daemon.
    pub dev_dir: PathBuf,
    /// `NVIDIA_VISIBLE_DEVICES` as the daemon started: what a device plugin allocated it.
    pub visible: Option<String>,
    /// Where a device plugin's `volume-mounts` strategy lists the allocated UUIDs, one file each.
    pub allocation_dir: PathBuf,
    /// The daemon owns the host's GPUs: a single daemon on a bare host, so a GPU whose node is
    /// here is its to hand out. A chunk or a privileged pod sees every GPU on the node.
    pub whole_host: bool,
    /// For each device's model and memory where its CDI spec doesn't say.
    pub nvidia_smi: Option<PathBuf>,
}

impl Default for NvidiaConfig {
    fn default() -> Self {
        Self {
            cdi_dirs: vec!["/etc/cdi".into(), "/var/run/cdi".into()],
            devices: vec!["all".into()],
            driver_version_file: "/sys/module/nvidia/version".into(),
            dev_dir: "/dev".into(),
            visible: std::env::var("NVIDIA_VISIBLE_DEVICES").ok(),
            allocation_dir: "/var/run/nvidia-container-devices".into(),
            whole_host: false,
            nvidia_smi: Some("nvidia-smi".into()),
        }
    }
}

/// What one runsc says about NVIDIA drivers.
#[derive(Debug, Clone)]
struct Supported {
    release: String,
    versions: Vec<String>,
}

/// A runsc binary: its path and when it was written.
type RunscKey = (PathBuf, Option<std::time::SystemTime>);

#[derive(Debug)]
pub struct Nvidia {
    cfg: NvidiaConfig,
    /// A runsc's list never changes, so it is read once per binary.
    supported: Mutex<HashMap<RunscKey, Result<Supported, String>>>,
}

impl Nvidia {
    pub fn new(cfg: NvidiaConfig) -> Self {
        Self {
            cfg,
            supported: Mutex::default(),
        }
    }

    fn supported(&self, runsc: &Path) -> Result<Supported, String> {
        let key = (
            runsc.to_path_buf(),
            std::fs::metadata(runsc).and_then(|m| m.modified()).ok(),
        );
        if let Some(s) = self
            .supported
            .lock()
            .ok()
            .and_then(|c| c.get(&key).cloned())
        {
            return s;
        }
        let s = list_supported(runsc);
        if let Ok(mut c) = self.supported.lock() {
            c.insert(key, s.clone());
        }
        s
    }

    /// The devices this daemon was allocated, as names: `None` when nothing names them.
    fn allocation(&self) -> Option<Vec<String>> {
        match self.cfg.visible.as_deref().map(str::trim) {
            Some("none") => return Some(Vec::new()),
            // `void` is what a CDI spec sets for itself, and `all` names no device in particular.
            Some("void" | "all" | "") | None => {}
            // The volume-mounts strategy points at the directory that lists them.
            Some(v) if v.starts_with('/') => return Some(dir_entries(Path::new(v))),
            Some(v) => return Some(v.split(',').map(|s| s.trim().to_owned()).collect()),
        }
        let listed = dir_entries(&self.cfg.allocation_dir);
        (!listed.is_empty()).then_some(listed)
    }

    /// Whether the device with these names (and host node) is this daemon's to hand out. A
    /// privileged pod sees every GPU on its node, so without an allocation or an explicit list,
    /// a node being there counts only for a daemon that owns the host.
    fn wanted(&self, names: &[String], node: &str, allocation: Option<&[String]>) -> bool {
        let named = |list: &[String]| list.iter().any(|w| names.contains(w));
        let all = self.cfg.devices.iter().any(|d| d == "all");
        match allocation {
            Some(given) => named(given) && (all || named(&self.cfg.devices)),
            None if !all => named(&self.cfg.devices),
            None => {
                self.cfg.whole_host
                    && Path::new(node)
                        .file_name()
                        .is_some_and(|n| self.cfg.dev_dir.join(n).exists())
            }
        }
    }
}

/// The names in directory `dir`; none when it can't be read.
fn dir_entries(dir: &Path) -> Vec<String> {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect()
}

/// A finished command's success, stdout and stderr, or why it didn't finish.
fn run_within(
    mut cmd: std::process::Command,
    timeout: Duration,
) -> Result<(bool, String, String), String> {
    let mut child = cmd
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|e| e.to_string())?;
    let read = |p: Option<Box<dyn Read + Send>>| {
        std::thread::spawn(move || {
            let mut s = String::new();
            if let Some(mut p) = p {
                let _ = p.read_to_string(&mut s);
            }
            s
        })
    };
    let out = read(
        child
            .stdout
            .take()
            .map(|p| Box::new(p) as Box<dyn Read + Send>),
    );
    let err = read(
        child
            .stderr
            .take()
            .map(|p| Box::new(p) as Box<dyn Read + Send>),
    );
    let deadline = std::time::Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(20))
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("no answer within {}s", timeout.as_secs()));
            }
        }
    };
    Ok((
        status.success(),
        out.join().unwrap_or_default(),
        err.join().unwrap_or_default(),
    ))
}

/// `runsc nvproxy list-supported-drivers`, and the release from `runsc --version`.
fn list_supported(runsc: &Path) -> Result<Supported, String> {
    let run = |args: &[&str]| {
        let mut cmd = std::process::Command::new(runsc);
        cmd.args(args);
        run_within(cmd, PROBE_TIMEOUT).map_err(|e| format!("runsc {}: {e}", runsc.display()))
    };
    let (_, version, _) = run(&["--version"])?;
    let release = version
        .lines()
        .next()
        .unwrap_or_default()
        .trim()
        .trim_start_matches("runsc version ")
        .to_owned();
    let release = if release.is_empty() {
        runsc.display().to_string()
    } else {
        release
    };
    let (ok, list, err) = run(&["nvproxy", "list-supported-drivers"])?;
    if !ok {
        return Err(format!(
            "runsc {release} can't list the NVIDIA drivers it supports: {}",
            err.trim()
        ));
    }
    let versions = list
        .split_whitespace()
        .filter(|t| t.contains('.') && t.chars().all(|c| c.is_ascii_digit() || c == '.'))
        .map(str::to_owned)
        .collect();
    Ok(Supported { release, versions })
}

/// `/dev/nvidia<N>`: a whole GPU's own node, as opposed to `nvidiactl`, `nvidia-uvm`, ...
fn gpu_minor(path: &str) -> Option<u32> {
    path.strip_prefix("/dev/nvidia")?.parse().ok()
}

/// A GPU found in the CDI specs, before it is checked against what this daemon was given.
struct Found {
    minor: u32,
    /// Its CDI device names.
    names: Vec<String>,
    /// Its UUID and index from `nvidia-smi`, which allocations may name it by.
    also: Vec<String>,
    /// Its node on the host.
    node: String,
    device: Device,
}

/// One GPU as `nvidia-smi -q -x` describes it.
#[derive(Debug, Clone, Default, PartialEq)]
struct SmiGpu {
    index: usize,
    uuid: String,
    product: String,
    memory_mib: Option<u64>,
}

/// The text between `<name>` and `</name>`, the first time it appears in `s`.
fn tag<'a>(s: &'a str, name: &str) -> Option<&'a str> {
    let start = s.find(&format!("<{name}>"))? + name.len() + 2;
    let end = s[start..].find(&format!("</{name}>"))? + start;
    Some(s[start..end].trim())
}

/// Each GPU of `nvidia-smi -q -x` output, by its node's minor number.
fn parse_smi(xml: &str) -> HashMap<u32, SmiGpu> {
    xml.split("<gpu id=")
        .skip(1)
        .enumerate()
        .filter_map(|(index, g)| {
            let minor = tag(g, "minor_number")?.parse().ok()?;
            let memory_mib = g
                .find("<fb_memory_usage>")
                .and_then(|i| tag(&g[i..], "total"))
                .and_then(|t| t.trim_end_matches("MiB").trim().parse().ok());
            Some((
                minor,
                SmiGpu {
                    index,
                    uuid: tag(g, "uuid").unwrap_or_default().to_owned(),
                    product: tag(g, "product_name").unwrap_or_default().to_owned(),
                    memory_mib,
                },
            ))
        })
        .collect()
}

/// A product name as a label value: `NVIDIA H100 80GB HBM3` → `NVIDIA-H100-80GB-HBM3`.
fn label_safe(s: &str) -> String {
    s.split(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')))
        .filter(|p| !p.is_empty())
        .collect::<Vec<_>>()
        .join("-")
}

/// The `DT_SONAME` of a 64-bit little-endian ELF shared library, read from its headers only.
fn soname(path: &Path) -> Option<String> {
    let mut f = std::fs::File::open(path).ok()?;
    let mut at = |off: u64, len: usize| -> Option<Vec<u8>> {
        let mut b = vec![0; len];
        f.seek(SeekFrom::Start(off)).ok()?;
        f.read_exact(&mut b).ok()?;
        Some(b)
    };
    let u16_at = |b: &[u8], i: usize| Some(u16::from_le_bytes(b.get(i..i + 2)?.try_into().ok()?));
    let u32_at = |b: &[u8], i: usize| Some(u32::from_le_bytes(b.get(i..i + 4)?.try_into().ok()?));
    let u64_at = |b: &[u8], i: usize| Some(u64::from_le_bytes(b.get(i..i + 8)?.try_into().ok()?));
    let h = at(0, 64)?;
    if h.get(..4)? != b"\x7fELF" || h[4] != 2 || h[5] != 1 {
        return None;
    }
    let (phoff, phentsize, phnum) = (u64_at(&h, 0x20)?, u16_at(&h, 0x36)?, u16_at(&h, 0x38)?);
    let ph = at(phoff, phentsize as usize * phnum as usize)?;
    let mut loads = Vec::new();
    let mut dynamic = None;
    for i in 0..phnum as usize {
        let p = ph.get(i * phentsize as usize..(i + 1) * phentsize as usize)?;
        let (kind, offset, vaddr, filesz) =
            (u32_at(p, 0)?, u64_at(p, 8)?, u64_at(p, 16)?, u64_at(p, 32)?);
        match kind {
            1 => loads.push((offset, vaddr, filesz)),
            2 => dynamic = Some((offset, filesz)),
            _ => {}
        }
    }
    let (off, size) = dynamic?;
    let d = at(off, size.min(1 << 20) as usize)?;
    let (mut strtab, mut name) = (None, None);
    for e in d.as_chunks::<16>().0 {
        match u64_at(e, 0)? {
            0 => break,
            5 => strtab = Some(u64_at(e, 8)?),
            14 => name = Some(u64_at(e, 8)?),
            _ => {}
        }
    }
    let (strtab, name) = (strtab?, name?);
    let file_off = loads
        .iter()
        .find(|(_, vaddr, filesz)| (*vaddr..vaddr + filesz).contains(&strtab))
        .map(|(offset, vaddr, _)| strtab - vaddr + offset)?;
    let s = at(file_off + name, 256)?;
    let end = s.iter().position(|b| *b == 0)?;
    String::from_utf8(s[..end].to_vec()).ok()
}

/// Whether a host file is an ELF binary or library, which must stay executable to load.
fn is_elf(path: &Path) -> bool {
    let mut magic = [0u8; 4];
    std::fs::File::open(path)
        .and_then(|mut f| f.read_exact(&mut magic))
        .is_ok_and(|()| &magic == b"\x7fELF")
}

/// The mount as a sandbox may have it: only regular files and directories, never a host
/// daemon's socket or a FIFO, read-only, and executable only for ELF files.
fn harden(m: &Mount) -> Option<Mount> {
    if IPC_PATHS
        .iter()
        .any(|p| m.host_path.contains(p) || m.container_path.contains(p))
    {
        return None;
    }
    let meta = std::fs::metadata(&m.host_path).ok()?;
    if !meta.is_file() && !meta.is_dir() {
        return None;
    }
    let mut options = vec!["ro", "nosuid", "nodev", "bind"];
    if !(meta.is_file() && is_elf(Path::new(&m.host_path))) {
        options.push("noexec");
    }
    Some(Mount {
        kind: Some("bind".into()),
        options: options.into_iter().map(str::to_owned).collect(),
        ..m.clone()
    })
}

/// The edits as gVisor gets them. nvproxy needs no hook, and runsc runs no `createContainer`
/// hooks at all, so every hook is dropped and the two NVIDIA's CDI specs rely on are done here
/// as bind mounts: `create-symlinks` links, and the SONAME names `update-ldcache` would make
/// for the libraries in its folders.
fn for_gvisor(edits: &ContainerEdits) -> ContainerEdits {
    let mut out = ContainerEdits {
        hooks: Vec::new(),
        mounts: edits.mounts.iter().filter_map(harden).collect(),
        ..edits.clone()
    };
    let host_of = |container: &str, mounts: &[Mount]| {
        mounts
            .iter()
            .find(|m| m.container_path == container)
            .map(|m| m.host_path.clone())
    };
    let bind = |host: String, container: String| {
        harden(&Mount {
            host_path: host,
            container_path: container,
            ..Default::default()
        })
    };
    for h in edits
        .hooks
        .iter()
        .filter(|h| h.hook_name == "createContainer")
    {
        let mut args = h.args.iter();
        let (mut symlinks, mut ldcache) = (false, false);
        while let Some(a) = args.next() {
            match a.as_str() {
                "create-symlinks" => symlinks = true,
                "update-ldcache" => ldcache = true,
                "--link" if symlinks => {
                    if let Some((target, link)) = args.next().and_then(|l| l.split_once("::")) {
                        let target = match Path::new(link).parent() {
                            Some(dir) if !target.starts_with('/') => {
                                dir.join(target).to_string_lossy().into_owned()
                            }
                            _ => target.to_owned(),
                        };
                        if let Some(host) = host_of(&target, &out.mounts)
                            && host_of(link, &out.mounts).is_none()
                        {
                            out.mounts.extend(bind(host, link.to_owned()));
                        }
                    }
                }
                "--folder" if ldcache => {
                    let Some(folder) = args.next() else { continue };
                    let libs: Vec<Mount> = out
                        .mounts
                        .iter()
                        .filter(|m| {
                            Path::new(&m.container_path).parent() == Some(Path::new(folder))
                                && m.container_path.contains(".so.")
                        })
                        .cloned()
                        .collect();
                    for m in libs {
                        let Some(name) = soname(Path::new(&m.host_path)) else {
                            continue;
                        };
                        let link = Path::new(folder).join(&name).to_string_lossy().into_owned();
                        if host_of(&link, &out.mounts).is_none() {
                            out.mounts.extend(bind(m.host_path.clone(), link));
                        }
                    }
                }
                _ => {}
            }
        }
    }
    out
}

impl Accelerator for Nvidia {
    fn class(&self) -> &str {
        CLASS
    }

    fn discover(&self) -> Result<Vec<Device>, String> {
        let specs = cdi::load(&self.cfg.cdi_dirs)?;
        if !specs.iter().any(|s| s.kind == CLASS) {
            return Ok(Vec::new());
        }
        let smi = self
            .cfg
            .nvidia_smi
            .as_ref()
            .and_then(|bin| {
                let mut cmd = std::process::Command::new(bin);
                cmd.args(["-q", "-x"]);
                run_within(cmd, PROBE_TIMEOUT)
                    .ok()
                    .filter(|(ok, _, _)| *ok)
                    .map(|(_, xml, _)| xml)
            })
            .map(|xml| parse_smi(&xml))
            .unwrap_or_default();
        // One entry per GPU node: a spec may name each GPU by index and by UUID.
        let mut found: Vec<Found> = Vec::new();
        for spec in specs.iter().filter(|s| s.kind == CLASS) {
            for d in &spec.devices {
                // `all` is every device at once, and MIG instances are not whole GPUs.
                if d.name == "all" || d.name.contains(':') || d.name.starts_with("MIG-") {
                    continue;
                }
                let Some((node, minor)) = d
                    .container_edits
                    .device_nodes
                    .iter()
                    .find_map(|n| Some((n, gpu_minor(&n.path)?)))
                else {
                    continue;
                };
                if let Some(f) = found.iter_mut().find(|f| f.minor == minor) {
                    f.names.push(d.name.clone());
                    continue;
                }
                let info = smi.get(&minor);
                let model = d
                    .annotations
                    .get(MODEL_ANNOTATION)
                    .cloned()
                    .or_else(|| info.map(|i| i.product.clone()).filter(|p| !p.is_empty()))
                    .map(|m| label_safe(&m));
                let memory = d
                    .annotations
                    .get(MEMORY_ANNOTATION)
                    .cloned()
                    .or_else(|| info.and_then(|i| i.memory_mib).map(|m| format!("{m}Mi")));
                found.push(Found {
                    minor,
                    names: vec![d.name.clone()],
                    also: info
                        .map(|i| vec![i.uuid.clone(), i.index.to_string()])
                        .unwrap_or_default(),
                    node: node.host_path.clone().unwrap_or_else(|| node.path.clone()),
                    device: Device {
                        id: d.name.clone(),
                        model,
                        memory,
                        edits: for_gvisor(&spec.container_edits.merged(&d.container_edits)),
                    },
                });
            }
        }
        found.sort_by_key(|f| f.minor);
        let allocation = self.allocation();
        let total = found.len();
        let mine: Vec<Found> = found
            .into_iter()
            .filter(|f| {
                let names = [f.names.clone(), f.also.clone()].concat();
                self.wanted(&names, &f.node, allocation.as_deref())
            })
            .collect();
        if mine.is_empty()
            && total > 0
            && allocation.is_none()
            && self.cfg.devices.iter().any(|d| d == "all")
            && !self.cfg.whole_host
        {
            return Err(format!(
                "the CDI specs list {total} GPU(s), and nothing says which are this daemon's: \
                 a device plugin sets NVIDIA_VISIBLE_DEVICES, or list them in [accelerators] \
                 nvidia.devices"
            ));
        }
        Ok(mine
            .into_iter()
            .map(|mut f| {
                // An index names a device more plainly than a UUID.
                if let Some(n) = f
                    .names
                    .iter()
                    .find(|n| n.chars().all(|c| c.is_ascii_digit()))
                {
                    f.device.id = n.clone();
                }
                f.device
            })
            .collect())
    }

    fn driver_version(&self) -> Result<String, String> {
        let f = &self.cfg.driver_version_file;
        std::fs::read_to_string(f)
            .map(|v| v.trim().to_owned())
            .map_err(|e| format!("no NVIDIA driver is loaded ({}: {e})", f.display()))
    }

    fn supports(&self, runsc: &Path, driver: &str) -> Result<(), String> {
        let s = self.supported(runsc)?;
        if s.versions.iter().any(|v| v == driver) {
            Ok(())
        } else {
            Err(format!(
                "driver {driver} is not supported by runsc {}",
                s.release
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
        if !args.iter().any(|a| a == "--nvproxy") {
            args.push("--nvproxy".into());
            args.push(format!(
                "--nvproxy-allowed-driver-capabilities={CAPABILITIES}"
            ));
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
    use basera_platform::accelerator::Inventory;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::Arc;

    /// Two GPUs, each named by index and by UUID, plus `all`. `LIB` is a directory of the test
    /// host's own files.
    const SPEC: &str = r#"
cdiVersion: 0.5.0
kind: nvidia.com/gpu
devices:
- name: "0"
  containerEdits:
    deviceNodes: [{path: /dev/nvidia0, type: c, major: 195, minor: 0}]
- name: GPU-aaaa
  containerEdits:
    deviceNodes: [{path: /dev/nvidia0, type: c, major: 195, minor: 0}]
- name: "1"
  annotations: {basera.dev/model: "Example GPU 16GB", basera.dev/memory: 16Gi}
  containerEdits:
    deviceNodes: [{path: /dev/nvidia1, type: c, major: 195, minor: 1}]
- name: all
  containerEdits:
    deviceNodes:
    - {path: /dev/nvidia0, type: c, major: 195, minor: 0}
    - {path: /dev/nvidia1, type: c, major: 195, minor: 1}
containerEdits:
  env: [NVIDIA_VISIBLE_DEVICES=void]
  deviceNodes: [{path: /dev/nvidiactl, type: c, major: 195, minor: 255}]
  hooks:
  - hookName: createContainer
    path: /usr/bin/nvidia-cdi-hook
    args: [nvidia-cdi-hook, create-symlinks, --link, libcuda.so.1::/usr/lib/x86_64-linux-gnu/libcuda.so]
  - hookName: poststop
    path: /usr/bin/true
  mounts:
  - {hostPath: LIB/libcuda.so.550.54.15, containerPath: /usr/lib/x86_64-linux-gnu/libcuda.so.550.54.15, options: [ro, nosuid, nodev, bind]}
  - {hostPath: LIB/libcuda.so.1, containerPath: /usr/lib/x86_64-linux-gnu/libcuda.so.1, options: [ro, bind]}
  - {hostPath: LIB/firmware, containerPath: /lib/firmware/nvidia/550.54.15, options: [ro, bind]}
  - {hostPath: LIB/nvidia-persistenced, containerPath: /run/nvidia-persistenced, options: [ro, bind]}
  - {hostPath: LIB/fifo, containerPath: /tmp/fifo, options: [ro, bind]}
  - {hostPath: LIB/missing, containerPath: /usr/lib/missing, options: [ro, bind]}
"#;

    const SMI: &str = r#"<?xml version="1.0" ?>
<nvidia_smi_log>
  <driver_version>550.54.15</driver_version>
  <gpu id="00000000:17:00.0">
    <product_name>NVIDIA H100 80GB HBM3</product_name>
    <uuid>GPU-aaaa</uuid>
    <minor_number>0</minor_number>
    <fb_memory_usage><total>81559 MiB</total><used>0 MiB</used></fb_memory_usage>
    <bar1_memory_usage><total>131072 MiB</total></bar1_memory_usage>
  </gpu>
  <gpu id="00000000:65:00.0">
    <product_name>NVIDIA H100 80GB HBM3</product_name>
    <uuid>GPU-bbbb</uuid>
    <minor_number>1</minor_number>
    <fb_memory_usage><total>81559 MiB</total></fb_memory_usage>
  </gpu>
</nvidia_smi_log>
"#;

    struct Host {
        dir: tempfile::TempDir,
    }

    impl Host {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            for d in [
                "cdi",
                "dev",
                "bin",
                "lib",
                "lib/firmware",
                "lib/nvidia-persistenced",
            ] {
                std::fs::create_dir(dir.path().join(d)).unwrap();
            }
            let lib = dir.path().join("lib");
            std::fs::write(lib.join("libcuda.so.550.54.15"), b"\x7fELF and the rest").unwrap();
            std::fs::write(lib.join("libcuda.so.1"), b"\x7fELF and the rest").unwrap();
            let fifo =
                std::ffi::CString::new(lib.join("fifo").to_string_lossy().as_bytes()).unwrap();
            // SAFETY: a valid path.
            assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
            std::fs::write(
                dir.path().join("cdi/nvidia.yaml"),
                SPEC.replace("LIB", &lib.to_string_lossy()),
            )
            .unwrap();
            std::fs::write(dir.path().join("version"), "550.54.15\n").unwrap();
            for n in ["nvidia0", "nvidia1", "nvidiactl"] {
                std::fs::write(dir.path().join("dev").join(n), "").unwrap();
            }
            Self { dir }
        }

        fn path(&self, p: &str) -> PathBuf {
            self.dir.path().join(p)
        }

        fn script(&self, name: &str, body: &str) -> PathBuf {
            let p = self.path("bin").join(name);
            std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
            p
        }

        /// A runsc that lists `drivers` as supported.
        fn runsc(&self, name: &str, release: &str, drivers: &[&str]) -> PathBuf {
            self.script(
                name,
                &format!(
                    "case \"$1\" in --version) echo 'runsc version {release}'; echo 'spec: 1.2.0';;\n\
                     nvproxy) printf '%s\\n' {};;\n*) exit 1;; esac",
                    drivers.join(" ")
                ),
            )
        }

        fn config(&self) -> NvidiaConfig {
            NvidiaConfig {
                cdi_dirs: vec![self.path("cdi")],
                devices: vec!["all".into()],
                driver_version_file: self.path("version"),
                dev_dir: self.path("dev"),
                visible: None,
                allocation_dir: self.path("allocated"),
                whole_host: true,
                nvidia_smi: Some(self.script("nvidia-smi", &format!("cat <<'EOF'\n{SMI}\nEOF"))),
            }
        }
    }

    #[test]
    fn devices_are_read_from_cdi_specs_once_each_with_smi_attributes() {
        let h = Host::new();
        let got = Nvidia::new(h.config()).discover().unwrap();
        let ids: Vec<&str> = got.iter().map(|d| d.id.as_str()).collect();
        assert_eq!(
            ids,
            ["0", "1"],
            "aliases and `all` are not devices of their own"
        );
        assert_eq!(got[0].model.as_deref(), Some("NVIDIA-H100-80GB-HBM3"));
        assert_eq!(got[0].memory.as_deref(), Some("81559Mi"));
        assert_eq!(
            got[1].model.as_deref(),
            Some("Example-GPU-16GB"),
            "the annotation wins"
        );
        assert_eq!(got[1].memory.as_deref(), Some("16Gi"));
        let e = &got[0].edits;
        assert_eq!(
            e.device_nodes.len(),
            2,
            "its own node and the spec's shared ones"
        );
        assert!(e.env.contains(&"NVIDIA_VISIBLE_DEVICES=void".to_owned()));
        assert!(e.hooks.is_empty(), "nvproxy needs no hook: {:?}", e.hooks);
        let link = e
            .mounts
            .iter()
            .find(|m| m.container_path == "/usr/lib/x86_64-linux-gnu/libcuda.so")
            .expect("the symlink the hook would make is a bind mount");
        assert!(link.host_path.ends_with("lib/libcuda.so.1"));
    }

    #[test]
    fn only_files_and_directories_are_mounted_read_only() {
        let h = Host::new();
        let got = Nvidia::new(h.config()).discover().unwrap();
        let mounts: Vec<(&str, &Vec<String>)> = got[0]
            .edits
            .mounts
            .iter()
            .map(|m| (m.container_path.as_str(), &m.options))
            .collect();
        let at = |dest: &str| mounts.iter().find(|(d, _)| *d == dest).map(|(_, o)| *o);
        for gone in ["/run/nvidia-persistenced", "/tmp/fifo", "/usr/lib/missing"] {
            assert!(
                at(gone).is_none(),
                "{gone} reaches no host daemon: {mounts:?}"
            );
        }
        let lib = at("/usr/lib/x86_64-linux-gnu/libcuda.so.1").unwrap();
        assert_eq!(
            lib,
            &["ro", "nosuid", "nodev", "bind"],
            "a library must load"
        );
        let firmware = at("/lib/firmware/nvidia/550.54.15").unwrap();
        assert_eq!(firmware, &["ro", "nosuid", "nodev", "bind", "noexec"]);
    }

    #[test]
    fn only_devices_given_to_this_daemon_and_allowed_are_offered() {
        let h = Host::new();
        let ids = |cfg: NvidiaConfig| -> Vec<String> {
            Nvidia::new(cfg)
                .discover()
                .unwrap()
                .into_iter()
                .map(|d| d.id)
                .collect()
        };
        let mut cfg = h.config();
        cfg.devices = vec!["GPU-bbbb".into()];
        assert_eq!(ids(cfg), ["1"], "by UUID");
        let mut cfg = h.config();
        cfg.devices = vec!["0".into()];
        assert_eq!(ids(cfg), ["0"], "by index");
        let mut cfg = h.config();
        cfg.devices = vec![];
        assert!(ids(cfg).is_empty(), "none allowed");

        let mut cfg = h.config();
        cfg.visible = Some("GPU-aaaa".into());
        assert_eq!(ids(cfg), ["0"], "a device plugin's allocation");
        let mut cfg = h.config();
        cfg.visible = Some("GPU-aaaa".into());
        cfg.devices = vec!["1".into()];
        assert!(ids(cfg).is_empty(), "allocated and allowed, both");
        let mut cfg = h.config();
        cfg.visible = Some("none".into());
        assert!(ids(cfg).is_empty());

        std::fs::remove_file(h.path("dev/nvidia1")).unwrap();
        assert_eq!(
            ids(h.config()),
            ["0"],
            "on its own host, a GPU whose node is gone isn't"
        );
        let mut cfg = h.config();
        cfg.visible = Some("void".into());
        assert_eq!(
            ids(cfg),
            ["0"],
            "void says nothing: on its own host, nodes decide"
        );
    }

    /// A chunk or a privileged pod sees every GPU on its node, so only an allocation or an
    /// explicit list says which are its own; two chunks on one node never share a GPU.
    #[test]
    fn without_an_allocation_a_daemon_sharing_the_node_offers_nothing() {
        let h = Host::new();
        let shared = || NvidiaConfig {
            whole_host: false,
            ..h.config()
        };
        for visible in [None, Some("void"), Some("all"), Some("")] {
            let mut cfg = shared();
            cfg.visible = visible.map(Into::into);
            let why = Nvidia::new(cfg).discover().unwrap_err();
            assert!(
                why.contains("nothing says which are this daemon's") && why.contains("2 GPU"),
                "{visible:?}: {why}"
            );
        }
        let ids = |cfg: NvidiaConfig| -> Vec<String> {
            Nvidia::new(cfg)
                .discover()
                .unwrap()
                .into_iter()
                .map(|d| d.id)
                .collect()
        };
        let mut cfg = shared();
        cfg.visible = Some("GPU-bbbb".into());
        assert_eq!(
            ids(cfg),
            ["1"],
            "NVIDIA_VISIBLE_DEVICES from the device plugin"
        );
        std::fs::create_dir(h.path("allocated")).unwrap();
        std::fs::write(h.path("allocated/GPU-aaaa"), "").unwrap();
        assert_eq!(ids(shared()), ["0"], "the plugin's volume-mounts strategy");
        let mut cfg = shared();
        cfg.visible = Some(h.path("allocated").to_string_lossy().into_owned());
        cfg.allocation_dir = h.path("elsewhere");
        assert_eq!(
            ids(cfg),
            ["0"],
            "NVIDIA_VISIBLE_DEVICES naming that directory"
        );
        std::fs::remove_dir_all(h.path("allocated")).unwrap();
        let mut cfg = shared();
        cfg.devices = vec!["1".into()];
        assert_eq!(ids(cfg), ["1"], "an explicit list from the operator");
    }

    #[test]
    fn without_nvidia_smi_devices_have_no_attributes() {
        let h = Host::new();
        let mut cfg = h.config();
        cfg.nvidia_smi = Some(h.path("bin/missing"));
        let got = Nvidia::new(cfg).discover().unwrap();
        assert_eq!(got[0].model, None);
        assert_eq!(got[1].model.as_deref(), Some("Example-GPU-16GB"));
    }

    #[test]
    fn the_driver_must_be_in_the_runsc_list() {
        let h = Host::new();
        let nv = Nvidia::new(h.config());
        let new = h.runsc(
            "runsc-new",
            "release-20261123.2",
            &["535.104.05", "550.54.15"],
        );
        let old = h.runsc("runsc-old", "release-20261019", &["550.54.14"]);
        assert_eq!(nv.driver_version().unwrap(), "550.54.15");
        assert!(nv.compatible(&new).is_ok());
        assert_eq!(
            nv.compatible(&old).unwrap_err(),
            "driver 550.54.15 is not supported by runsc release-20261019"
        );
        assert!(nv.supports(&old, "550.54.14").is_ok(), "doctor --driver");
        let broken = h.script("runsc-broken", "echo nope >&2; exit 2");
        assert!(nv.compatible(&broken).unwrap_err().contains("nope"));
        let mut cfg = h.config();
        cfg.driver_version_file = h.path("missing");
        assert!(
            Nvidia::new(cfg)
                .compatible(&new)
                .unwrap_err()
                .starts_with("no NVIDIA driver is loaded")
        );
    }

    #[test]
    fn the_supported_list_is_read_once_per_runsc() {
        let h = Host::new();
        let count = h.path("count");
        let runsc = h.script(
            "runsc-counted",
            &format!(
                "echo x >> {}\ncase \"$1\" in --version) echo 'runsc version r1';; nvproxy) echo 550.54.15;; esac",
                count.display()
            ),
        );
        let nv = Nvidia::new(h.config());
        for _ in 0..3 {
            nv.compatible(&runsc).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(&count).unwrap().lines().count(),
            2,
            "--version and the list, once"
        );
    }

    #[test]
    fn an_old_driver_is_offered_on_the_previous_runsc_and_then_not_at_all() {
        let h = Host::new();
        let new = h.runsc("runsc-new", "release-20261123.2", &["550.54.20"]);
        let old = h.runsc("runsc-old", "release-20261019", &["550.54.15"]);
        let inv = Inventory::probe(
            vec![Arc::new(Nvidia::new(h.config()))],
            &[new.clone(), old.clone()],
            None,
        );
        let s = &inv.status()[0];
        assert_eq!(s.condition.as_ref().unwrap().kind, "DriverAging");
        assert_eq!(s.runsc.as_ref(), Some(&old));
        let none = Inventory::probe(vec![Arc::new(Nvidia::new(h.config()))], &[new], None);
        let c = none.status()[0].condition.clone().unwrap();
        assert_eq!(c.kind, "AcceleratorsUnavailable");
        assert_eq!(
            c.reason,
            "driver 550.54.15 is not supported by runsc release-20261123.2"
        );
    }

    #[test]
    fn attach_adds_the_devices_and_nvproxy_with_compute_and_utility_only() {
        let h = Host::new();
        let nv = Nvidia::new(h.config());
        let devices = nv.discover().unwrap();
        let mut spec = serde_json::json!({"process": {"env": ["PATH=/bin"]}, "mounts": []});
        let mut args = vec!["--network=none".to_owned()];
        nv.attach(&devices[..1], &mut spec, &mut args).unwrap();
        nv.attach(&devices[1..], &mut spec, &mut args).unwrap();
        assert_eq!(
            args,
            [
                "--network=none",
                "--nvproxy",
                "--nvproxy-allowed-driver-capabilities=compute,utility"
            ]
        );
        let paths: Vec<&str> = spec["linux"]["devices"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["path"].as_str().unwrap())
            .collect();
        assert_eq!(paths, ["/dev/nvidiactl", "/dev/nvidia0", "/dev/nvidia1"]);
        assert!(!args.iter().any(|a| a.contains("allow-unsupported")));
        assert_eq!(
            nv.stamp(&devices[..1]),
            Stamp {
                driver: "550.54.15".into(),
                model: "NVIDIA-H100-80GB-HBM3".into()
            }
        );
    }

    #[test]
    fn smi_output_is_read_per_minor_number() {
        let g = parse_smi(SMI);
        assert_eq!(g[&1].uuid, "GPU-bbbb");
        assert_eq!(g[&1].index, 1);
        assert_eq!(g[&0].memory_mib, Some(81559), "the framebuffer, not BAR1");
        assert!(parse_smi("not xml").is_empty());
    }

    #[test]
    fn a_library_soname_is_read_from_its_elf_headers() {
        let libc = ["/lib", "/usr/lib", "/lib64"]
            .iter()
            .flat_map(|d| std::fs::read_dir(d).into_iter().flatten().flatten())
            .flat_map(|e| [e.path().join("libc.so.6"), e.path()])
            .find(|p| p.file_name().is_some_and(|n| n == "libc.so.6") && p.is_file());
        let Some(libc) = libc else {
            eprintln!("SKIP: no libc.so.6 found");
            return;
        };
        assert_eq!(soname(&libc).as_deref(), Some("libc.so.6"));
        let h = Host::new();
        assert_eq!(soname(&h.path("version")), None, "not ELF");
    }

    #[test]
    fn ldcache_folders_get_soname_links() {
        let Some(libc) = [
            "/lib/x86_64-linux-gnu",
            "/lib/aarch64-linux-gnu",
            "/usr/lib64",
        ]
        .iter()
        .map(|d| Path::new(d).join("libc.so.6"))
        .find(|p| p.is_file()) else {
            eprintln!("SKIP: no libc.so.6 found");
            return;
        };
        let edits = ContainerEdits {
            mounts: vec![Mount {
                host_path: libc.to_string_lossy().into_owned(),
                container_path: "/usr/lib/x/libc.so.6.99".into(),
                kind: None,
                options: vec!["ro".into()],
            }],
            hooks: vec![cdi::Hook {
                hook_name: "createContainer".into(),
                path: "/usr/bin/nvidia-cdi-hook".into(),
                args: vec![
                    "nvidia-cdi-hook".into(),
                    "update-ldcache".into(),
                    "--folder".into(),
                    "/usr/lib/x".into(),
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        let out = for_gvisor(&edits);
        assert!(out.hooks.is_empty());
        assert!(
            out.mounts
                .iter()
                .any(|m| m.container_path == "/usr/lib/x/libc.so.6"),
            "{:?}",
            out.mounts
        );
    }

    #[test]
    fn product_names_become_label_values() {
        assert_eq!(label_safe("NVIDIA H100 80GB HBM3"), "NVIDIA-H100-80GB-HBM3");
        assert_eq!(label_safe("  RTX (tm) 6000 "), "RTX-tm-6000");
    }
}
