//! The gVisor tier (RFC-0003): each agent in a `runsc` sandbox, behind gVisor's user-space
//! kernel. A tenant boundary, and suspend keeps memory: a checkpoint restores processes, memory
//! and interpreter state in tens of milliseconds. Requires root, because `runsc restore` does.

mod control;
mod cpu;
mod files;
pub mod nvidia;
mod spec;
mod stamp;

pub use nvidia::{Nvidia, NvidiaConfig};

use crate::light::{Cgroups, base_env, resolve_cwd};
use async_trait::async_trait;
use base64::Engine;
use basera_core::{Checkpoint, Isolation, Tier};
use basera_platform::{
    AgentRef, Chunk, ExecIo, ExecLimits, ExecOutput, ExecSpec, InterpreterOutput,
    InterpreterRequest, Inventory, Isolator, PlatformError, PtyHandle, PtyInput, PtySize, Resized,
    ResourceLimits, RuntimeCapabilities, SandboxSpec, SandboxStats, SetupFailure, WorkerId, kernel,
};
use basera_policy::wire::{self, FromInit, Mode, Request, SandboxInit, TtySize};
use control::{Events, FramedControl};
use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;
const CONNECT_WAIT: Duration = Duration::from_secs(15);
/// Input bytes per control frame: base64 makes it 128 KiB, well inside a frame.
const INPUT_FRAME: usize = 96 * 1024;

#[derive(Debug, Clone)]
pub struct GvisorConfig {
    pub runsc: PathBuf,
    /// The `basera-exec` binary, copied into each sandbox as its pid 1.
    pub exec_path: PathBuf,
    /// Where bundles, runsc state and per-agent run directories live.
    pub state_dir: PathBuf,
    /// runsc `--platform` (systrap by default; kvm where available).
    pub platform: Option<String>,
    /// runsc `--ignore-cgroups`, for hosts (and containers) where runsc can't manage cgroups.
    pub ignore_cgroups: bool,
    /// Give each sandbox its own cgroup under the daemon's, so `resources` are enforced. Needs
    /// the daemon's cgroup delegated (systemd `Delegate=yes`, or a pod's own cgroup).
    pub cgroups: bool,
    /// Host paths no sandbox may see, even under a granted directory: the daemon's own config
    /// and secrets. Each one inside a mount is covered by an empty one.
    pub hidden: Vec<PathBuf>,
    /// Older runsc binaries kept beside `runsc`, so a checkpoint one of them wrote restores with
    /// it instead of losing its memory after an upgrade. New sandboxes always use `runsc`.
    pub runsc_previous: Vec<PathBuf>,
    /// CPU features sandboxes may use, comma-separated (`runsc cpu-features` on each node, then
    /// what all of them have): a checkpoint then restores on any node. Unset: the host's own.
    pub cpu_features: Option<String>,
    /// The devices sandboxes may be given (RFC-0007); `None` refuses every agent that asks.
    pub accelerators: Option<Arc<Inventory>>,
}

struct Kernel {
    id: u64,
    events: Events,
    line: Vec<u8>,
}

struct Worker {
    cid: String,
    control: Arc<FramedControl>,
    /// Gone with the worker, which removes its socket.
    ingress: Arc<crate::ingress::Ingress>,
    /// False when restored from a checkpoint whose pid 1 predates ports.
    ports: std::sync::atomic::AtomicBool,
    /// False when restored from a checkpoint whose pid 1 predates workspace changes.
    files: std::sync::atomic::AtomicBool,
    /// Read-held by workspace changes in flight, which a checkpoint waits for.
    changes: Arc<tokio::sync::RwLock<()>>,
    kernels: crate::contexts::Contexts<Kernel>,
    /// Commands from `exec` that haven't exited: a checkpoint keeps them running.
    commands: std::sync::Mutex<std::collections::BTreeSet<u64>>,
    /// Commands that outlived the checkpoint this sandbox was restored from, until reattached.
    survivors: std::sync::Mutex<std::collections::BTreeSet<u64>>,
    /// The runsc that started it: every later command, and its checkpoint, use the same one.
    runsc: PathBuf,
    stamp: Option<stamp::Stamp>,
}

/// Interpreters of a checkpointed agent: their processes live on in the checkpoint, so their
/// ids are kept to reattach after a restore.
#[derive(serde::Serialize, serde::Deserialize)]
struct Parked {
    kernels: Vec<(String, u64)>,
    /// Each context's directory and generation, so a restore keeps them, run or not.
    #[serde(default)]
    contexts: HashMap<String, crate::contexts::Saved>,
    next_id: u64,
    /// Its pid 1 understands `Connect`. A checkpoint from before ports restores a pid 1 that
    /// would take the frame for a broken connection and drop its control socket.
    #[serde(default)]
    ports: bool,
    /// Its pid 1 makes workspace changes (`File`), which an older one would take for a broken
    /// connection, as with `ports`.
    #[serde(default)]
    files: bool,
    /// The kernel protocol its interpreters speak; 0 before RFC-0006.
    #[serde(default)]
    kernel_protocol: u32,
    /// Commands from `exec` still running, to reattach after a restore.
    #[serde(default)]
    commands: Vec<u64>,
}

/// Streams a running command's output to `sink`, forwards `signals` to it, and returns when it
/// exits. A command still running when the sandbox stops (a checkpoint) stays in
/// `w.commands`, so the checkpoint can keep it.
async fn follow(
    w: &Worker,
    id: u64,
    mut events: control::Events,
    limits: ExecLimits,
    sink: Option<tokio::sync::mpsc::Sender<Chunk>>,
    mut signals: Option<tokio::sync::mpsc::Receiver<basera_platform::Signal>>,
) -> Result<ExecOutput, PlatformError> {
    if let Ok(mut c) = w.commands.lock() {
        c.insert(id);
    }
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let mut truncated = false;
    let mut failure = None;
    let mut timed_out = false;
    let deadline = tokio::time::sleep(limits.timeout);
    tokio::pin!(deadline);
    let code = loop {
        tokio::select! {
            ev = events.recv() => match ev {
                Some(FromInit::Output { fd, data, .. }) => {
                    let bytes = B64.decode(data).unwrap_or_default();
                    if let Some(s) = &sink {
                        let _ = s.send(if fd == 1 { Chunk::Stdout(bytes.clone()) } else { Chunk::Stderr(bytes.clone()) }).await;
                    }
                    let buf = if fd == 1 { &mut out } else { &mut err };
                    let room = limits.max_output.saturating_sub(buf.len());
                    truncated |= bytes.len() > room;
                    buf.extend_from_slice(&bytes[..bytes.len().min(room)]);
                }
                Some(FromInit::Failed { failure: f, .. }) => failure = Some(f),
                Some(FromInit::Started { .. }) => {}
                Some(FromInit::Exited { code, .. }) => break code,
                None => return Err(driver("the agent's sandbox stopped")),
            },
            _ = &mut deadline, if !timed_out => {
                timed_out = true;
                w.control.signal(id, libc::SIGKILL).await;
            }
            Some(sig) = async { match signals.as_mut() { Some(s) => s.recv().await, None => std::future::pending().await } } => {
                let n = sig.number();
                w.control.signal(id, n).await;
            }
        }
    };
    if let Ok(mut c) = w.commands.lock() {
        c.remove(&id);
    }
    Ok(ExecOutput {
        stdout: String::from_utf8_lossy(&out).into_owned(),
        stderr: String::from_utf8_lossy(&err).into_owned(),
        exit_code: code,
        truncated,
        timed_out,
        setup_failure: failure.map(|f| SetupFailure {
            stage: f.stage,
            errno: f.errno,
            message: f.message,
        }),
    })
}

impl Parked {
    /// Its interpreters speak this release's protocol and can be talked to again.
    fn reattachable(&self) -> bool {
        self.kernel_protocol >= kernel::PROTOCOL
    }
}

/// Kept with the checkpoint, so a daemon that restarted can reattach the interpreters too.
const PARKED_FILE: &str = "parked.json";

pub struct GvisorRuntime {
    cfg: GvisorConfig,
    /// `cfg.hidden` that existed at start, and whether each is a directory: fixed for the
    /// daemon's life, so a checkpoint and its restore always have the same mounts.
    hidden: Vec<(PathBuf, bool)>,
    unavailable: Option<String>,
    /// This host's runsc and spec, which a checkpoint is stamped with and restored against.
    stamp: Option<stamp::Stamp>,
    /// `cfg.runsc_previous` that answered `--version`, with what each would stamp.
    previous: Vec<(PathBuf, stamp::Stamp)>,
    /// Per-sandbox cgroups under the daemon's; `None` runs runsc with `--ignore-cgroups`.
    cgroups: Option<Arc<Cgroups>>,
    workers: Mutex<HashMap<String, Arc<Worker>>>,
    parked: Mutex<HashMap<String, Parked>>,
}

impl std::fmt::Debug for GvisorRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GvisorRuntime")
            .field("unavailable", &self.unavailable)
            .finish()
    }
}

/// Hands the workspace to the user the agent runs as: root, or the agent user. A workspace from
/// before agents ran unprivileged is root's throughout, so it's handed over recursively, once;
/// a root agent's files are never re-owned, only the directory itself.
fn own_workspace(ws: &Path, root: bool) -> std::io::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt, lchown};
    let m = std::fs::symlink_metadata(ws)?;
    // Not 0700: the sandbox is the agent's alone, and its service users (postgres, www-data)
    // must reach the workspace too.
    if m.mode() & 0o777 == 0o700 {
        std::fs::set_permissions(ws, std::fs::Permissions::from_mode(0o755))?;
    }
    if root {
        // From before root agents owned their workspace.
        if m.uid() == wire::SANDBOX_UID {
            lchown(ws, Some(0), Some(0))?;
        }
        return Ok(());
    }
    if m.uid() == wire::SANDBOX_UID {
        return Ok(());
    }
    let id = Some(wire::SANDBOX_UID);
    let mut stack = vec![ws.to_path_buf()];
    while let Some(p) = stack.pop() {
        lchown(&p, id, id)?;
        if std::fs::symlink_metadata(&p)?.is_dir() {
            for e in std::fs::read_dir(&p)? {
                stack.push(e?.path());
            }
        }
    }
    Ok(())
}

/// A root agent's root filesystem: an overlay of the shared image and the agent's own upper
/// layer (`<overlay>/upper`, with `<overlay>/work` beside it), whose files persist as is.
mod layer {
    use std::ffi::CString;
    use std::path::Path;

    fn c(p: &Path) -> std::io::Result<CString> {
        CString::new(p.as_os_str().as_encoded_bytes()).map_err(std::io::Error::other)
    }

    /// Mounts the overlay at `at`, replacing one left there (a restart, or a restore).
    pub fn mount(lower: &Path, overlay: &Path, at: &Path) -> std::io::Result<()> {
        let (upper, work) = (overlay.join("upper"), overlay.join("work"));
        for d in [&upper, &work, &at.to_path_buf()] {
            std::fs::create_dir_all(d)?;
        }
        unmount(at)?;
        let opts = format!(
            "lowerdir={},upperdir={},workdir={}",
            lower.display(),
            upper.display(),
            work.display()
        );
        let (src, target, fs, data) = (
            c(Path::new("overlay"))?,
            c(at)?,
            c(Path::new("overlay"))?,
            CString::new(opts)?,
        );
        // SAFETY: valid C strings; the data is overlayfs's option string.
        let r = unsafe {
            libc::mount(
                src.as_ptr(),
                target.as_ptr(),
                fs.as_ptr(),
                libc::MS_NOSUID | libc::MS_NODEV,
                data.as_ptr().cast(),
            )
        };
        if r != 0 {
            return Err(std::io::Error::last_os_error());
        }
        // The root takes the upper layer's mode, private when Basera made it: give it the
        // image's, so users other than root can walk / (postgres, apt's _apt, su).
        let mode =
            std::os::unix::fs::PermissionsExt::mode(&std::fs::metadata(lower)?.permissions());
        std::fs::set_permissions(
            at,
            std::os::unix::fs::PermissionsExt::from_mode(mode & 0o7777),
        )?;
        // The agent's /tmp lives here, whatever the image ships.
        let tmp = at.join("tmp");
        std::fs::create_dir_all(&tmp)?;
        std::fs::set_permissions(&tmp, std::os::unix::fs::PermissionsExt::from_mode(0o1777))
    }

    /// Unmounts whatever is mounted at `at`; nothing there, or no such directory, is fine.
    pub fn unmount(at: &Path) -> std::io::Result<()> {
        if !at.exists() {
            return Ok(());
        }
        let target = c(at)?;
        loop {
            // SAFETY: a valid path.
            if unsafe { libc::umount2(target.as_ptr(), libc::MNT_DETACH) } != 0 {
                let e = std::io::Error::last_os_error();
                // EINVAL: not a mount point (any more).
                return if e.raw_os_error() == Some(libc::EINVAL) {
                    Ok(())
                } else {
                    Err(e)
                };
            }
        }
    }
}

/// `runsc events --stats` output: `{"type":"stats","data":{"cpu":{"usage":{"total":ns}},
/// "memory":{"usage":{"usage":bytes}},"pids":{"current":n}}}`.
fn runsc_stats(out: &[u8]) -> Option<SandboxStats> {
    let v: serde_json::Value = serde_json::from_slice(out).ok()?;
    let d = &v["data"];
    Some(SandboxStats {
        cpu_usage_usec: d["cpu"]["usage"]["total"].as_u64()? / 1000,
        memory_bytes: d["memory"]["usage"]["usage"].as_u64().unwrap_or(0),
        pids: d["pids"]["current"].as_u64().unwrap_or(0) as u32,
    })
}

fn driver(e: impl std::fmt::Display) -> PlatformError {
    PlatformError::Driver(e.to_string())
}

fn availability(cfg: &GvisorConfig) -> Option<String> {
    // SAFETY: plain getter.
    if unsafe { libc::geteuid() } != 0 {
        return Some(
            "the gVisor tier needs root: runsc checkpoint and restore refuse to run rootless"
                .into(),
        );
    }
    if !cfg.exec_path.is_file() {
        return Some(format!("helper {} not found", cfg.exec_path.display()));
    }
    match std::process::Command::new(&cfg.runsc)
        .arg("--version")
        .output()
    {
        Ok(o) if o.status.success() => None,
        Ok(o) => Some(format!(
            "runsc --version failed: {}",
            String::from_utf8_lossy(&o.stderr).trim()
        )),
        Err(e) => Some(format!("runsc not found ({}): {e}", cfg.runsc.display())),
    }
}

impl GvisorRuntime {
    pub fn new(mut cfg: GvisorConfig) -> Self {
        let unavailable = availability(&cfg);
        cfg.cpu_features = cpu::baseline(cfg.cpu_features.as_deref());
        // gVisor filters CPU features only on x86_64; elsewhere a baseline fails every boot.
        if cfg!(not(target_arch = "x86_64")) && cfg.cpu_features.take().is_some() {
            tracing::warn!("a CPU feature baseline applies only on x86_64; ignored");
        }
        if let (None, Some(want)) = (&unavailable, &cfg.cpu_features)
            && let Ok(o) = std::process::Command::new(&cfg.runsc)
                .arg("cpu-features")
                .output()
            && o.status.success()
        {
            let lacks = cpu::missing(want, &String::from_utf8_lossy(&o.stdout));
            if !lacks.is_empty() {
                tracing::warn!(features = %lacks.join(","), "this host lacks CPU features in the baseline; gVisor rejects a name it doesn't know, so check the spelling");
            }
        }
        let cgroups = match (&unavailable, cfg.cgroups && !cfg.ignore_cgroups) {
            (None, true) => match Cgroups::shared() {
                Ok(c) => Some(c),
                Err(e) => {
                    tracing::warn!(reason = %e, "no cgroup delegation; gVisor agents get no resource limits");
                    None
                }
            },
            _ => None,
        };
        let hidden = cfg
            .hidden
            .iter()
            .filter_map(|p| Some((p.clone(), std::fs::metadata(p).ok()?.is_dir())))
            .collect();
        let stamp = match unavailable {
            None => stamp::Stamp::probe(&cfg.runsc, spec::OCI_VERSION),
            Some(_) => None,
        };
        let previous = cfg
            .runsc_previous
            .iter()
            .filter_map(|p| match stamp::Stamp::probe(p, spec::OCI_VERSION) {
                Some(s) => Some((p.clone(), s)),
                None => {
                    tracing::warn!(runsc = %p.display(), "a runsc kept for older checkpoints doesn't answer --version; ignored");
                    None
                }
            })
            .collect();
        let rt = Self {
            cfg,
            hidden,
            unavailable,
            stamp,
            previous,
            cgroups,
            workers: Mutex::default(),
            parked: Mutex::default(),
        };
        if rt.unavailable.is_none() {
            rt.reap_stale();
        }
        // Devices stay held only by sandboxes from before a restart that are still there.
        if let Some(inv) = &rt.cfg.accelerators {
            let left = match rt.unavailable {
                None => rt.sandboxes(),
                Some(_) => Vec::new(),
            };
            inv.retain(|uid| left.contains(&format!("basera-{uid}")));
        }
        rt
    }

    /// Every runsc here: the current one and those kept beside it.
    fn bins(&self) -> Vec<PathBuf> {
        std::iter::once(self.cfg.runsc.clone())
            .chain(self.previous.iter().map(|(p, _)| p.clone()))
            .collect()
    }

    /// Whether `bin` still has sandbox `cid`.
    async fn exists(&self, bin: &Path, cid: &str) -> bool {
        let mut c = self.runsc_with(bin);
        c.args(["state", cid]);
        c.output().await.is_ok_and(|o| o.status.success())
    }

    /// The ids of Basera's sandboxes every runsc here still lists.
    fn sandboxes(&self) -> Vec<String> {
        self.bins()
            .iter()
            .filter_map(|bin| {
                std::process::Command::new(bin)
                    .arg(format!("--root={}", self.root().display()))
                    .args(["list", "-quiet"])
                    .output()
                    .ok()
            })
            .flat_map(|o| {
                String::from_utf8_lossy(&o.stdout)
                    .lines()
                    .filter(|l| l.starts_with("basera-"))
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn root(&self) -> PathBuf {
        self.cfg.state_dir.join("runsc")
    }

    fn runsc_with(&self, bin: &Path) -> tokio::process::Command {
        let mut c = tokio::process::Command::new(bin);
        c.arg(format!("--root={}", self.root().display()));
        // With per-sandbox cgroups runsc joins the leaf it's given; without, it behaves as it
        // always has unless told to ignore cgroups.
        if self.cfg.ignore_cgroups || (self.cfg.cgroups && self.cgroups.is_none()) {
            c.arg("--ignore-cgroups");
        }
        if let Some(p) = &self.cfg.platform {
            c.arg(format!("--platform={p}"));
        }
        c.kill_on_drop(true);
        c
    }

    /// Sandboxes left by a previous daemon have lost their control connection; remove them.
    /// Agents that were running are marked suspended by the manager on start.
    /// Each runsc reaps what it can read: one kept for older checkpoints may have been running
    /// sandboxes the current one doesn't understand.
    fn reap_stale(&self) {
        let bins = std::iter::once(&self.cfg.runsc).chain(self.previous.iter().map(|(p, _)| p));
        for bin in bins {
            let out = std::process::Command::new(bin)
                .arg(format!("--root={}", self.root().display()))
                .args(["list", "-quiet"])
                .output();
            let Ok(o) = out else { continue };
            for cid in String::from_utf8_lossy(&o.stdout)
                .lines()
                .filter(|l| l.starts_with("basera-"))
            {
                let _ = std::process::Command::new(bin)
                    .arg(format!("--root={}", self.root().display()))
                    .args(["delete", "-force", cid])
                    .output();
            }
        }
    }

    async fn run_runsc_on(
        &self,
        bin: &Path,
        args: &[&str],
        what: &str,
    ) -> Result<(), PlatformError> {
        let mut c = self.runsc_with(bin);
        c.args(args);
        let o = c.output().await.map_err(driver)?;
        if !o.status.success() {
            return Err(driver(format!(
                "runsc {what} failed: {}",
                String::from_utf8_lossy(&o.stderr).trim()
            )));
        }
        Ok(())
    }

    fn worker(&self, id: &WorkerId) -> Result<Arc<Worker>, PlatformError> {
        self.workers
            .lock()
            .map_err(|_| driver("worker table poisoned"))?
            .get(&id.0)
            .cloned()
            .ok_or_else(|| PlatformError::NotFound(id.0.clone()))
    }

    /// Writes the bundle and run directory, and listens for the zygote. Identical for a fresh
    /// start and a restore, as runsc requires.
    fn prepare(
        &self,
        agent: &AgentRef,
        workspace: &Path,
        spec: &SandboxSpec,
    ) -> Result<(PathBuf, PathBuf, tokio::net::UnixListener, Vec<String>), PlatformError> {
        let dir = self.cfg.state_dir.join("agents").join(&agent.uid);
        let run = dir.join("run");
        let rootfs = match &spec.image {
            Some(i) if spec.root => {
                let r = dir.join("rootfs");
                layer::mount(&i.rootfs, &i.overlay, &r).map_err(driver)?;
                r
            }
            Some(i) => i.rootfs.clone(),
            None => {
                let r = dir.join("rootfs");
                std::fs::create_dir_all(&r).map_err(driver)?;
                // The sandbox's `/`: the agent user must be able to walk it.
                std::fs::set_permissions(&r, std::fs::Permissions::from_mode(0o755))
                    .map_err(driver)?;
                r
            }
        };
        std::fs::create_dir_all(&run).map_err(driver)?;
        std::fs::copy(&self.cfg.exec_path, run.join("basera-exec")).map_err(driver)?;
        own_workspace(workspace, spec.root).map_err(driver)?;
        let cgroups_path = match &self.cgroups {
            Some(c) => {
                let leaf = c
                    .create(&format!("agent-{}", agent.uid), &spec.resources)
                    .map_err(driver)?;
                c.set_background(&leaf, spec.background).map_err(driver)?;
                c.hold_at_limit(&leaf).map_err(driver)?;
                c.oci_path(&leaf)
            }
            // Asked for and unavailable: refuse rather than run unbounded.
            None if self.cfg.cgroups && spec.resources != Default::default() => {
                return Err(driver(
                    "this agent requests resource limits but the host delegates no cgroup to basera",
                ));
            }
            None => {
                if spec.resources != Default::default() {
                    tracing::warn!(agent = %agent.name, "resources are not enforced: set gvisor.cgroups = true");
                }
                None
            }
        };
        let init = Request {
            version: wire::VERSION,
            mode: Mode::Sandbox(SandboxInit {
                control: Path::new(wire::SANDBOX_RUN_DIR).join("control.sock"),
                egress: spec.egress_socket.is_some(),
                ports: Some(Path::new(wire::SANDBOX_RUN_DIR).join("ports.sock")),
                uid: if spec.root { 0 } else { wire::SANDBOX_UID },
                gid: if spec.root { 0 } else { wire::SANDBOX_UID },
            }),
        };
        std::fs::write(
            run.join("init.json"),
            serde_json::to_vec(&init).map_err(driver)?,
        )
        .map_err(driver)?;
        let effective = basera_policy::effective(&spec.layers);
        let empty = run.join("empty");
        std::fs::write(&empty, b"").map_err(driver)?;
        std::fs::set_permissions(&empty, std::fs::Permissions::from_mode(0o444)).map_err(driver)?;
        let mut config = spec::config(
            &agent.name.to_string(),
            &rootfs,
            workspace,
            &run,
            spec.egress_socket.as_deref(),
            &effective,
            spec::Host {
                cgroups_path: cgroups_path.as_deref(),
                image_root: spec.image.is_some(),
                root: spec.root,
                hidden: &self.hidden,
                empty_file: Some(&empty),
                cpu_features: self.cfg.cpu_features.as_deref(),
            },
        );
        // Global runsc flags the devices need, such as `--nvproxy`.
        let mut device_args = Vec::new();
        if !spec.accelerators.is_empty() {
            let inv = self
                .cfg
                .accelerators
                .as_ref()
                .ok_or_else(|| driver("this runtime has no accelerators"))?;
            inv.attach(&spec.accelerators, &mut config, &mut device_args)
                .map_err(driver)?;
        }
        std::fs::write(
            dir.join("config.json"),
            serde_json::to_vec_pretty(&config).map_err(driver)?,
        )
        .map_err(driver)?;
        let sock = run.join("control.sock");
        let _ = std::fs::remove_file(&sock);
        let listener = tokio::net::UnixListener::bind(&sock).map_err(driver)?;
        Ok((dir, run, listener, device_args))
    }

    async fn launch(
        &self,
        agent: &AgentRef,
        workspace: &Path,
        spec: &SandboxSpec,
        image: Option<&Path>,
        bin: &Path,
        stamp: Option<stamp::Stamp>,
    ) -> Result<(Arc<Worker>, u64), PlatformError> {
        if let Some(why) = &self.unavailable {
            return Err(driver(format!(
                "the gVisor tier is unavailable on this host: {why}"
            )));
        }
        std::fs::create_dir_all(self.root()).map_err(driver)?;
        let (dir, run, listener, device_args) = self.prepare(agent, workspace, spec)?;
        // In the run directory, which the sandbox sees at /run/basera.
        let ingress = crate::ingress::Ingress::bind(&run.join("ports.sock")).map_err(driver)?;
        let cid = format!("basera-{}", agent.uid);
        let bundle = dir.to_string_lossy().into_owned();
        let log = dir.join("runsc.log").to_string_lossy().into_owned();
        let mut args: Vec<String> = vec![
            format!("--log={log}"),
            "--network=none".into(),
            "--host-uds=open".into(),
        ];
        args.extend(device_args);
        // An image root is shared and read-only; this agent's writes go to its own directory on
        // local disk, which a checkpoint refers to and restore reopens. A root agent's root is
        // already an overlay of its own, written through as plain files.
        match &spec.image {
            Some(_) if spec.root => args.push("--overlay2=none".into()),
            Some(i) => args.push(format!("--overlay2=root:dir={}", i.overlay.display())),
            None => {}
        }
        match image {
            None => args.extend([
                "run".into(),
                "--bundle".into(),
                bundle,
                "-detach".into(),
                cid.clone(),
            ]),
            Some(img) => args.extend([
                "restore".into(),
                "--bundle".into(),
                bundle,
                format!("--image-path={}", img.display()),
                "-detach".into(),
                cid.clone(),
            ]),
        }
        // A detached sandbox inherits runsc's stdio and keeps it open for its whole life, so
        // capturing it would wait forever: send it to a file and wait only for runsc's exit.
        let out = std::fs::File::create(dir.join("runsc.out")).map_err(driver)?;
        let err = out.try_clone().map_err(driver)?;
        let mut c = self.runsc_with(bin);
        c.args(&args)
            .stdin(std::process::Stdio::null())
            .stdout(out)
            .stderr(err);
        let status = c.status().await.map_err(driver)?;
        if !status.success() {
            let what = if image.is_some() { "restore" } else { "run" };
            let detail = std::fs::read_to_string(dir.join("runsc.out")).unwrap_or_default();
            // A half-made sandbox may have its devices already.
            let _ = self
                .run_runsc_on(bin, &["delete", "-force", &cid], "delete")
                .await;
            return Err(driver(format!("runsc {what} failed: {}", detail.trim())));
        }
        let next_id = match image {
            Some(_) => self
                .parked
                .lock()
                .ok()
                .and_then(|p| p.get(&agent.uid).map(|p| p.next_id))
                .unwrap_or(1),
            None => 1,
        };
        let control = match FramedControl::accept(&listener, CONNECT_WAIT, next_id).await {
            Ok(c) => c,
            Err(e) => {
                let _ = self
                    .run_runsc_on(bin, &["delete", "-force", &cid], "delete")
                    .await;
                let tail = std::fs::read_to_string(&log).unwrap_or_default();
                let tail: String = tail.lines().rev().take(5).collect::<Vec<_>>().join(" | ");
                return Err(driver(format!(
                    "the sandbox did not start: {e}; runsc: {tail}"
                )));
            }
        };
        // Booted: the Sentry has sized its memory, so the kernel's limit can move to the backstop.
        if let Some(c) = &self.cgroups
            && let Err(e) = c.raise_backstop(&c.dir(&format!("agent-{}", agent.uid)))
        {
            tracing::warn!(agent = %agent.name, error = %e, "memory backstop not raised: the kernel limit stays at the agent's");
        }
        let w = Arc::new(Worker {
            cid,
            control,
            ingress,
            ports: std::sync::atomic::AtomicBool::new(true),
            files: std::sync::atomic::AtomicBool::new(true),
            changes: Default::default(),
            kernels: Default::default(),
            commands: Default::default(),
            survivors: Default::default(),
            runsc: bin.to_path_buf(),
            stamp,
        });
        Ok((w, next_id))
    }

    /// The runsc a sandbox with `spec`'s devices must start with, when not the current one.
    fn device_runsc(&self, spec: &SandboxSpec) -> Result<Option<PathBuf>, PlatformError> {
        match (&self.cfg.accelerators, spec.accelerators.is_empty()) {
            (_, true) => Ok(None),
            (Some(inv), false) => inv.runsc_for(&spec.accelerators).map_err(driver),
            (None, false) => Err(driver("this runtime has no accelerators")),
        }
    }

    fn register(&self, uid: &str, w: Arc<Worker>) -> Result<WorkerId, PlatformError> {
        self.workers
            .lock()
            .map_err(|_| driver("worker table poisoned"))?
            .insert(uid.to_owned(), w);
        Ok(WorkerId(uid.to_owned()))
    }
}

#[async_trait]
impl Isolator for GvisorRuntime {
    fn capabilities(&self) -> RuntimeCapabilities {
        RuntimeCapabilities {
            tier: Tier::Gvisor,
            isolation: Isolation::TenantBoundary,
            exec: true,
            processes: true,
            interpreter: true,
            egress: true,
            freeze: true,
            images: true,
            pty: true,
            ports: true,
            accelerators: self.cfg.accelerators.is_some(),
            checkpoint: Checkpoint::Memory,
            unavailable: self.unavailable.clone(),
        }
    }

    async fn create(
        &self,
        agent: &AgentRef,
        workspace: &Path,
        spec: &SandboxSpec,
    ) -> Result<WorkerId, PlatformError> {
        // A sandbox from before a restart may still have this agent's devices.
        if !spec.accelerators.is_empty() {
            let cid = format!("basera-{}", agent.uid);
            for bin in self.bins() {
                if self.exists(&bin, &cid).await {
                    return Err(driver(format!(
                        "sandbox {cid} from before is still there and may hold its devices; stop it first"
                    )));
                }
            }
        }
        // A host driver only the previous runsc supports is driven by that one (RFC-0007).
        let (bin, stamp) = match self.device_runsc(spec)? {
            Some(p) => {
                let stamp = self
                    .previous
                    .iter()
                    .find(|(b, _)| *b == p)
                    .map(|(_, s)| s.clone());
                (p, stamp)
            }
            None => (self.cfg.runsc.clone(), self.stamp.clone()),
        };
        let (w, _) = self
            .launch(agent, workspace, spec, None, &bin, stamp)
            .await?;
        self.register(&agent.uid, w)
    }

    async fn exec(
        &self,
        worker: &WorkerId,
        spec: &ExecSpec,
        limits: ExecLimits,
        io: ExecIo,
    ) -> Result<ExecOutput, PlatformError> {
        let w = self.worker(worker)?;
        let cwd = resolve_cwd(spec.cwd.as_deref())?;
        let mut argv = vec![spec.program.clone()];
        argv.extend(spec.args.iter().cloned());
        let (id, events) = w
            .control
            .spawn(argv, base_env(&spec.env), cwd, spec.stdin.is_some())
            .await
            .map_err(driver)?;
        if let Some(data) = &spec.stdin {
            // pid 1 buffers what the pipe can't take yet, so this never waits on the program.
            for part in data.as_bytes().chunks(INPUT_FRAME) {
                w.control.input(id, part).await.map_err(driver)?;
            }
            w.control.close_input(id).await.map_err(driver)?;
        }
        let ExecIo {
            sink,
            signals,
            started,
        } = io;
        if let Some(tx) = started {
            let _ = tx.send(id);
        }
        follow(&w, id, events, limits, sink, signals).await
    }

    fn surviving(&self, worker: &WorkerId) -> Vec<u64> {
        self.worker(worker)
            .ok()
            .and_then(|w| w.survivors.lock().ok().map(|s| s.iter().copied().collect()))
            .unwrap_or_default()
    }

    async fn reattach(
        &self,
        worker: &WorkerId,
        id: u64,
        limits: ExecLimits,
        io: ExecIo,
    ) -> Result<ExecOutput, PlatformError> {
        let w = self.worker(worker)?;
        let survived = w.survivors.lock().is_ok_and(|mut s| s.remove(&id));
        if !survived {
            return Err(driver(format!("no command {id} survived the checkpoint")));
        }
        let events = w.control.subscribe(id).map_err(driver)?;
        if let Ok(mut c) = w.commands.lock() {
            c.insert(id);
        }
        follow(&w, id, events, limits, io.sink, io.signals).await
    }

    async fn pty(
        &self,
        worker: &WorkerId,
        spec: &ExecSpec,
        size: PtySize,
    ) -> Result<PtyHandle, PlatformError> {
        let w = self.worker(worker)?;
        let cwd = resolve_cwd(spec.cwd.as_deref())?;
        let mut argv = vec![spec.program.clone()];
        argv.extend(spec.args.iter().cloned());
        let tty = TtySize {
            cols: size.cols,
            rows: size.rows,
        };
        let (id, mut events) = w
            .control
            .spawn_tty(argv, base_env(&crate::tty_env(&spec.env)), cwd, tty)
            .await
            .map_err(driver)?;
        let mut early = Vec::new();
        loop {
            match events.recv().await {
                Some(FromInit::Started { .. }) => break,
                Some(FromInit::Failed { failure, .. }) => {
                    return Err(crate::setup_error(&spec.program, failure));
                }
                Some(FromInit::Output { data, .. }) => {
                    early.push(B64.decode(data).unwrap_or_default())
                }
                Some(FromInit::Exited { code, .. }) => {
                    return Err(driver(format!(
                        "{} exited with {code} before it started",
                        spec.program
                    )));
                }
                None => return Err(driver("the agent's sandbox stopped")),
            }
        }
        let (out_tx, output) = tokio::sync::mpsc::channel(64);
        let (input, mut in_rx) = tokio::sync::mpsc::channel::<PtyInput>(64);
        let (exit_tx, exit) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            for chunk in early {
                let _ = out_tx.send(chunk).await;
            }
            let code = loop {
                match events.recv().await {
                    Some(FromInit::Output { data, .. }) => {
                        // A gone reader still waits for the exit, so the code is reported.
                        let _ = out_tx.send(B64.decode(data).unwrap_or_default()).await;
                    }
                    Some(FromInit::Exited { code, .. }) => break code,
                    Some(_) => {}
                    None => break 128 + libc::SIGKILL,
                }
            };
            drop(out_tx);
            let _ = exit_tx.send(code);
        });
        let control = w.control.clone();
        tokio::spawn(async move {
            while let Some(msg) = in_rx.recv().await {
                match msg {
                    PtyInput::Data(d) => {
                        let _ = control.input(id, &d).await;
                    }
                    PtyInput::Resize(s) => {
                        control
                            .resize(
                                id,
                                TtySize {
                                    cols: s.cols,
                                    rows: s.rows,
                                },
                            )
                            .await
                    }
                    PtyInput::Signal(s) => control.signal(id, s.number()).await,
                }
            }
            // The client went away: hang the session up, as closing a terminal does.
            control.signal(id, libc::SIGHUP).await;
        });
        Ok(PtyHandle {
            output,
            input,
            exit,
        })
    }

    async fn interpreter_run(
        &self,
        worker: &WorkerId,
        req: &InterpreterRequest,
        sink: Option<basera_platform::InterpreterSink>,
    ) -> Result<InterpreterOutput, PlatformError> {
        let w = self.worker(worker)?;
        let ctx = w.kernels.get(&req.context).await?;
        let mut slot = if req.wait {
            ctx.slot.lock().await
        } else {
            ctx.slot.try_lock().map_err(|_| {
                PlatformError::Busy(format!(
                    "interpreter context {:?} is running a cell",
                    req.context
                ))
            })?
        };
        if slot.is_none() {
            let argv = vec![
                "python3".into(),
                "-u".into(),
                "-c".into(),
                kernel::SCRIPT.into(),
            ];
            let (id, events) = w
                .control
                .spawn(argv, base_env(&[]), ctx.cwd.clone(), true)
                .await
                .map_err(driver)?;
            ctx.started(id);
            *slot = Some(Kernel {
                id,
                events,
                line: Vec::new(),
            });
        }
        let Some(k) = slot.as_mut() else {
            return Err(driver("interpreter missing"));
        };
        w.control
            .input(k.id, kernel::request_line(&req.code, &req.envs).as_bytes())
            .await
            .map_err(driver)?;
        let mut c = kernel::Collector::new(basera_platform::MAX_CELL_OUTPUT);
        let timer = tokio::time::sleep(req.timeout);
        tokio::pin!(timer);
        let mut timed_out = false;
        // Ok(output) when the cell ended; Err(None) when it didn't stop after an interrupt.
        let outcome: Result<InterpreterOutput, Option<String>> = loop {
            if let Some(pos) = k.line.iter().position(|b| *b == b'\n') {
                let line: Vec<u8> = k.line.drain(..=pos).collect();
                let frame = match kernel::parse_frame(&String::from_utf8_lossy(&line)) {
                    Ok(f) => f,
                    Err(e) => break Err(Some(e)),
                };
                let end = matches!(frame, kernel::Frame::End { .. });
                if let (Some(s), Some(e)) = (&sink, c.push(frame)) {
                    let _ = s.send(e).await;
                }
                if end {
                    let mut out = c.finish();
                    out.timed_out = timed_out;
                    break Ok(out);
                }
                continue;
            }
            tokio::select! {
                ev = k.events.recv() => match ev {
                    Some(FromInit::Output { fd: 1, data, .. }) => {
                        k.line.extend(B64.decode(data).unwrap_or_default())
                    }
                    Some(FromInit::Failed { failure, .. }) => break Err(Some(failure.message)),
                    Some(FromInit::Exited { .. }) | None => {
                        break Err(Some("the interpreter exited".to_string()));
                    }
                    Some(_) => {}
                },
                _ = &mut timer => {
                    if timed_out {
                        break Err(None);
                    }
                    // Ctrl-C first: the cell ends and the context keeps its state.
                    timed_out = true;
                    w.control.signal(k.id, libc::SIGINT).await;
                    timer.as_mut().reset(tokio::time::Instant::now() + basera_platform::INTERRUPT_GRACE);
                }
            }
        };
        match outcome {
            Ok(mut out) => {
                ctx.ran(out.memory_bytes);
                out.generation = Some(ctx.generation());
                Ok(out)
            }
            Err(why) => {
                ctx.lose_kernel();
                if let Some(k) = slot.take() {
                    w.control.signal(k.id, libc::SIGKILL).await;
                }
                Err(match why {
                    None => PlatformError::Timeout(
                        "the interpreter didn't stop after an interrupt; its state was reset"
                            .into(),
                    ),
                    Some(why) if why.contains("No such file") || why.contains("denied") => {
                        driver(format!("could not start python3 in the sandbox: {why}"))
                    }
                    Some(_) => driver("the interpreter exited; its state was reset"),
                })
            }
        }
    }

    async fn interpreter_contexts(
        &self,
        worker: &WorkerId,
    ) -> Result<Vec<basera_platform::InterpreterContext>, PlatformError> {
        Ok(self.worker(worker)?.kernels.list().await)
    }

    async fn interpreter_create(
        &self,
        worker: &WorkerId,
        context: &str,
        cwd: Option<&Path>,
    ) -> Result<(), PlatformError> {
        let cwd = crate::contexts::context_cwd(cwd)?;
        self.worker(worker)?.kernels.create(context, cwd).await
    }

    async fn interpreter_stop(
        &self,
        worker: &WorkerId,
        context: &str,
        remove: bool,
    ) -> Result<bool, PlatformError> {
        let w = self.worker(worker)?;
        let Some(ctx) = w.kernels.find(context).await else {
            return Ok(false);
        };
        // A cell running there sees its interpreter exit and clears its own slot.
        if let Some(id) = ctx.lose_kernel() {
            w.control.signal(id, libc::SIGKILL).await;
        }
        if let Ok(mut slot) = ctx.slot.try_lock() {
            *slot = None;
        }
        if remove {
            w.kernels.remove(context).await;
        }
        Ok(true)
    }

    async fn connect_port(
        &self,
        worker: &WorkerId,
        port: u16,
    ) -> Result<Box<dyn basera_platform::PortStream>, PlatformError> {
        let w = self.worker(worker)?;
        if !w.ports.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(PlatformError::Unsupported {
                what: "ports",
                platform: "a sandbox restored from a checkpoint taken before ports existed",
                hint: "suspend and resume the agent once it can restart cleanly",
            });
        }
        let control = w.control.clone();
        // A pid 1 that makes file changes echoes the nonce; an older one doesn't know it.
        let strict = w.files.load(std::sync::atomic::Ordering::Relaxed);
        let stream = w
            .ingress
            .connect(port, strict, |id, nonce| async move {
                control.connect(id, port, nonce).await
            })
            .await?;
        Ok(Box::new(stream))
    }

    fn files(&self, worker: &WorkerId) -> Option<Arc<dyn basera_platform::WorkspaceFiles>> {
        let w = self.worker(worker).ok()?;
        if !w.files.load(std::sync::atomic::Ordering::Relaxed) {
            return None;
        }
        Some(Arc::new(files::SandboxFiles {
            control: w.control.clone(),
            ingress: w.ingress.clone(),
            changes: w.changes.clone(),
            stall: files::STALL,
        }))
    }

    async fn stop(&self, worker: &WorkerId) -> Result<(), PlatformError> {
        let w = self
            .workers
            .lock()
            .map_err(|_| driver("worker table poisoned"))?
            .remove(&worker.0);
        // One missing from the table may be a sandbox from before a restart: any runsc may have it.
        let cid = format!("basera-{}", worker.0);
        let bins = match (&w, &self.unavailable) {
            (Some(w), _) => vec![w.runsc.clone()],
            (None, None) => self.bins(),
            (None, Some(_)) => Vec::new(),
        };
        for bin in &bins {
            if let Err(e) = self
                .run_runsc_on(bin, &["delete", "-force", &cid], "delete")
                .await
                && self.exists(bin, &cid).await
            {
                // Still running: it keeps its worker and its devices, and a later stop retries.
                if let (Some(w), Ok(mut t)) = (w, self.workers.lock()) {
                    t.insert(worker.0.clone(), w);
                }
                return Err(driver(format!("{e}; the sandbox is still there")));
            }
        }
        // Also for an agent with no live sandbox (suspended, then deleted): its bundle and the
        // ids of its checkpointed interpreters. A root agent's overlay is unmounted first, so
        // removing the bundle never reaches into its layer.
        let dir = self.cfg.state_dir.join("agents").join(&worker.0);
        if layer::unmount(&dir.join("rootfs")).is_ok() {
            let _ = std::fs::remove_dir_all(&dir);
        }
        if let Some(c) = self.cgroups.clone() {
            let leaf = c.dir(&format!("agent-{}", worker.0));
            if leaf.exists() {
                // Removal retries for up to a second while runsc's processes exit.
                let _ = tokio::task::spawn_blocking(move || c.remove(&leaf)).await;
            }
        }
        if let Ok(mut p) = self.parked.lock() {
            p.remove(&worker.0);
        }
        Ok(())
    }

    async fn stats(&self, worker: &WorkerId) -> Result<SandboxStats, PlatformError> {
        if let Some(c) = &self.cgroups {
            let leaf = c.dir(&format!("agent-{}", worker.0));
            if leaf.exists() {
                return Ok(crate::light::cgroup_stats(&leaf));
            }
        }
        // Without its own cgroup, ask runsc: CPU and memory as the sandbox's kernel counts them.
        let w = self.worker(worker)?;
        let mut c = self.runsc_with(&w.runsc);
        c.args(["events", "--stats", &w.cid]);
        let o = c.output().await.map_err(driver)?;
        Ok(o.status
            .success()
            .then(|| runsc_stats(&o.stdout))
            .flatten()
            .unwrap_or_default())
    }

    fn exited(&self, worker: &WorkerId) -> Option<tokio::sync::watch::Receiver<bool>> {
        self.worker(worker).ok().map(|w| w.control.closed())
    }

    fn exit_reason(&self, worker: &WorkerId) -> &'static str {
        match &self.cgroups {
            Some(c) if c.oom_killed(&c.dir(&format!("agent-{}", worker.0))) => "OOMKilled",
            _ => "exited",
        }
    }

    async fn freeze(&self, worker: &WorkerId) -> Result<(), PlatformError> {
        let w = self.worker(worker)?;
        self.run_runsc_on(&w.runsc, &["pause", &w.cid], "pause")
            .await
    }

    async fn resize(
        &self,
        worker: &WorkerId,
        limits: &ResourceLimits,
    ) -> Result<Resized, PlatformError> {
        let Some(c) = &self.cgroups else {
            return Ok(Resized::default());
        };
        let leaf = c.dir(&format!("agent-{}", worker.0));
        if !leaf.exists() {
            return Ok(Resized::default());
        }
        // The Sentry sizes the memory it shows the workload at boot: only CPU changes live.
        c.update(&leaf, limits, false).map_err(driver)
    }

    async fn foreground(&self, worker: &WorkerId) -> Result<(), PlatformError> {
        let Some(c) = &self.cgroups else {
            return Ok(());
        };
        let leaf = c.dir(&format!("agent-{}", worker.0));
        if !leaf.exists() {
            return Ok(());
        }
        c.set_background(&leaf, false).map_err(driver)
    }

    async fn thaw(&self, worker: &WorkerId) -> Result<(), PlatformError> {
        let w = self.worker(worker)?;
        self.run_runsc_on(&w.runsc, &["resume", &w.cid], "resume")
            .await
    }

    async fn checkpoint(&self, worker: &WorkerId, dir: &Path) -> Result<(), PlatformError> {
        let w = self.worker(worker)?;
        let _ = std::fs::remove_dir_all(dir);
        std::fs::create_dir_all(dir).map_err(driver)?;
        // A frozen sandbox must run again to be checkpointed.
        let _ = self
            .run_runsc_on(&w.runsc, &["resume", &w.cid], "resume")
            .await;
        // Not mid-change: an upload cut here would leave half a file. Briefly: a daemon stop
        // gives every checkpoint 20 s, and losing the agent's memory is worse than the upload.
        let _changes =
            tokio::time::timeout(files::CHECKPOINT_WAIT, w.changes.clone().write_owned()).await;
        // Not mid-cell: a restored interpreter would finish that cell into the next one's reply.
        let quiet = w.kernels.quiesce().await;
        let img = format!("--image-path={}", dir.display());
        self.run_runsc_on(&w.runsc, &["checkpoint", &img, &w.cid], "checkpoint")
            .await?;
        let snapshot = quiet.snapshot();
        drop(quiet);
        let kernels = snapshot
            .iter()
            .filter_map(|(ctx, id, _)| Some((ctx.clone(), (*id)?)))
            .collect();
        let contexts = snapshot
            .into_iter()
            .map(|(ctx, _, saved)| (ctx, saved))
            .collect();
        // After the checkpoint nothing more exits: what never did lives on inside it.
        let commands = w
            .commands
            .lock()
            .map(|c| c.iter().copied().collect())
            .unwrap_or_default();
        let parked = Parked {
            kernels,
            contexts,
            next_id: w.control.next_id(),
            ports: w.ports.load(std::sync::atomic::Ordering::Relaxed),
            files: w.files.load(std::sync::atomic::Ordering::Relaxed),
            kernel_protocol: kernel::PROTOCOL,
            commands,
        };
        if let Ok(json) = serde_json::to_vec(&parked) {
            std::fs::write(dir.join(PARKED_FILE), json).map_err(driver)?;
        }
        if let Some(s) = &w.stamp
            && let Err(e) = s.write(dir)
        {
            tracing::warn!(error = %e, "could not stamp the checkpoint; a restore will try it as is");
        }
        if let Ok(mut p) = self.parked.lock() {
            p.insert(worker.0.clone(), parked);
        }
        let _ = self
            .run_runsc_on(&w.runsc, &["delete", "-force", &w.cid], "delete")
            .await;
        if let Ok(mut t) = self.workers.lock() {
            t.remove(&worker.0);
        }
        Ok(())
    }

    async fn restore(
        &self,
        agent: &AgentRef,
        workspace: &Path,
        spec: &SandboxSpec,
        dir: &Path,
    ) -> Result<WorkerId, PlatformError> {
        // A checkpoint restores only under the runsc and spec that wrote it: that one, kept beside
        // the current one after an upgrade, or none, with the reason, rather than let runsc fail
        // with less to go on.
        let written = stamp::Stamp::read(dir);
        let (bin, with) = stamp::choose(
            written.as_ref(),
            (&self.cfg.runsc, self.stamp.as_ref()),
            &self.previous,
        )
        .map_err(driver)?;
        let (bin, with) = (bin.to_path_buf(), with.cloned());
        // After a daemon restart only the checkpoint knows its interpreters.
        if let Ok(mut p) = self.parked.lock()
            && !p.contains_key(&agent.uid)
            && let Some(saved) = std::fs::read(dir.join(PARKED_FILE))
                .ok()
                .and_then(|b| serde_json::from_slice::<Parked>(&b).ok())
        {
            p.insert(agent.uid.clone(), saved);
        }
        let (w, _) = self
            .launch(agent, workspace, spec, Some(dir), &bin, with)
            .await?;
        // Interpreters live on inside the restored sandbox; route their replies again.
        let parked = self
            .parked
            .lock()
            .ok()
            .and_then(|mut p| p.remove(&agent.uid));
        w.ports.store(
            parked.as_ref().is_some_and(|p| p.ports),
            std::sync::atomic::Ordering::Relaxed,
        );
        w.files.store(
            parked.as_ref().is_some_and(|p| p.files),
            std::sync::atomic::Ordering::Relaxed,
        );
        if let (Some(p), Ok(mut s)) = (&parked, w.survivors.lock()) {
            s.extend(p.commands.iter().copied());
        }
        if let Some(parked) = parked {
            if !parked.reattachable() {
                // An older kernel: end it, so the context's next cell starts one that speaks
                // this protocol instead of waiting on replies it would misread.
                for (_, id) in &parked.kernels {
                    w.control.signal(*id, libc::SIGKILL).await;
                }
                return self.register(&agent.uid, w);
            }
            let mut contexts = parked.contexts;
            for (ctx, id) in parked.kernels {
                // From before contexts were kept: a new generation, so a caller re-runs its setup.
                let mut saved = contexts
                    .remove(&ctx)
                    .unwrap_or_else(|| crate::contexts::Saved {
                        cwd: PathBuf::from("/workspace"),
                        epoch: crate::contexts::now_ms(),
                        losses: 0,
                    });
                let kernel = w.control.subscribe(id).ok().map(|events| {
                    let k = Kernel {
                        id,
                        events,
                        line: Vec::new(),
                    };
                    (id, k)
                });
                if kernel.is_none() {
                    saved.losses += 1;
                }
                w.kernels.restore(ctx, saved, kernel).await;
            }
            // Contexts made but not running come back too, with their directories and generations.
            for (ctx, saved) in contexts {
                w.kernels.restore(ctx, saved, None).await;
            }
        }
        self.register(&agent.uid, w)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn kernels_parked_before_the_frame_protocol_are_not_reattached() {
        let old: Parked =
            serde_json::from_str(r#"{"kernels":[["default",3]],"next_id":4,"ports":true}"#)
                .unwrap();
        assert!(
            !old.reattachable(),
            "a checkpoint from before RFC-0006 runs the old kernel"
        );
        let new = Parked {
            kernels: vec![("default".into(), 3)],
            contexts: HashMap::new(),
            next_id: 4,
            ports: true,
            files: true,
            kernel_protocol: kernel::PROTOCOL,
            commands: vec![7],
        };
        let round: Parked = serde_json::from_slice(&serde_json::to_vec(&new).unwrap()).unwrap();
        assert!(round.reattachable());
        assert_eq!(round.commands, [7], "running commands are kept to reattach");
        assert!(round.files);
        assert!(
            old.commands.is_empty(),
            "a checkpoint from before kept none"
        );
        assert!(
            !old.files,
            "its pid 1 doesn't make workspace changes: the daemon makes them on the host"
        );
    }

    #[test]
    fn runsc_event_stats_become_sandbox_stats() {
        let out = br#"{"type":"stats","id":"basera-x","data":{"cpu":{"usage":{"total":2500000000,"user":1}},"memory":{"usage":{"usage":4194304}},"pids":{"current":3}}}"#;
        assert_eq!(
            runsc_stats(out),
            Some(SandboxStats {
                cpu_usage_usec: 2_500_000,
                memory_bytes: 4 << 20,
                pids: 3,
            })
        );
        assert_eq!(runsc_stats(b"not json"), None);
        assert_eq!(runsc_stats(br#"{"type":"stats","data":{}}"#), None);
    }

    #[test]
    fn the_workspace_belongs_to_the_user_the_agent_runs_as() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt, chown};
        // SAFETY: geteuid has no preconditions.
        if unsafe { libc::geteuid() } != 0 {
            return eprintln!("skipped: needs root to own files as other users");
        }
        let u = wire::SANDBOX_UID;
        let ws = |dir: u32, file: u32, mode: u32| {
            let t = tempfile::tempdir().unwrap();
            std::fs::write(t.path().join("f"), "f").unwrap();
            chown(t.path().join("f"), Some(file), Some(file)).unwrap();
            chown(t.path(), Some(dir), Some(dir)).unwrap();
            std::fs::set_permissions(t.path(), std::fs::Permissions::from_mode(mode)).unwrap();
            t
        };
        let got = |t: &tempfile::TempDir| {
            let (d, f) = (
                std::fs::metadata(t.path()).unwrap(),
                std::fs::metadata(t.path().join("f")).unwrap(),
            );
            (d.uid(), d.gid(), d.mode() & 0o777, f.uid())
        };
        // (case, workspace owner, a file's owner, mode, root, want: owner, group, mode, file's)
        let cases = [
            ("new root agent", 0, 0, 0o700, true, (0, 0, 0o755, 0)),
            (
                "root agent from before",
                u,
                u,
                0o700,
                true,
                (0, 0, 0o755, u),
            ),
            (
                "new unprivileged agent",
                0,
                0,
                0o700,
                false,
                (u, u, 0o755, u),
            ),
            (
                "unprivileged, handed over",
                u,
                0,
                0o700,
                false,
                (u, u, 0o755, 0),
            ),
            (
                "a mode the agent chose",
                0,
                0,
                0o750,
                true,
                (0, 0, 0o750, 0),
            ),
        ];
        for (name, dir, file, mode, root, want) in cases {
            let t = ws(dir, file, mode);
            own_workspace(t.path(), root).unwrap();
            assert_eq!(got(&t), want, "{name}");
        }
    }
}
