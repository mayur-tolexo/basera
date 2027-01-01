//! The gVisor tier (RFC-0003): each agent in a `runsc` sandbox, behind gVisor's user-space
//! kernel. A tenant boundary, and suspend keeps memory: a checkpoint restores processes, memory
//! and interpreter state in tens of milliseconds. Requires root, because `runsc restore` does.

mod control;
mod cpu;
mod display;
pub(crate) mod files;
mod netns;
pub mod nvidia;
mod spec;
mod stamp;
pub use stamp::pin;

pub use nvidia::{Nvidia, NvidiaConfig};

use crate::light::{Cgroups, base_env, resolve_cwd};
use async_trait::async_trait;
use base64::Engine;
use basera_core::{Checkpoint, Isolation, Tier};
use basera_platform::{
    AgentRef, Chunk, ExecIo, ExecLimits, ExecOutput, ExecSpec, InterpreterOutput,
    InterpreterRequest, Inventory, Isolator, PipeHandle, PlatformError, PtyHandle, PtyInput,
    PtySize, Resized, ResourceLimits, RuntimeCapabilities, SandboxSpec, SandboxStats, SetupFailure,
    WorkerId, kernel,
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
    /// The oldest pid 1 (`basera-exec` release) a checkpoint may restore with; older ones, and
    /// checkpoints that don't say, come back from their files. `None` restores every one.
    pub min_exec_version: Option<String>,
    /// Where the display bundles are, each in a directory named by its id, with `current`
    /// naming the one new sandboxes get; `None` gives no agent a display.
    pub display: Option<PathBuf>,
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
    /// False when restored from a checkpoint whose pid 1 predates watches.
    watch: std::sync::atomic::AtomicBool,
    /// False when restored from a checkpoint whose pid 1 predates dialled stdio (pipe attach).
    streams: std::sync::atomic::AtomicBool,
    /// Pipe commands still running: their stdio are connections to the daemon, which no
    /// checkpoint can keep, so a checkpoint ends them.
    piped: Arc<std::sync::Mutex<std::collections::BTreeSet<u64>>>,
    /// Read-held by workspace changes in flight and open watches, which a checkpoint waits for.
    changes: Arc<tokio::sync::RwLock<()>>,
    /// Set by a checkpoint: open watches end first.
    checkpointing: tokio::sync::watch::Sender<bool>,
    kernels: crate::contexts::Contexts<Kernel>,
    /// Commands from `exec` that haven't exited: a checkpoint keeps them running.
    commands: std::sync::Mutex<std::collections::BTreeSet<u64>>,
    /// Commands that outlived the checkpoint this sandbox was restored from, until reattached.
    survivors: std::sync::Mutex<std::collections::BTreeSet<u64>>,
    /// The runsc that started it: every later command, and its checkpoint, use the same one.
    runsc: PathBuf,
    stamp: Option<stamp::Stamp>,
    /// Its pid 1 binary, kept in the bundle directory and stamped on each checkpoint.
    exec: stamp::Exec,
    /// What its programs run from (`root_of`), stamped on each checkpoint.
    root: Option<String>,
    /// Its display, if it has one; its bundle is stamped on each checkpoint.
    display: Option<display::Display>,
    /// Its run directory is read-only; stamped on each checkpoint.
    run_read_only: bool,
    /// What its pid 1 may prove itself with after a restore; stamped on each checkpoint.
    control_tokens: std::sync::Mutex<Vec<String>>,
    /// The bounds on its `/tmp` and `/dev/shm`; stamped on each checkpoint.
    sizes: spec::Sizes,
    /// Its pid 1 kills its own largest process when asked, for memory; stamped on each
    /// checkpoint.
    reclaims: bool,
    /// Its pid 1 holds a command's output until it is passed on; stamped on each checkpoint.
    flow: bool,
    /// Processes its pid 1 killed for memory, so a command killed then says why.
    oom_kills: std::sync::atomic::AtomicU64,
    /// Held from a checkpoint that keeps the sandbox until it runs again.
    kept: std::sync::Mutex<Option<Kept>>,
}

/// The bound on an unprivileged agent's `/tmp`, which is memory: half its memory limit, so a
/// large temporary file fails a write instead of taking the sandbox past its limit. None for a
/// root agent (its `/tmp` is on its disk) or one without a memory limit.
fn tmp_bound(spec: &SandboxSpec) -> Option<u64> {
    if spec.root {
        return None;
    }
    let half = spec.resources.memory_bytes? / 2;
    // Whole MiB, at least 16, as tmpfs rounds to pages anyway.
    Some((half >> 20).max(16) << 20)
}

/// The `/tmp` bound a restore must mount: the checkpoint's, which no longer matches a memory
/// limit changed since; said once here, as the bound follows at the next fresh start.
fn restored_tmp(agent: &str, stamped: Option<u64>, spec: &SandboxSpec) -> Option<u64> {
    if stamped.is_some() && stamped != tmp_bound(spec) {
        tracing::info!(
            agent,
            stamped = ?stamped,
            now = ?tmp_bound(spec),
            "restored with its checkpoint's /tmp size; the current one applies at its next fresh start"
        );
    }
    stamped
}

/// The bound on `/dev/shm`, which is memory: a quarter of the memory limit, at least the 64 MiB
/// it had. A quarter, since killing processes frees none of it: with `/tmp`'s half, a full pair
/// still leaves processes room under the limit. None without a memory limit, which keeps 64 MiB.
fn shm_bound(spec: &SandboxSpec) -> Option<u64> {
    let quarter = spec.resources.memory_bytes? / 4;
    Some((quarter >> 20).max(64) << 20)
}

fn fresh_sizes(spec: &SandboxSpec) -> spec::Sizes {
    spec::Sizes {
        tmp: tmp_bound(spec),
        shm: shm_bound(spec),
    }
}

/// The sizes a restore must mount: the checkpoint's, as gVisor restores only over the mounts it
/// had.
fn restored_sizes(agent: &str, written: Option<&stamp::Stamp>, spec: &SandboxSpec) -> spec::Sizes {
    spec::Sizes {
        tmp: restored_tmp(agent, written.and_then(|w| w.tmp_size), spec),
        shm: written.and_then(|w| w.shm_size),
    }
}

/// How long pid 1 has to answer a reclaim before the memory watch acts without it.
const RECLAIM_WAIT: Duration = Duration::from_secs(1);

/// Asks the sandbox of an `agent-<uid>` leaf to kill its own largest process, so only that
/// process dies; false for a leaf it doesn't run or whose pid 1 predates the request.
fn reclaimer(
    workers: Arc<Mutex<HashMap<String, Arc<Worker>>>>,
    cgroups: Arc<Cgroups>,
    handle: tokio::runtime::Handle,
) -> crate::light::Reclaimer {
    Arc::new(move |leaf: &Path| {
        let Some(uid) = leaf
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix("agent-"))
        else {
            return false;
        };
        let Some(w) = workers.lock().ok().and_then(|m| m.get(uid).cloned()) else {
            return false;
        };
        if !w.reclaims {
            return false;
        }
        let (uid, leaf, cgroups) = (uid.to_owned(), leaf.to_path_buf(), cgroups.clone());
        handle.spawn(async move {
            let killed = match w.control.reclaim(RECLAIM_WAIT).await {
                Ok(Some((pid, comm, rss_kb))) => {
                    w.oom_kills
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    tracing::warn!(agent = %uid, pid, %comm, rss_kb, "out of memory: killed its largest process in the sandbox");
                    true
                }
                Ok(None) => {
                    tracing::warn!(agent = %uid, "out of memory: the sandbox had no process to kill");
                    false
                }
                Err(e) => {
                    tracing::warn!(agent = %uid, error = %e, "out of memory: the sandbox did not answer");
                    false
                }
            };
            cgroups.reclaimed(&leaf, killed);
        });
        true
    })
}

/// A sandbox checkpointed and kept, paused: what holds it still until it resumes.
struct Kept {
    /// Where its pid 1 reconnects once it runs: the checkpoint ends every host connection.
    listener: tokio::net::UnixListener,
    _changes: Option<tokio::sync::OwnedRwLockWriteGuard<()>>,
    _quiet: crate::contexts::Quiet<Kernel>,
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
    /// Its pid 1 serves `Watch`, as with `ports`.
    #[serde(default)]
    watch: bool,
    /// Its pid 1 dials a command's stdio back (`Spawn.streams`); an older one would run the
    /// command without them.
    #[serde(default)]
    streams: bool,
    /// The kernel protocol its interpreters speak; 0 before RFC-0006.
    #[serde(default)]
    kernel_protocol: u32,
    /// Commands from `exec` still running, to reattach after a restore.
    #[serde(default)]
    commands: Vec<u64>,
    /// Its display's size and controller; the stamp names its bundle.
    #[serde(default)]
    display: Option<display::Parked>,
}

/// How much of a command's output pid 1 sends before the daemon has passed any of it on.
const OUTPUT_WINDOW: u32 = 1 << 20;

/// What a relayed command asks of pid 1.
trait Pid1Command {
    fn signal(&self, signal: i32) -> impl std::future::Future<Output = ()> + Send;
    fn consumed(&self, bytes: u32) -> impl std::future::Future<Output = ()> + Send;
}

struct OnControl<'a>(&'a FramedControl, u64);

impl Pid1Command for OnControl<'_> {
    async fn signal(&self, signal: i32) {
        self.0.signal(self.1, signal).await
    }
    async fn consumed(&self, bytes: u32) {
        self.0.consumed(self.1, bytes).await
    }
}

struct Relayed {
    code: i32,
    out: Vec<u8>,
    err: Vec<u8>,
    truncated: bool,
    timed_out: bool,
    failure: Option<wire::SetupFailure>,
}

/// Passes a command's output to `sink` and `signals` to it until it exits. With `windowed`,
/// output is credited back to pid 1 as `sink` takes it, so a slow reader stalls the command
/// rather than filling memory; the deadline and signals act whatever the reader does.
async fn relay(
    cmd: &impl Pid1Command,
    mut events: control::Events,
    limits: ExecLimits,
    sink: Option<tokio::sync::mpsc::Sender<Chunk>>,
    mut signals: Option<tokio::sync::mpsc::Receiver<basera_platform::Signal>>,
    windowed: bool,
) -> Result<Relayed, PlatformError> {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let mut truncated = false;
    let mut failure = None;
    let mut timed_out = false;
    // Output waiting for `sink`, with its size; a window keeps it within OUTPUT_WINDOW.
    let mut queued: std::collections::VecDeque<(Chunk, u32)> = Default::default();
    let mut reader_gone = false;
    let deadline = tokio::time::sleep(limits.timeout);
    tokio::pin!(deadline);
    let code = loop {
        tokio::select! {
            ev = events.recv() => match ev {
                Some(FromInit::Output { fd, data, .. }) => {
                    let bytes = B64.decode(data).unwrap_or_default();
                    let n = bytes.len() as u32;
                    let buf = if fd == 1 { &mut out } else { &mut err };
                    let room = limits.max_output.saturating_sub(buf.len());
                    truncated |= bytes.len() > room;
                    buf.extend_from_slice(&bytes[..bytes.len().min(room)]);
                    let chunk = if fd == 1 { Chunk::Stdout(bytes) } else { Chunk::Stderr(bytes) };
                    match &sink {
                        Some(_) if !reader_gone && !timed_out => queued.push_back((chunk, n)),
                        // Past the deadline the command is being killed: its last output goes
                        // only if the reader has room, so its exit never waits on the reader.
                        Some(s) if !reader_gone => {
                            let _ = s.try_send(chunk);
                            if windowed {
                                cmd.consumed(n).await;
                            }
                        }
                        _ => {
                            if windowed {
                                cmd.consumed(n).await;
                            }
                        }
                    }
                }
                Some(FromInit::Failed { failure: f, .. }) => failure = Some(f),
                Some(FromInit::Started { .. } | FromInit::Reclaimed { .. }) => {}
                Some(FromInit::Exited { code, .. }) => break code,
                None => return Err(driver("the agent's sandbox stopped")),
            },
            permit = async {
                match &sink {
                    Some(s) => s.reserve().await.ok(),
                    None => None,
                }
            }, if !queued.is_empty() => {
                match permit {
                    Some(p) => {
                        if let Some((chunk, n)) = queued.pop_front() {
                            p.send(chunk);
                            if windowed {
                                cmd.consumed(n).await;
                            }
                        }
                    }
                    None => {
                        reader_gone = true;
                        let n = queued.drain(..).fold(0u32, |n, (_, m)| n.saturating_add(m));
                        if windowed {
                            cmd.consumed(n).await;
                        }
                    }
                }
            }
            _ = &mut deadline, if !timed_out => {
                timed_out = true;
                cmd.signal(libc::SIGKILL).await;
                let mut n = 0u32;
                for (chunk, size) in queued.drain(..) {
                    if let Some(s) = &sink {
                        let _ = s.try_send(chunk);
                    }
                    n = n.saturating_add(size);
                }
                if windowed {
                    cmd.consumed(n).await;
                }
            }
            Some(sig) = async { match signals.as_mut() { Some(s) => s.recv().await, None => std::future::pending().await } } => {
                cmd.signal(sig.number()).await;
            }
        }
    };
    // Output from before the exit still goes, in order.
    if let Some(s) = &sink {
        for (chunk, _) in queued {
            if s.send(chunk).await.is_err() {
                break;
            }
        }
    }
    Ok(Relayed {
        code,
        out,
        err,
        truncated,
        timed_out,
        failure,
    })
}

/// Streams a running command's output to `sink`, forwards `signals` to it, and returns when it
/// exits. A command still running when the sandbox stops (a checkpoint) stays in
/// `w.commands`, so the checkpoint can keep it.
async fn follow(
    w: &Worker,
    id: u64,
    events: control::Events,
    limits: ExecLimits,
    sink: Option<tokio::sync::mpsc::Sender<Chunk>>,
    signals: Option<tokio::sync::mpsc::Receiver<basera_platform::Signal>>,
) -> Result<ExecOutput, PlatformError> {
    if let Ok(mut c) = w.commands.lock() {
        c.insert(id);
    }
    let kills = w.oom_kills.load(std::sync::atomic::Ordering::SeqCst);
    let r = relay(
        &OnControl(&w.control, id),
        events,
        limits,
        sink,
        signals,
        w.flow,
    )
    .await?;
    if let Ok(mut c) = w.commands.lock() {
        c.remove(&id);
    }
    // Killed by SIGKILL while pid 1 killed for memory: as a kernel would, that says why. It
    // may have been a child of the command's the reclaim picked.
    let oom_killed = r.code == 128 + libc::SIGKILL
        && w.oom_kills.load(std::sync::atomic::Ordering::SeqCst) > kills;
    Ok(ExecOutput {
        stdout: String::from_utf8_lossy(&r.out).into_owned(),
        stderr: String::from_utf8_lossy(&r.err).into_owned(),
        exit_code: r.code,
        truncated: r.truncated,
        timed_out: r.timed_out,
        setup_failure: r.failure.map(|f| SetupFailure {
            stage: f.stage,
            errno: f.errno,
            message: f.message,
        }),
        oom_killed,
    })
}

impl Parked {
    /// Its interpreters speak this release's protocol and can be talked to again.
    fn reattachable(&self) -> bool {
        self.kernel_protocol >= kernel::PROTOCOL
    }
}

/// Kills a pipe command whose start was given up on.
struct KillOnDrop(Option<(Arc<FramedControl>, u64)>);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if let Some((control, id)) = self.0.take()
            && let Ok(rt) = tokio::runtime::Handle::try_current()
        {
            rt.spawn(async move { control.signal(id, libc::SIGKILL).await });
        }
    }
}

/// How long a checkpoint waits for the pipe commands it killed to exit.
const PIPED_WAIT: Duration = Duration::from_secs(2);

async fn end_piped(w: &Worker) {
    let ids: Vec<u64> = w
        .piped
        .lock()
        .map(|p| p.iter().copied().collect())
        .unwrap_or_default();
    for id in &ids {
        w.control.signal(*id, libc::SIGKILL).await;
    }
    let deadline = tokio::time::Instant::now() + PIPED_WAIT;
    while w.piped.lock().is_ok_and(|p| !p.is_empty()) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Kept with the checkpoint, so a daemon that restarted can reattach the interpreters too.
const PARKED_FILE: &str = "parked.json";

/// pid 1's binary. gVisor reads a restored process's code from its file again, so pid 1 must
/// find the binary it started from: the bundle directory, which no sandbox can reach, keeps it,
/// each checkpoint keeps a copy, and the run directory gets a fresh one at every start.
const EXEC_FILE: &str = "basera-exec";

/// Largest pid 1 binary a checkpoint may bring; ours is about 1 MiB.
const EXEC_MAX: u64 = 64 << 20;
/// The run directory's tmpfs: pid 1's binary, its request and the sockets. A limit, not memory
/// held: it holds what is written there.
const RUN_DIR_SIZE: u64 = EXEC_MAX + (4 << 20);

/// Copies a pid 1 binary to `dst`, mode 0755. A source can be tenant data (a checkpoint from a
/// snapshot, or a run directory a root agent wrote): no link is followed at either end, only a
/// regular file up to `EXEC_MAX` is taken, and the copy is a new file.
fn copy_exec(src: &Path, dst: &Path) -> std::io::Result<()> {
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;
    let from = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(src)?;
    let m = from.metadata()?;
    if !m.is_file() || m.len() > EXEC_MAX {
        return Err(std::io::Error::other(format!(
            "{} is not a pid 1 binary",
            src.display()
        )));
    }
    match std::fs::remove_file(dst) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut to = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(dst)?;
    let n = std::io::copy(&mut from.take(EXEC_MAX + 1), &mut to)?;
    if n > EXEC_MAX {
        let _ = std::fs::remove_file(dst);
        return Err(std::io::Error::other(format!(
            "{} is larger than a pid 1 binary may be",
            src.display()
        )));
    }
    to.set_permissions(std::fs::Permissions::from_mode(0o755))
}

/// What a sandbox's programs run from beside its own layer and workspace: a Basera image's pin
/// (for an agent without an image, the daemon's own files), or else the image's digest.
fn root_of(spec: &SandboxSpec) -> Option<String> {
    match &spec.image {
        None => stamp::pin(Path::new("/")),
        Some(i) => stamp::pin(&i.rootfs).or_else(|| {
            let digest = i.rootfs.parent()?.file_name()?.to_string_lossy();
            Some(format!("image {digest}"))
        }),
    }
}

fn sha256_of(path: &Path) -> std::io::Result<String> {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(std::fs::read(path)?);
    Ok(digest.iter().map(|b| format!("{b:02x}")).collect())
}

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
    /// The display bundle new sandboxes get, found at start; `None`: no displays.
    display: Option<display::Bundle>,
    /// Copies of every bundle the agents here use.
    bundles: display::Store,
    /// Shared with the memory watch, which asks a sandbox over its memory to free some.
    workers: Arc<Mutex<HashMap<String, Arc<Worker>>>>,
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
        basera_platform::mounts::unmount(at)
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
        let display = match (&unavailable, &cfg.display) {
            (None, Some(root)) => {
                let found = display::current(root);
                if found.is_none() {
                    tracing::info!(dir = %root.display(), "no display bundle: gVisor agents get no display");
                }
                found
            }
            _ => None,
        };
        let bundles = display::Store::new(cfg.state_dir.join("display"));
        bundles.prune(
            &cfg.state_dir.join("agents"),
            display.as_ref().map(|b| b.id.as_str()),
        );
        let rt = Self {
            bundles,
            cfg,
            hidden,
            unavailable,
            stamp,
            previous,
            cgroups,
            display,
            workers: Arc::default(),
            parked: Mutex::default(),
        };
        if let (Some(c), Ok(handle)) = (&rt.cgroups, tokio::runtime::Handle::try_current()) {
            c.set_reclaimer(reclaimer(rt.workers.clone(), c.clone(), handle));
        }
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

    /// Keeps the pid 1 binary a sandbox starts with in its bundle directory: the daemon's for a
    /// fresh start; for a restore, the checkpoint's, or for a checkpoint from before they kept
    /// one, the binary its run directory still holds, which started it.
    fn stage_exec(
        &self,
        uid: &str,
        checkpoint: Option<&Path>,
    ) -> Result<stamp::Exec, PlatformError> {
        let dir = self.cfg.state_dir.join("agents").join(uid);
        std::fs::create_dir_all(&dir).map_err(driver)?;
        let kept = dir.join(EXEC_FILE);
        let Some(ck) = checkpoint else {
            copy_exec(&self.cfg.exec_path, &kept).map_err(driver)?;
            return Ok(stamp::Exec {
                // basera-exec ships with the daemon (image, packages): the same release.
                version: Some(env!("CARGO_PKG_VERSION").into()),
                sha256: sha256_of(&kept).map_err(driver)?,
            });
        };
        let written = stamp::Stamp::read(ck).and_then(|s| s.exec);
        if let Some(min) = self
            .cfg
            .min_exec_version
            .as_deref()
            .filter(|m| !m.is_empty())
            && let Some(why) = stamp::too_old(written.as_ref(), min)
        {
            return Err(driver(why));
        }
        let (own, old) = (ck.join(EXEC_FILE), dir.join("run").join(EXEC_FILE));
        let src = match &written {
            Some(_) => own,
            // Unstamped (runsc couldn't say its version), yet kept.
            None if std::fs::symlink_metadata(&own).is_ok() => own,
            None if std::fs::symlink_metadata(&old).is_ok() => old,
            None => self.cfg.exec_path.clone(),
        };
        copy_exec(&src, &kept).map_err(driver)?;
        let sha256 = sha256_of(&kept).map_err(driver)?;
        match written {
            Some(w) if w.sha256 != sha256 => Err(driver(
                "the checkpoint's pid 1 binary doesn't match its stamp",
            )),
            Some(w) => Ok(w),
            None => Ok(stamp::Exec {
                version: None,
                sha256,
            }),
        }
    }

    /// What a restore of the checkpoint in `dir` needs beside runsc's image: its interpreters,
    /// commands and pid 1's abilities, pid 1's binary, and the stamp.
    fn write_image(
        &self,
        w: &Worker,
        worker: &WorkerId,
        dir: &Path,
        snapshot: Vec<(String, Option<u64>, crate::contexts::Saved)>,
        display: Option<display::Parked>,
    ) -> Result<Parked, PlatformError> {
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
            watch: w.watch.load(std::sync::atomic::Ordering::Relaxed),
            streams: w.streams.load(std::sync::atomic::Ordering::Relaxed),
            kernel_protocol: kernel::PROTOCOL,
            commands,
            display,
        };
        if let Ok(json) = serde_json::to_vec(&parked) {
            std::fs::write(dir.join(PARKED_FILE), json).map_err(driver)?;
        }
        let bundle = self.cfg.state_dir.join("agents").join(&worker.0);
        copy_exec(&bundle.join(EXEC_FILE), &dir.join(EXEC_FILE)).map_err(driver)?;
        // Like pid 1, the display's files travel with the checkpoint, so it restores on any
        // host and after any upgrade; the store's copy covers a failure here.
        if w.display.is_some()
            && let Err(e) = self.bundles.keep(&bundle, dir)
        {
            tracing::warn!(error = %e, "display bundle not kept with the checkpoint");
        }
        if let Some(s) = &w.stamp
            && let Err(e) = (stamp::Stamp {
                exec: Some(w.exec.clone()),
                root: w.root.clone(),
                display: w.display.as_ref().map(|d| d.bundle.clone()),
                run_read_only: w.run_read_only,
                tmp_size: w.sizes.tmp,
                shm_size: w.sizes.shm,
                reclaims: w.reclaims,
                flow: w.flow,
                control_tokens: w
                    .control_tokens
                    .lock()
                    .map(|t| t.clone())
                    .unwrap_or_default(),
                ..s.clone()
            })
            .write(dir)
        {
            tracing::warn!(error = %e, "could not stamp the checkpoint; a restore will try it as is");
        }
        Ok(parked)
    }

    /// Writes the bundle and run directory, and listens for the zygote. Identical for a fresh
    /// start and a restore, as runsc requires.
    fn prepare(
        &self,
        agent: &AgentRef,
        workspace: &Path,
        spec: &SandboxSpec,
        display: Option<&Path>,
        writable_run: bool,
        sizes: spec::Sizes,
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
        // The sandbox writes here, and a root agent can leave links behind: everything below is
        // written into a new, empty directory.
        basera_platform::mounts::unmount(&run).map_err(driver)?;
        match std::fs::remove_dir_all(&run) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(driver(e)),
            _ => {}
        }
        // Its own small filesystem, so the sandbox sees neither the host disk's size nor its use.
        if let Err(e) = basera_platform::mounts::tmpfs(&run, RUN_DIR_SIZE, 0o700) {
            tracing::debug!(error = %e, "run directory stays on the host disk");
            std::fs::create_dir_all(&run).map_err(driver)?;
        }
        copy_exec(&dir.join(EXEC_FILE), &run.join(EXEC_FILE)).map_err(driver)?;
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
                own_root: spec.image.is_some(),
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
        // A linked agent joins its own namespace, made just before runsc starts.
        let netns_path = spec
            .transparent
            .map(|_| netns::path(&format!("basera-{}", agent.uid)));
        if spec.transparent.is_some() {
            std::fs::write(
                run.join("resolv.conf"),
                format!("nameserver {}\n", netns::GATEWAY),
            )
            .map_err(driver)?;
            // The daemon's umask would leave it unreadable to the agent's user.
            std::fs::set_permissions(
                run.join("resolv.conf"),
                std::os::unix::fs::PermissionsExt::from_mode(0o644),
            )
            .map_err(driver)?;
            // With the host's /etc, resolv.conf may be a link (systemd-resolved's stub) and
            // runsc mounts at its target, making missing parents the agent's user can't walk.
            if spec.image.is_none()
                && let Ok(target) = std::fs::canonicalize("/etc/resolv.conf")
                && let Some(parent) = target.parent().and_then(|p| p.strip_prefix("/").ok())
            {
                let mut at = rootfs.clone();
                for part in parent.components() {
                    at.push(part);
                    std::fs::create_dir_all(&at).map_err(driver)?;
                    std::fs::set_permissions(&at, std::fs::Permissions::from_mode(0o755))
                        .map_err(driver)?;
                }
            }
        }
        let name = agent.name.to_string();
        let mut config = spec::config(
            spec.hostname.as_deref().unwrap_or(&name),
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
                display,
                netns: netns_path.as_deref(),
                writable_run,
                sizes,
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

    #[allow(clippy::too_many_arguments)]
    async fn launch(
        &self,
        agent: &AgentRef,
        workspace: &Path,
        spec: &SandboxSpec,
        image: Option<&Path>,
        bin: &Path,
        stamp: Option<stamp::Stamp>,
        display: Option<(display::Bundle, display::Boot)>,
        writable_run: bool,
        accept: control::Accept,
        sizes: spec::Sizes,
        reclaims: bool,
        flow: bool,
    ) -> Result<(Arc<Worker>, u64), PlatformError> {
        if let Some(why) = &self.unavailable {
            return Err(driver(format!(
                "the gVisor tier is unavailable on this host: {why}"
            )));
        }
        std::fs::create_dir_all(self.root()).map_err(driver)?;
        let exec = self.stage_exec(&agent.uid, image)?;
        let (dir, run, listener, device_args) = self.prepare(
            agent,
            workspace,
            spec,
            display.as_ref().map(|(b, _)| b.dir.as_path()),
            writable_run,
            sizes,
        )?;
        // In the run directory, which the sandbox sees at /run/basera.
        let ingress = crate::ingress::Ingress::bind(&run.join("ports.sock")).map_err(driver)?;
        let cid = format!("basera-{}", agent.uid);
        let bundle = dir.to_string_lossy().into_owned();
        let log = dir.join("runsc.log").to_string_lossy().into_owned();
        let mut args: Vec<String> = vec![
            format!("--log={log}"),
            if spec.transparent.is_some() {
                "--network=sandbox"
            } else {
                "--network=none"
            }
            .into(),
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
        if let Some(net) = &spec.transparent {
            netns::setup(&cid, net).await.map_err(driver)?;
        }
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
            unlink(&cid).await;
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
        let (control, control_tokens) =
            match FramedControl::accept(&listener, CONNECT_WAIT, next_id, accept).await {
                Ok(c) => c,
                Err(e) => {
                    let _ = self
                        .run_runsc_on(bin, &["delete", "-force", &cid], "delete")
                        .await;
                    unlink(&cid).await;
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
        let display = display.map(|(b, boot)| display::Display::boot(b.id, boot, &control));
        let w = Arc::new(Worker {
            cid,
            control,
            ingress,
            ports: std::sync::atomic::AtomicBool::new(true),
            files: std::sync::atomic::AtomicBool::new(true),
            watch: std::sync::atomic::AtomicBool::new(true),
            streams: std::sync::atomic::AtomicBool::new(true),
            piped: Default::default(),
            changes: Default::default(),
            checkpointing: tokio::sync::watch::Sender::new(false),
            kernels: Default::default(),
            commands: Default::default(),
            survivors: Default::default(),
            runsc: bin.to_path_buf(),
            stamp,
            exec,
            root: root_of(spec),
            display,
            run_read_only: !writable_run,
            control_tokens: std::sync::Mutex::new(control_tokens),
            sizes,
            reclaims,
            flow,
            oom_kills: Default::default(),
            kept: Default::default(),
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
            transparent_egress: true,
            freeze: true,
            images: true,
            pty: true,
            pipes: true,
            ports: true,
            accelerators: self.cfg.accelerators.is_some(),
            display: self.display.is_some(),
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
        let display = match (&spec.display, &self.display) {
            (None, _) => None,
            (Some(d), Some(b)) => {
                let agent_dir = self.cfg.state_dir.join("agents").join(&agent.uid);
                std::fs::create_dir_all(&agent_dir).map_err(driver)?;
                let dir = self.bundles.stage(b, &agent_dir).map_err(driver)?;
                Some((
                    display::Bundle {
                        id: b.id.clone(),
                        dir,
                    },
                    display::Boot::Fresh {
                        width: d.width,
                        height: d.height,
                    },
                ))
            }
            (Some(_), None) => return Err(driver("this host has no display bundle")),
        };
        let (w, _) = self
            .launch(
                agent,
                workspace,
                spec,
                None,
                &bin,
                stamp,
                display,
                false,
                control::Accept::First,
                fresh_sizes(spec),
                true,
                true,
            )
            .await?;
        // X starts while the agent's first call is on its way; a call waits for it.
        if let Some(d) = &w.display
            && let Err(e) = d.start(&w.control).await
        {
            tracing::warn!(agent = %agent.name, error = %e, "display not started; its first call starts it");
        }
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
        let (id, events) = if w.flow {
            w.control
                .spawn_windowed(
                    argv,
                    base_env(&spec.env),
                    cwd,
                    spec.stdin.is_some(),
                    OUTPUT_WINDOW,
                )
                .await
        } else {
            w.control
                .spawn(argv, base_env(&spec.env), cwd, spec.stdin.is_some())
                .await
        }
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
        // What the last daemon was sent and never passed on is gone with it: start afresh.
        if w.flow {
            w.control.consumed(id, u32::MAX).await;
        }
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
                Some(FromInit::Reclaimed { .. }) => {}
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

    async fn pipe(&self, worker: &WorkerId, spec: &ExecSpec) -> Result<PipeHandle, PlatformError> {
        let w = self.worker(worker)?;
        if !w.streams.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(PlatformError::Unsupported {
                what: "pipe attach",
                platform: "a sandbox restored from a checkpoint taken before pipe attach existed",
                hint: "use exec, or stop and start the agent",
            });
        }
        let cwd = resolve_cwd(spec.cwd.as_deref())?;
        let mut argv = vec![spec.program.clone()];
        argv.extend(spec.args.iter().cloned());
        let expected = w.ingress.expect(3, true)?;
        let dials: [wire::Dial; 3] = std::array::from_fn(|i| expected.dials()[i].clone());
        let (id, mut events) = w
            .control
            .spawn_streams(argv, base_env(&spec.env), cwd, dials)
            .await
            .map_err(driver)?;
        // A call cut short before the handle exists leaves nothing running.
        let mut guard = KillOnDrop(Some((w.control.clone(), id)));
        // A child that can't dial or exec says so on the control socket, not by dialling. One
        // that ran may also be done before its dial-backs are paired: its exit is kept.
        let mut started = false;
        let mut exited = None;
        let dialed = {
            let wait = expected.wait();
            tokio::pin!(wait);
            loop {
                tokio::select! {
                    d = &mut wait => break d,
                    ev = events.recv(), if exited.is_none() => match ev {
                        Some(FromInit::Failed { failure, .. }) => {
                            return Err(crate::setup_error(&spec.program, failure));
                        }
                        Some(FromInit::Started { .. }) => started = true,
                        Some(FromInit::Exited { code, signal, .. }) if started => {
                            exited = Some(basera_platform::ExitStatus { code, signal });
                        }
                        Some(FromInit::Exited { .. }) | None => {
                            return Err(driver(format!("{} did not start", spec.program)));
                        }
                        Some(FromInit::Output { .. } | FromInit::Reclaimed { .. }) => {}
                    },
                }
            }
        };
        let mut streams = Vec::with_capacity(3);
        for d in dialed {
            match d {
                crate::ingress::Dialed::Stream(s) => streams.push(s),
                other => {
                    return Err(driver(format!(
                        "{} started without its streams: {other:?}",
                        spec.program
                    )));
                }
            }
        }
        if let Ok(mut p) = w.piped.lock() {
            p.insert(id);
        }
        let started = if started {
            Ok(())
        } else {
            crate::started(&mut events, &spec.program).await
        };
        if let Err(e) = started {
            if let Ok(mut p) = w.piped.lock() {
                p.remove(&id);
            }
            return Err(e);
        }
        guard.0 = None;
        let (signals, sig_rx) = tokio::sync::mpsc::channel(4);
        let control = w.control.clone();
        let piped = w.piped.clone();
        let exit = crate::follow_pipe(
            events,
            sig_rx,
            move |sig| {
                let control = control.clone();
                async move { control.signal(id, sig).await }
            },
            exited,
        );
        let (tx, exit_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let status = exit
                .await
                .unwrap_or(basera_platform::ExitStatus::killed(libc::SIGKILL));
            if let Ok(mut p) = piped.lock() {
                p.remove(&id);
            }
            let _ = tx.send(status);
        });
        let stderr = streams.pop();
        let stdout = streams.pop();
        let stdin = streams.pop();
        let (Some(stdin), Some(stdout), Some(stderr)) = (stdin, stdout, stderr) else {
            return Err(driver("pipe streams missing"));
        };
        Ok(PipeHandle {
            stdin: Box::new(stdin),
            stdout: Box::new(stdout),
            stderr: Box::new(stderr),
            signals,
            exit: exit_rx,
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
                .spawn(argv, base_env(&req.env), ctx.cwd.clone(), true)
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

    async fn display(
        &self,
        worker: &WorkerId,
        op: basera_api::display::Op,
    ) -> Result<basera_api::display::Reply, PlatformError> {
        use basera_api::display::{ControllerError, DisplayStatus, Op, Reply};
        let w = self.worker(worker)?;
        match (&w.display, op) {
            (Some(d), op) => d.call(&w.control, op).await,
            (None, Op::Status) => Ok(Reply {
                status: Some(DisplayStatus::default()),
                ..Default::default()
            }),
            (None, _) => Ok(Reply {
                error: Some(ControllerError {
                    code: "not_enabled".into(),
                    message: "this agent has no display".into(),
                }),
                ..Default::default()
            }),
        }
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

    async fn watch(
        &self,
        worker: &WorkerId,
        _workspace: &Path,
        path: &Path,
        recursive: bool,
        max_depth: usize,
    ) -> Result<tokio::sync::mpsc::Receiver<basera_platform::WatchEvent>, PlatformError> {
        let w = self.worker(worker)?;
        if !w.watch.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(PlatformError::Unsupported {
                what: "watches",
                platform: "a sandbox restored from a checkpoint taken before watches existed",
                hint: "suspend and resume the agent once it can restart cleanly",
            });
        }
        let hold = w.changes.clone().read_owned().await;
        let stop = w.checkpointing.subscribe();
        let control = w.control.clone();
        let rel = path.to_path_buf();
        let dialed = w
            .ingress
            .dial(true, |id, nonce| async move {
                control.watch(id, nonce, rel, recursive, max_depth).await
            })
            .await;
        let stream = files::dialed_back(dialed, "watch")?;
        crate::watching::follow(
            stream,
            path.to_path_buf(),
            stop,
            Some(basera_platform::WatchEnd::Suspended),
            Some(hold),
        )
        .await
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
        unlink(&cid).await;
        // Also for an agent with no live sandbox (suspended, then deleted): its bundle and the
        // ids of its checkpointed interpreters. A root agent's overlay is unmounted first, so
        // removing the bundle never reaches into its layer.
        let dir = self.cfg.state_dir.join("agents").join(&worker.0);
        if layer::unmount(&dir.join("rootfs")).is_ok()
            && basera_platform::mounts::unmount(&dir.join("run")).is_ok()
        {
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

    async fn checkpoint_paused(&self, worker: &WorkerId, dir: &Path) -> Result<(), PlatformError> {
        let w = self.worker(worker)?;
        let tokens = w.control_tokens.lock().map(|t| t.len()).unwrap_or_default();
        // A display's controller holds connections of its own, and a pid 1 without a token
        // can't prove itself when it reconnects: both are restored instead.
        if w.display.is_some() || tokens == 0 {
            return Err(PlatformError::Unsupported {
                what: "checkpoint_paused",
                platform: "this sandbox",
                hint: "it is checkpointed and restored instead",
            });
        }
        let _ = std::fs::remove_dir_all(dir);
        std::fs::create_dir_all(dir).map_err(driver)?;
        w.checkpointing.send_replace(true);
        let changes = tokio::time::timeout(files::CHECKPOINT_WAIT, w.changes.clone().write_owned())
            .await
            .ok();
        let quiet = w.kernels.quiesce().await;
        end_piped(&w).await;
        let sock = self
            .cfg
            .state_dir
            .join("agents")
            .join(&worker.0)
            .join("run")
            .join("control.sock");
        let _ = std::fs::remove_file(&sock);
        let listener = match tokio::net::UnixListener::bind(&sock) {
            Ok(l) => l,
            Err(e) => {
                w.checkpointing.send_replace(false);
                return Err(driver(e));
            }
        };
        // Before the pause: input sent to a paused sandbox would be lost with the old connection.
        w.control.expect_reconnect().await;
        // Paused before the checkpoint and until the caller has its files, so nothing changes
        // between the memory saved and the files copied. A frozen sandbox is paused already.
        let _ = self
            .run_runsc_on(&w.runsc, &["pause", &w.cid], "pause")
            .await;
        let img = format!("--image-path={}", dir.display());
        let saved = self
            .run_runsc_on(
                &w.runsc,
                &["checkpoint", "--leave-running", &img, &w.cid],
                "checkpoint",
            )
            .await;
        let written =
            saved.and_then(|()| self.write_image(&w, worker, dir, quiet.snapshot(), None));
        if let Ok(mut k) = w.kept.lock() {
            *k = Some(Kept {
                listener,
                _changes: changes,
                _quiet: quiet,
            });
        }
        if let Err(e) = written {
            // A checkpoint that failed early leaves the connection open; otherwise pid 1 is
            // reconnecting. Either way the sandbox runs on.
            if w.control.cancel_reconnect() {
                let _ = self
                    .run_runsc_on(&w.runsc, &["resume", &w.cid], "resume")
                    .await;
                if let Ok(mut k) = w.kept.lock() {
                    k.take();
                }
                w.checkpointing.send_replace(false);
            } else {
                let _ = self.resume_checkpointed(worker).await;
            }
            return Err(e);
        }
        Ok(())
    }

    async fn resume_checkpointed(&self, worker: &WorkerId) -> Result<(), PlatformError> {
        let w = self.worker(worker)?;
        let kept = w
            .kept
            .lock()
            .ok()
            .and_then(|mut k| k.take())
            .ok_or_else(|| driver("this sandbox was not checkpointed and kept"))?;
        let resumed = self
            .run_runsc_on(&w.runsc, &["resume", &w.cid], "resume")
            .await;
        let tokens = w
            .control_tokens
            .lock()
            .map(|t| t.clone())
            .unwrap_or_default();
        let rejoined = match resumed {
            Ok(()) => w
                .control
                .rejoin(&kept.listener, CONNECT_WAIT, &tokens)
                .await
                .map_err(driver),
            Err(e) => Err(e),
        };
        drop(kept);
        w.checkpointing.send_replace(false);
        match rejoined {
            Ok(t) => {
                if let Ok(mut c) = w.control_tokens.lock() {
                    *c = t;
                }
                Ok(())
            }
            Err(e) => {
                w.control.give_up();
                Err(e)
            }
        }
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
        // Watches don't wait for anything, so they are told to end.
        w.checkpointing.send_replace(true);
        let _changes =
            tokio::time::timeout(files::CHECKPOINT_WAIT, w.changes.clone().write_owned()).await;
        // Not mid-cell: a restored interpreter would finish that cell into the next one's reply.
        let quiet = w.kernels.quiesce().await;
        // Nor mid-display-call: the restored controller would answer a request nobody awaits.
        let parked_display = match &w.display {
            Some(d) => Some(d.park(files::CHECKPOINT_WAIT).await),
            None => None,
        };
        // A pipe command's stdio are connections out of the sandbox: it can't be kept.
        end_piped(&w).await;
        let img = format!("--image-path={}", dir.display());
        let saved = self
            .run_runsc_on(&w.runsc, &["checkpoint", &img, &w.cid], "checkpoint")
            .await;
        if saved.is_err() {
            // Still running: new watches may start.
            w.checkpointing.send_replace(false);
        }
        saved?;
        let snapshot = quiet.snapshot();
        drop(quiet);
        let parked = self.write_image(&w, worker, dir, snapshot, parked_display.map(|(p, _)| p))?;
        let bundle = self.cfg.state_dir.join("agents").join(&worker.0);
        if let Ok(mut p) = self.parked.lock() {
            p.insert(worker.0.clone(), parked);
        }
        let _ = self
            .run_runsc_on(&w.runsc, &["delete", "-force", &w.cid], "delete")
            .await;
        // A restore makes a fresh link: gVisor took this one's address when it started.
        unlink(&w.cid).await;
        // A restore rebuilds it; until then it would hold memory. A checkpoint without its own
        // pid 1 binary is restored with the copy left on disk here, as before the tmpfs.
        let run = bundle.join("run");
        if basera_platform::mounts::unmount(&run).is_ok() && !run.join(EXEC_FILE).exists() {
            let _ = copy_exec(&bundle.join(EXEC_FILE), &run.join(EXEC_FILE));
        }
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
        if let Some(why) = stamp::root_moved(
            written.as_ref().and_then(|w| w.root.as_deref()),
            root_of(spec).as_deref(),
        ) {
            return Err(driver(why));
        }
        // The display comes back over the bundle it ran from, whatever the spec says now.
        let bundle = match written.as_ref().and_then(|w| w.display.as_deref()) {
            Some(id) => {
                let agent_dir = self.cfg.state_dir.join("agents").join(&agent.uid);
                std::fs::create_dir_all(&agent_dir).map_err(driver)?;
                let dir = self
                    .bundles
                    .restage(id, dir, self.cfg.display.as_deref(), &agent_dir)
                    .map_err(driver)?;
                Some(display::Bundle {
                    id: id.to_owned(),
                    dir,
                })
            }
            None => None,
        };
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
        let parked_display = self
            .parked
            .lock()
            .ok()
            .and_then(|p| p.get(&agent.uid).and_then(|p| p.display.clone()));
        let display = match (bundle, parked_display) {
            (Some(b), Some(p)) => Some((b, display::Boot::Restored(p))),
            (None, Some(_)) => {
                return Err(driver(
                    "the checkpoint has a display but doesn't say which bundle it ran from",
                ));
            }
            // Its controller is unknown: the next display call starts one.
            (Some(b), None) => Some((
                b,
                display::Boot::Restored(display::Parked {
                    width: basera_api::display::DEFAULT_WIDTH,
                    height: basera_api::display::DEFAULT_HEIGHT,
                    controller: None,
                    next: 1,
                    protocol: 0,
                }),
            )),
            (None, None) => None,
        };
        // gVisor restores only over the mounts the checkpoint had; older releases had this rw.
        let writable_run = !written.as_ref().is_some_and(|w| w.run_read_only);
        // Without a token the restored pid 1 may predate them, and would drop the connection
        // over a frame it can't parse.
        let accept = match written.as_ref().map(|w| w.control_tokens.clone()) {
            Some(t) if !t.is_empty() => control::Accept::Proven(t),
            _ => control::Accept::Legacy,
        };
        let (w, _) = self
            .launch(
                agent,
                workspace,
                spec,
                Some(dir),
                &bin,
                with,
                display,
                writable_run,
                accept,
                restored_sizes(&agent.name.to_string(), written.as_ref(), spec),
                written.as_ref().is_some_and(|w| w.reclaims),
                written.as_ref().is_some_and(|w| w.flow),
            )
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
        w.watch.store(
            parked.as_ref().is_some_and(|p| p.watch),
            std::sync::atomic::Ordering::Relaxed,
        );
        w.streams.store(
            parked.as_ref().is_some_and(|p| p.streams),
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

/// Removes a transparent egress link, if `cid` has one.
async fn unlink(cid: &str) {
    if std::path::Path::new(&netns::path(cid)).exists() {
        netns::teardown(cid).await;
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    /// A pid 1 that records what the relay asks of it.
    #[derive(Default)]
    struct Fake {
        signals: Mutex<Vec<i32>>,
        consumed: Mutex<Vec<u32>>,
    }

    impl Pid1Command for Fake {
        async fn signal(&self, signal: i32) {
            self.signals.lock().unwrap().push(signal);
        }
        async fn consumed(&self, bytes: u32) {
            self.consumed.lock().unwrap().push(bytes);
        }
    }

    impl Fake {
        fn credited(&self) -> u32 {
            self.consumed.lock().unwrap().iter().sum()
        }
    }

    fn output(n: usize) -> FromInit {
        FromInit::Output {
            id: 1,
            fd: 1,
            data: B64.encode(vec![b'x'; n]),
        }
    }

    fn limits(timeout: Duration) -> ExecLimits {
        ExecLimits {
            timeout,
            max_output: 1 << 20,
        }
    }

    #[tokio::test]
    async fn output_is_credited_back_only_as_the_reader_takes_it() {
        let fake = Arc::new(Fake::default());
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let (sink, mut reader) = tokio::sync::mpsc::channel(1);
        let f = fake.clone();
        let relay = tokio::spawn(async move {
            relay(
                &*f,
                rx,
                limits(Duration::from_secs(30)),
                Some(sink),
                None,
                true,
            )
            .await
        });
        for _ in 0..3 {
            tx.send(output(100)).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(fake.credited(), 100, "only what the sink holds");
        reader.recv().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(fake.credited(), 200);
        tx.send(FromInit::Exited {
            id: 1,
            code: 0,
            signal: None,
        })
        .unwrap();
        let mut seen = 1;
        while reader.recv().await.is_some() {
            seen += 1;
        }
        let r = relay.await.unwrap().unwrap();
        assert_eq!(
            (r.code, r.out.len(), seen),
            (0, 300, 3),
            "every chunk, in order"
        );
    }

    #[tokio::test]
    async fn the_deadline_kills_a_command_whose_reader_stopped_reading() {
        let fake = Arc::new(Fake::default());
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let (sink, _reader) = tokio::sync::mpsc::channel(1);
        let f = fake.clone();
        let relay = tokio::spawn(async move {
            relay(
                &*f,
                rx,
                limits(Duration::from_millis(200)),
                Some(sink),
                None,
                true,
            )
            .await
        });
        for _ in 0..5 {
            tx.send(output(100)).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(*fake.signals.lock().unwrap(), vec![libc::SIGKILL]);
        assert_eq!(
            fake.credited(),
            500,
            "what the reader never took is credited, so pid 1 lets go"
        );
        tx.send(output(100)).unwrap();
        tx.send(FromInit::Exited {
            id: 1,
            code: 137,
            signal: Some(libc::SIGKILL),
        })
        .unwrap();
        let r = tokio::time::timeout(Duration::from_secs(1), relay)
            .await
            .expect("the exit doesn't wait on the reader")
            .unwrap()
            .unwrap();
        assert!(r.timed_out);
        assert_eq!(fake.credited(), 600);
    }

    #[tokio::test]
    async fn a_reader_that_left_no_longer_holds_the_command_back() {
        let fake = Arc::new(Fake::default());
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let (sink, reader) = tokio::sync::mpsc::channel(1);
        let f = fake.clone();
        let relay = tokio::spawn(async move {
            relay(
                &*f,
                rx,
                limits(Duration::from_secs(30)),
                Some(sink),
                None,
                true,
            )
            .await
        });
        tx.send(output(100)).unwrap();
        tx.send(output(100)).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(reader);
        tx.send(output(100)).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(fake.credited(), 300);
        tx.send(FromInit::Exited {
            id: 1,
            code: 0,
            signal: None,
        })
        .unwrap();
        assert_eq!(relay.await.unwrap().unwrap().code, 0);
    }

    #[tokio::test]
    async fn without_a_reader_output_is_credited_as_it_comes_and_without_a_window_never() {
        for windowed in [true, false] {
            let fake = Arc::new(Fake::default());
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            let f = fake.clone();
            let relay = tokio::spawn(async move {
                relay(
                    &*f,
                    rx,
                    limits(Duration::from_secs(30)),
                    None,
                    None,
                    windowed,
                )
                .await
            });
            tx.send(output(100)).unwrap();
            tx.send(FromInit::Exited {
                id: 1,
                code: 0,
                signal: None,
            })
            .unwrap();
            let r = relay.await.unwrap().unwrap();
            assert_eq!(r.out.len(), 100);
            assert_eq!(
                fake.credited(),
                if windowed { 100 } else { 0 },
                "windowed={windowed}"
            );
        }
    }

    #[test]
    fn dev_shm_is_a_quarter_of_the_memory_limit_and_never_below_64_mib() {
        let spec = |root, memory_bytes| SandboxSpec {
            layers: Default::default(),
            resources: basera_platform::ResourceLimits {
                memory_bytes,
                ..Default::default()
            },
            min_landlock_abi: 0,
            egress_socket: None,
            transparent: None,
            ports_socket: None,
            image: None,
            root,
            background: false,
            accelerators: Default::default(),
            display: None,
            hostname: None,
        };
        assert_eq!(shm_bound(&spec(false, Some(4 << 30))), Some(1 << 30));
        assert_eq!(
            shm_bound(&spec(true, Some(4 << 30))),
            Some(1 << 30),
            "root too: it's memory"
        );
        assert_eq!(shm_bound(&spec(false, Some(200 << 20))), Some(64 << 20));
        assert_eq!(shm_bound(&spec(false, None)), None);
        let d = tempfile::tempdir().unwrap();
        std::fs::write(
            d.path().join(stamp::STAMP_FILE),
            r#"{"runsc":"r","oci":"1"}"#,
        )
        .unwrap();
        let old = stamp::Stamp::read(d.path()).unwrap();
        assert_eq!(
            restored_sizes("a", Some(&old), &spec(false, Some(4 << 30))).shm,
            None,
            "an older checkpoint restores at 64 MiB"
        );
    }

    #[test]
    fn only_a_stamp_that_says_so_gets_a_window() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(
            d.path().join(stamp::STAMP_FILE),
            r#"{"runsc":"r","oci":"1"}"#,
        )
        .unwrap();
        assert!(
            !stamp::Stamp::read(d.path()).unwrap().flow,
            "an older checkpoint's pid 1"
        );
    }

    #[test]
    fn only_an_unprivileged_agent_with_a_memory_limit_gets_a_bounded_tmp() {
        let spec = |root, memory_bytes| SandboxSpec {
            layers: Default::default(),
            resources: basera_platform::ResourceLimits {
                memory_bytes,
                ..Default::default()
            },
            min_landlock_abi: 0,
            egress_socket: None,
            transparent: None,
            ports_socket: None,
            image: None,
            root,
            background: false,
            accelerators: Default::default(),
            display: None,
            hostname: None,
        };
        assert_eq!(tmp_bound(&spec(false, Some(1 << 30))), Some(512 << 20));
        assert_eq!(
            tmp_bound(&spec(false, Some(20 << 20))),
            Some(16 << 20),
            "at least 16 MiB"
        );
        assert_eq!(tmp_bound(&spec(false, None)), None, "no limit, no bound");
        assert_eq!(
            tmp_bound(&spec(true, Some(1 << 30))),
            None,
            "its /tmp is on its disk"
        );
    }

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
            watch: true,
            streams: true,
            kernel_protocol: kernel::PROTOCOL,
            commands: vec![7],
            display: Some(display::Parked {
                width: 800,
                height: 600,
                controller: Some(5),
                next: 3,
                protocol: 1,
            }),
        };
        let round: Parked = serde_json::from_slice(&serde_json::to_vec(&new).unwrap()).unwrap();
        assert!(round.reattachable());
        assert_eq!(round.commands, [7], "running commands are kept to reattach");
        assert!(round.files && round.watch && round.streams);
        // Each is its own pid 1 feature: one never implies another.
        for (watch, streams) in [(true, false), (false, true)] {
            let one = Parked {
                watch,
                streams,
                ..serde_json::from_slice(&serde_json::to_vec(&new).unwrap()).unwrap()
            };
            let round: Parked = serde_json::from_slice(&serde_json::to_vec(&one).unwrap()).unwrap();
            assert_eq!((round.watch, round.streams), (watch, streams));
        }
        assert!(
            old.commands.is_empty(),
            "a checkpoint from before kept none"
        );
        assert!(
            !old.files,
            "its pid 1 doesn't make workspace changes: the daemon makes them on the host"
        );
        assert!(!old.watch, "nor serve watches, which are refused");
        assert!(!old.streams, "nor dial pipe commands' stdio back");
        assert_eq!(old.display, None, "nor had a display");
        assert_eq!(round.display.and_then(|d| d.controller), Some(5));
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

    #[test]
    fn copying_pid_1_follows_no_link_and_takes_only_a_binary() {
        use std::os::unix::fs::{MetadataExt, symlink};
        let t = tempfile::tempdir().unwrap();
        let p = |n: &str| t.path().join(n);
        std::fs::write(p("bin"), "pid1").unwrap();
        std::fs::set_permissions(p("bin"), std::fs::Permissions::from_mode(0o4755)).unwrap();
        std::fs::write(p("victim"), "host file").unwrap();

        symlink(p("victim"), p("planted")).unwrap();
        copy_exec(&p("bin"), &p("planted")).unwrap();
        assert_eq!(std::fs::read_to_string(p("victim")).unwrap(), "host file");
        let m = std::fs::symlink_metadata(p("planted")).unwrap();
        assert!(m.is_file(), "the link was replaced, not followed");
        assert_eq!(m.mode() & 0o7777, 0o755, "no setuid");

        symlink(p("victim"), p("link")).unwrap();
        assert!(copy_exec(&p("link"), &p("out")).is_err(), "a linked source");
        assert!(!p("out").exists());
        std::fs::File::create(p("huge"))
            .unwrap()
            .set_len(EXEC_MAX + 1)
            .unwrap();
        assert!(copy_exec(&p("huge"), &p("out")).is_err(), "over the cap");
        assert!(copy_exec(t.path(), &p("out")).is_err(), "a directory");
    }

    #[test]
    fn pid_1_is_the_binary_a_checkpoint_started_with() {
        use std::os::unix::fs::symlink;
        let t = tempfile::tempdir().unwrap();
        let daemon = t.path().join("daemon-exec");
        std::fs::write(&daemon, "new").unwrap();
        let rt = |min: Option<&str>| {
            GvisorRuntime::new(GvisorConfig {
                runsc: t.path().join("no-runsc"),
                exec_path: daemon.clone(),
                state_dir: t.path().join("state"),
                platform: None,
                ignore_cgroups: true,
                cgroups: false,
                hidden: vec![],
                runsc_previous: vec![],
                cpu_features: None,
                accelerators: None,
                min_exec_version: min.map(str::to_owned),
                display: None,
            })
        };
        let bundle = t.path().join("state/agents/u");
        let (kept, run) = (bundle.join(EXEC_FILE), bundle.join("run"));
        let ck = t.path().join("ck");
        std::fs::create_dir_all(&ck).unwrap();
        let read = |p: &Path| std::fs::read_to_string(p).unwrap();

        let fresh = rt(None).stage_exec("u", None).unwrap();
        assert_eq!(read(&kept), "new", "a fresh start");
        assert_eq!(fresh.version.as_deref(), Some(env!("CARGO_PKG_VERSION")));
        assert_eq!(fresh.sha256, sha256_of(&daemon).unwrap());

        std::fs::create_dir_all(&run).unwrap();
        std::fs::write(run.join(EXEC_FILE), "old").unwrap();
        let old = rt(None).stage_exec("u", Some(&ck)).unwrap();
        assert_eq!(
            (read(&kept).as_str(), old.version),
            ("old", None),
            "a checkpoint from before they kept one"
        );
        assert!(
            rt(Some("0.4.0")).stage_exec("u", Some(&ck)).is_err(),
            "below a minimum"
        );
        assert!(
            rt(Some("")).stage_exec("u", Some(&ck)).is_ok(),
            "an empty minimum is none"
        );
        std::fs::remove_file(run.join(EXEC_FILE)).unwrap();
        symlink(&daemon, run.join(EXEC_FILE)).unwrap();
        assert!(
            rt(None).stage_exec("u", Some(&ck)).is_err(),
            "a link a root agent planted"
        );

        std::fs::write(ck.join(EXEC_FILE), "kept").unwrap();
        let unstamped = rt(None).stage_exec("u", Some(&ck)).unwrap();
        assert_eq!(
            (read(&kept).as_str(), unstamped.version),
            ("kept", None),
            "kept without a stamp: still the checkpoint's own"
        );
        let mut s = stamp::Stamp {
            runsc: "r".into(),
            oci: "1".into(),
            root: None,
            exec: Some(stamp::Exec {
                version: Some("0.4.8".into()),
                sha256: sha256_of(&ck.join(EXEC_FILE)).unwrap(),
            }),
            display: None,
            run_read_only: false,
            control_tokens: Vec::new(),
            tmp_size: None,
            shm_size: None,
            reclaims: false,
            flow: false,
        };
        s.write(&ck).unwrap();
        assert_eq!(
            rt(Some("0.4.8")).stage_exec("u", Some(&ck)).unwrap(),
            s.exec.clone().unwrap()
        );
        assert_eq!(read(&kept), "kept", "the checkpoint's own");
        assert!(
            rt(Some("0.4.9")).stage_exec("u", Some(&ck)).is_err(),
            "below a minimum"
        );
        if let Some(e) = s.exec.as_mut() {
            e.sha256 = "0".repeat(64);
        }
        s.write(&ck).unwrap();
        assert!(
            rt(None).stage_exec("u", Some(&ck)).is_err(),
            "not the binary stamped"
        );
    }

    #[tokio::test]
    async fn a_checkpoint_never_restores_over_files_it_didnt_run_from() {
        let t = tempfile::tempdir().unwrap();
        let rt = GvisorRuntime::new(GvisorConfig {
            runsc: t.path().join("no-runsc"),
            exec_path: t.path().join("no-exec"),
            state_dir: t.path().join("state"),
            platform: None,
            ignore_cgroups: true,
            cgroups: false,
            hidden: vec![],
            runsc_previous: vec![],
            cpu_features: None,
            accelerators: None,
            min_exec_version: None,
            display: None,
        });
        let mut spec = SandboxSpec {
            layers: Default::default(),
            resources: Default::default(),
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
        };
        let image = t.path().join("images/sha256-ab/rootfs");
        std::fs::create_dir_all(image.join("usr/share/basera")).unwrap();
        spec.image = Some(basera_platform::SandboxImage {
            rootfs: image.clone(),
            overlay: t.path().join("overlay"),
        });
        assert_eq!(root_of(&spec).as_deref(), Some("image sha256-ab"));
        std::fs::write(image.join("usr/share/basera/root-id"), "debian@x 20261207").unwrap();
        assert_eq!(
            root_of(&spec).as_deref(),
            Some("debian@x 20261207"),
            "a Basera image"
        );

        // An agent without an image on a host whose pin changed (here: has none).
        spec.image = None;
        let ck = t.path().join("ck");
        std::fs::create_dir_all(&ck).unwrap();
        stamp::Stamp {
            runsc: "r".into(),
            oci: "1".into(),
            root: Some("debian@old 20261101".into()),
            exec: None,
            display: None,
            run_read_only: false,
            control_tokens: Vec::new(),
            tmp_size: None,
            shm_size: None,
            reclaims: false,
            flow: false,
        }
        .write(&ck)
        .unwrap();
        let a = AgentRef {
            tenant: basera_core::TenantId::new("t").unwrap(),
            name: basera_core::AgentName::new("a").unwrap(),
            uid: "u".into(),
        };
        let err = rt.restore(&a, t.path(), &spec, &ck).await.unwrap_err();
        assert!(err.to_string().contains("debian@old 20261101"), "{err}");

        // An image agent's programs come from its own image: the host's pin is not its concern.
        spec.image = Some(basera_platform::SandboxImage {
            rootfs: t.path().join("images/sha256-cd/rootfs"),
            overlay: t.path().join("overlay"),
        });
        stamp::Stamp {
            runsc: "r".into(),
            oci: "1".into(),
            root: Some("image sha256-cd".into()),
            exec: None,
            display: None,
            run_read_only: false,
            control_tokens: Vec::new(),
            tmp_size: None,
            shm_size: None,
            reclaims: false,
            flow: false,
        }
        .write(&ck)
        .unwrap();
        let err = rt.restore(&a, t.path(), &spec, &ck).await.unwrap_err();
        assert!(!err.to_string().contains("ran from"), "{err}");

        // A display's X server comes back only over the bundle it ran from.
        stamp::Stamp {
            runsc: "r".into(),
            oci: "1".into(),
            root: Some("image sha256-cd".into()),
            exec: None,
            display: Some("gone".into()),
            run_read_only: false,
            control_tokens: Vec::new(),
            tmp_size: None,
            shm_size: None,
            reclaims: false,
            flow: false,
        }
        .write(&ck)
        .unwrap();
        let err = rt.restore(&a, t.path(), &spec, &ck).await.unwrap_err();
        assert!(err.to_string().contains("bundle gone"), "{err}");
    }
}
