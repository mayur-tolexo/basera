//! OCI images as sandbox root filesystems. An image is pulled once per node, its layers fetched
//! in parallel and checked against their digests, unpacked in order with whiteouts applied, and
//! cached read-only under `<dir>/<manifest digest>/rootfs`. Sandboxes share that tree and write
//! to their own overlay, so the cache is never modified after it is published.
//!
//! Images are untrusted input to a root process. Every path an image names is resolved inside the
//! image root (symlinks are followed but can't leave it, as with `openat2(RESOLVE_IN_ROOT)`),
//! downloads stop at the size the manifest declared, and the unpacked size and entry count are
//! bounded.

use futures::future::try_join_all;
use oci_client::client::{ClientConfig, current_platform_resolver};
use oci_client::manifest::OciDescriptor;
use oci_client::secrets::RegistryAuth;
use oci_client::{Client, Reference};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::ffi::OsString;
use std::io::{BufReader, Read};
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

#[derive(Debug, thiserror::Error)]
pub enum ImageError {
    #[error("image reference {0:?}: {1}")]
    Reference(String, String),
    #[error("registry {0} is not allowed; allowed: {1}")]
    Registry(String, String),
    #[error("pulling {0}: {1}")]
    Pull(String, String),
    #[error("unpacking {0}: {1}")]
    Unpack(String, String),
    #[error("image {0} is {1} bytes, over the {2}-byte limit")]
    TooLarge(String, u64, u64),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

/// What a sandbox needs from a pulled image.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Image {
    pub digest: String,
    pub rootfs: PathBuf,
    /// `Env` from the image config, `KEY=value`.
    pub env: Vec<String>,
}

/// Limits and policy for pulls.
#[derive(Debug, Clone)]
pub struct ImagePolicy {
    /// Registries images may come from, as written in references (`docker.io`, `ghcr.io`).
    pub registries: Vec<String>,
    /// Bound on the compressed and the unpacked size.
    pub max_bytes: u64,
    /// Bound on files, directories and links in one image.
    pub max_entries: u64,
    /// Bound on a whole pull, so a slow registry can't hold a start forever.
    pub timeout: Duration,
}

impl Default for ImagePolicy {
    fn default() -> Self {
        Self {
            registries: [
                "docker.io",
                "ghcr.io",
                "quay.io",
                "registry.k8s.io",
                "public.ecr.aws",
                "mcr.microsoft.com",
                "gcr.io",
            ]
            .map(String::from)
            .to_vec(),
            max_bytes: 8 << 30,
            max_entries: 2_000_000,
            timeout: Duration::from_secs(600),
        }
    }
}

pub struct ImageStore {
    dir: PathBuf,
    client: Client,
    policy: ImagePolicy,
    /// Keep the archive's owners; needs root, which the gVisor tier has.
    preserve_owners: bool,
    /// One unpack per digest at a time, whatever the reference that named it.
    unpacking: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

impl std::fmt::Debug for ImageStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImageStore")
            .field("dir", &self.dir)
            .finish()
    }
}

const GZIP: &[&str] = &[
    "application/vnd.oci.image.layer.v1.tar+gzip",
    "application/vnd.docker.image.rootfs.diff.tar.gzip",
    "application/vnd.oci.image.layer.nondistributable.v1.tar+gzip",
    "application/vnd.docker.image.rootfs.foreign.diff.tar.gzip",
];
const ZSTD: &[&str] = &["application/vnd.oci.image.layer.v1.tar+zstd"];
const PLAIN: &[&str] = &[
    "application/vnd.oci.image.layer.v1.tar",
    "application/vnd.docker.image.rootfs.diff.tar",
];

/// Removes a pull's scratch directory however the pull ends.
struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl ImageStore {
    pub fn new(dir: PathBuf, policy: ImagePolicy, preserve_owners: bool) -> Self {
        // Registries are reached over rustls with ring, like the rest of Basera; installing it
        // as the process default is a no-op if something already did.
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = Client::new(ClientConfig {
            // The daemon's own OS and architecture: the image runs on this host.
            platform_resolver: Some(Box::new(current_platform_resolver)),
            ..Default::default()
        });
        Self {
            dir,
            client,
            policy,
            preserve_owners,
            unpacking: Mutex::default(),
        }
    }

    fn ref_file(&self, reference: &str) -> PathBuf {
        let h = Sha256::digest(reference.as_bytes());
        self.dir.join("refs").join(hex::encode(h))
    }

    /// The image's root filesystem. A reference this node has pulled before resolves locally,
    /// without the registry; otherwise the image is pulled.
    pub async fn ensure(&self, reference: &str) -> Result<Image, ImageError> {
        let r: Reference = reference.parse().map_err(|e: oci_client::ParseError| {
            ImageError::Reference(reference.into(), e.to_string())
        })?;
        if !self.policy.registries.iter().any(|a| a == r.registry()) {
            return Err(ImageError::Registry(
                r.registry().into(),
                self.policy.registries.join(", "),
            ));
        }
        if let Some(img) = self.cached(reference) {
            return Ok(img);
        }
        tokio::time::timeout(self.policy.timeout, self.pull(reference, &r))
            .await
            .map_err(|_| {
                ImageError::Pull(
                    reference.into(),
                    format!("timed out after {:?}", self.policy.timeout),
                )
            })?
    }

    fn cached(&self, reference: &str) -> Option<Image> {
        let digest = std::fs::read_to_string(self.ref_file(reference)).ok()?;
        let root = self.dir.join(digest.trim().replace(':', "-"));
        let img: Image =
            serde_json::from_slice(&std::fs::read(root.join("image.json")).ok()?).ok()?;
        img.rootfs.is_dir().then_some(img)
    }

    async fn pull(&self, reference: &str, r: &Reference) -> Result<Image, ImageError> {
        let (manifest, digest, config) = self
            .client
            .pull_manifest_and_config(r, &RegistryAuth::Anonymous)
            .await
            .map_err(|e| ImageError::Pull(reference.into(), e.to_string()))?;
        let key = digest.replace(':', "-");
        let lock = {
            let mut m = self
                .unpacking
                .lock()
                .map_err(|_| ImageError::Pull(reference.into(), "pull table poisoned".into()))?;
            m.entry(key.clone()).or_default().clone()
        };
        let img = {
            let _held = lock.lock().await;
            self.unpack_once(reference, r, &manifest.layers, &digest, &key, &config)
                .await
        };
        if let Ok(mut m) = self.unpacking.lock()
            && m.get(&key).is_some_and(|l| Arc::strong_count(l) <= 2)
        {
            m.remove(&key);
        }
        let img = img?;
        std::fs::create_dir_all(self.dir.join("refs"))?;
        std::fs::write(self.ref_file(reference), &img.digest)?;
        Ok(img)
    }

    async fn unpack_once(
        &self,
        reference: &str,
        r: &Reference,
        layers: &[OciDescriptor],
        digest: &str,
        key: &str,
        config: &str,
    ) -> Result<Image, ImageError> {
        let root = self.dir.join(key);
        let rootfs = root.join("rootfs");
        let img = Image {
            digest: digest.to_owned(),
            rootfs: rootfs.clone(),
            env: parse_env(config),
        };
        // Another reference to the same digest may have unpacked it while this one waited.
        if rootfs.is_dir() && root.join("image.json").is_file() {
            return Ok(img);
        }
        let declared: u64 = layers.iter().map(|l| l.size.max(0) as u64).sum();
        if declared > self.policy.max_bytes {
            return Err(ImageError::TooLarge(
                reference.into(),
                declared,
                self.policy.max_bytes,
            ));
        }
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default();
        let scratch = Scratch(
            self.dir
                .join(format!(".{key}.{}.{nonce}.tmp", std::process::id())),
        );
        std::fs::create_dir_all(scratch.0.join("layers"))?;
        let started = std::time::Instant::now();
        let files = try_join_all(layers.iter().enumerate().map(|(i, layer)| {
            let path = scratch.0.join("layers").join(i.to_string());
            self.fetch(r, layer, path)
        }))
        .await?;
        let fetched = started.elapsed();
        let unpack_into = scratch.0.join("rootfs");
        std::fs::create_dir_all(&unpack_into)?;
        set_mode(&unpack_into, 0o755)?;
        let limits = Limits {
            max_bytes: self.policy.max_bytes,
            max_entries: self.policy.max_entries,
            owners: self.preserve_owners,
        };
        let work: Vec<(PathBuf, String)> = files
            .into_iter()
            .zip(layers.iter().map(|l| l.media_type.clone()))
            .collect();
        let name = reference.to_owned();
        let into = unpack_into.clone();
        tokio::task::spawn_blocking(move || -> Result<(), ImageError> {
            let mut count = Count::default();
            for (file, media) in &work {
                unpack_layer(file, media, &into, &mut count, &limits)
                    .map_err(|e| ImageError::Unpack(name.clone(), e))?;
                std::fs::remove_file(file)?;
            }
            Ok(())
        })
        .await
        .map_err(|e| ImageError::Unpack(reference.into(), e.to_string()))??;
        std::fs::create_dir_all(&root)?;
        // A rename that loses to a concurrent pull of the same digest leaves the winner's tree.
        if std::fs::rename(&unpack_into, &rootfs).is_err() && !rootfs.is_dir() {
            return Err(ImageError::Unpack(
                reference.into(),
                "could not publish the unpacked image".into(),
            ));
        }
        let meta = serde_json::to_vec(&img)
            .map_err(|e| ImageError::Unpack(reference.into(), e.to_string()))?;
        std::fs::write(root.join("image.json"), meta)?;
        tracing::info!(image = reference, %digest, layers = layers.len(), compressed = declared,
            fetch_ms = fetched.as_millis() as u64, total_ms = started.elapsed().as_millis() as u64,
            "image pulled");
        Ok(img)
    }

    async fn fetch(
        &self,
        r: &Reference,
        layer: &OciDescriptor,
        path: PathBuf,
    ) -> Result<PathBuf, ImageError> {
        let file = tokio::fs::File::create(&path).await?;
        // pull_blob checks the digest at the end; the cap stops a registry that keeps sending.
        let capped = Capped {
            inner: file,
            left: layer.size.max(0) as u64,
        };
        self.client
            .pull_blob(r, layer, capped)
            .await
            .map_err(|e| ImageError::Pull(r.whole(), format!("layer {}: {e}", layer.digest)))?;
        Ok(path)
    }
}

/// A writer that fails once more than the declared size arrives.
struct Capped<W> {
    inner: W,
    left: u64,
}

impl<W: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for Capped<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if buf.len() as u64 > self.left {
            return Poll::Ready(Err(std::io::Error::other(
                "the registry sent more than the layer's declared size",
            )));
        }
        let n = std::task::ready!(Pin::new(&mut self.inner).poll_write(cx, buf))?;
        self.left -= n as u64;
        Poll::Ready(Ok(n))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

fn parse_env(config: &str) -> Vec<String> {
    let v: serde_json::Value = serde_json::from_str(config).unwrap_or_default();
    v["config"]["Env"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|e| e.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

fn reader(file: &Path, media: &str) -> Result<Box<dyn Read>, String> {
    let f = BufReader::new(std::fs::File::open(file).map_err(|e| e.to_string())?);
    if GZIP.contains(&media) {
        Ok(Box::new(flate2::read::GzDecoder::new(f)))
    } else if ZSTD.contains(&media) {
        Ok(Box::new(
            ruzstd::decoding::StreamingDecoder::new(f).map_err(|e| e.to_string())?,
        ))
    } else if PLAIN.contains(&media) {
        Ok(Box::new(f))
    } else {
        Err(format!("unsupported layer media type {media}"))
    }
}

#[cfg(unix)]
fn set_mode(p: &Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode))
}

/// Images run only on Linux; elsewhere modes have no meaning.
#[cfg(not(unix))]
fn set_mode(_: &Path, _: u32) -> std::io::Result<()> {
    Ok(())
}

/// A layer path made relative and free of `..`, or `None` for one that would leave the root.
fn clean(path: &Path) -> Option<PathBuf> {
    let mut out = PathBuf::new();
    for c in path.components() {
        match c {
            Component::Normal(p) => out.push(p),
            Component::CurDir | Component::RootDir => {}
            Component::ParentDir | Component::Prefix(_) => return None,
        }
    }
    Some(out)
}

const MAX_SYMLINK_HOPS: u32 = 40;

/// `rel` resolved inside `root` the way the sandbox will see it: symlinks are followed, but an
/// absolute target restarts at the root and `..` stops there, so the result is always under
/// `root`. With `follow_last` false the final component is not followed (it may be a link that
/// is about to be replaced).
fn resolve_in_root(root: &Path, rel: &Path, follow_last: bool) -> Result<PathBuf, String> {
    let mut queue: VecDeque<OsString> = VecDeque::new();
    let push_front = |q: &mut VecDeque<OsString>, p: &Path| {
        for c in p.components().rev() {
            match c {
                Component::Normal(n) => q.push_front(n.to_owned()),
                Component::ParentDir => q.push_front("..".into()),
                _ => {}
            }
        }
    };
    push_front(&mut queue, rel);
    let mut parts: Vec<OsString> = Vec::new();
    let mut hops = 0;
    while let Some(c) = queue.pop_front() {
        if c == ".." {
            parts.pop();
            continue;
        }
        let mut here = root.to_path_buf();
        here.extend(&parts);
        here.push(&c);
        let last = queue.is_empty();
        let is_link = std::fs::symlink_metadata(&here).is_ok_and(|m| m.file_type().is_symlink());
        if is_link && (!last || follow_last) {
            hops += 1;
            if hops > MAX_SYMLINK_HOPS {
                return Err(format!("{}: too many symlinks", rel.display()));
            }
            let target = std::fs::read_link(&here).map_err(|e| e.to_string())?;
            if target.is_absolute() {
                parts.clear();
            }
            push_front(&mut queue, &target);
            continue;
        }
        parts.push(c);
    }
    let mut out = root.to_path_buf();
    out.extend(&parts);
    Ok(out)
}

/// Creates `rel` (resolved inside `root`) and its missing parents, each new directory 0755
/// whatever the umask. Returns the real directory.
fn make_dirs(root: &Path, rel: &Path) -> Result<PathBuf, String> {
    let mut sofar = PathBuf::new();
    for c in rel.components() {
        sofar.push(c);
        let real = resolve_in_root(root, &sofar, true)?;
        match std::fs::symlink_metadata(&real) {
            Ok(m) if m.is_dir() => {}
            Ok(_) => {
                // A file where a later layer needs a directory: the later layer wins.
                remove_any(&real);
                std::fs::create_dir(&real).map_err(|e| format!("{}: {e}", real.display()))?;
                set_mode(&real, 0o755).map_err(|e| e.to_string())?;
            }
            Err(_) => {
                std::fs::create_dir(&real).map_err(|e| format!("{}: {e}", real.display()))?;
                set_mode(&real, 0o755).map_err(|e| e.to_string())?;
            }
        }
    }
    resolve_in_root(root, rel, true)
}

/// Removes `p` itself: a symlink is removed, never followed, and directory removal doesn't
/// follow links inside it.
fn remove_any(p: &Path) {
    match std::fs::symlink_metadata(p) {
        Ok(m) if m.is_dir() => {
            let _ = std::fs::remove_dir_all(p);
        }
        Ok(_) => {
            let _ = std::fs::remove_file(p);
        }
        Err(_) => {}
    }
}

struct Limits {
    max_bytes: u64,
    max_entries: u64,
    owners: bool,
}

#[derive(Default)]
struct Count {
    bytes: u64,
    entries: u64,
}

/// Applies one layer: `.wh.<name>` deletes `<name>` from the layers below, `.wh..wh..opq` empties
/// its directory, and device nodes are skipped (a sandbox gets its own `/dev`). Every path is
/// resolved inside `root` first, so nothing an image contains can reach outside it.
fn unpack_layer(
    file: &Path,
    media: &str,
    root: &Path,
    count: &mut Count,
    limits: &Limits,
) -> Result<(), String> {
    let mut archive = tar::Archive::new(reader(file, media)?);
    archive.set_preserve_permissions(true);
    archive.set_preserve_ownerships(limits.owners);
    archive.set_unpack_xattrs(false);
    archive.set_overwrite(true);
    for entry in archive.entries().map_err(|e| e.to_string())? {
        let mut entry = entry.map_err(|e| e.to_string())?;
        count.entries += 1;
        if count.entries > limits.max_entries {
            return Err(format!("over the {}-entry limit", limits.max_entries));
        }
        let path = entry.path().map_err(|e| e.to_string())?.into_owned();
        let Some(rel) = clean(&path) else { continue };
        let Some(name) = rel.file_name().map(|n| n.to_string_lossy().into_owned()) else {
            continue;
        };
        let parent_rel = rel.parent().unwrap_or(Path::new(""));
        if name == ".wh..wh..opq" {
            let dir = resolve_in_root(root, parent_rel, true)?;
            if std::fs::symlink_metadata(&dir).is_ok_and(|m| m.is_dir())
                && let Ok(rd) = std::fs::read_dir(&dir)
            {
                for e in rd.flatten() {
                    remove_any(&e.path());
                }
            }
            continue;
        }
        if let Some(hidden) = name.strip_prefix(".wh.") {
            if hidden.is_empty() || hidden == "." || hidden == ".." || hidden.contains('/') {
                return Err(format!("{}: invalid whiteout", rel.display()));
            }
            let dir = resolve_in_root(root, parent_rel, true)?;
            remove_any(&dir.join(hidden));
            continue;
        }
        let kind = entry.header().entry_type();
        if kind.is_block_special() || kind.is_character_special() {
            continue;
        }
        count.bytes += entry.header().size().unwrap_or(0);
        if count.bytes > limits.max_bytes {
            return Err(format!("over the {}-byte limit", limits.max_bytes));
        }
        // Parents missing from the archive are made here: the daemon's umask is 077, and a
        // directory the agent user can't walk would hide everything under it.
        let parent = make_dirs(root, parent_rel)?;
        let target = parent.join(&name);
        if kind.is_dir() {
            if !std::fs::symlink_metadata(&target).is_ok_and(|m| m.is_dir()) {
                remove_any(&target);
            }
        } else {
            // Whatever is there (file, link, directory) is replaced, and never followed.
            remove_any(&target);
        }
        if kind.is_hard_link() {
            let link = entry
                .link_name()
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("{}: hard link without a target", rel.display()))?;
            let Some(link_rel) = clean(&link) else {
                return Err(format!("{}: hard link leaves the image", rel.display()));
            };
            let src = resolve_in_root(root, &link_rel, false)?;
            std::fs::hard_link(&src, &target).map_err(|e| format!("{}: {e}", rel.display()))?;
            continue;
        }
        entry
            .unpack(&target)
            .map_err(|e| format!("{}: {e}", rel.display()))?;
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    enum E<'a> {
        File(&'a str, &'a str),
        Dir(&'a str),
        Link(&'a str, &'a str),
        Hard(&'a str, &'a str),
    }

    fn layer(entries: &[E<'_>]) -> Vec<u8> {
        let mut b = tar::Builder::new(Vec::new());
        for e in entries {
            let mut h = tar::Header::new_gnu();
            h.set_size(0);
            match e {
                E::File(path, c) => {
                    h.set_size(c.len() as u64);
                    h.set_mode(0o644);
                    h.set_entry_type(tar::EntryType::Regular);
                    h.set_cksum();
                    b.append_data(&mut h, path, c.as_bytes()).unwrap();
                }
                E::Dir(path) => {
                    h.set_mode(0o755);
                    h.set_entry_type(tar::EntryType::Directory);
                    h.set_cksum();
                    b.append_data(&mut h, path, &[][..]).unwrap();
                }
                E::Link(path, target) => {
                    h.set_mode(0o777);
                    h.set_entry_type(tar::EntryType::Symlink);
                    b.append_link(&mut h, path, target).unwrap();
                }
                E::Hard(path, target) => {
                    h.set_mode(0o644);
                    h.set_entry_type(tar::EntryType::Link);
                    b.append_link(&mut h, path, target).unwrap();
                }
            }
        }
        b.into_inner().unwrap()
    }

    fn limits() -> Limits {
        Limits {
            max_bytes: 1 << 20,
            max_entries: 1000,
            owners: false,
        }
    }

    /// Unpacks `layers` into a fresh root next to a "host" directory with a sentinel file.
    fn apply(layers: &[Vec<u8>]) -> (tempfile::TempDir, PathBuf, PathBuf, Result<(), String>) {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let host = tmp.path().join("host");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(host.join("etc")).unwrap();
        std::fs::write(host.join("etc/passwd"), "host").unwrap();
        let mut count = Count::default();
        let mut r = Ok(());
        for (i, l) in layers.iter().enumerate() {
            let f = tmp.path().join(format!("l{i}"));
            std::fs::write(&f, l).unwrap();
            r = unpack_layer(&f, PLAIN[0], &root, &mut count, &limits());
            if r.is_err() {
                break;
            }
        }
        (tmp, root, host, r)
    }

    #[test]
    fn layers_apply_in_order_with_whiteouts() {
        let (_t, root, _h, r) = apply(&[
            layer(&[
                E::Dir("etc"),
                E::File("etc/a", "1"),
                E::File("etc/b", "2"),
                E::Dir("opt"),
                E::File("opt/x", "x"),
            ]),
            layer(&[
                E::File("etc/.wh.a", ""),
                E::File("opt/.wh..wh..opq", ""),
                E::File("opt/y", "y"),
                E::File("etc/b", "3"),
            ]),
        ]);
        r.unwrap();
        assert!(!root.join("etc/a").exists(), "whiteout removed a");
        assert_eq!(std::fs::read_to_string(root.join("etc/b")).unwrap(), "3");
        assert!(!root.join("opt/x").exists(), "opaque dir emptied");
        assert_eq!(std::fs::read_to_string(root.join("opt/y")).unwrap(), "y");
    }

    #[test]
    fn symlinks_never_reach_outside_the_root() {
        // Each attack: a link to the host, then an entry that writes or deletes through it.
        for (name, l2) in [
            ("opaque", vec![E::File("x/.wh..wh..opq", "")]),
            ("whiteout", vec![E::File("x/.wh.passwd", "")]),
            ("file through link", vec![E::File("x/passwd", "pwned")]),
            ("dir through link", vec![E::Dir("x/newdir")]),
            ("implicit parent", vec![E::File("x/deep/f", "pwned")]),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let host_etc = tmp.path().join("host").join("etc");
            let abs = host_etc.to_string_lossy().into_owned();
            let (_t, root, host, r) = apply(&[layer(&[E::Link("x", &abs)]), layer(&l2)]);
            let _ = r;
            // The link is resolved inside the root: /<abs path> under root, never the host.
            assert_eq!(
                std::fs::read_to_string(host.join("etc/passwd")).unwrap(),
                "host",
                "{name}"
            );
            assert!(!host.join("etc/newdir").exists(), "{name}");
            assert!(!host.join("etc/deep").exists(), "{name}");
            drop(root);
        }
        // Relative links climbing out stop at the root.
        let (_t, root, host, r) = apply(&[
            layer(&[E::Link("up", "../../../../..")]),
            layer(&[E::File("up/host/etc/passwd", "pwned")]),
        ]);
        r.unwrap();
        assert_eq!(
            std::fs::read_to_string(host.join("etc/passwd")).unwrap(),
            "host"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("host/etc/passwd")).unwrap(),
            "pwned"
        );
    }

    #[test]
    fn whiteout_names_are_validated() {
        let (_t, _root, _h, r) = apply(&[layer(&[E::Dir("a"), E::File("a/.wh...", "")])]);
        assert!(r.is_err());
    }

    #[test]
    fn in_root_links_resolve_like_merged_usr() {
        let (_t, root, _h, r) = apply(&[
            layer(&[E::Dir("usr"), E::Dir("usr/lib"), E::Link("lib", "/usr/lib")]),
            layer(&[E::File("lib/libx.so", "x")]),
        ]);
        r.unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join("usr/lib/libx.so")).unwrap(),
            "x"
        );
        assert!(
            std::fs::symlink_metadata(root.join("lib"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    #[test]
    fn hard_links_are_recreated_by_later_layers() {
        let (_t, root, _h, r) = apply(&[
            layer(&[
                E::Dir("bin"),
                E::File("bin/perl5", "v1"),
                E::Hard("bin/perl", "bin/perl5"),
            ]),
            layer(&[E::File("bin/perl5", "v2"), E::Hard("bin/perl", "bin/perl5")]),
        ]);
        r.unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join("bin/perl")).unwrap(),
            "v2"
        );
    }

    #[cfg(unix)]
    #[test]
    fn implicit_parents_are_walkable_under_a_strict_umask() {
        use std::os::unix::fs::PermissionsExt;
        let (_t, root, _h, r) = apply(&[layer(&[E::File("usr/local/lib/x", "x")])]);
        r.unwrap();
        for d in ["usr", "usr/local", "usr/local/lib"] {
            let mode = std::fs::metadata(root.join(d))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o755, "{d}");
        }
    }

    #[test]
    fn paths_cannot_leave_the_root_and_size_is_bounded() {
        assert_eq!(clean(Path::new("/a/./b")), Some(PathBuf::from("a/b")));
        assert_eq!(clean(Path::new("a/../../etc")), None);
        let big = "z".repeat(4096);
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        std::fs::create_dir_all(&root).unwrap();
        let l = tmp.path().join("l");
        std::fs::write(&l, layer(&[E::File("big", &big)])).unwrap();
        let mut c = Count::default();
        let small = Limits {
            max_bytes: 1024,
            ..limits()
        };
        assert!(unpack_layer(&l, PLAIN[0], &root, &mut c, &small).is_err());
        let few = Limits {
            max_entries: 1,
            ..limits()
        };
        let l2 = tmp.path().join("l2");
        std::fs::write(&l2, layer(&[E::Dir("a"), E::Dir("b")])).unwrap();
        let mut c = Count::default();
        assert!(unpack_layer(&l2, PLAIN[0], &root, &mut c, &few).is_err());
    }

    #[tokio::test]
    async fn registries_outside_the_allowlist_are_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let s = ImageStore::new(tmp.path().to_path_buf(), ImagePolicy::default(), false);
        let e = s.ensure("169.254.169.254/latest:x").await.unwrap_err();
        assert!(matches!(e, ImageError::Registry(..)), "{e}");
    }

    #[tokio::test]
    async fn oversized_downloads_stop_at_the_declared_size() {
        use tokio::io::AsyncWriteExt;
        let mut w = Capped {
            inner: Vec::new(),
            left: 4,
        };
        w.write_all(b"1234").await.unwrap();
        assert!(w.write_all(b"5").await.is_err());
    }
}
