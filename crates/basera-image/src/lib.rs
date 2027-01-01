//! OCI images as sandbox root filesystems. An image is pulled once per node, its layers fetched
//! in parallel and checked against their digests, unpacked in order with whiteouts applied, and
//! cached read-only under `<dir>/<manifest digest>/rootfs`. Sandboxes share that tree and write
//! to their own overlay, so the cache is never modified after it is published.
//!
//! Images are untrusted input to a root process. Every path an image names is resolved inside the
//! image root (symlinks are followed but can't leave it, as with `openat2(RESOLVE_IN_ROOT)`),
//! downloads stop at the size the manifest declared, and the unpacked size and entry count are
//! bounded.

mod guard;

pub use guard::public as public_address;

use basera_core::ImagePullPolicy;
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
    #[error("image {0} is private: credentials for its registry are needed")]
    Unauthorized(String),
    #[error(
        "registry {0} is not allowed: it is not listed, and `*` admits only registries at public addresses"
    )]
    NotPublic(String),
    #[error("image {0} is not present on this node and imagePullPolicy is Never")]
    NotPresent(String),
    #[error(
        "image {0} is private and imagePullPolicy is Never: only its registry can prove access to it"
    )]
    NeverPrivate(String),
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

/// A username and password (or token) for one registry.
#[derive(Clone, PartialEq, Eq, serde::Deserialize)]
pub struct Credential {
    pub username: String,
    pub password: String,
}

impl Credential {
    pub fn new(username: &str, password: &str) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
        }
    }

    fn auth(&self) -> RegistryAuth {
        RegistryAuth::Basic(self.username.clone(), self.password.clone())
    }
}

impl std::fmt::Debug for Credential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credential")
            .field("username", &self.username)
            .finish_non_exhaustive()
    }
}

/// Registry credentials from a Docker `config.json` (`auths`), keyed by registry as written in
/// image references (Docker Hub's legacy URL becomes `docker.io`). Entries with no credentials,
/// such as ones that defer to a credential helper, are skipped.
pub fn parse_docker_config(json: &str) -> Result<HashMap<String, Credential>, String> {
    use base64::Engine as _;
    #[derive(serde::Deserialize)]
    struct Config {
        #[serde(default)]
        auths: HashMap<String, Entry>,
    }
    #[derive(serde::Deserialize)]
    struct Entry {
        auth: Option<String>,
        username: Option<String>,
        password: Option<String>,
    }
    let cfg: Config = serde_json::from_str(json).map_err(|e| e.to_string())?;
    let mut out = HashMap::new();
    for (host, e) in cfg.auths {
        let cred = match (e.username, e.password, e.auth) {
            (Some(u), Some(p), _) => Credential::new(&u, &p),
            (_, _, Some(a)) => {
                let raw = base64::engine::general_purpose::STANDARD
                    .decode(a.trim())
                    .map_err(|e| format!("{host}: auth is not base64: {e}"))?;
                let raw = String::from_utf8(raw).map_err(|e| format!("{host}: {e}"))?;
                let (u, p) = raw
                    .split_once(':')
                    .ok_or_else(|| format!("{host}: auth is not user:password"))?;
                Credential::new(u, p)
            }
            _ => continue,
        };
        out.insert(registry_key(&host), cred);
    }
    Ok(out)
}

/// The registry an image reference names, as the allowlist and credentials key it.
pub fn registry_of(reference: &str) -> Result<String, ImageError> {
    let r: Reference = reference.parse().map_err(|e: oci_client::ParseError| {
        ImageError::Reference(reference.into(), e.to_string())
    })?;
    Ok(r.registry().to_owned())
}

fn registry_key(host: &str) -> String {
    let h = host
        .trim_start_matches("https://")
        .trim_start_matches("http://");
    let h = h.split('/').next().unwrap_or(h);
    match h {
        "index.docker.io" | "registry-1.docker.io" => "docker.io".into(),
        _ => h.to_owned(),
    }
}

/// A registry as written in a reference, split into host and port (443 when none is given).
fn split_host_port(registry: &str) -> (&str, u16) {
    if let Some(rest) = registry.strip_prefix('[') {
        // [v6]:port or [v6]
        let (h, tail) = rest.split_once(']').unwrap_or((rest, ""));
        let port = tail
            .strip_prefix(':')
            .and_then(|p| p.parse().ok())
            .unwrap_or(443);
        return (h, port);
    }
    match registry.rsplit_once(':') {
        Some((h, p)) if !h.contains(':') => (h, p.parse().unwrap_or(443)),
        _ => (registry, 443),
    }
}

/// Limits and policy for pulls.
#[derive(Debug, Clone)]
pub struct ImagePolicy {
    /// Registries images may come from, as written in references (`docker.io`, `ghcr.io`).
    /// `*` also admits any other registry, reached only at public addresses.
    pub registries: Vec<String>,
    /// Bound on the compressed and the unpacked size.
    pub max_bytes: u64,
    /// Bound on files, directories and links in one image.
    pub max_entries: u64,
    /// Bound on a whole pull, so a slow registry can't hold a start forever.
    pub timeout: Duration,
    /// The platform's own credentials per registry, used when a pull brings none.
    pub credentials: HashMap<String, Credential>,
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
            credentials: HashMap::new(),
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
    /// For registries admitted only by `*`: the proxy that keeps them to public addresses, and
    /// the anonymous client that uses it.
    guard: tokio::sync::OnceCell<String>,
    public_client: tokio::sync::OnceCell<Client>,
}

/// How a registry is reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Route {
    /// Listed by the operator: directly.
    Listed,
    /// Admitted by `*`: through the guard.
    Public,
}

impl std::fmt::Debug for ImageStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImageStore")
            .field("dir", &self.dir)
            .finish()
    }
}

/// Bound on asking a registry what a cached tag names now, so one that doesn't answer fails a
/// start in seconds rather than at the pull timeout.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(10);

/// The file in an image's directory that records when a sandbox last used it.
const LAST_USED: &str = "last_used";

/// What an eviction removed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Evicted {
    pub images: usize,
    pub bytes: u64,
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

/// Bytes of the regular files under `dir`, not following links.
pub fn tree_bytes(dir: &std::path::Path) -> u64 {
    let mut total = 0;
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        let Ok(entries) = std::fs::read_dir(&d) else {
            continue;
        };
        for e in entries.flatten() {
            match e.file_type() {
                Ok(t) if t.is_dir() => todo.push(e.path()),
                Ok(t) if t.is_file() => total += e.metadata().map(|m| m.len()).unwrap_or(0),
                _ => {}
            }
        }
    }
    total
}

/// Removes `dir` even where an image left directories without write permission.
pub fn remove_tree(dir: &std::path::Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        #[cfg(unix)]
        Err(_) => {
            use std::os::unix::fs::PermissionsExt;
            let mut todo = vec![dir.to_path_buf()];
            while let Some(d) = todo.pop() {
                if let Ok(m) = std::fs::symlink_metadata(&d)
                    && m.is_dir()
                {
                    let _ = std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o700));
                    if let Ok(entries) = std::fs::read_dir(&d) {
                        todo.extend(entries.flatten().map(|e| e.path()));
                    }
                }
            }
            std::fs::remove_dir_all(dir)
        }
        #[cfg(not(unix))]
        Err(e) => Err(e),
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

fn new_client() -> Client {
    client_via(None)
}

/// A client whose every connection goes through `proxy`, if one is given.
fn client_via(proxy: Option<&str>) -> Client {
    Client::new(ClientConfig {
        // The daemon's own OS and architecture: the image runs on this host.
        platform_resolver: Some(Box::new(current_platform_resolver)),
        https_proxy: proxy.map(str::to_owned),
        // The guard refuses plain HTTP, so a redirect to http:// can't go around it.
        http_proxy: proxy.map(str::to_owned),
        ..Default::default()
    })
}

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
        // ring has no post-quantum key exchange yet; moving providers is a change of its own.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = new_client();
        Self {
            dir,
            client,
            policy,
            preserve_owners,
            unpacking: Mutex::default(),
            guard: tokio::sync::OnceCell::new(),
            public_client: tokio::sync::OnceCell::new(),
        }
    }

    /// How `registry` may be reached, if at all: listed, or admitted by `*`. Its addresses are
    /// checked when a pull needs the network, so a cached image still starts offline.
    fn route(&self, registry: &str) -> Result<Route, ImageError> {
        if self.policy.registries.iter().any(|a| a == registry) {
            return Ok(Route::Listed);
        }
        if !self.policy.registries.iter().any(|a| a == "*") {
            return Err(ImageError::Registry(
                registry.into(),
                self.policy.registries.join(", "),
            ));
        }
        Ok(Route::Public)
    }

    /// A client for `registry` by `route`: the shared anonymous one, or (`own`) a new one, whose
    /// token cache no other caller shares. One admitted by `*` must resolve only to public
    /// addresses, and its connections go through the guard, which checks each one again.
    async fn client(&self, registry: &str, route: Route, own: bool) -> Result<Client, ImageError> {
        match (route, own) {
            (Route::Listed, false) => Ok(self.client.clone()),
            (Route::Listed, true) => Ok(new_client()),
            (Route::Public, own) => {
                let (host, port) = split_host_port(registry);
                match guard::resolves_public(host, port).await {
                    Ok(true) => {}
                    Ok(false) => return Err(ImageError::NotPublic(registry.into())),
                    Err(e) => return Err(ImageError::Pull(registry.into(), e.to_string())),
                }
                let url = self
                    .guard
                    .get_or_try_init(|| async { guard::Guard::start().await.map(|g| g.url) })
                    .await
                    .map_err(ImageError::Io)?;
                if own {
                    return Ok(client_via(Some(url)));
                }
                Ok(self
                    .public_client
                    .get_or_init(|| async { client_via(Some(url)) })
                    .await
                    .clone())
            }
        }
    }

    fn ref_file(&self, reference: &str) -> PathBuf {
        let h = Sha256::digest(reference.as_bytes());
        self.dir.join("refs").join(hex::encode(h))
    }

    /// Marks a reference pulled with credentials: the cache serves it only to a caller who can
    /// still pull it.
    fn private_marker(&self, reference: &str) -> PathBuf {
        self.ref_file(reference).with_extension("private")
    }

    /// The image's root filesystem, from this node's cache or the registry as `pull_policy` says. A
    /// cached image that took credentials is served only to a caller who can still pull it.
    /// `credential` is the caller's for the image's registry; without one the platform's own
    /// for that registry, if any, is used.
    pub async fn ensure(
        &self,
        reference: &str,
        credential: Option<&Credential>,
        pull_policy: ImagePullPolicy,
    ) -> Result<Image, ImageError> {
        let r: Reference = reference.parse().map_err(|e: oci_client::ParseError| {
            ImageError::Reference(reference.into(), e.to_string())
        })?;
        let route = self.route(r.registry())?;
        let credential = credential.or_else(|| self.policy.credentials.get(r.registry()));
        tokio::time::timeout(self.policy.timeout, async {
            let Some(img) = self.cached(reference) else {
                if pull_policy == ImagePullPolicy::Never {
                    return Err(ImageError::NotPresent(reference.into()));
                }
                return self.pull(reference, &r, credential, route).await;
            };
            let private = self.private_marker(reference).exists();
            let ask = match pull_policy {
                ImagePullPolicy::Never if private => {
                    return Err(ImageError::NeverPrivate(reference.into()));
                }
                ImagePullPolicy::Never => false,
                ImagePullPolicy::IfNotPresent => private,
                ImagePullPolicy::Always => private || r.digest().is_none(),
            };
            if !ask {
                return Ok(img);
            }
            // Proven access, not a warm cache, is what serves a private image.
            if private && credential.is_none() {
                return Err(ImageError::Unauthorized(reference.into()));
            }
            if self.resolve(&r, credential, route).await? == img.digest {
                return Ok(img);
            }
            self.pull(reference, &r, credential, route).await
        })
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
        if !img.rootfs.is_dir() {
            return None;
        }
        complete(&img.rootfs);
        let _ = std::fs::write(root.join(LAST_USED), now_secs().to_string());
        Some(img)
    }

    /// The digest `reference` resolved to when this node pulled it.
    pub fn digest_of(&self, reference: &str) -> Option<String> {
        std::fs::read_to_string(self.ref_file(reference))
            .ok()
            .map(|d| d.trim().to_owned())
    }

    /// Removes least recently used images until the cache holds at most `max_bytes`, never one
    /// in `keep` (digests) or used within `grace`, and drops references to what it removed.
    /// With `dry_run`, reports what it would remove and removes nothing.
    pub fn evict(
        &self,
        max_bytes: u64,
        keep: &std::collections::HashSet<String>,
        grace: Duration,
        dry_run: bool,
    ) -> std::io::Result<Evicted> {
        let mut images = Vec::new();
        let mut total = 0u64;
        let entries = match std::fs::read_dir(&self.dir) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Evicted::default()),
            Err(e) => return Err(e),
        };
        for e in entries {
            let path = e?.path();
            let Ok(meta) = std::fs::read(path.join("image.json")) else {
                continue;
            };
            let Ok(img) = serde_json::from_slice::<Image>(&meta) else {
                continue;
            };
            let bytes = tree_bytes(&path);
            total += bytes;
            let used = std::fs::read_to_string(path.join(LAST_USED))
                .ok()
                .and_then(|s| s.trim().parse::<u64>().ok())
                .unwrap_or(0);
            images.push((used, bytes, img.digest, path));
        }
        images.sort_by_key(|(used, ..)| *used);
        let fresh = now_secs().saturating_sub(grace.as_secs());
        let mut out = Evicted::default();
        let mut gone = std::collections::HashSet::new();
        for (used, bytes, digest, path) in images {
            if total <= max_bytes {
                break;
            }
            if keep.contains(&digest) || used > fresh {
                continue;
            }
            if dry_run {
                total = total.saturating_sub(bytes);
                out.images += 1;
                out.bytes += bytes;
                continue;
            }
            // Out of the cache first, so a lookup never finds half a tree.
            let doomed = self
                .dir
                .join(format!(".evict-{}", digest.replace(':', "-")));
            std::fs::rename(&path, &doomed)?;
            remove_tree(&doomed)?;
            total = total.saturating_sub(bytes);
            out.images += 1;
            out.bytes += bytes;
            gone.insert(digest);
        }
        if !gone.is_empty()
            && let Ok(refs) = std::fs::read_dir(self.dir.join("refs"))
        {
            for r in refs.flatten() {
                let target = std::fs::read_to_string(r.path()).unwrap_or_default();
                if gone.contains(target.trim()) {
                    let _ = std::fs::remove_file(r.path());
                }
            }
        }
        Ok(out)
    }

    /// The digest a pull of `r` would get now: the platform's manifest, as `pull` records it.
    async fn resolve(
        &self,
        r: &Reference,
        credential: Option<&Credential>,
        route: Route,
    ) -> Result<String, ImageError> {
        let (client, auth) = match credential {
            Some(c) => (self.client(r.registry(), route, true).await?, c.auth()),
            None => (
                self.client(r.registry(), route, false).await?,
                RegistryAuth::Anonymous,
            ),
        };
        let (_, digest) =
            tokio::time::timeout(RESOLVE_TIMEOUT, client.pull_image_manifest(r, &auth))
                .await
                .map_err(|_| {
                    ImageError::Pull(r.whole(), format!("no answer in {RESOLVE_TIMEOUT:?}"))
                })?
                .map_err(|e| ImageError::Pull(r.whole(), e.to_string()))?;
        Ok(digest)
    }

    async fn pull(
        &self,
        reference: &str,
        r: &Reference,
        credential: Option<&Credential>,
        route: Route,
    ) -> Result<Image, ImageError> {
        // A client caches the registry's tokens: credentialed pulls get one of their own, so
        // no other caller ever rides on their access.
        let (client, auth) = match credential {
            Some(c) => (self.client(r.registry(), route, true).await?, c.auth()),
            None => (
                self.client(r.registry(), route, false).await?,
                RegistryAuth::Anonymous,
            ),
        };
        let (manifest, digest, config) = client
            .pull_manifest_and_config(r, &auth)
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
            self.unpack_once(
                &client,
                reference,
                r,
                &manifest.layers,
                &digest,
                &key,
                &config,
            )
            .await
        };
        if let Ok(mut m) = self.unpacking.lock()
            && m.get(&key).is_some_and(|l| Arc::strong_count(l) <= 2)
        {
            m.remove(&key);
        }
        let img = img?;
        std::fs::create_dir_all(self.dir.join("refs"))?;
        if credential.is_some() {
            std::fs::write(self.private_marker(reference), "")?;
        } else {
            let _ = std::fs::remove_file(self.private_marker(reference));
        }
        std::fs::write(self.ref_file(reference), &img.digest)?;
        Ok(img)
    }

    #[allow(clippy::too_many_arguments)]
    async fn unpack_once(
        &self,
        client: &Client,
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
            self.fetch(client, r, layer, path)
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
        complete(&unpack_into);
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
        client: &Client,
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
        client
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

/// What a sandbox's /etc/hosts says when its image brings none: images leave the file to the
/// runtime (Docker writes one), and without it `localhost` doesn't resolve.
const ETC_HOSTS: &str = "127.0.0.1\tlocalhost\n::1\tlocalhost ip6-localhost ip6-loopback\n";

/// What a runtime gives an image's tree and images leave out: `/etc/hosts`, and an entry for
/// the agent user.
fn complete(rootfs: &Path) {
    add_etc_hosts(rootfs);
    add_agent_user(rootfs);
}

/// The image's `/etc`, made if missing; `None` when it is a link or can't be made.
fn real_etc(rootfs: &Path) -> Option<PathBuf> {
    let etc = rootfs.join("etc");
    match std::fs::symlink_metadata(&etc) {
        Ok(m) if m.is_dir() => Some(etc),
        Ok(_) => None,
        Err(_) => std::fs::create_dir_all(&etc).ok().map(|()| etc),
    }
}

/// Adds the agent user (`SANDBOX_UID`, home `/workspace`) to `/etc/passwd` and its group to
/// `/etc/group` where the image names no such id, so `whoami` and getpwuid(3) work, and a
/// locked `/etc/shadow` line for it, so PAM (`su agent`) finds the account. A file that is a
/// link is left alone; a missing passwd or group is made with root and the agent.
fn add_agent_user(rootfs: &Path) {
    let Some(etc) = real_etc(rootfs) else { return };
    let id = basera_policy::wire::SANDBOX_UID;
    let entries = [
        (
            "passwd",
            format!("agent:x:{id}:{id}:agent:/workspace:/bin/sh\n"),
            "root:x:0:0:root:/root:/bin/sh\n",
        ),
        ("group", format!("agent:x:{id}:\n"), "root:x:0:\n"),
    ];
    for (file, line, root) in entries {
        let path = etc.join(file);
        let existing = match std::fs::symlink_metadata(&path) {
            Ok(m) if m.is_file() => std::fs::read_to_string(&path).unwrap_or_default(),
            Ok(_) => continue,
            Err(_) => {
                if let Ok(mut f) = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&path)
                {
                    let _ = std::io::Write::write_all(&mut f, format!("{root}{line}").as_bytes());
                    let _ = set_mode(&path, 0o644);
                }
                continue;
            }
        };
        let owner = existing
            .lines()
            .find(|l| l.split(':').nth(2) == Some(id.to_string().as_str()))
            .and_then(|l| l.split(':').next());
        match owner {
            None => append_line(&path, &existing, &line),
            Some("agent") => {}
            Some(_) => continue,
        }
        if file == "passwd" {
            let shadow = etc.join("shadow");
            if let Ok(m) = std::fs::symlink_metadata(&shadow)
                && m.is_file()
            {
                let existing = std::fs::read_to_string(&shadow).unwrap_or_default();
                if !existing.lines().any(|l| l.starts_with("agent:")) {
                    append_line(&shadow, &existing, "agent:!:::::::\n");
                }
            }
        }
    }
}

/// Appends `line` to a file that holds `existing`, ending its last line first.
fn append_line(path: &Path, existing: &str, line: &str) {
    if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(path) {
        let sep = if existing.is_empty() || existing.ends_with('\n') {
            ""
        } else {
            "\n"
        };
        let _ = std::io::Write::write_all(&mut f, format!("{sep}{line}").as_bytes());
    }
}

/// Gives an unpacked image an `/etc/hosts` that maps `localhost`. Images ship none or an empty
/// one, since Docker writes its own; an author's entries are kept. A linked `/etc` or a linked
/// `/etc/hosts` is left alone.
fn add_etc_hosts(rootfs: &Path) {
    let etc = rootfs.join("etc");
    match std::fs::symlink_metadata(&etc) {
        Ok(m) if m.is_dir() => {}
        Ok(_) => return,
        Err(_) => {
            if std::fs::create_dir(&etc).is_err() {
                return;
            }
        }
    }
    let hosts = etc.join("hosts");
    let own = match std::fs::symlink_metadata(&hosts) {
        Err(_) => String::new(),
        Ok(m) if m.is_file() => match std::fs::read_to_string(&hosts) {
            Ok(own) if !maps_localhost(&own) => own,
            _ => return,
        },
        Ok(_) => return,
    };
    let sep = if own.is_empty() || own.ends_with('\n') {
        ""
    } else {
        "\n"
    };
    // Replaced, not edited in place: the file may be a hard link shared with another tree, and
    // a running sandbox reading it sees the old file or the new one, never half of either.
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    // Unique per call: two agents may start on the same cached image at once.
    let tmp = etc.join(format!(".hosts.{}.{n}.tmp", std::process::id()));
    let written = std::fs::write(&tmp, format!("{ETC_HOSTS}{own}{sep}"))
        .and_then(|()| set_mode(&tmp, 0o644))
        .and_then(|()| std::fs::rename(&tmp, &hosts));
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
}

/// Whether a hosts file names `localhost` on any line, comments aside.
fn maps_localhost(hosts: &str) -> bool {
    hosts.lines().any(|l| {
        let l = l.split('#').next().unwrap_or_default();
        l.split_whitespace().skip(1).any(|n| n == "localhost")
    })
}

#[cfg(all(test, unix))]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    /// A cached image of `bytes` bytes, last used `ago` before now, named by `reference`.
    fn cached_image(store: &ImageStore, reference: &str, digest: &str, bytes: usize, ago: u64) {
        let root = store.dir.join(digest.replace(':', "-"));
        let rootfs = root.join("rootfs");
        std::fs::create_dir_all(rootfs.join("usr")).unwrap();
        std::fs::write(rootfs.join("usr/blob"), vec![0u8; bytes]).unwrap();
        let img = Image {
            digest: digest.into(),
            rootfs,
            env: vec![],
        };
        std::fs::write(root.join("image.json"), serde_json::to_vec(&img).unwrap()).unwrap();
        std::fs::write(root.join(LAST_USED), (now_secs() - ago).to_string()).unwrap();
        std::fs::create_dir_all(store.dir.join("refs")).unwrap();
        std::fs::write(store.ref_file(reference), digest).unwrap();
    }

    /// Images leave /etc/hosts to the runtime, as Docker writes one; without it `localhost`
    /// doesn't resolve in the sandbox.
    #[test]
    fn an_image_without_etc_hosts_gets_localhost() {
        let dir = tempfile::tempdir().unwrap();
        let store = ImageStore::new(dir.path().to_path_buf(), ImagePolicy::default(), false);
        cached_image(&store, "docker.io/library/bare:1", "sha256:aa", 10, 0);
        let img = store.cached("docker.io/library/bare:1").unwrap();
        let hosts = std::fs::read_to_string(img.rootfs.join("etc/hosts")).unwrap();
        assert!(
            hosts.contains("127.0.0.1\tlocalhost") && hosts.contains("::1\tlocalhost"),
            "{hosts}"
        );

        // An image's own entries are kept, with localhost added.
        let own = dir.path().join("own");
        std::fs::create_dir_all(own.join("etc")).unwrap();
        std::fs::write(own.join("etc/hosts"), "10.0.0.1 db").unwrap();
        add_etc_hosts(&own);
        let hosts = std::fs::read_to_string(own.join("etc/hosts")).unwrap();
        assert_eq!(hosts, format!("{ETC_HOSTS}10.0.0.1 db\n"));
        // And a file that maps localhost already is left alone, also on later uses.
        add_etc_hosts(&own);
        assert_eq!(
            std::fs::read_to_string(own.join("etc/hosts")).unwrap(),
            hosts
        );
        let mapped = dir.path().join("mapped");
        std::fs::create_dir_all(mapped.join("etc")).unwrap();
        std::fs::write(
            mapped.join("etc/hosts"),
            "127.0.0.1 localhost.localdomain localhost\n",
        )
        .unwrap();
        add_etc_hosts(&mapped);
        assert_eq!(
            std::fs::read_to_string(mapped.join("etc/hosts")).unwrap(),
            "127.0.0.1 localhost.localdomain localhost\n"
        );
    }

    /// Docker images ship an empty /etc/hosts for the runtime to fill, and a tree already
    /// cached with it is fixed on its next use.
    #[test]
    fn an_empty_etc_hosts_gets_localhost_also_in_a_cached_image() {
        let dir = tempfile::tempdir().unwrap();
        let store = ImageStore::new(dir.path().to_path_buf(), ImagePolicy::default(), false);
        cached_image(&store, "docker.io/library/dev:1", "sha256:dd", 10, 0);
        let rootfs = dir.path().join("sha256-dd").join("rootfs");
        std::fs::create_dir_all(rootfs.join("etc")).unwrap();
        std::fs::write(rootfs.join("etc/hosts"), "").unwrap();
        // A hard link in another tree must keep its content.
        let other = dir.path().join("other-hosts");
        std::fs::hard_link(rootfs.join("etc/hosts"), &other).unwrap();
        let img = store.cached("docker.io/library/dev:1").unwrap();
        assert_eq!(
            std::fs::read_to_string(img.rootfs.join("etc/hosts")).unwrap(),
            ETC_HOSTS
        );
        assert_eq!(
            std::fs::read_to_string(&other).unwrap(),
            "",
            "the other link is untouched"
        );
        assert!(
            std::fs::read_dir(img.rootfs.join("etc"))
                .unwrap()
                .all(|e| !e.unwrap().file_name().to_string_lossy().ends_with(".tmp")),
            "no temporary file left"
        );
    }

    #[test]
    fn localhost_is_found_only_as_a_name() {
        assert!(maps_localhost("127.0.0.1\tlocalhost\n"));
        assert!(maps_localhost("::1 ip6-localhost localhost # loopback\n"));
        assert!(!maps_localhost(""));
        assert!(!maps_localhost("# 127.0.0.1 localhost\n"));
        assert!(
            !maps_localhost("localhost 127.0.0.1\n"),
            "a name is never first"
        );
        assert!(!maps_localhost("127.0.0.1 ip6-localhost\n"));
    }

    /// Agents run as uid 1000, which images rarely name: without an entry `whoami` fails and
    /// Python's getpass.getuser() raises.
    #[test]
    fn an_image_without_the_agent_user_gets_one() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("etc")).unwrap();
        std::fs::write(root.join("etc/passwd"), "root:x:0:0:root:/root:/bin/bash\n").unwrap();
        std::fs::write(root.join("etc/group"), "root:x:0:").unwrap();
        std::fs::write(root.join("etc/shadow"), "root:*:20000:0:99999:7:::\n").unwrap();
        add_agent_user(root);
        add_agent_user(root);
        let passwd = std::fs::read_to_string(root.join("etc/passwd")).unwrap();
        assert_eq!(
            passwd,
            "root:x:0:0:root:/root:/bin/bash\nagent:x:1000:1000:agent:/workspace:/bin/sh\n"
        );
        let group = std::fs::read_to_string(root.join("etc/group")).unwrap();
        assert_eq!(
            group, "root:x:0:\nagent:x:1000:\n",
            "a missing last newline is added first"
        );
        // `x` sends PAM to the shadow file; without a line there `su agent` fails as root.
        let shadow = std::fs::read_to_string(root.join("etc/shadow")).unwrap();
        assert_eq!(shadow, "root:*:20000:0:99999:7:::\nagent:!:::::::\n");
    }

    #[test]
    fn an_image_completed_before_shadow_lines_gets_one() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("etc")).unwrap();
        let passwd =
            "root:x:0:0:root:/root:/bin/bash\nagent:x:1000:1000:agent:/workspace:/bin/sh\n";
        std::fs::write(root.join("etc/passwd"), passwd).unwrap();
        std::fs::write(root.join("etc/shadow"), "root:*:20000:0:99999:7:::\n").unwrap();
        add_agent_user(root);
        assert_eq!(
            std::fs::read_to_string(root.join("etc/passwd")).unwrap(),
            passwd
        );
        assert_eq!(
            std::fs::read_to_string(root.join("etc/shadow")).unwrap(),
            "root:*:20000:0:99999:7:::\nagent:!:::::::\n"
        );
    }

    #[test]
    fn an_image_that_names_uid_1000_keeps_its_user() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("etc")).unwrap();
        let passwd = "node:x:1000:1000::/home/node:/bin/sh\n";
        std::fs::write(root.join("etc/passwd"), passwd).unwrap();
        std::fs::write(root.join("etc/group"), "node:x:1000:\n").unwrap();
        std::fs::write(root.join("etc/shadow"), "node:!:20000::::::\n").unwrap();
        add_agent_user(root);
        assert_eq!(
            std::fs::read_to_string(root.join("etc/shadow")).unwrap(),
            "node:!:20000::::::\n"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("etc/passwd")).unwrap(),
            passwd
        );
        assert_eq!(
            std::fs::read_to_string(root.join("etc/group")).unwrap(),
            "node:x:1000:\n"
        );
    }

    #[test]
    fn the_agent_user_is_never_written_through_a_link_and_made_where_there_is_none() {
        let dir = tempfile::tempdir().unwrap();
        let outside = dir.path().join("outside");
        std::fs::write(&outside, "root:x:0:0::/:/bin/sh\n").unwrap();
        let linked = dir.path().join("a");
        std::fs::create_dir_all(linked.join("etc")).unwrap();
        std::os::unix::fs::symlink(&outside, linked.join("etc/passwd")).unwrap();
        add_agent_user(&linked);
        assert_eq!(
            std::fs::read_to_string(&outside).unwrap(),
            "root:x:0:0::/:/bin/sh\n"
        );
        let bare = dir.path().join("b");
        add_agent_user(&bare);
        let passwd = std::fs::read_to_string(bare.join("etc/passwd")).unwrap();
        assert!(
            passwd.starts_with("root:x:0:0:") && passwd.contains("agent:x:1000:"),
            "{passwd}"
        );
    }

    /// The tree is the image author's: links in it are never followed out of it.
    #[test]
    fn etc_hosts_is_never_written_through_a_link() {
        let dir = tempfile::tempdir().unwrap();
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        let linked_etc = dir.path().join("a");
        std::fs::create_dir_all(&linked_etc).unwrap();
        std::os::unix::fs::symlink(&outside, linked_etc.join("etc")).unwrap();
        add_etc_hosts(&linked_etc);
        let linked_file = dir.path().join("b");
        std::fs::create_dir_all(linked_file.join("etc")).unwrap();
        std::os::unix::fs::symlink(outside.join("hosts"), linked_file.join("etc/hosts")).unwrap();
        add_etc_hosts(&linked_file);
        assert!(
            !outside.join("hosts").exists(),
            "nothing written outside the image"
        );
    }

    #[test]
    fn eviction_drops_least_recently_used_images_not_kept() {
        let dir = tempfile::tempdir().unwrap();
        let store = ImageStore::new(dir.path().to_path_buf(), ImagePolicy::default(), false);
        cached_image(&store, "docker.io/library/old:1", "sha256:aa", 4000, 7200);
        cached_image(&store, "docker.io/library/kept:1", "sha256:bb", 4000, 9000);
        cached_image(&store, "docker.io/library/new:1", "sha256:cc", 4000, 3600);
        // A read-only tree, as layers often leave it, still goes.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let usr = dir.path().join("sha256-aa/rootfs/usr");
            std::fs::set_permissions(&usr, std::fs::Permissions::from_mode(0o555)).unwrap();
        }
        assert_eq!(
            store.digest_of("docker.io/library/kept:1").as_deref(),
            Some("sha256:bb")
        );
        let keep: std::collections::HashSet<String> = ["sha256:bb".to_string()].into();
        let r = store
            .evict(9000, &keep, Duration::from_secs(600), false)
            .unwrap();
        assert_eq!(r.images, 1);
        assert!(r.bytes >= 4000);
        assert!(
            !dir.path().join("sha256-aa").exists(),
            "oldest unkept image evicted"
        );
        assert!(
            dir.path().join("sha256-bb").exists(),
            "a kept image stays, however old"
        );
        assert!(
            dir.path().join("sha256-cc").exists(),
            "under the cap after one eviction"
        );
        assert!(
            store.digest_of("docker.io/library/old:1").is_none(),
            "its reference goes too"
        );
        assert!(store.cached("docker.io/library/old:1").is_none());
    }

    #[test]
    fn eviction_spares_images_used_within_the_grace_period() {
        let dir = tempfile::tempdir().unwrap();
        let store = ImageStore::new(dir.path().to_path_buf(), ImagePolicy::default(), false);
        cached_image(&store, "docker.io/library/a:1", "sha256:aa", 4000, 30);
        cached_image(&store, "docker.io/library/b:1", "sha256:bb", 4000, 7200);
        let r = store
            .evict(0, &Default::default(), Duration::from_secs(600), false)
            .unwrap();
        assert_eq!(r.images, 1);
        assert!(dir.path().join("sha256-aa").exists(), "used a moment ago");
        assert!(!dir.path().join("sha256-bb").exists());
    }

    #[test]
    fn a_cache_hit_records_its_use() {
        let dir = tempfile::tempdir().unwrap();
        let store = ImageStore::new(dir.path().to_path_buf(), ImagePolicy::default(), false);
        cached_image(&store, "docker.io/library/a:1", "sha256:aa", 10, 7200);
        assert!(store.cached("docker.io/library/a:1").is_some());
        let used: u64 = std::fs::read_to_string(dir.path().join("sha256-aa").join(LAST_USED))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(now_secs() - used < 60);
    }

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
    async fn a_wildcard_admits_only_registries_at_public_addresses() {
        let tmp = tempfile::tempdir().unwrap();
        let policy = ImagePolicy {
            registries: vec!["*".into(), "localhost:5000".into()],
            ..Default::default()
        };
        let s = ImageStore::new(tmp.path().to_path_buf(), policy, false);
        for internal in [
            "169.254.169.254/latest:x",
            "10.0.0.5:5000/app:1",
            "localhost/app:1",
        ] {
            let e = s
                .ensure(internal, None, ImagePullPolicy::IfNotPresent)
                .await
                .unwrap_err();
            assert!(matches!(e, ImageError::NotPublic(..)), "{internal}: {e}");
        }
        assert_eq!(
            s.route("localhost:5000").unwrap(),
            Route::Listed,
            "listed is trusted"
        );
        assert!(s.client("1.1.1.1", Route::Public, true).await.is_ok());
        assert!(matches!(
            s.client("[fd00::1]:5000", Route::Public, true).await,
            Err(ImageError::NotPublic(..))
        ));
        // A cached image starts without asking DNS: the check runs only for a pull.
        cached_image(&s, "unresolvable.invalid/app:1", "sha256:dd", 10, 0);
        assert!(
            s.ensure(
                "unresolvable.invalid/app:1",
                None,
                ImagePullPolicy::IfNotPresent
            )
            .await
            .is_ok()
        );
    }

    /// A real pull through the guard: the manifest from docker.io, the blobs from wherever it
    /// redirects. Skips without network; Linux only, as the image is.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_wildcard_pull_works_through_the_guard() {
        let tmp = tempfile::tempdir().unwrap();
        let policy = ImagePolicy {
            registries: vec!["*".into()],
            ..Default::default()
        };
        let s = ImageStore::new(tmp.path().to_path_buf(), policy, false);
        match s
            .ensure(
                "docker.io/library/hello-world:latest",
                None,
                ImagePullPolicy::IfNotPresent,
            )
            .await
        {
            Ok(img) => assert!(img.rootfs.join("hello").exists(), "{img:?}"),
            Err(ImageError::Pull(_, e))
                if e.contains("dns") || e.contains("resolve") || e.contains("lookup") =>
            {
                eprintln!("SKIP: no network: {e}")
            }
            Err(e) => panic!("{e}"),
        }
    }

    #[tokio::test]
    async fn never_serves_only_the_cache() {
        let tmp = tempfile::tempdir().unwrap();
        let policy = ImagePolicy {
            registries: vec!["unresolvable.invalid".into()],
            ..Default::default()
        };
        let s = ImageStore::new(tmp.path().to_path_buf(), policy, false);
        let reference = "unresolvable.invalid/app:latest";
        let e = s
            .ensure(reference, None, ImagePullPolicy::Never)
            .await
            .unwrap_err();
        assert!(matches!(e, ImageError::NotPresent(..)), "{e}");
        cached_image(&s, reference, "sha256:dd", 10, 0);
        assert_eq!(
            s.ensure(reference, None, ImagePullPolicy::Never)
                .await
                .unwrap()
                .digest,
            "sha256:dd"
        );
    }

    #[tokio::test]
    async fn always_fails_when_the_registry_cannot_answer() {
        let tmp = tempfile::tempdir().unwrap();
        let policy = ImagePolicy {
            registries: vec!["unresolvable.invalid".into()],
            ..Default::default()
        };
        let s = ImageStore::new(tmp.path().to_path_buf(), policy, false);
        let reference = "unresolvable.invalid/app:1";
        cached_image(&s, reference, "sha256:dd", 10, 0);
        let e = s
            .ensure(reference, None, ImagePullPolicy::Always)
            .await
            .unwrap_err();
        assert!(matches!(e, ImageError::Pull(..)), "{e}");
        assert_eq!(
            s.digest_of(reference).as_deref(),
            Some("sha256:dd"),
            "the cache is kept"
        );
        let pinned = format!("unresolvable.invalid/app@sha256:{}", "e".repeat(64));
        cached_image(&s, &pinned, "sha256:ee", 10, 0);
        assert_eq!(
            s.ensure(&pinned, None, ImagePullPolicy::Always)
                .await
                .unwrap()
                .digest,
            "sha256:ee",
            "a digest is never asked about"
        );
    }

    /// A tag pushed again since this node pulled it: `Always` gets what it names now. Skips
    /// without network; Linux only, as the image is.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn always_follows_a_tag_that_moved() {
        let tmp = tempfile::tempdir().unwrap();
        let policy = ImagePolicy {
            registries: vec!["docker.io".into()],
            ..Default::default()
        };
        let s = ImageStore::new(tmp.path().to_path_buf(), policy, false);
        let reference = "docker.io/library/hello-world:latest";
        cached_image(&s, reference, "sha256:0ld", 10, 0);
        match s.ensure(reference, None, ImagePullPolicy::Always).await {
            Ok(img) => {
                assert_ne!(img.digest, "sha256:0ld");
                assert!(img.rootfs.join("hello").exists(), "{img:?}");
                assert_eq!(s.digest_of(reference).as_deref(), Some(img.digest.as_str()));
            }
            Err(ImageError::Pull(_, e))
                if e.contains("dns") || e.contains("resolve") || e.contains("lookup") =>
            {
                eprintln!("SKIP: no network: {e}")
            }
            Err(e) => panic!("{e}"),
        }
    }

    #[test]
    fn registries_split_into_host_and_port() {
        assert_eq!(split_host_port("ghcr.io"), ("ghcr.io", 443));
        assert_eq!(
            split_host_port("r.example.com:5000"),
            ("r.example.com", 5000)
        );
        assert_eq!(split_host_port("[::1]:5000"), ("::1", 5000));
        assert_eq!(split_host_port("[fd00::1]"), ("fd00::1", 443));
    }

    #[tokio::test]
    async fn registries_outside_the_allowlist_are_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let s = ImageStore::new(tmp.path().to_path_buf(), ImagePolicy::default(), false);
        let e = s
            .ensure(
                "169.254.169.254/latest:x",
                None,
                ImagePullPolicy::IfNotPresent,
            )
            .await
            .unwrap_err();
        assert!(matches!(e, ImageError::Registry(..)), "{e}");
    }

    #[test]
    fn docker_config_credentials_parse() {
        let cfg = r#"{"auths": {
            "registry.example.com": {"auth": "dXNlcjpwYXNz"},
            "https://index.docker.io/v1/": {"username": "hub", "password": "tok"},
            "ghcr.io": {}
        }}"#;
        let c = parse_docker_config(cfg).unwrap();
        assert_eq!(c["registry.example.com"], Credential::new("user", "pass"));
        assert_eq!(c["docker.io"], Credential::new("hub", "tok"));
        assert!(
            !c.contains_key("ghcr.io"),
            "an entry without credentials is skipped"
        );
        assert!(parse_docker_config("not json").is_err());
        assert_eq!(registry_of("python:3.12").unwrap(), "docker.io");
        assert_eq!(registry_of("r.example.com/a/b:1").unwrap(), "r.example.com");
        assert!(
            !format!("{:?}", c["docker.io"]).contains("tok"),
            "Debug hides the password"
        );
    }

    #[tokio::test]
    async fn a_private_image_in_the_cache_needs_credentials() {
        let tmp = tempfile::tempdir().unwrap();
        let s = ImageStore::new(tmp.path().to_path_buf(), ImagePolicy::default(), false);
        let reference = "ghcr.io/example/private:1";
        // As if pulled earlier with someone's credentials.
        let root = tmp.path().join("sha256-abc");
        std::fs::create_dir_all(root.join("rootfs")).unwrap();
        let img = Image {
            digest: "sha256:abc".into(),
            rootfs: root.join("rootfs"),
            env: vec![],
        };
        std::fs::write(root.join("image.json"), serde_json::to_vec(&img).unwrap()).unwrap();
        std::fs::create_dir_all(tmp.path().join("refs")).unwrap();
        std::fs::write(s.ref_file(reference), "sha256:abc").unwrap();
        std::fs::write(s.private_marker(reference), "").unwrap();
        for p in [ImagePullPolicy::IfNotPresent, ImagePullPolicy::Always] {
            let e = s.ensure(reference, None, p).await.unwrap_err();
            assert!(matches!(e, ImageError::Unauthorized(..)), "{p:?}: {e}");
        }
        let e = s
            .ensure(reference, None, ImagePullPolicy::Never)
            .await
            .unwrap_err();
        assert!(matches!(e, ImageError::NeverPrivate(..)), "{e}");
        // A public reference cached the same way is served without the registry.
        let public = "ghcr.io/example/public:1";
        std::fs::write(s.ref_file(public), "sha256:abc").unwrap();
        assert_eq!(
            s.ensure(public, None, ImagePullPolicy::IfNotPresent)
                .await
                .unwrap()
                .digest,
            "sha256:abc"
        );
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
