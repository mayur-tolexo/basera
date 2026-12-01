use crate::{SnapshotError, SnapshotKey, SnapshotRef, SnapshotStore};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Where a router serves a local store's presigned URLs.
pub const BLOB_PATH: &str = "/cluster/v1/blobs/";

/// Snapshots as files under a directory: one machine, tests, or a shared filesystem. Presigned
/// URLs point at the router serving the directory (`BLOB_PATH`), signed with its key.
#[derive(Clone)]
pub struct LocalStore {
    root: PathBuf,
    signing: Option<Vec<u8>>,
}

impl std::fmt::Debug for LocalStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalStore")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

/// What a blob URL allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobMethod {
    Get,
    Put,
}

impl BlobMethod {
    fn tag(self) -> &'static str {
        match self {
            BlobMethod::Get => "g",
            BlobMethod::Put => "p",
        }
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
        .collect()
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

impl LocalStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            signing: None,
        }
    }

    /// Lets this store presign URLs, verified with the same key by `blob`.
    pub fn with_signing(mut self, key: impl Into<Vec<u8>>) -> Self {
        self.signing = Some(key.into());
        self
    }

    fn mac(&self, body: &str) -> Result<Hmac<Sha256>, SnapshotError> {
        let key = self
            .signing
            .as_deref()
            .ok_or_else(|| SnapshotError::Refused("this local store has no signing key".into()))?;
        let mut m = <Hmac<Sha256> as KeyInit>::new_from_slice(key)
            .map_err(|e| SnapshotError::Refused(e.to_string()))?;
        m.update(body.as_bytes());
        Ok(m)
    }

    fn sign(&self, method: BlobMethod, rel: &str, ttl: Duration) -> Result<String, SnapshotError> {
        let body = format!(
            "{}.{}.{}",
            method.tag(),
            now_secs() + ttl.as_secs(),
            hex(rel.as_bytes())
        );
        let tag = hex(&self.mac(&body)?.finalize().into_bytes());
        Ok(format!("{BLOB_PATH}{body}.{tag}"))
    }

    /// The file a blob token grants `method` on, if the token is genuine and unexpired.
    pub fn blob(&self, token: &str, method: BlobMethod) -> Result<PathBuf, SnapshotError> {
        let bad = || SnapshotError::Refused("invalid blob token".into());
        let (body, tag) = token.rsplit_once('.').ok_or_else(bad)?;
        self.mac(body)?
            .verify_slice(&unhex(tag).ok_or_else(bad)?)
            .map_err(|_| bad())?;
        let mut parts = body.splitn(3, '.');
        let (m, exp, rel) = (parts.next(), parts.next(), parts.next());
        if m != Some(method.tag()) {
            return Err(bad());
        }
        let exp: u64 = exp.and_then(|e| e.parse().ok()).ok_or_else(bad)?;
        if exp < now_secs() {
            return Err(SnapshotError::Refused("expired blob token".into()));
        }
        let rel = String::from_utf8(rel.and_then(unhex).ok_or_else(bad)?).map_err(|_| bad())?;
        self.resolve(&SnapshotRef(format!("local:{rel}")))
    }

    fn resolve(&self, r: &SnapshotRef) -> Result<PathBuf, SnapshotError> {
        let rel = r
            .0
            .strip_prefix("local:")
            .ok_or_else(|| SnapshotError::Refused(format!("{} is not a local snapshot", r.0)))?;
        let rel = Path::new(rel);
        if rel.components().any(|c| !matches!(c, Component::Normal(_))) {
            return Err(SnapshotError::Refused(format!("{} leaves the store", r.0)));
        }
        Ok(self.root.join(rel))
    }
}

#[async_trait::async_trait]
impl SnapshotStore for LocalStore {
    async fn put(&self, key: &SnapshotKey, file: &Path) -> Result<SnapshotRef, SnapshotError> {
        let r = self.ref_for(key);
        let dst = self.resolve(&r)?;
        if let Some(parent) = dst.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        // Copy then rename: a reader never sees half a snapshot.
        let tmp = dst.with_extension("tar.partial");
        tokio::fs::copy(file, &tmp).await?;
        tokio::fs::rename(&tmp, &dst).await?;
        Ok(r)
    }

    async fn get(&self, r: &SnapshotRef, into: &Path) -> Result<(), SnapshotError> {
        let src = self.resolve(r)?;
        match tokio::fs::copy(&src, into).await {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                Err(SnapshotError::NotFound(r.0.clone()))
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn delete(&self, r: &SnapshotRef) -> Result<(), SnapshotError> {
        match tokio::fs::remove_file(self.resolve(r)?).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    fn as_local(&self) -> Option<&LocalStore> {
        Some(self)
    }

    async fn list(&self, prefix: &str) -> Result<Option<Vec<SnapshotRef>>, SnapshotError> {
        let rel = Path::new(prefix.trim_end_matches('/'));
        if rel.components().any(|c| !matches!(c, Component::Normal(_))) {
            return Err(SnapshotError::Refused(format!("{prefix} leaves the store")));
        }
        let (root, start) = (self.root.clone(), self.root.join(rel));
        let found = tokio::task::spawn_blocking(move || {
            let mut out = Vec::new();
            let mut todo = vec![start];
            while let Some(dir) = todo.pop() {
                let entries = match std::fs::read_dir(&dir) {
                    Ok(e) => e,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e),
                };
                for e in entries {
                    let e = e?;
                    let path = e.path();
                    // Never follow a link out of the store.
                    let kind = e.file_type()?;
                    if kind.is_dir() {
                        todo.push(path);
                    } else if kind.is_file()
                        && path.extension().is_some_and(|x| x == "tar")
                        && let Ok(rel) = path.strip_prefix(&root)
                    {
                        out.push(SnapshotRef(format!(
                            "local:{}",
                            rel.to_string_lossy().replace('\\', "/")
                        )));
                    }
                }
            }
            Ok(out)
        })
        .await
        .map_err(|e| SnapshotError::Io(std::io::Error::other(e)))??;
        Ok(Some(found))
    }

    fn ref_for(&self, key: &SnapshotKey) -> SnapshotRef {
        SnapshotRef(format!("local:{}", key.path()))
    }

    fn presign_put(&self, key: &SnapshotKey, ttl: Duration) -> Result<String, SnapshotError> {
        self.sign(BlobMethod::Put, &key.path(), ttl)
    }

    fn presign_get(&self, r: &SnapshotRef, ttl: Duration) -> Result<String, SnapshotError> {
        self.resolve(r)?;
        let rel = r.0.strip_prefix("local:").unwrap_or_default();
        self.sign(BlobMethod::Get, rel, ttl)
    }
}
