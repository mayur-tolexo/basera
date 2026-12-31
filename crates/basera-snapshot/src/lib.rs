//! Where agent snapshots live between chunks: a local directory or S3-compatible object storage,
//! and a tar format for an agent's workspace and checkpoint that refuses to unpack outside its
//! target, optionally encrypted ([`seal`]).

mod local;
mod pack;
pub mod presigned;
mod s3;
pub mod seal;

pub use local::{BLOB_PATH, BlobMethod, LocalStore};
pub use pack::{
    LAYER, pack, pack_sealed, pack_sealed_live, read_file, read_file_sealed, unpack, unpack_sealed,
};
pub use s3::{S3Config, S3Store};
pub use seal::{Key, Keyring};

use std::path::Path;
use std::time::Duration;

/// One snapshot of an agent: at an epoch, and a sequence number within it, so two suspends at
/// the same epoch never overwrite each other.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotKey {
    pub tenant: String,
    pub name: String,
    pub epoch: i64,
    pub seq: u64,
    /// A snapshot its owner named, kept under `NAMED_PREFIX` apart from suspend snapshots, so no
    /// suspend can overwrite it; `epoch` and `seq` are then unused.
    pub named: Option<String>,
}

/// Where named snapshots live in a store: `named/<tenant>/<agent uid>/<snapshot>.tar`.
pub const NAMED_PREFIX: &str = "named/";

impl SnapshotKey {
    /// Agent `uid`'s snapshot `snapshot`.
    pub fn named(tenant: &str, uid: &str, snapshot: &str) -> Self {
        Self {
            tenant: tenant.to_owned(),
            name: uid.to_owned(),
            epoch: 0,
            seq: 0,
            named: Some(snapshot.to_owned()),
        }
    }

    pub fn path(&self) -> String {
        match &self.named {
            Some(s) => format!("{NAMED_PREFIX}{}/{}/{s}.tar", self.tenant, self.name),
            None => format!(
                "tenants/{}/{}/{}-{}.tar",
                self.tenant, self.name, self.epoch, self.seq
            ),
        }
    }
}

/// Where a snapshot was stored; opaque to everyone but the store that wrote it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRef(pub String);

#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    #[error("snapshot not found: {0}")]
    NotFound(String),
    #[error("refused: {0}")]
    Refused(String),
    #[error("object storage: {0}")]
    Remote(String),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

#[async_trait::async_trait]
pub trait SnapshotStore: Send + Sync + std::fmt::Debug {
    async fn put(&self, key: &SnapshotKey, file: &Path) -> Result<SnapshotRef, SnapshotError>;
    async fn get(&self, r: &SnapshotRef, into: &Path) -> Result<(), SnapshotError>;
    async fn delete(&self, r: &SnapshotRef) -> Result<(), SnapshotError>;
    /// Where `key` is stored once uploaded.
    fn ref_for(&self, key: &SnapshotKey) -> SnapshotRef;
    /// A URL that uploads exactly `key`, for `ttl`.
    fn presign_put(&self, key: &SnapshotKey, ttl: Duration) -> Result<String, SnapshotError>;
    /// A URL that downloads exactly `r`, for `ttl`.
    fn presign_get(&self, r: &SnapshotRef, ttl: Duration) -> Result<String, SnapshotError>;
    /// The local store behind blob URLs, which its router serves itself.
    fn as_local(&self) -> Option<&LocalStore> {
        None
    }
    /// Every snapshot under `prefix` (a key path prefix such as `tenants/me/`); `None` where the
    /// store can't list.
    async fn list(&self, prefix: &str) -> Result<Option<Vec<SnapshotRef>>, SnapshotError> {
        let _ = prefix;
        Ok(None)
    }
    /// A URL that uploads the file at `path` beside the snapshots (a recorded frame), for `ttl`.
    /// `path` is checked by the caller to stay under its own prefix.
    fn presign_put_file(&self, path: &str, ttl: Duration) -> Result<String, SnapshotError> {
        let _ = (path, ttl);
        Err(unsupported())
    }
    /// The file at `path`, or `None` when there is none.
    async fn read_file(&self, path: &str) -> Result<Option<Vec<u8>>, SnapshotError> {
        let _ = path;
        Err(unsupported())
    }
    /// The names one level below `prefix` (which ends in `/`), such as the days under
    /// `recordings/`.
    async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>, SnapshotError> {
        let _ = prefix;
        Err(unsupported())
    }
    /// Deletes every file under `prefix` (which ends in `/`); answers how many.
    async fn delete_dir(&self, prefix: &str) -> Result<u64, SnapshotError> {
        let _ = prefix;
        Err(unsupported())
    }
    /// Whether a client without credentials may upload in parts, through the methods below.
    fn takes_parts(&self) -> bool {
        false
    }
    /// Starts an upload in parts of the snapshot at key path `path`; answers its id.
    async fn start_parts(&self, path: &str) -> Result<String, SnapshotError> {
        let _ = path;
        Err(no_parts())
    }
    /// A URL that uploads part `n` (from 1) of `upload`, for `ttl`.
    fn presign_part(
        &self,
        path: &str,
        upload: &str,
        n: u16,
        ttl: Duration,
    ) -> Result<String, SnapshotError> {
        let _ = (path, upload, n, ttl);
        Err(no_parts())
    }
    /// Joins the uploaded parts, in order, into the snapshot.
    async fn finish_parts(
        &self,
        path: &str,
        upload: &str,
        etags: &[String],
    ) -> Result<(), SnapshotError> {
        let _ = (path, upload, etags);
        Err(no_parts())
    }
    /// Drops an upload in parts and whatever parts it has.
    async fn abort_parts(&self, path: &str, upload: &str) -> Result<(), SnapshotError> {
        let _ = (path, upload);
        Err(no_parts())
    }
}

fn no_parts() -> SnapshotError {
    SnapshotError::Refused("this snapshot store takes no uploads in parts".into())
}

fn unsupported() -> SnapshotError {
    SnapshotError::Refused("this snapshot store keeps no files beside snapshots".into())
}

/// Whether `path` stays where it is put: relative, no `..`, no empty or `.` part.
pub fn plain_path(path: &str) -> bool {
    !path.is_empty()
        && !path.starts_with('/')
        && path
            .trim_end_matches('/')
            .split('/')
            .all(|p| !p.is_empty() && p != "." && p != "..")
}

/// Access and secret key from an S3 credentials file: `access_key = ...` and `secret_key = ...`
/// lines, values optionally quoted.
pub fn parse_credentials(text: &str) -> Result<(String, String), SnapshotError> {
    let field = |k: &str| {
        text.lines()
            .filter_map(|l| l.split_once('='))
            .find(|(name, _)| name.trim() == k)
            .map(|(_, v)| v.trim().trim_matches('"').to_owned())
            .ok_or_else(|| SnapshotError::Refused(format!("the S3 credentials file has no {k}")))
    };
    Ok((field("access_key")?, field("secret_key")?))
}
