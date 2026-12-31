use crate::{SnapshotError, SnapshotKey, SnapshotRef, SnapshotStore};
use futures_util::StreamExt;
use rusty_s3::actions::{
    AbortMultipartUpload, CompleteMultipartUpload, CreateMultipartUpload, DeleteObject, GetObject,
    ListObjectsV2, PutObject, UploadPart,
};
use rusty_s3::{Bucket, Credentials, S3Action, UrlStyle};
use std::path::Path;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Files larger than this go up in parts of this size (S3 needs at least 5 MiB per part).
const PART: usize = 64 << 20;
const SIGNED_FOR: Duration = Duration::from_secs(600);

/// An S3-compatible bucket: AWS S3, MinIO, Ceph RGW, Cloudflare R2, and the like.
#[derive(Clone)]
pub struct S3Config {
    /// `https://s3.us-east-1.amazonaws.com`, `http://minio:9000`, ...
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    /// Prepended to every key, like `snapshots/`.
    pub prefix: String,
    pub access_key: String,
    pub secret_key: String,
    /// `endpoint/bucket/key` rather than `bucket.endpoint/key`; MinIO and most self-hosted
    /// stores need it.
    pub path_style: bool,
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
pub struct S3Store {
    bucket: Bucket,
    creds: Credentials,
    prefix: String,
    http: reqwest::Client,
    page: usize,
}

fn remote(e: impl std::fmt::Display) -> SnapshotError {
    SnapshotError::Remote(e.to_string())
}

/// `path`, refused when it would leave the store's prefix.
fn checked(path: &str) -> Result<&str, SnapshotError> {
    if crate::plain_path(path) {
        Ok(path)
    } else {
        Err(SnapshotError::Refused(format!("{path} leaves the store")))
    }
}

async fn ok(resp: reqwest::Response, what: &str) -> Result<reqwest::Response, SnapshotError> {
    if resp.status().is_success() {
        return Ok(resp);
    }
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if status == reqwest::StatusCode::NOT_FOUND {
        return Err(SnapshotError::NotFound(what.to_owned()));
    }
    Err(SnapshotError::Remote(format!(
        "{what}: {status}: {}",
        body.chars().take(300).collect::<String>()
    )))
}

/// A store that takes the connection and then stalls fails the call instead of hanging it.
const READ_TIMEOUT: Duration = Duration::from_secs(60);

fn client(read: Duration) -> Result<reqwest::Client, SnapshotError> {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .read_timeout(read)
        .tcp_keepalive(Duration::from_secs(15))
        .build()
        .map_err(remote)
}

impl S3Store {
    pub fn new(c: S3Config) -> Result<Self, SnapshotError> {
        // ring has no post-quantum key exchange yet; moving providers is a change of its own.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let endpoint = url::Url::parse(&c.endpoint).map_err(remote)?;
        let style = if c.path_style {
            UrlStyle::Path
        } else {
            UrlStyle::VirtualHost
        };
        let bucket = Bucket::new(endpoint, style, c.bucket, c.region).map_err(remote)?;
        let http = client(READ_TIMEOUT)?;
        Ok(Self {
            bucket,
            creds: Credentials::new(c.access_key, c.secret_key),
            prefix: c.prefix,
            http,
            page: 1000,
        })
    }

    /// How long a request may wait for the next bytes; tests use a short one.
    pub fn with_read_timeout(mut self, d: Duration) -> Self {
        if let Ok(http) = client(d) {
            self.http = http;
        }
        self
    }

    /// Keys per list request (S3 caps it at 1000); small pages exercise paging in tests.
    pub fn with_page_size(mut self, keys: usize) -> Self {
        self.page = keys.clamp(1, 1000);
        self
    }

    fn object(&self, r: &SnapshotRef) -> Result<String, SnapshotError> {
        let rest =
            r.0.strip_prefix("s3://")
                .and_then(|r| r.strip_prefix(self.bucket.name()))
                .and_then(|r| r.strip_prefix('/'))
                .ok_or_else(|| SnapshotError::Refused(format!("{} is not in this bucket", r.0)))?;
        Ok(rest.to_owned())
    }

    /// The object a key path names; a path that could leave the prefix is refused.
    fn part_key(&self, path: &str) -> Result<String, SnapshotError> {
        if !crate::plain_path(path) {
            return Err(SnapshotError::Refused(format!(
                "{path:?} is not a snapshot path"
            )));
        }
        Ok(format!("{}{path}", self.prefix))
    }

    async fn put_multipart(&self, key: &str, file: &Path) -> Result<(), SnapshotError> {
        let url = CreateMultipartUpload::new(&self.bucket, Some(&self.creds), key).sign(SIGNED_FOR);
        let resp = ok(self.http.post(url).send().await.map_err(remote)?, key).await?;
        let created = CreateMultipartUpload::parse_response(&resp.text().await.map_err(remote)?)
            .map_err(remote)?;
        let upload_id = created.upload_id().to_owned();
        match self.upload_parts(key, &upload_id, file).await {
            Ok(etags) => {
                let done = CompleteMultipartUpload::new(
                    &self.bucket,
                    Some(&self.creds),
                    key,
                    &upload_id,
                    etags.iter().map(String::as_str),
                );
                let url = done.sign(SIGNED_FOR);
                let body = done.body();
                ok(
                    self.http
                        .post(url)
                        .body(body)
                        .send()
                        .await
                        .map_err(remote)?,
                    key,
                )
                .await?;
                Ok(())
            }
            Err(e) => {
                let url =
                    AbortMultipartUpload::new(&self.bucket, Some(&self.creds), key, &upload_id)
                        .sign(SIGNED_FOR);
                let _ = self.http.delete(url).send().await;
                Err(e)
            }
        }
    }

    async fn upload_parts(
        &self,
        key: &str,
        upload_id: &str,
        file: &Path,
    ) -> Result<Vec<String>, SnapshotError> {
        let mut f = tokio::fs::File::open(file).await?;
        let mut etags = Vec::new();
        let mut buf = vec![0u8; PART];
        for part in 1u16.. {
            let mut filled = 0;
            while filled < PART {
                let n = f.read(&mut buf[filled..]).await?;
                if n == 0 {
                    break;
                }
                filled += n;
            }
            if filled == 0 {
                break;
            }
            let url = UploadPart::new(&self.bucket, Some(&self.creds), key, part, upload_id)
                .sign(SIGNED_FOR);
            let resp = self
                .http
                .put(url)
                .body(buf[..filled].to_vec())
                .send()
                .await
                .map_err(remote)?;
            let resp = ok(resp, key).await?;
            let etag = resp
                .headers()
                .get(reqwest::header::ETAG)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| SnapshotError::Remote(format!("part {part} of {key} has no ETag")))?
                .to_owned();
            etags.push(etag);
            if filled < PART {
                break;
            }
        }
        Ok(etags)
    }
}

#[async_trait::async_trait]
impl SnapshotStore for S3Store {
    fn ref_for(&self, key: &SnapshotKey) -> SnapshotRef {
        SnapshotRef(format!(
            "s3://{}/{}{}",
            self.bucket.name(),
            self.prefix,
            key.path()
        ))
    }

    fn presign_put(&self, key: &SnapshotKey, ttl: Duration) -> Result<String, SnapshotError> {
        let object = format!("{}{}", self.prefix, key.path());
        Ok(PutObject::new(&self.bucket, Some(&self.creds), &object)
            .sign(ttl)
            .to_string())
    }

    fn presign_get(&self, r: &SnapshotRef, ttl: Duration) -> Result<String, SnapshotError> {
        let object = self.object(r)?;
        Ok(GetObject::new(&self.bucket, Some(&self.creds), &object)
            .sign(ttl)
            .to_string())
    }

    async fn put(&self, key: &SnapshotKey, file: &Path) -> Result<SnapshotRef, SnapshotError> {
        let object = format!("{}{}", self.prefix, key.path());
        let size = tokio::fs::metadata(file).await?.len();
        if size as usize > PART {
            self.put_multipart(&object, file).await?;
        } else {
            let url = PutObject::new(&self.bucket, Some(&self.creds), &object).sign(SIGNED_FOR);
            let f = tokio::fs::File::open(file).await?;
            let body = reqwest::Body::wrap_stream(tokio_util::io::ReaderStream::new(f));
            let resp = self
                .http
                .put(url)
                .header(reqwest::header::CONTENT_LENGTH, size)
                .body(body)
                .send()
                .await
                .map_err(remote)?;
            ok(resp, &object).await?;
        }
        Ok(self.ref_for(key))
    }

    async fn get(&self, r: &SnapshotRef, into: &Path) -> Result<(), SnapshotError> {
        let object = self.object(r)?;
        let url = GetObject::new(&self.bucket, Some(&self.creds), &object).sign(SIGNED_FOR);
        let resp = ok(self.http.get(url).send().await.map_err(remote)?, &r.0).await?;
        let tmp = into.with_extension("partial");
        let mut out = tokio::fs::File::create(&tmp).await?;
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            out.write_all(&chunk.map_err(remote)?).await?;
        }
        out.sync_all().await?;
        tokio::fs::rename(&tmp, into).await?;
        Ok(())
    }

    async fn list(&self, prefix: &str) -> Result<Option<Vec<SnapshotRef>>, SnapshotError> {
        let full = format!("{}{prefix}", self.prefix);
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut action = ListObjectsV2::new(&self.bucket, Some(&self.creds));
            action.with_prefix(full.as_str());
            action.with_max_keys(self.page);
            if let Some(t) = &token {
                action.with_continuation_token(t.as_str());
            }
            let url = action.sign(SIGNED_FOR);
            let resp = ok(self.http.get(url).send().await.map_err(remote)?, &full).await?;
            let page = ListObjectsV2::parse_response(&resp.text().await.map_err(remote)?)
                .map_err(remote)?;
            out.extend(
                page.contents
                    .into_iter()
                    .filter(|c| c.key.ends_with(".tar"))
                    .map(|c| SnapshotRef(format!("s3://{}/{}", self.bucket.name(), c.key))),
            );
            match page.next_continuation_token {
                Some(t) if !t.is_empty() => token = Some(t),
                _ => break,
            }
        }
        Ok(Some(out))
    }

    fn presign_put_file(&self, path: &str, ttl: Duration) -> Result<String, SnapshotError> {
        let object = format!("{}{}", self.prefix, checked(path)?);
        Ok(PutObject::new(&self.bucket, Some(&self.creds), &object)
            .sign(ttl)
            .to_string())
    }

    async fn read_file(&self, path: &str) -> Result<Option<Vec<u8>>, SnapshotError> {
        let object = format!("{}{}", self.prefix, checked(path)?);
        let url = GetObject::new(&self.bucket, Some(&self.creds), &object).sign(SIGNED_FOR);
        match ok(self.http.get(url).send().await.map_err(remote)?, &object).await {
            Ok(resp) => Ok(Some(resp.bytes().await.map_err(remote)?.to_vec())),
            Err(SnapshotError::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>, SnapshotError> {
        let full = format!("{}{}", self.prefix, checked(prefix)?);
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut action = ListObjectsV2::new(&self.bucket, Some(&self.creds));
            action.with_prefix(full.as_str());
            action.with_delimiter("/");
            action.with_max_keys(self.page);
            if let Some(t) = &token {
                action.with_continuation_token(t.as_str());
            }
            let url = action.sign(SIGNED_FOR);
            let resp = ok(self.http.get(url).send().await.map_err(remote)?, &full).await?;
            let page = ListObjectsV2::parse_response(&resp.text().await.map_err(remote)?)
                .map_err(remote)?;
            out.extend(page.common_prefixes.into_iter().filter_map(|p| {
                let name = p.prefix.strip_prefix(&full)?.trim_end_matches('/');
                (!name.is_empty()).then(|| name.to_owned())
            }));
            match page.next_continuation_token {
                Some(t) if !t.is_empty() => token = Some(t),
                _ => break,
            }
        }
        Ok(out)
    }

    async fn delete_dir(&self, prefix: &str) -> Result<u64, SnapshotError> {
        let full = format!("{}{}", self.prefix, checked(prefix)?);
        let mut deleted = 0;
        loop {
            // Each page is listed after the one before is deleted, so no token is kept.
            let mut action = ListObjectsV2::new(&self.bucket, Some(&self.creds));
            action.with_prefix(full.as_str());
            action.with_max_keys(self.page);
            let url = action.sign(SIGNED_FOR);
            let resp = ok(self.http.get(url).send().await.map_err(remote)?, &full).await?;
            let page = ListObjectsV2::parse_response(&resp.text().await.map_err(remote)?)
                .map_err(remote)?;
            if page.contents.is_empty() {
                return Ok(deleted);
            }
            for c in page.contents {
                let url =
                    DeleteObject::new(&self.bucket, Some(&self.creds), &c.key).sign(SIGNED_FOR);
                let resp = self.http.delete(url).send().await.map_err(remote)?;
                match ok(resp, &c.key).await {
                    Ok(_) | Err(SnapshotError::NotFound(_)) => deleted += 1,
                    Err(e) => return Err(e),
                }
            }
        }
    }

    fn takes_parts(&self) -> bool {
        true
    }

    async fn start_parts(&self, path: &str) -> Result<String, SnapshotError> {
        let key = self.part_key(path)?;
        let url =
            CreateMultipartUpload::new(&self.bucket, Some(&self.creds), &key).sign(SIGNED_FOR);
        let resp = ok(self.http.post(url).send().await.map_err(remote)?, &key).await?;
        let created = CreateMultipartUpload::parse_response(&resp.text().await.map_err(remote)?)
            .map_err(remote)?;
        Ok(created.upload_id().to_owned())
    }

    fn presign_part(
        &self,
        path: &str,
        upload: &str,
        n: u16,
        ttl: Duration,
    ) -> Result<String, SnapshotError> {
        let key = self.part_key(path)?;
        Ok(
            UploadPart::new(&self.bucket, Some(&self.creds), &key, n, upload)
                .sign(ttl)
                .to_string(),
        )
    }

    async fn finish_parts(
        &self,
        path: &str,
        upload: &str,
        etags: &[String],
    ) -> Result<(), SnapshotError> {
        let key = self.part_key(path)?;
        let done = CompleteMultipartUpload::new(
            &self.bucket,
            Some(&self.creds),
            &key,
            upload,
            etags.iter().map(String::as_str),
        );
        let url = done.sign(SIGNED_FOR);
        let resp = self
            .http
            .post(url)
            .body(done.body())
            .send()
            .await
            .map_err(remote)?;
        let resp = ok(resp, &key).await?;
        // A failed join can still answer 200, with the error in the body.
        let body = resp.text().await.map_err(remote)?;
        if body.contains("<Error>") {
            return Err(SnapshotError::Remote(format!(
                "{key}: {}",
                body.chars().take(300).collect::<String>()
            )));
        }
        Ok(())
    }

    async fn abort_parts(&self, path: &str, upload: &str) -> Result<(), SnapshotError> {
        let key = self.part_key(path)?;
        let url = AbortMultipartUpload::new(&self.bucket, Some(&self.creds), &key, upload)
            .sign(SIGNED_FOR);
        ok(self.http.delete(url).send().await.map_err(remote)?, &key).await?;
        Ok(())
    }

    async fn delete(&self, r: &SnapshotRef) -> Result<(), SnapshotError> {
        let object = self.object(r)?;
        let url = DeleteObject::new(&self.bucket, Some(&self.creds), &object).sign(SIGNED_FOR);
        let resp = self.http.delete(url).send().await.map_err(remote)?;
        match ok(resp, &r.0).await {
            Ok(_) | Err(SnapshotError::NotFound(_)) => Ok(()),
            Err(e) => Err(e),
        }
    }
}
