//! Moving a snapshot through a URL presigned for exactly one key: how chunks upload and
//! download without holding object-storage credentials.

use crate::SnapshotError;
use futures_util::StreamExt;
use std::path::Path;
use std::time::Duration;
use tokio::io::AsyncWriteExt;

/// A client for presigned transfers: a stalled store fails the transfer instead of hanging it.
pub fn client() -> reqwest::Client {
    // ring has no post-quantum key exchange yet; moving providers is a change of its own.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .read_timeout(Duration::from_secs(60))
        .tcp_keepalive(Duration::from_secs(15))
        .build()
        .unwrap_or_default()
}

/// `url` as an absolute URL: a router answers its own blob URLs as paths.
pub fn resolve(base: &str, url: &str) -> String {
    if url.starts_with('/') {
        format!("{}{url}", base.trim_end_matches('/'))
    } else {
        url.to_owned()
    }
}

/// A transport error without its URL: a presigned URL is a credential, never logged.
fn remote(e: reqwest::Error) -> SnapshotError {
    SnapshotError::Remote(e.without_url().to_string())
}

async fn ok(resp: reqwest::Response, what: &str) -> Result<reqwest::Response, SnapshotError> {
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    let body = resp.text().await.unwrap_or_default();
    let detail = format!(
        "{what}: {status}: {}",
        body.chars().take(300).collect::<String>()
    );
    Err(match status.as_u16() {
        404 => SnapshotError::NotFound(what.to_owned()),
        // An expired URL, a timeout or throttling may pass on a retry; other 4xx never will.
        403 | 408 | 429 => SnapshotError::Remote(detail),
        400..=499 => SnapshotError::Refused(detail),
        _ => SnapshotError::Remote(detail),
    })
}

/// Streams `file` to a presigned PUT.
pub async fn put_file(http: &reqwest::Client, url: &str, file: &Path) -> Result<(), SnapshotError> {
    let size = tokio::fs::metadata(file).await?.len();
    let f = tokio::fs::File::open(file).await?;
    let body = reqwest::Body::wrap_stream(tokio_util::io::ReaderStream::new(f));
    let resp = http
        .put(url)
        .header(reqwest::header::CONTENT_LENGTH, size)
        .body(body)
        .send()
        .await
        .map_err(remote)?;
    ok(resp, "upload").await.map(drop)
}

/// Streams a presigned GET into `into`, which appears only once complete.
pub async fn get_file(http: &reqwest::Client, url: &str, into: &Path) -> Result<(), SnapshotError> {
    let resp = http.get(url).send().await.map_err(remote)?;
    let resp = ok(resp, "download").await?;
    let tmp = into.with_extension("partial");
    let result = async {
        let mut out = tokio::fs::File::create(&tmp).await?;
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            out.write_all(&chunk.map_err(remote)?).await?;
        }
        out.sync_all().await?;
        tokio::fs::rename(&tmp, into).await?;
        Ok(())
    }
    .await;
    if result.is_err() {
        let _ = tokio::fs::remove_file(&tmp).await;
    }
    result
}
