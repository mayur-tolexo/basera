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

/// A client for snapshot transfers: no read timeout, which on an upload also runs while the body
/// is sent, so a snapshot that takes longer than it to upload could never be kept.
pub fn transfer_client() -> reqwest::Client {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .tcp_keepalive(Duration::from_secs(15))
        .build()
        .unwrap_or_default()
}

/// The most a transfer of `size` bytes may take, at 1 MiB/s; a stalled one fails much sooner
/// (`put_file_within`).
pub fn transfer_timeout(size: u64) -> Duration {
    Duration::from_secs(120 + size / (1 << 20))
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
    put_file_within(http, url, file, STALL, ANSWER).await
}

/// Seconds an upload may send nothing before it fails.
const STALL: Duration = Duration::from_secs(60);
/// Seconds the store may take to answer once it has every byte.
const ANSWER: Duration = Duration::from_secs(120);

/// `put_file`, failing once no byte has gone out for `stall`, or no answer has come `answer`
/// after the last.
pub async fn put_file_within(
    http: &reqwest::Client,
    url: &str,
    file: &Path,
    stall: Duration,
    answer: Duration,
) -> Result<(), SnapshotError> {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    let size = tokio::fs::metadata(file).await?.len();
    let f = tokio::fs::File::open(file).await?;
    let start = tokio::time::Instant::now();
    // Milliseconds since `start` of the last byte handed to the connection, and how many.
    let (last, sent) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let (l, n) = (last.clone(), sent.clone());
    let stream = tokio_util::io::ReaderStream::new(f).inspect(move |chunk| {
        if let Ok(c) = chunk {
            n.fetch_add(c.len() as u64, Ordering::SeqCst);
            l.store(start.elapsed().as_millis() as u64, Ordering::SeqCst);
        }
    });
    let send = http
        .put(url)
        .header(reqwest::header::CONTENT_LENGTH, size)
        .timeout(transfer_timeout(size))
        .body(reqwest::Body::wrap_stream(stream))
        .send();
    let watch = async {
        let tick = (stall.min(answer) / 4).max(Duration::from_millis(50));
        loop {
            tokio::time::sleep(tick).await;
            let quiet = start
                .elapsed()
                .saturating_sub(Duration::from_millis(last.load(Ordering::SeqCst)));
            let limit = if sent.load(Ordering::SeqCst) >= size {
                answer
            } else {
                stall
            };
            if quiet >= limit {
                return SnapshotError::Remote(format!(
                    "upload made no progress for {}s",
                    quiet.as_secs()
                ));
            }
        }
    };
    tokio::select! {
        resp = send => ok(resp.map_err(remote)?, "upload").await.map(drop),
        e = watch => Err(e),
    }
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
