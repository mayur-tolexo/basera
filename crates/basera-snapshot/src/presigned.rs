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

/// Uploads larger than this go in parts when the router offers them; one PUT stops at 5 GiB.
pub const PARTS_ABOVE: u64 = 1 << 30;
/// Parts in flight at once; each streams from its own range of the file.
const PARTS_AT_ONCE: usize = 4;
const PART_TRIES: usize = 3;
/// The largest object one PUT can make.
const ONE_PUT_MAX: u64 = 5 << 30;
const CALL_TIMEOUT: Duration = Duration::from_secs(60);
/// The store may take minutes to join many parts, sending only whitespace until it has.
const COMPLETE_TIMEOUT: Duration = Duration::from_secs(15 * 60);

/// A router's grant to upload one snapshot in parts, used through `base`'s upload endpoints.
#[derive(Debug, Clone)]
pub struct Parts {
    pub base: String,
    pub grant: String,
}

/// `put_file`, or in parts through `parts` when the file is too large for one PUT.
pub async fn put_file_or_parts(
    http: &reqwest::Client,
    url: &str,
    file: &Path,
    parts: Option<&Parts>,
) -> Result<(), SnapshotError> {
    let size = tokio::fs::metadata(file).await?.len();
    match parts {
        Some(p) if size > PARTS_ABOVE => match put_file_in_parts(http, p, file).await {
            // A router replica from before uploads in parts, mid rollout.
            Err(SnapshotError::NotFound(e)) if size <= ONE_PUT_MAX => {
                tracing::warn!(error = %e, "no upload in parts; uploading in one PUT");
                put_file(http, url, file).await
            }
            r => r,
        },
        _ => put_file(http, url, file).await,
    }
}

/// Uploads `file` in parts: each part is retried on its own, and a part that still fails drops
/// the upload so its parts don't linger in the store.
pub async fn put_file_in_parts(
    http: &reqwest::Client,
    p: &Parts,
    file: &Path,
) -> Result<(), SnapshotError> {
    use futures_util::TryStreamExt;
    let size = tokio::fs::metadata(file).await?.len();
    let started = call(
        http,
        p,
        "start",
        serde_json::json!({"size": size}),
        CALL_TIMEOUT,
    )
    .await?;
    let (Some(upload), Some(part_size)) = (
        started["upload_id"].as_str().map(str::to_owned),
        started["part_size"].as_u64().filter(|s| *s > 0),
    ) else {
        return Err(SnapshotError::Remote("the router started no upload".into()));
    };
    let count = size.div_ceil(part_size).max(1);
    let etags: Result<Vec<String>, _> = futures_util::stream::iter(1..=count)
        .map(|n| part(http, p, &upload, file, n, part_size, size))
        .buffered(PARTS_AT_ONCE)
        .try_collect()
        .await;
    let etags = match etags {
        Ok(etags) => etags,
        Err(e) => {
            let body = serde_json::json!({"upload_id": upload});
            let _ = call(http, p, "abort", body, CALL_TIMEOUT).await;
            return Err(e);
        }
    };
    // Not aborted on failure: a complete that timed out may still finish in the store, and
    // the bucket's lifecycle rule drops one that didn't.
    let body = serde_json::json!({"upload_id": upload, "etags": etags});
    call(http, p, "complete", body, COMPLETE_TIMEOUT)
        .await
        .map(drop)
}

async fn part(
    http: &reqwest::Client,
    p: &Parts,
    upload: &str,
    file: &Path,
    n: u64,
    part_size: u64,
    size: u64,
) -> Result<String, SnapshotError> {
    let mut last = SnapshotError::Remote(format!("part {n} was never tried"));
    for _ in 0..PART_TRIES {
        match try_part(http, p, upload, file, n, part_size, size).await {
            Ok(etag) => return Ok(etag),
            Err(e @ (SnapshotError::Refused(_) | SnapshotError::Io(_))) => return Err(e),
            Err(e) => last = e,
        }
    }
    Err(last)
}

async fn try_part(
    http: &reqwest::Client,
    p: &Parts,
    upload: &str,
    file: &Path,
    n: u64,
    part_size: u64,
    size: u64,
) -> Result<String, SnapshotError> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    // Asked for each try: an expired URL is simply asked for again.
    let got = call(
        http,
        p,
        "part",
        serde_json::json!({"upload_id": upload, "part": n}),
        CALL_TIMEOUT,
    )
    .await?;
    let url = got["url"]
        .as_str()
        .ok_or_else(|| SnapshotError::Remote("the router gave no part URL".into()))?;
    let url = resolve(&p.base, url);
    let offset = (n - 1) * part_size;
    let len = part_size.min(size - offset);
    let mut f = tokio::fs::File::open(file).await?;
    f.seek(std::io::SeekFrom::Start(offset)).await?;
    let body = reqwest::Body::wrap_stream(tokio_util::io::ReaderStream::new(f.take(len)));
    let resp = http
        .put(url)
        .header(reqwest::header::CONTENT_LENGTH, len)
        .timeout(transfer_timeout(len))
        .body(body)
        .send()
        .await
        .map_err(remote)?;
    let resp = ok(resp, "upload part").await?;
    resp.headers()
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
        .ok_or_else(|| SnapshotError::Remote(format!("part {n} came back with no ETag")))
}

async fn call(
    http: &reqwest::Client,
    p: &Parts,
    op: &str,
    body: serde_json::Value,
    timeout: Duration,
) -> Result<serde_json::Value, SnapshotError> {
    let url = format!(
        "{}/cluster/v1/uploads/{}/{op}",
        p.base.trim_end_matches('/'),
        p.grant
    );
    let resp = http
        .post(url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body.to_string())
        .timeout(timeout)
        .send()
        .await
        .map_err(remote)?;
    let resp = ok(resp, op).await?;
    let text = resp.text().await.map_err(remote)?;
    if text.is_empty() {
        return Ok(serde_json::Value::Null);
    }
    serde_json::from_str(&text).map_err(|e| SnapshotError::Remote(format!("{op}: {e}")))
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
