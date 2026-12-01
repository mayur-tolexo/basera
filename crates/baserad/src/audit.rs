//! Where the daemon's audit trail goes besides its journal and `GET /audit`: the sinks in
//! `[audit] sinks` (a signed webhook, a JSON-lines file, stdout), each at least once and in
//! order; and, on a chunk, its router, so the cluster keeps what a lost chunk wrote.

use crate::config::{AuditSection, AuditSink};
use basera_server::export::Entry;
use basera_store::Store;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The router takes at most this many entries a shipment.
const MAX_SHIP: i64 = 1000;

/// POSTs `entries` as a CloudEvents batch, signed the Standard Webhooks way when `secret` is set;
/// any 2xx is delivered.
pub async fn post_webhook(
    http: &reqwest::Client,
    url: &str,
    secret: Option<&str>,
    origin: &str,
    entries: &[Entry],
) -> Result<bool, String> {
    let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
        return Ok(true);
    };
    let events: Vec<_> = entries.iter().map(|e| e.cloud_event(origin)).collect();
    let body = serde_json::to_vec(&events).map_err(|e| e.to_string())?;
    // The same entries keep the same message id, so a receiver can drop a retried delivery.
    let id = format!("audit-{}-{}", first.cursor, last.cursor);
    let mut req = http.post(url).header(
        reqwest::header::CONTENT_TYPE,
        basera_core::audit::BATCH_CONTENT_TYPE,
    );
    for (k, v) in basera_core::webhooks::headers(secret, &id, chrono_now(), &body) {
        req = req.header(k, v);
    }
    let resp = req
        .body(body)
        .send()
        .await
        .map_err(|e| e.without_url().to_string())?;
    if resp.status().is_success() {
        Ok(true)
    } else {
        Err(format!("audit webhook: {}", resp.status()))
    }
}

fn chrono_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

/// Writes one CloudEvent per line, then flushes to disk: a crash after this resends nothing
/// already written, a crash before it resends the batch.
fn write_lines(out: &mut impl Write, origin: &str, entries: &[Entry]) -> std::io::Result<()> {
    let mut buf = Vec::new();
    for e in entries {
        serde_json::to_writer(&mut buf, &e.cloud_event(origin))?;
        buf.push(b'\n');
    }
    out.write_all(&buf)?;
    out.flush()
}

fn append(path: &Path, origin: &str, entries: &[Entry]) -> std::io::Result<()> {
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    write_lines(&mut f, origin, entries)?;
    f.sync_data()
}

/// Each sink's name: its cursor file is `audit-<name>.cursor` in the state directory.
pub fn sink_names(sinks: &[AuditSink]) -> anyhow::Result<Vec<String>> {
    let mut names: Vec<String> = Vec::new();
    for s in sinks {
        let n = s.name();
        if names.contains(&n) {
            anyhow::bail!("audit.sinks: two sinks are called {n:?}; give each a name");
        }
        if n.is_empty() || !n.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
            anyhow::bail!("audit.sinks: {n:?} is not a name of letters, digits and hyphens");
        }
        names.push(n);
    }
    Ok(names)
}

/// Starts delivering the audit trail to every configured sink.
pub fn spawn_sinks(cfg: &AuditSection, store: &Arc<Store>, state_dir: &Path) -> anyhow::Result<()> {
    let origin = cfg.origin();
    for (sink, name) in cfg.sinks.iter().zip(sink_names(&cfg.sinks)?) {
        let cursor = state_dir.join(format!("audit-{name}.cursor"));
        let (store, origin) = (store.clone(), origin.clone());
        match sink {
            AuditSink::Webhook {
                url, secret_file, ..
            } => {
                let secret = secret_file
                    .as_ref()
                    .map(|f| {
                        std::fs::read_to_string(f)
                            .map(|s| s.trim().to_owned())
                            .map_err(|e| {
                                anyhow::anyhow!("audit.sinks secret_file {}: {e}", f.display())
                            })
                    })
                    .transpose()?;
                let (http, url) = (basera_snapshot::presigned::client(), url.clone());
                tokio::spawn(basera_server::export::pump(
                    store,
                    cursor,
                    cfg.batch,
                    move |es| {
                        let (http, url, secret, origin) =
                            (http.clone(), url.clone(), secret.clone(), origin.clone());
                        async move { post_webhook(&http, &url, secret.as_deref(), &origin, &es).await }
                    },
                ));
            }
            AuditSink::File { path, .. } => {
                let path = path.clone();
                tokio::spawn(basera_server::export::pump(
                    store,
                    cursor,
                    cfg.batch,
                    move |es| {
                        let (path, origin) = (path.clone(), origin.clone());
                        async move {
                            tokio::task::spawn_blocking(move || append(&path, &origin, &es))
                                .await
                                .map_err(|e| e.to_string())?
                                .map(|()| true)
                                .map_err(|e| format!("audit file: {e}"))
                        }
                    },
                ));
            }
            AuditSink::Stdout { .. } => {
                tokio::spawn(basera_server::export::pump(
                    store,
                    cursor,
                    cfg.batch,
                    move |es| {
                        let r = write_lines(&mut std::io::stdout().lock(), &origin, &es)
                            .map(|()| true)
                            .map_err(|e| format!("audit stdout: {e}"));
                        std::future::ready(r)
                    },
                ));
            }
        }
    }
    Ok(())
}

/// Ships the journal to this chunk's router. Until the routers keep the audit trail, nothing
/// moves and the chunk asks again a minute later.
pub fn spawn_ship(
    store: Arc<Store>,
    state_dir: PathBuf,
    router: basera_cluster::RouterClient,
    batch: i64,
) {
    let router = Arc::new(router);
    tokio::spawn(basera_server::export::pump(
        store,
        state_dir.join("journal-ship.cursor"),
        batch.min(MAX_SHIP),
        move |es| {
            let router = router.clone();
            async move { router.ship_journal(&es).await.map_err(|e| e.to_string()) }
        },
    ));
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderMap;

    fn entry(seq: i64) -> Entry {
        serde_json::from_value(serde_json::json!({
            "tenant": "acme", "agent": "a", "uid": "u1", "seq": seq, "at": "2026-12-01T00:00:00Z",
            "type": "tool_call", "principal": "token:ci", "detail": {"tool": "exec"},
            "cursor": 40 + seq,
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn webhook_batches_are_signed_cloud_events_and_a_refusal_is_an_error() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(Vec<String>, Vec<u8>)>();
        let app = axum::Router::new()
            .route(
                "/ok",
                axum::routing::post(move |h: HeaderMap, b: axum::body::Bytes| {
                    let get = |k: &str| {
                        h.get(k)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_owned()
                    };
                    let seen = [
                        "webhook-id",
                        "webhook-timestamp",
                        "webhook-signature",
                        "content-type",
                    ]
                    .map(get)
                    .to_vec();
                    let _ = tx.send((seen, b.to_vec()));
                    async { "ok" }
                }),
            )
            .route(
                "/down",
                axum::routing::post(|| async { axum::http::StatusCode::SERVICE_UNAVAILABLE }),
            );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, app).await });
        let http = basera_snapshot::presigned::client();
        let ok = post_webhook(
            &http,
            &format!("{base}/ok"),
            Some("s3cret"),
            "node-1",
            &[entry(1), entry(2)],
        )
        .await;
        assert_eq!(ok, Ok(true));
        let (h, body) = rx.recv().await.unwrap();
        assert_eq!(h[0], "audit-41-42");
        assert_eq!(
            h[2],
            basera_core::webhooks::sign("s3cret", &h[0], h[1].parse().unwrap(), &body)
        );
        assert_eq!(h[3], "application/cloudevents-batch+json");
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v[0]["id"], "u1:1");
        assert_eq!(v[1]["source"], "basera://node-1/acme/a");
        assert_eq!(v[1]["type"], "dev.basera.agent.tool_call");
        let down = post_webhook(&http, &format!("{base}/down"), None, "n", &[entry(1)]).await;
        assert!(down.is_err(), "{down:?}");
    }

    #[test]
    fn a_file_gets_one_cloud_event_per_line_appended() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        append(&path, "node-1", &[entry(1), entry(2)]).unwrap();
        append(&path, "node-1", &[entry(3)]).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        let ids: Vec<String> = text
            .lines()
            .map(|l| {
                serde_json::from_str::<serde_json::Value>(l).unwrap()["id"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect();
        assert_eq!(ids, ["u1:1", "u1:2", "u1:3"]);
    }

    #[test]
    fn sinks_need_distinct_names() {
        let parse = |toml: &str| -> AuditSection {
            use figment::providers::Format;
            figment::Figment::from(figment::providers::Toml::string(toml))
                .extract()
                .unwrap()
        };
        let two = parse(
            r#"
            [[sinks]]
            kind = "webhook"
            url = "https://audit.example.com/in"
            [[sinks]]
            kind = "file"
            path = "/var/log/basera/audit.jsonl"
            [[sinks]]
            kind = "stdout"
            "#,
        );
        assert_eq!(
            sink_names(&two.sinks).unwrap(),
            ["webhook", "file", "stdout"]
        );
        let clash = parse(
            r#"
            [[sinks]]
            kind = "stdout"
            [[sinks]]
            kind = "stdout"
            "#,
        );
        assert!(sink_names(&clash.sinks).is_err());
        let named = parse(
            r#"
            [[sinks]]
            kind = "stdout"
            [[sinks]]
            kind = "stdout"
            name = "copy"
            "#,
        );
        assert_eq!(sink_names(&named.sinks).unwrap(), ["stdout", "copy"]);
    }
}
