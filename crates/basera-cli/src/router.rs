use crate::RouterArgs;
use anyhow::Context;
use basera_cluster::{ClusterStore, Need, PgStore};
use basera_router::{Router, RouterConfig};
use std::sync::Arc;
use std::time::Duration;

fn read(path: &std::path::Path) -> anyhow::Result<String> {
    Ok(std::fs::read_to_string(path)
        .with_context(|| format!("read {}", path.display()))?
        .trim()
        .to_owned())
}

fn router_key(file: &std::path::Path) -> anyhow::Result<String> {
    let key = read(file)?;
    anyhow::ensure!(
        key.len() >= 32,
        "the router key (cluster secret) must be at least 32 characters"
    );
    Ok(key)
}

pub fn pool_secret(file: &std::path::Path, pool: &str) -> anyhow::Result<()> {
    println!(
        "{}",
        basera_router::pools::pool_secret(&router_key(file)?, pool)
    );
    Ok(())
}

/// The snapshot store the router flags describe: chunks reach it only through URLs the
/// routers presign.
fn snapshots(
    a: &RouterArgs,
    key: &str,
) -> anyhow::Result<Option<Arc<dyn basera_snapshot::SnapshotStore>>> {
    let Some(kind) = &a.snapshots_kind else {
        return Ok(None);
    };
    match kind.as_str() {
        "local" => {
            let dir = a
                .snapshots_dir
                .clone()
                .context("--snapshots-kind local needs --snapshots-dir")?;
            Ok(Some(Arc::new(
                basera_snapshot::LocalStore::new(dir)
                    .with_signing(basera_router::pools::blob_key(key)),
            )))
        }
        "s3" => {
            let file = a
                .s3_credentials_file
                .as_ref()
                .context("--snapshots-kind s3 needs --s3-credentials-file")?;
            let text = std::fs::read_to_string(file)
                .with_context(|| format!("read {}", file.display()))?;
            let (access_key, secret_key) = basera_snapshot::parse_credentials(&text)?;
            let store = basera_snapshot::S3Store::new(basera_snapshot::S3Config {
                endpoint: a
                    .s3_endpoint
                    .clone()
                    .context("--snapshots-kind s3 needs --s3-endpoint")?,
                region: a.s3_region.clone(),
                bucket: a
                    .s3_bucket
                    .clone()
                    .context("--snapshots-kind s3 needs --s3-bucket")?,
                prefix: a.s3_prefix.clone(),
                access_key,
                secret_key,
                path_style: a.s3_path_style,
            })
            .map_err(|e| anyhow::anyhow!("snapshot store: {e}"))?;
            Ok(Some(Arc::new(store)))
        }
        other => anyhow::bail!("--snapshots-kind {other:?}: use local or s3"),
    }
}

pub async fn run(a: RouterArgs) -> anyhow::Result<()> {
    crate::serving();
    let dsn = read(&a.store_dsn_file)?;
    let secret = router_key(&a.cluster_secret_file)?;
    let pools = a
        .pools
        .iter()
        .filter(|p| !p.is_empty())
        .map(|p| basera_router::pools::parse_pool_flag(p).map_err(anyhow::Error::msg))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let snapshots = snapshots(&a, &secret)?;
    let scales = a
        .pool_scales
        .iter()
        .filter(|p| !p.is_empty())
        .map(|p| basera_router::scale::parse_scale_flag(p).map_err(anyhow::Error::msg))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let kube = basera_router::scale::KubeApi::in_cluster()
        .map_err(|e| anyhow::anyhow!("kubernetes service account: {e}"))?
        .map(Arc::new);
    let plugins = match &a.plugins {
        Some(f) => basera_router::plugins::Plugins::load(&read(f)?)
            .map_err(|e| anyhow::anyhow!("--plugins {}: {e}", f.display()))?,
        None => basera_router::plugins::Plugins::default(),
    };
    let hook_secret = a
        .event_webhook_secret_file
        .as_deref()
        .map(read)
        .transpose()?;
    let mut sinks: Vec<Arc<dyn basera_router::events::EventSink>> = Vec::new();
    for w in a.event_webhooks.iter().filter(|w| !w.is_empty()) {
        let (name, url) = w
            .split_once('=')
            .with_context(|| format!("--event-webhook {w:?}: use <name>=<url>"))?;
        sinks.push(Arc::new(
            basera_router::events::WebhookSink::new(name, url, hook_secret.clone())
                .map_err(anyhow::Error::msg)?
                .with_journal(a.event_webhook_audit)
                .with_origin(&a.cluster_name),
        ));
    }
    let need = Need {
        cpu_millis: basera_core::quantity::parse_cpu(&a.default_cpu).context("--default-cpu")?
            as i64,
        memory_bytes: basera_core::quantity::parse_memory(&a.default_memory)
            .context("--default-memory")? as i64,
        disk_bytes: 0,
        devices: Default::default(),
    };
    // Postgres often starts after the router (one Helm release, one compose file): wait for it.
    let store = retry_until(Duration::from_secs(120), Duration::from_secs(2), || async {
        let s = PgStore::connect(&dsn).await.context("cluster store")?;
        s.migrate().await.context("cluster store migration")?;
        Ok(s)
    })
    .await
    .map(Arc::new)?;
    for p in &pools {
        store
            .put_pool(p)
            .await
            .with_context(|| format!("create pool {}", p.id))?;
    }
    // The flags are the whole set they manage: a flag removed stops resizing its pool.
    store
        .sync_flag_scalings(&scales)
        .await
        .context("size pools (--pool-scale)")?;
    if let Some(f) = &a.admin_token_file {
        let row = basera_router::tokens::admin_row(&read(f)?, &a.admin_tenant)
            .map_err(anyhow::Error::msg)?;
        store
            .put_token(&row)
            .await
            .context("register the admin token")?;
    }
    let router = Router::new(
        store,
        RouterConfig {
            router_key: secret,
            snapshots,
            refresh: Duration::from_secs(a.refresh.max(1)),
            default_need: need,
            token_cache_ttl: Duration::from_secs(30),
            lost_after: Duration::from_secs(a.lost_after),
            // Never before an agent moved off it stops waiting for its copy.
            forget_lost_after: Duration::from_secs(a.rescue_retention.max(86400)),
            move_after: Duration::from_secs(a.move_after),
            rescue_retention: Duration::from_secs(a.rescue_retention),
            release_suspended_after: Duration::from_secs(a.release_suspended_after),
            snapshot_gc_every: Duration::from_secs(a.snapshot_gc_every),
            snapshot_gc_grace: Duration::from_secs(a.snapshot_gc_grace),
            controller_every: Duration::from_secs(2),
            stale_start_after: Duration::from_secs(600),
            event_sinks: sinks,
            event_retention: Duration::from_secs(7 * 86400),
            plugins,
            scale_every: Duration::from_secs(5),
            kube,
            scale_secret: a
                .scale_webhook_secret_file
                .as_deref()
                .map(read)
                .transpose()?,
            audit: a.audit || a.event_webhook_audit,
            cluster_name: a.cluster_name.clone(),
            capacity_wait: Duration::from_secs(a.capacity_wait),
            preview_domain: a.preview_domain.clone().filter(|d| !d.is_empty()),
            chunk_retry: Duration::from_secs(a.chunk_retry),
        },
    )
    .await?;
    router.refresh_chunks().await.context("read chunks")?;
    router.spawn_background();
    let listener = tokio::net::TcpListener::bind(&a.listen)
        .await
        .with_context(|| format!("listen on {}", a.listen))?;
    let mut listeners = vec![(
        baserad::server::nodelay(listener),
        basera_router::api(router.clone()),
    )];
    if let Some(addr) = &a.gateway_listen {
        let app = basera_router::gateway::gateway(
            router.clone(),
            basera_router::gateway::GatewayConfig {
                tenant: a.gateway_tenant.clone(),
                agent_header: a.gateway_agent_header.to_ascii_lowercase(),
            },
        );
        let l = tokio::net::TcpListener::bind(addr)
            .await
            .with_context(|| format!("gateway listener on {addr}"))?;
        eprintln!("basera router: serving gateway tool calls on {addr}");
        listeners.push((baserad::server::nodelay(l), app));
    }
    if let Some(addr) = &a.metrics_listen {
        let app = basera_router::scale::metrics(router.clone());
        let l = tokio::net::TcpListener::bind(addr)
            .await
            .with_context(|| format!("metrics listener on {addr}"))?;
        eprintln!("basera router: serving metrics on {addr}");
        tokio::spawn(async move {
            if let Err(e) = axum::serve(baserad::server::nodelay(l), app).await {
                eprintln!("basera router: metrics listener stopped: {e}");
            }
        });
    }
    eprintln!("basera router: serving the API on {}", a.listen);
    let drain = basera_router::drain::Drain {
        delay: Duration::from_secs(a.drain_delay),
        timeout: Duration::from_secs(a.drain_timeout),
    };
    let signal = async move {
        baserad::server::shutdown_signal().await;
        eprintln!(
            "basera router: stopping: not ready, serving {}s more, then {}s for calls in flight",
            drain.delay.as_secs(),
            drain.timeout.as_secs()
        );
    };
    match basera_router::drain::serve(&router, listeners, signal, drain).await? {
        basera_router::drain::Drained::Clean => eprintln!("basera router: stopped"),
        basera_router::drain::Drained::Cut => {
            eprintln!("basera router: stopped, closing calls still open")
        }
    }
    Ok(())
}

/// Runs `f` until it succeeds or `patience` has passed, then returns its last error.
async fn retry_until<T, F, Fut>(patience: Duration, delay: Duration, mut f: F) -> anyhow::Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<T>>,
{
    let deadline = std::time::Instant::now() + patience;
    loop {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) if std::time::Instant::now() + delay < deadline => {
                eprintln!("basera router: waiting for the cluster store: {e:#}");
                tokio::time::sleep(delay).await;
            }
            Err(e) => return Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[tokio::test]
    async fn retries_until_the_store_answers() {
        let mut tries = 0;
        let r = retry_until(Duration::from_secs(5), Duration::ZERO, || {
            tries += 1;
            let ok = tries >= 3;
            async move {
                if ok {
                    Ok(tries)
                } else {
                    Err(anyhow::anyhow!("down"))
                }
            }
        })
        .await;
        assert_eq!(r.unwrap(), 3);
    }

    #[tokio::test]
    async fn gives_up_with_the_last_error() {
        let r: anyhow::Result<()> = retry_until(
            Duration::from_millis(30),
            Duration::from_millis(5),
            || async { Err(anyhow::anyhow!("still down")) },
        )
        .await;
        assert_eq!(r.unwrap_err().to_string(), "still down");
    }
}
