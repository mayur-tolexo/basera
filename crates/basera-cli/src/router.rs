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

pub async fn run(a: RouterArgs) -> anyhow::Result<()> {
    let dsn = read(&a.store_dsn_file)?;
    let secret = read(&a.cluster_secret_file)?;
    anyhow::ensure!(
        secret.len() >= 32,
        "the cluster secret must be at least 32 characters"
    );
    let need = Need {
        cpu_millis: basera_core::quantity::parse_cpu(&a.default_cpu).context("--default-cpu")?
            as i64,
        memory_bytes: basera_core::quantity::parse_memory(&a.default_memory)
            .context("--default-memory")? as i64,
    };
    let store = Arc::new(PgStore::connect(&dsn).await.context("cluster store")?);
    store.migrate().await.context("cluster store migration")?;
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
            cluster_secret: secret,
            refresh: Duration::from_secs(a.refresh.max(1)),
            default_need: need,
            token_cache_ttl: Duration::from_secs(30),
        },
    )
    .await?;
    router.refresh_chunks().await.context("read chunks")?;
    router.spawn_background();
    let listener = tokio::net::TcpListener::bind(&a.listen)
        .await
        .with_context(|| format!("listen on {}", a.listen))?;
    eprintln!("basera router: serving the API on {}", a.listen);
    axum::serve(listener, basera_router::api(router))
        .with_graceful_shutdown(baserad::server::shutdown_signal())
        .await?;
    Ok(())
}
