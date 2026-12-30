use baserad::config::Config;
use clap::Parser;
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(name = "baserad", version, about = "The Basera daemon")]
struct Args {
    /// Config file; defaults to /etc/basera/basera.toml when it exists.
    #[arg(short, long, env = "BASERA_CONFIG")]
    config: Option<PathBuf>,
}

fn main() -> anyhow::Result<()> {
    #[cfg(unix)]
    baserad::init::if_pid1();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run())
}

async fn run() -> anyhow::Result<()> {
    let args = Args::parse();
    let config = Config::load(args.config.as_deref())?;
    baserad::logging::init_with_traces(
        &config.daemon.log_level,
        config.daemon.log_format,
        config.tracing.otlp_endpoint.as_deref(),
    )?;

    let report = tokio::task::spawn_blocking(baserad::host::report).await?;
    tracing::info!(os = %report.os, kernel = %report.kernel, arch = %report.arch, "starting baserad");
    for p in &report.probes {
        tracing::info!(probe = %p.name, status = ?p.status, detail = %p.detail, "host probe");
    }
    if config.host.owner_tenant.is_none() {
        tracing::warn!(
            "host.owner_tenant is unset: access-control runtimes (Light tier) are refused"
        );
    }

    serve(&config).await
}

#[cfg(unix)]
async fn serve(config: &Config) -> anyhow::Result<()> {
    use anyhow::Context;
    baserad::server::private_egress_dir(config);
    let app = baserad::server::app(config)?;
    baserad::server::serve_unix(
        &config.daemon.socket,
        app,
        baserad::server::shutdown_signal(),
    )
    .await
    .with_context(|| format!("serve on {}", config.daemon.socket.display()))?;
    tracing::info!("stopped");
    Ok(())
}

#[cfg(not(unix))]
async fn serve(_: &Config) -> anyhow::Result<()> {
    anyhow::bail!("baserad needs a Unix socket; this platform is not supported yet")
}
