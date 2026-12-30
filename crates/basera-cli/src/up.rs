//! `basera up`: the daemon in the foreground with per-user defaults, so trying Basera needs no
//! configuration file, no root and no service manager.

use anyhow::Result;
use basera_core::TenantId;
use baserad::config::{Config, LogFormat};
use std::path::PathBuf;

/// A tenant id from a user name: lowercase, letters, digits and dashes.
pub fn tenant_from_user(user: &str) -> String {
    let mut s: String = user
        .to_ascii_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    s = s.trim_matches('-').chars().take(63).collect();
    if s.is_empty() { "local".into() } else { s }
}

pub async fn run(
    socket: PathBuf,
    tenant: Option<String>,
    allow_without_cgroup: bool,
) -> Result<()> {
    crate::serving();
    let user = std::env::var("USER").unwrap_or_else(|_| "local".into());
    let tenant = TenantId::new(tenant.unwrap_or_else(|| tenant_from_user(&user)))?;
    let mut config = Config::default();
    config.daemon.state_dir = crate::user_dir().join("state");
    config.daemon.socket = socket.clone();
    config.daemon.log_format = LogFormat::Text;
    config.host.owner_tenant = Some(tenant.clone());
    config.light.allow_without_cgroup = allow_without_cgroup;
    let mut config = config.with_env()?;
    // The socket and owner are this command's; env overrides elsewhere still apply.
    config.daemon.socket = socket.clone();
    // Held for the daemon's life: the slot is free again once this process is gone.
    #[cfg(unix)]
    let _slot = match std::env::var_os("BASERA_STATE_SLOTS") {
        Some(root) => {
            let root = PathBuf::from(root);
            let owner = config.cluster.chunk_id.clone().unwrap_or_default();
            let slot = baserad::slots::claim(&root, &owner)?;
            baserad::slots::reset(&slot);
            config.daemon.state_dir = slot.dir.join("state");
            // State from chunks before slots: only once they stop answering and sit idle.
            std::thread::spawn(move || {
                baserad::slots::sweep_legacy(&root, std::time::Duration::from_secs(600))
            });
            Some(slot)
        }
        None => None,
    };
    baserad::logging::init_with_traces(
        &config.daemon.log_level,
        config.daemon.log_format,
        config.tracing.otlp_endpoint.as_deref(),
    )?;

    let report = tokio::task::spawn_blocking(baserad::host::report).await?;
    baserad::server::private_egress_dir(&config);
    let app = baserad::server::app(&config)?;
    let light_ok = cfg!(target_os = "linux")
        && ["landlock", "user-namespaces", "network-namespaces"]
            .iter()
            .all(|n| {
                report
                    .probe(n)
                    .is_some_and(|p| p.status == basera_platform::ProbeStatus::Ok)
            });
    eprintln!();
    eprintln!(
        "  basera is up: tenant {tenant}, state in {}",
        config.daemon.state_dir.display()
    );
    eprintln!("  socket {}", socket.display());
    if light_ok {
        eprintln!("  Light tier ready (kernel {}).", report.kernel);
    } else {
        eprintln!("  Light tier NOT available on this host; `basera doctor` says why.");
        if !cfg!(target_os = "linux") {
            eprintln!("  On macOS or Windows, run Basera in Docker: see the README.");
        }
    }
    eprintln!();
    eprintln!("  Try:  basera exec demo -- sh -c 'uname -a; id; ls /'");
    eprintln!("        claude mcp add basera -- basera mcp");
    eprintln!();
    baserad::server::serve_unix(&socket, app, baserad::server::shutdown_signal()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_names_become_tenants() {
        assert_eq!(tenant_from_user("Mayur.Das"), "mayur-das");
        assert_eq!(tenant_from_user("___"), "local");
        assert_eq!(tenant_from_user("ci-runner"), "ci-runner");
        assert!(TenantId::new(tenant_from_user(&"x".repeat(100))).is_ok());
    }
}
