use crate::config::Config;
use axum::{Json, Router, routing::get};
use basera_platform::HostReport;
use basera_server::Principal;
use basera_store::Store;
use std::sync::Arc;
#[cfg(unix)]
use std::{future::Future, io, path::Path};

/// Opens the store under `state_dir` and builds every route the daemon serves.
pub fn app(config: &Config) -> anyhow::Result<Router> {
    create_private_dir(&config.daemon.state_dir)?;
    let db = config.daemon.state_dir.join("basera.db");
    let store =
        Arc::new(Store::open(&db).map_err(|e| anyhow::anyhow!("open {}: {e}", db.display()))?);
    // Until M5 authenticates callers, whoever can open the owner-only socket is the host owner.
    let principal = Principal {
        name: format!("local:{}", whoami()),
        tenant: config.host.owner_tenant.clone(),
        platform_admin: true,
    };
    Ok(basera_server::routes(store, principal)?
        .route("/healthz", get(|| async { "ok" }))
        .route("/doctor", get(doctor)))
}

#[cfg(unix)]
fn whoami() -> u32 {
    // SAFETY: geteuid has no preconditions.
    unsafe { libc::geteuid() }
}

#[cfg(not(unix))]
fn whoami() -> u32 {
    0
}

fn create_private_dir(dir: &std::path::Path) -> std::io::Result<()> {
    let mut b = std::fs::DirBuilder::new();
    b.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut b, 0o700);
    b.create(dir)
}

async fn doctor() -> Result<Json<HostReport>, (axum::http::StatusCode, String)> {
    // Probes fork and run runsc, so keep them off the async workers.
    tokio::task::spawn_blocking(crate::host::report)
        .await
        .map(Json)
        .map_err(|e| (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
}

/// Serves on a Unix socket readable only by the daemon's user, until `shutdown` resolves.
#[cfg(unix)]
pub async fn serve_unix(
    socket: &Path,
    app: Router,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

    // bind() creates the socket under the umask before the chmod below; a 0700 directory
    // closes that window for directories we create.
    if let Some(dir) = socket.parent() {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)?;
    }
    match std::fs::remove_file(socket) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let listener = tokio::net::UnixListener::bind(socket)?;
    std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600))?;
    tracing::info!(socket = %socket.display(), "listening");
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await;
    let _ = std::fs::remove_file(socket);
    result
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn get(socket: &Path, path: &str) -> String {
        let mut s = tokio::net::UnixStream::connect(socket).await.unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: basera\r\nConnection: close\r\n\r\n");
        s.write_all(req.as_bytes()).await.unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).await.unwrap();
        out
    }

    #[tokio::test]
    async fn serves_health_and_doctor_on_private_socket() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("run/basera.sock");
        let mut config = Config::default();
        config.daemon.state_dir = dir.path().join("state");
        config.host.owner_tenant = Some(basera_core::TenantId::new("me").unwrap());
        let app = app(&config).unwrap();
        let state_mode = std::fs::metadata(&config.daemon.state_dir)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(state_mode, 0o700);
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let s2 = sock.clone();
        let server = tokio::spawn(async move {
            serve_unix(&s2, app, async move {
                let _ = rx.await;
            })
            .await
        });
        for _ in 0..100 {
            if sock.exists() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let mode = std::fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        assert!(get(&sock, "/healthz").await.ends_with("ok"));
        let doctor = get(&sock, "/doctor").await;
        let body = doctor.split("\r\n\r\n").nth(1).unwrap();
        let report: HostReport = serde_json::from_str(body).unwrap();
        assert_eq!(report.os, std::env::consts::OS);
        assert!(get(&sock, "/apis").await.contains("\"plural\":\"agents\""));
        tx.send(()).unwrap();
        server.await.unwrap().unwrap();
        assert!(!sock.exists(), "socket removed on shutdown");
    }
}
