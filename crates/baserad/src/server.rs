use axum::{Json, Router, routing::get};
use basera_platform::HostReport;
#[cfg(unix)]
use std::{future::Future, io, path::Path};

pub fn router() -> Router {
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/doctor", get(doctor))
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
    let result = axum::serve(listener, router())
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
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let s2 = sock.clone();
        let server = tokio::spawn(async move {
            serve_unix(&s2, async move {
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
        tx.send(()).unwrap();
        server.await.unwrap().unwrap();
        assert!(!sock.exists(), "socket removed on shutdown");
    }
}
