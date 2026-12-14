//! Stopping a router without failing calls.

use crate::state::Router;
use std::time::Duration;

/// How a router stops once asked to.
#[derive(Debug, Clone, Copy)]
pub struct Drain {
    /// How long it keeps serving after readiness fails, while load balancers stop sending to it.
    pub delay: Duration,
    /// How long calls still in flight then get to finish; streams and WebSockets open after that
    /// are closed.
    pub timeout: Duration,
}

/// What stopping left behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Drained {
    /// Every call finished.
    Clean,
    /// Calls were still open at the timeout and are closed with the process.
    Cut,
}

/// Serves each listener's app until `signal`, then stops: `/readyz` fails at once while calls are
/// still served for `drain.delay`; then no new connection is accepted, endless streams end, and
/// calls in flight (WebSockets included) get `drain.timeout` to finish.
pub async fn serve<L>(
    r: &Router,
    listeners: Vec<(L, axum::Router)>,
    signal: impl Future<Output = ()>,
    drain: Drain,
) -> std::io::Result<Drained>
where
    L: axum::serve::Listener,
    L::Addr: std::fmt::Debug,
{
    let stop = tokio_util::sync::CancellationToken::new();
    let mut servers = tokio::task::JoinSet::new();
    for (l, app) in listeners {
        let stop = stop.clone();
        let app = app.layer(axum::middleware::map_response_with_state(
            r.clone(),
            close_when_draining,
        ));
        servers.spawn(async move {
            axum::serve(l, app)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await
        });
    }
    tokio::select! {
        _ = signal => {}
        Some(done) = servers.join_next() => {
            stop.cancel();
            return done.map_err(std::io::Error::other)?.map(|_| Drained::Clean);
        }
    }
    r.start_draining();
    tokio::time::sleep(drain.delay).await;
    stop.cancel();
    r.stop_streams();
    r.splices().close();
    let finished = tokio::time::timeout(drain.timeout, async {
        while servers.join_next().await.is_some() {}
        r.splices().wait().await;
    })
    .await;
    if finished.is_ok() {
        return Ok(Drained::Clean);
    }
    // Time is up: close what is still open rather than leave it to the process's exit.
    servers.abort_all();
    r.cut_splices();
    while servers.join_next().await.is_some() {}
    let _ = tokio::time::timeout(Duration::from_secs(1), r.splices().wait()).await;
    Ok(Drained::Cut)
}

/// While draining, every answer closes its connection, so kept-alive clients reconnect to
/// another router before this one stops accepting.
async fn close_when_draining(
    axum::extract::State(r): axum::extract::State<Router>,
    mut resp: axum::response::Response,
) -> axum::response::Response {
    // A WebSocket's switch keeps its own `Connection: upgrade`.
    if r.draining() && resp.status() != axum::http::StatusCode::SWITCHING_PROTOCOLS {
        resp.headers_mut().insert(
            axum::http::header::CONNECTION,
            axum::http::HeaderValue::from_static("close"),
        );
    }
    resp
}
