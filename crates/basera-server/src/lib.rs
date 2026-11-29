//! The generic resource API (RFC-0001, "API"). Every kind, built-in or defined by a
//! `ResourceDefinition`, goes through the same handlers, store and journal.

mod error;
mod handlers;
mod principal;
mod registry;
mod watch;

use axum::Router;
use axum::routing::get;
use basera_store::Store;
use std::sync::Arc;

pub use error::ApiErr;
pub use principal::Principal;
pub use registry::Registry;

#[derive(Debug, Clone)]
pub struct AppState {
    pub store: Arc<Store>,
    pub registry: Arc<Registry>,
}

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("load resource definitions: {0}")]
    Load(String),
}

/// Routes for the resource API. `principal` is every caller's identity until M5 adds
/// authentication; the daemon serves these only on its owner-only Unix socket.
pub fn routes(store: Arc<Store>, principal: Principal) -> Result<Router, ServerError> {
    let registry = Arc::new(Registry::load(&store).map_err(ServerError::Load)?);
    let state = AppState { store, registry };
    Ok(Router::new()
        .route("/apis", get(handlers::discovery))
        .route("/apis/{group}/{version}/{plural}", get(handlers::list))
        .route(
            "/apis/{group}/{version}/{plural}/{name}",
            get(handlers::get_one)
                .put(handlers::put_one)
                .delete(handlers::delete_one),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/status",
            axum::routing::put(handlers::put_status),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/events",
            get(handlers::events),
        )
        .layer(axum::Extension(principal))
        .with_state(state))
}

#[cfg(test)]
mod tests;
