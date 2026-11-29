//! The generic resource API (RFC-0001, "API"). Every kind, built-in or defined by a
//! `ResourceDefinition`, goes through the same handlers, store and journal.

pub mod agents;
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
    /// Serialises definition changes against object writes (see `handlers::put_one`).
    pub defs: Arc<tokio::sync::RwLock<()>>,
    /// Runs agents' sandboxes; `None` in a daemon that serves only the resource API.
    pub agents: Option<Arc<agents::AgentManager>>,
}

/// Holds the definitions lock for the rest of a handler.
#[allow(dead_code)]
pub(crate) enum DefsGuard {
    Shared(tokio::sync::OwnedRwLockReadGuard<()>),
    Exclusive(tokio::sync::OwnedRwLockWriteGuard<()>),
}

/// Largest accepted request body. Specs are configuration, not data.
pub const MAX_BODY: usize = 1 << 20;

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("load resource definitions: {0}")]
    Load(String),
}

/// Routes for the resource API. `principal` is every caller's identity until M5 adds
/// authentication; the daemon serves these only on its owner-only Unix socket.
pub fn routes(store: Arc<Store>, principal: Principal) -> Result<Router, ServerError> {
    routes_with_agents(store, principal, None)
}

/// Routes plus the agent tools, served by `agents`.
pub fn routes_with_agents(
    store: Arc<Store>,
    principal: Principal,
    agents: Option<Arc<agents::AgentManager>>,
) -> Result<Router, ServerError> {
    let registry = Arc::new(Registry::load(&store).map_err(ServerError::Load)?);
    let state = AppState {
        store,
        registry,
        defs: Arc::default(),
        agents,
    };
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
        .route(
            "/apis/{group}/{version}/{plural}/{name}/tools",
            get(handlers::list_tools),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}/tools/{tool}",
            axum::routing::post(handlers::call_tool),
        )
        .layer(axum::extract::DefaultBodyLimit::max(MAX_BODY))
        .layer(axum::Extension(principal))
        .with_state(state))
}

#[cfg(test)]
mod agents_tests;
#[cfg(test)]
mod tests;
