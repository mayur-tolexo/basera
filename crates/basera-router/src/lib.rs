//! A stateless router in front of Basera chunks.

pub mod api;
pub mod audit;
pub mod chunk_api;
pub mod classes;
mod controller;
pub mod drain;
pub mod events;
pub mod forward;
pub mod gateway;
mod handoff;
mod metrics;
mod named;
pub mod place;
pub mod plugins;
pub mod pools;
pub mod ports;
mod recording;
pub mod scale;
pub mod shared;
pub mod state;
pub mod tokens;
pub mod uploads;
mod wake;
pub mod warm;

pub use api::api;
pub use state::{AgentRoute, ChunkView, Principal, Router, RouterConfig};
