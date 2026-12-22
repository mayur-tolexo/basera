//! Daemon internals, shared with the `basera` CLI where both need the same behaviour.

pub mod audit;
pub mod bootstrap;
pub mod config;
pub mod copies;
pub mod cutoff;
pub mod host;
#[cfg(unix)]
pub mod init;
pub mod logging;
pub mod server;
#[cfg(unix)]
pub mod slots;
pub mod snapshots;
