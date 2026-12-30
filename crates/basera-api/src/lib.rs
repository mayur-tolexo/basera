//! The public API's wire types (`basera.dev/v1alpha1`, RFC-0001).

pub mod display;
pub mod error;
pub mod kinds;
pub mod object;
pub mod ports;
pub mod recording;
pub mod secrets;
pub mod tools;
pub mod watch;

pub use basera_core::ImagePullPolicy;
pub use error::ApiError;
pub use kinds::{
    AgentClassSpec, AgentSpec, AgentStatus, ApiResource, Durability, EgressMode, EgressRoute,
    EnvVar, ForkFrom, PolicySpec, PortSpec, QuotaSpec, RegistryCredentialSpec,
    ResourceDefinitionSpec, ResourceDefinitionVersion, ResourceStatus, Resources, RestartPolicy,
    RuntimeClassSpec, Scope, SnapshotInfo, SnapshotRetention, warm_key,
};
pub use kinds::{ForksRequest, MAX_FORKS, fork_spec};
pub use object::{Object, ObjectMeta};
pub use watch::{JournalEvent, WatchEvent, WatchEventType};

pub const GROUP: &str = "basera.dev";
pub const VERSION: &str = "v1alpha1";

/// `basera.dev/v1alpha1`
pub fn core_api_version() -> String {
    format!("{GROUP}/{VERSION}")
}
