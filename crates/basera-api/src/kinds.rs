use basera_core::{DesiredState, Phase, PolicyLayer};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub enum Scope {
    Platform,
    Tenant,
}

/// One entry of `GET /apis`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiResource {
    pub group: String,
    pub version: String,
    pub kind: String,
    pub plural: String,
    pub scope: Scope,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResourceDefinitionSpec {
    /// DNS-style API group, e.g. `example.com`. `basera.dev` is reserved.
    pub group: String,
    /// PascalCase kind, e.g. `Notebook`.
    pub kind: String,
    /// Lowercase plural used in paths, e.g. `notebooks`.
    pub plural: String,
    pub scope: Scope,
    /// Served versions, each with a JSON Schema for `spec`.
    pub versions: Vec<ResourceDefinitionVersion>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResourceDefinitionVersion {
    pub name: String,
    /// JSON Schema (2020-12) that every object's `spec` must satisfy.
    pub schema: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentSpec {
    /// Name of the AgentClass this agent is created from.
    pub class: String,
    #[serde(default)]
    pub state: DesiredState,
    /// The agent policy layer; it can only narrow the platform and tenant layers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy: Option<PolicyLayer>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resources: Option<Resources>,
    /// Idle time before the agent is parked, e.g. `10m`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_timeout: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Resources {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentStatus {
    pub phase: Phase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// JSON Schema for `T`, as served to validators and clients.
pub fn schema_of<T: JsonSchema>() -> Value {
    schemars::schema_for!(T).to_value()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_schema_is_strict() {
        let s = schema_of::<AgentSpec>();
        assert_eq!(s["additionalProperties"], false);
        assert_eq!(s["required"], serde_json::json!(["class"]));
    }

    #[test]
    fn agent_spec_defaults_to_running() {
        let a: AgentSpec = serde_json::from_str(r#"{"class":"python-dev"}"#).unwrap();
        assert_eq!(a.state, DesiredState::Running);
    }
}
