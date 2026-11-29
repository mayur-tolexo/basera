use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Server-owned fields (`uid`, `generation`, `createdAt`, `updatedAt`) are ignored on apply.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ObjectMeta {
    pub name: String,
    /// Set by the server from the caller's identity; never trusted from a request body.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<i64>,
    /// Journal sequence of the last write. Sent back on apply for optimistic concurrency.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_version: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Object {
    pub api_version: String,
    pub kind: String,
    pub metadata: ObjectMeta,
    #[serde(default = "empty_map")]
    pub spec: Value,
    #[serde(default = "empty_map")]
    pub status: Value,
}

fn empty_map() -> Value {
    Value::Object(Default::default())
}

impl Object {
    /// Splits `group/version`. Core-group objects always carry a group, so a bare version is
    /// rejected rather than guessed.
    pub fn group_version(&self) -> Option<(&str, &str)> {
        self.api_version.split_once('/')
    }

    pub fn resource_version(&self) -> Option<i64> {
        self.metadata.resource_version.as_deref()?.parse().ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn camel_case_round_trip_and_defaults() {
        let o: Object = serde_json::from_str(
            r#"{"apiVersion":"basera.dev/v1alpha1","kind":"Agent","metadata":{"name":"a","resourceVersion":"7"}}"#,
        )
        .unwrap();
        assert_eq!(o.group_version(), Some(("basera.dev", "v1alpha1")));
        assert_eq!(o.resource_version(), Some(7));
        assert_eq!(o.spec, serde_json::json!({}));
        let back = serde_json::to_value(&o).unwrap();
        assert_eq!(back["metadata"]["resourceVersion"], "7");
        assert!(back["metadata"].get("uid").is_none());
    }
}
