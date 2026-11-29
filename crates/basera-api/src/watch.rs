use crate::Object;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WatchEventType {
    Added,
    Modified,
    Deleted,
}

/// One message on a `?watch=true` stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WatchEvent {
    #[serde(rename = "type")]
    pub kind: WatchEventType,
    pub object: Object,
}

/// One journal entry, as served by `.../agents/{name}/events`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JournalEvent {
    /// Global sequence; also the `resourceVersion` of the write that produced it.
    pub seq: i64,
    /// Gapless per object, starting at 1.
    pub object_seq: i64,
    pub uid: String,
    #[serde(rename = "type")]
    pub event_type: String,
    pub principal: String,
    pub at: DateTime<Utc>,
    pub payload: Value,
}
