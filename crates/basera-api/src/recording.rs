//! Recording what an agent does on its display: the spec that turns it on, and the steps and
//! frames it keeps.

use crate::display::Action;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const DEFAULT_FRAME_SIZE: u32 = 640;
pub const MIN_FRAME_SIZE: u32 = 160;
pub const MAX_FRAME_SIZE: u32 = 1280;
pub const DEFAULT_RETAIN_DAYS: u32 = 30;
pub const MAX_RETAIN_DAYS: u32 = 365;
/// The journal entry a recorded display call becomes, in place of `display_actions`.
pub const STEP_EVENT: &str = "display_step";
/// Hex digits of a frame's content hash in its id.
pub const FRAME_HASH_LEN: usize = 32;
/// Where a cluster's snapshot store keeps recorded frames: `recordings/<expires>/<tenant>/<uid>/`.
pub const STORE_PREFIX: &str = "recordings/";

/// See `AgentSpec.recording`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RecordingSpec {
    /// Records each display call as a step, with the screen before and after it.
    #[serde(default)]
    pub display: bool,
    /// A frame's longest edge in pixels, 160 to 1280; 640 when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frame_size: Option<u32>,
    /// Days a frame is kept, 1 to 365; 30 when unset. Steps older than that leave the recording.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retain_days: Option<u32>,
}

impl RecordingSpec {
    /// Why this spec is refused, if it is.
    pub fn error(&self) -> Option<String> {
        if let Some(s) = self.frame_size
            && !(MIN_FRAME_SIZE..=MAX_FRAME_SIZE).contains(&s)
        {
            return Some(format!(
                "recording.frameSize is {MIN_FRAME_SIZE} to {MAX_FRAME_SIZE}"
            ));
        }
        if let Some(d) = self.retain_days
            && !(1..=MAX_RETAIN_DAYS).contains(&d)
        {
            return Some(format!("recording.retainDays is 1 to {MAX_RETAIN_DAYS}"));
        }
        None
    }

    pub fn frame_size(&self) -> u32 {
        self.frame_size.unwrap_or(DEFAULT_FRAME_SIZE)
    }

    pub fn retain_days(&self) -> u32 {
        self.retain_days.unwrap_or(DEFAULT_RETAIN_DAYS)
    }
}

/// A recorded frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FrameRef {
    /// `<expires YYYY-MM-DD>.<hash>`: the day it is deleted, and its content's hash.
    pub id: String,
    /// When it was taken (RFC 3339).
    pub at: String,
    pub width: u32,
    pub height: u32,
}

/// Whether `id` is a frame id, so it can name a file.
pub fn frame_id_ok(id: &str) -> bool {
    let Some((day, hash)) = id.split_once('.') else {
        return false;
    };
    chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d").is_ok()
        && day.len() == 10
        && hash.len() == FRAME_HASH_LEN
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// The day a frame id expires, `YYYY-MM-DD`.
pub fn frame_expiry(id: &str) -> Option<&str> {
    frame_id_ok(id).then(|| &id[..10])
}

/// A recorded display call, as the journal keeps it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Step {
    /// When the call started (RFC 3339).
    pub at: String,
    pub duration_ms: u64,
    /// `api` (`display/actions`) or `tool` (`display_act`).
    pub via: String,
    /// Each action kind and how often it occurs.
    pub actions: BTreeMap<String, usize>,
    /// Characters `type` actions typed; the text is never kept.
    pub typed_chars: usize,
    /// Key chords pressed (`key`, `key_down`); their names are never kept.
    pub key_presses: usize,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_at: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// The screen the caller last saw before this call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<FrameRef>,
    /// The screen once the call returned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<FrameRef>,
}

impl Step {
    /// The day (`YYYY-MM-DD`) the step leaves the recording: when its last frame expires, or,
    /// with no frame, `DEFAULT_RETAIN_DAYS` after it ran.
    pub fn expires(&self) -> String {
        let last = [&self.before, &self.after]
            .into_iter()
            .flatten()
            .filter_map(|f| frame_expiry(&f.id))
            .max()
            .map(str::to_owned);
        last.unwrap_or_else(|| {
            chrono::DateTime::parse_from_rfc3339(&self.at)
                .map(|t| {
                    (t + chrono::Duration::days(i64::from(DEFAULT_RETAIN_DAYS)))
                        .format("%Y-%m-%d")
                        .to_string()
                })
                .unwrap_or_default()
        })
    }
}

/// Where frame `id` of agent `uid` is in a cluster's snapshot store, for a valid id.
pub fn store_path(tenant: &str, uid: &str, id: &str) -> Option<String> {
    let (day, hash) = id.split_once('.').filter(|_| frame_id_ok(id))?;
    Some(format!("{STORE_PREFIX}{day}/{tenant}/{uid}/{hash}.jpg"))
}

/// What a step keeps of `actions`: each kind's count, characters typed and chords pressed.
pub fn tally(actions: &[Action]) -> (BTreeMap<String, usize>, usize, usize) {
    let mut kinds: BTreeMap<String, usize> = BTreeMap::new();
    let (mut typed, mut keys) = (0, 0);
    for a in actions {
        *kinds.entry(a.kind().to_owned()).or_default() += 1;
        match a {
            Action::Type { text } => typed += text.chars().count(),
            Action::Key { .. } | Action::KeyDown { .. } => keys += 1,
            _ => {}
        }
    }
    (kinds, typed, keys)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_step_keeps_counts_never_text_or_key_names() {
        let actions: Vec<Action> = serde_json::from_value(serde_json::json!([
            {"type": "click", "x": 1, "y": 2},
            {"type": "type", "text": "hünter2"},
            {"type": "key", "keys": "ctrl+a"},
            {"type": "key_down", "keys": "shift"},
            {"type": "key_up", "keys": "shift"},
            {"type": "screenshot"},
        ]))
        .unwrap();
        let (kinds, typed, keys) = tally(&actions);
        assert_eq!((typed, keys), (7, 2));
        assert_eq!(kinds["type"], 1);
        let kept = serde_json::to_string(&kinds).unwrap();
        assert!(!kept.contains("hünter2") && !kept.contains("ctrl"));
    }

    #[test]
    fn frame_ids_name_a_day_and_a_hash_only() {
        let hash = "0123456789abcdef0123456789abcdef";
        assert!(frame_id_ok(&format!("2027-01-18.{hash}")));
        assert_eq!(
            frame_expiry(&format!("2027-01-18.{hash}")),
            Some("2027-01-18")
        );
        for bad in [
            format!("2027-1-18.{hash}"),
            format!("2027-01-18.{}", &hash[1..]),
            format!("2027-01-18.{}", hash.to_uppercase()),
            format!("../../x.{hash}"),
            format!("2027-01-18/{hash}"),
            "2027-02-30.0123456789abcdef0123456789abcdef".into(),
        ] {
            assert!(!frame_id_ok(&bad), "{bad}");
        }
    }

    #[test]
    fn recording_limits() {
        let ok = RecordingSpec {
            display: true,
            ..Default::default()
        };
        assert_eq!((ok.frame_size(), ok.retain_days()), (640, 30));
        assert!(ok.error().is_none());
        for (size, days) in [
            (Some(100), None),
            (Some(2000), None),
            (None, Some(0)),
            (None, Some(400)),
        ] {
            let s = RecordingSpec {
                display: true,
                frame_size: size,
                retain_days: days,
            };
            assert!(s.error().is_some(), "{s:?}");
        }
    }
}
