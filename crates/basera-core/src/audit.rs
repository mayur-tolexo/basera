//! The audit trail as other systems read it: who acted (a principal, with details its sign-in
//! carried), and each journal entry or lifecycle change as a CloudEvents 1.0 event.

use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// The header a platform admin or a trusted gateway sets to name the end user it acts for. Routers
/// send chunks the same header.
pub const PRINCIPAL_HEADER: &str = crate::cluster::NAME;

/// What a batch of events is sent as.
pub const BATCH_CONTENT_TYPE: &str = "application/cloudevents-batch+json";

pub const MAX_ID: usize = 256;
pub const MAX_KIND: usize = 32;
/// At most this many extra details, each key and value at most this long; more are dropped.
pub const MAX_EXTRA: usize = 16;
pub const MAX_KEY: usize = 64;
pub const MAX_VALUE: usize = 256;

/// Who acted. `kind` says how they signed in (`token`, `oidc`, `hook`, `local`, or `system` for
/// Basera's own work); `extra` holds details the sign-in carried (OIDC claims, a verify webhook's
/// `extra`, a token's labels, or what a trusted caller sent).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Principal {
    pub id: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extra: BTreeMap<String, String>,
}

fn printable(s: &str) -> bool {
    !s.chars().any(char::is_control)
}

fn clip(s: &str, max: usize) -> String {
    s.chars().filter(|c| !c.is_control()).take(max).collect()
}

/// `token:ci` signed in with a token; a name without a prefix is Basera's own.
fn kind_of(id: &str) -> String {
    match id.split_once(':') {
        Some((k, _)) if !k.is_empty() && k.len() <= MAX_KIND => k.to_owned(),
        _ => "system".into(),
    }
}

impl Principal {
    pub fn named(id: &str) -> Self {
        Self {
            id: clip(id, MAX_ID),
            kind: kind_of(id),
            extra: BTreeMap::new(),
        }
    }

    /// Adds details from a sign-in, kept within the caps: control characters go, long keys and
    /// values are cut, and past `MAX_EXTRA` the rest are dropped.
    pub fn with_extra<K: AsRef<str>, V: AsRef<str>>(
        mut self,
        extra: impl IntoIterator<Item = (K, V)>,
    ) -> Self {
        for (k, v) in extra {
            if self.extra.len() >= MAX_EXTRA {
                break;
            }
            let k = clip(k.as_ref(), MAX_KEY);
            if !k.is_empty() {
                self.extra.insert(k, clip(v.as_ref(), MAX_VALUE));
            }
        }
        self
    }

    /// A principal a caller named in `X-Basera-Principal`: a plain name, or JSON
    /// `{"id", "kind"?, "extra"?}`. `None` when it breaks the caps; nothing is cut silently.
    pub fn from_header(v: &str) -> Option<Self> {
        let v = v.trim();
        if !v.starts_with('{') {
            return (!v.is_empty() && v.chars().count() <= MAX_ID && printable(v))
                .then(|| Self::named(v));
        }
        let p: Principal = serde_json::from_str(v).ok()?;
        let ok = !p.id.is_empty()
            && p.id.chars().count() <= MAX_ID
            && printable(&p.id)
            && p.kind.chars().count() <= MAX_KIND
            && printable(&p.kind)
            && p.extra.len() <= MAX_EXTRA
            && p.extra.iter().all(|(k, v)| {
                !k.is_empty()
                    && k.chars().count() <= MAX_KEY
                    && v.chars().count() <= MAX_VALUE
                    && printable(k)
                    && printable(v)
            });
        ok.then(|| Self {
            kind: if p.kind.is_empty() {
                kind_of(&p.id)
            } else {
                p.kind
            },
            ..p
        })
    }

    /// The form journals store and routers forward to chunks: the plain id when there is
    /// nothing else to say, otherwise JSON escaped to ASCII so it fits in a header.
    pub fn encode(&self) -> String {
        if self.extra.is_empty() && self.kind == kind_of(&self.id) {
            return self.id.clone();
        }
        let json = serde_json::to_string(self).unwrap_or_default();
        let mut out = String::with_capacity(json.len());
        for c in json.chars() {
            if c.is_ascii() {
                out.push(c);
            } else {
                let mut units = [0u16; 2];
                for u in c.encode_utf16(&mut units) {
                    out.push_str(&format!("\\u{u:04x}"));
                }
            }
        }
        out
    }

    /// Reads what `encode` stored; an older plain name reads as a principal without details.
    pub fn decode(stored: &str) -> Self {
        if stored.starts_with('{')
            && let Ok(p) = serde_json::from_str::<Principal>(stored)
        {
            return p;
        }
        Self::named(stored)
    }
}

/// One journal entry as exported. `(uid, seq)` identifies it, so receivers drop duplicates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    pub tenant: String,
    pub agent: String,
    /// The uid of the agent where the entry was written. A move to another chunk gives the
    /// agent a new one, so `(uid, seq)` never repeats.
    pub uid: String,
    /// Gapless per `uid`.
    pub seq: i64,
    pub at: DateTime<Utc>,
    #[serde(rename = "type")]
    pub kind: String,
    /// As stored: see [`Principal::encode`].
    pub principal: String,
    pub detail: Value,
    /// Where this entry is in the journal it was read from: pass it back as `after`.
    #[serde(default)]
    pub cursor: i64,
    /// In a cluster, the agent's cluster uid, the same across moves (lifecycle events carry it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_uid: Option<String>,
}

/// Journal types renamed where the event type reads better to a stranger.
fn event_kind(kind: &str) -> &str {
    match kind {
        "status" => "phase_changed",
        k => k,
    }
}

fn source(origin: &str, tenant: &str, agent: &str) -> String {
    format!("basera://{origin}/{tenant}/{agent}")
}

fn time(at: &DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Micros, true)
}

impl Entry {
    /// This entry as a CloudEvents 1.0 event in structured JSON mode. `origin` names the daemon
    /// or cluster it came from; `cursor` is an extension attribute, for reading on from it.
    pub fn cloud_event(&self, origin: &str) -> Value {
        let mut data = json!({
            "agent": self.agent,
            "uid": self.uid,
            "tenant": self.tenant,
            "seq": self.seq,
            "principal": Principal::decode(&self.principal),
            "detail": self.detail,
        });
        if let Some(c) = &self.cluster_uid {
            data["cluster_uid"] = json!(c);
        }
        json!({
            "specversion": "1.0",
            "id": format!("{}:{}", self.uid, self.seq),
            "source": source(origin, &self.tenant, &self.agent),
            "type": format!("dev.basera.agent.{}", event_kind(&self.kind)),
            "subject": self.agent,
            "time": time(&self.at),
            "datacontenttype": "application/json",
            "cursor": self.cursor,
            "data": data,
        })
    }
}

/// A lifecycle change as a CloudEvents 1.0 event: `id` is the change's id, unique in its cluster.
pub fn lifecycle_event(
    origin: &str,
    id: i64,
    at: &DateTime<Utc>,
    tenant: &str,
    agent: &str,
    kind: &str,
    data: Value,
) -> Value {
    json!({
        "specversion": "1.0",
        "id": id.to_string(),
        "source": source(origin, tenant, agent),
        "type": format!("dev.basera.agent.{kind}"),
        "subject": agent,
        "time": time(at),
        "datacontenttype": "application/json",
        "data": data,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_infer_how_they_signed_in() {
        assert_eq!(Principal::named("token:ci").kind, "token");
        assert_eq!(Principal::named("oidc:alice").kind, "oidc");
        assert_eq!(Principal::named("runtime").kind, "system");
        assert_eq!(Principal::named("token:ci").encode(), "token:ci");
    }

    #[test]
    fn extras_are_capped_and_survive_a_round_trip_as_ascii() {
        let many = (0..40).map(|i| (format!("k{i:02}"), "v".repeat(500)));
        let p = Principal::named("oidc:zoë").with_extra(many);
        assert_eq!(p.extra.len(), MAX_EXTRA);
        assert!(p.extra.values().all(|v| v.chars().count() == MAX_VALUE));
        let stored = p.encode();
        assert!(stored.is_ascii(), "{stored}");
        assert_eq!(Principal::decode(&stored), p);
        let with_ctl = Principal::named("x:y").with_extra([("a\nb", "c\u{7}d")]);
        assert_eq!(with_ctl.extra.get("ab").map(String::as_str), Some("cd"));
    }

    #[test]
    fn a_header_is_a_plain_name_or_json_within_the_caps() {
        assert_eq!(
            Principal::from_header(" user:42 "),
            Some(Principal::named("user:42"))
        );
        let p =
            Principal::from_header(r#"{"id":"u-7","kind":"user","extra":{"team":"red"}}"#).unwrap();
        assert_eq!((p.id.as_str(), p.kind.as_str()), ("u-7", "user"));
        assert_eq!(p.extra["team"], "red");
        assert_eq!(
            Principal::from_header(r#"{"id":"svc:x"}"#).unwrap().kind,
            "svc"
        );
        for bad in [
            "",
            "a\nb",
            r#"{"id":""}"#,
            r#"{"kind":"user"}"#,
            r#"{"id":"x","extra":{"k":1}}"#,
            "{not json",
        ] {
            assert_eq!(Principal::from_header(bad), None, "{bad}");
        }
        assert!(Principal::from_header(&"x".repeat(MAX_ID)).is_some());
        assert_eq!(Principal::from_header(&"x".repeat(MAX_ID + 1)), None);
        let big: BTreeMap<String, String> = (0..=MAX_EXTRA)
            .map(|i| (i.to_string(), "v".into()))
            .collect();
        let over = json!({"id": "x", "extra": big}).to_string();
        assert_eq!(Principal::from_header(&over), None);
    }

    #[test]
    fn entries_become_cloud_events() {
        let e = Entry {
            tenant: "acme".into(),
            agent: "a".into(),
            uid: "u1".into(),
            seq: 7,
            at: DateTime::parse_from_rfc3339("2026-12-01T10:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            kind: "status".into(),
            principal: Principal::named("oidc:alice")
                .with_extra([("email", "a@example.com")])
                .encode(),
            detail: json!({"phase": "Running"}),
            cursor: 42,
            cluster_uid: Some("c-1".into()),
        };
        let ev = e.cloud_event("node-1");
        assert_eq!(ev["specversion"], "1.0");
        assert_eq!(ev["id"], "u1:7");
        assert_eq!(ev["source"], "basera://node-1/acme/a");
        assert_eq!(ev["type"], "dev.basera.agent.phase_changed");
        assert_eq!(ev["subject"], "a");
        assert_eq!(ev["time"], "2026-12-01T10:00:00.000000Z");
        assert_eq!(ev["datacontenttype"], "application/json");
        assert_eq!(ev["data"]["principal"]["id"], "oidc:alice");
        assert_eq!(ev["data"]["principal"]["kind"], "oidc");
        assert_eq!(ev["data"]["principal"]["extra"]["email"], "a@example.com");
        assert_eq!(ev["data"]["seq"], 7);
        assert_eq!(ev["data"]["cluster_uid"], "c-1");
        assert_eq!(ev["data"]["detail"]["phase"], "Running");
        let back: Entry = serde_json::from_value(serde_json::to_value(&e).unwrap()).unwrap();
        assert_eq!(back, e);
    }
}
