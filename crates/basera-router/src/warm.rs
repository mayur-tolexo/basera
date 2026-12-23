//! Splits each class's `warmPool` across its chunks, the same way on every router.

use crate::state::ChunkView;
use chrono::{DateTime, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::time::Duration;

/// A class with a warm pool, as the split needs it.
#[derive(Debug, Clone, PartialEq)]
pub struct WarmClass {
    pub tenant: String,
    pub name: String,
    pub size: u32,
    pub idle_after: Option<Duration>,
    /// When its spec last changed, in Unix ms; 0 when no router recorded it.
    pub updated_ms: i64,
    pub selector: BTreeMap<String, String>,
    /// The pools its tenant's agents may go to.
    pub pools: Vec<String>,
}

impl WarmClass {
    /// The class stored as `body`, if it keeps a pool chunks can boot.
    pub fn from_object(tenant: &str, name: &str, body: &Value, pools: Vec<String>) -> Option<Self> {
        let spec: basera_api::AgentClassSpec = serde_json::from_value(body["spec"].clone()).ok()?;
        let size = spec.warm_pool.filter(|n| *n > 0)?;
        // A slot can't be given devices once booted, so chunks keep no pool of such a class.
        if spec
            .resources
            .as_ref()
            .is_some_and(|r| !r.accelerators.is_empty())
        {
            return None;
        }
        Some(Self {
            tenant: tenant.to_owned(),
            name: name.to_owned(),
            size,
            idle_after: spec
                .warm_idle_after
                .as_deref()
                .and_then(basera_core::quantity::parse_duration),
            updated_ms: body["metadata"]["updatedAt"]
                .as_str()
                .and_then(|t| DateTime::parse_from_rfc3339(t).ok())
                .map_or(0, |t| t.timestamp_millis()),
            selector: spec.placement.map(|p| p.selector).unwrap_or_default(),
            pools,
        })
    }

    pub fn key(&self) -> String {
        basera_api::warm_key(&self.tenant, &self.name)
    }

    /// Whether no chunk has seen the class wanted, nor has it changed, for its `warmIdleAfter`.
    pub fn idle(&self, chunks: &[ChunkView], now: DateTime<Utc>) -> bool {
        let Some(after) = self.idle_after else {
            return false;
        };
        let key = self.key();
        let wanted = chunks
            .iter()
            .filter_map(|c| c.warm_wanted.get(&key).copied())
            .fold(self.updated_ms, i64::max);
        let after = i64::try_from(after.as_millis()).unwrap_or(i64::MAX);
        now.timestamp_millis().saturating_sub(wanted) > after
    }

    fn holds(&self, c: &ChunkView, now: DateTime<Utc>) -> bool {
        c.live(now)
            && !c.stopping
            && self.pools.contains(&c.pool)
            && self
                .selector
                .iter()
                .all(|(k, v)| c.labels[k.as_str()].as_str() == Some(v.as_str()))
    }
}

/// A per-class order, so different classes' slots land on different chunks.
fn rank(key: &str, chunk: &str) -> [u8; 8] {
    let mut h = Sha256::new();
    h.update(key.as_bytes());
    h.update([0]);
    h.update(chunk.as_bytes());
    let d = h.finalize();
    let mut r = [0; 8];
    r.copy_from_slice(&d[..8]);
    r
}

/// Each class's slots `chunk` keeps, by `warm_key`; a class it keeps none of is left out.
pub fn shares(
    chunk: &str,
    classes: &[WarmClass],
    chunks: &[ChunkView],
    now: DateTime<Utc>,
) -> BTreeMap<String, u32> {
    let mut out = BTreeMap::new();
    for class in classes {
        if class.idle(chunks, now) {
            continue;
        }
        let key = class.key();
        let mut held: Vec<(&str, [u8; 8])> = chunks
            .iter()
            .filter(|c| class.holds(c, now))
            .map(|c| (c.id.as_str(), rank(&key, &c.id)))
            .collect();
        held.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
        let Some(pos) = held.iter().position(|(id, _)| *id == chunk) else {
            continue;
        };
        let k = held.len() as u32;
        let n = class.size / k + u32::from((pos as u32) < class.size % k);
        if n > 0 {
            out.insert(key, n);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use basera_cluster::{ChunkCapacity, Need};
    use serde_json::json;
    use std::collections::HashMap;

    fn now() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2027-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    fn chunk(id: &str) -> ChunkView {
        ChunkView {
            id: id.into(),
            pool: "p".into(),
            endpoint: format!("{id}:1"),
            labels: json!({}),
            capacity: ChunkCapacity::default(),
            reserved: Need::default(),
            pending: Need::default(),
            lease_until: now() + chrono::Duration::seconds(10),
            warm: HashMap::new(),
            warm_wanted: HashMap::new(),
            stopping: false,
        }
    }

    fn class(size: u32) -> WarmClass {
        WarmClass {
            tenant: "t".into(),
            name: "c".into(),
            size,
            idle_after: None,
            updated_ms: 0,
            selector: BTreeMap::new(),
            pools: vec!["p".into()],
        }
    }

    fn total(c: &WarmClass, chunks: &[ChunkView]) -> Vec<u32> {
        chunks
            .iter()
            .map(|x| {
                shares(&x.id, std::slice::from_ref(c), chunks, now())
                    .get("t/c")
                    .copied()
                    .unwrap_or(0)
            })
            .collect()
    }

    #[test]
    fn fewer_slots_than_chunks_go_one_each_to_some() {
        let chunks: Vec<_> = (0..6).map(|i| chunk(&format!("c{i}"))).collect();
        let got = total(&class(4), &chunks);
        assert_eq!(got.iter().sum::<u32>(), 4);
        assert!(got.iter().all(|n| *n <= 1), "{got:?}");
    }

    #[test]
    fn more_slots_than_chunks_spread_evenly() {
        let chunks: Vec<_> = (0..3).map(|i| chunk(&format!("c{i}"))).collect();
        let mut got = total(&class(7), &chunks);
        got.sort();
        assert_eq!(got, vec![2, 2, 3]);
    }

    #[test]
    fn only_live_unstopped_chunks_in_its_pools_with_its_labels_hold_slots() {
        let mut gone = chunk("gone");
        gone.lease_until = now() - chrono::Duration::seconds(1);
        let mut stopping = chunk("stopping");
        stopping.stopping = true;
        let mut other = chunk("other");
        other.pool = "q".into();
        let mut gpu = chunk("gpu");
        gpu.labels = json!({"accel": "gpu"});
        let chunks = vec![gone, stopping, other, gpu, chunk("plain")];
        let got = total(&class(10), &chunks);
        assert_eq!(got, vec![0, 0, 0, 5, 5]);
        let mut c = class(10);
        c.selector.insert("accel".into(), "gpu".into());
        assert_eq!(total(&c, &chunks), vec![0, 0, 0, 10, 0]);
    }

    #[test]
    fn a_chunk_joining_or_leaving_moves_only_its_own_slots() {
        let c = class(3);
        let five: Vec<_> = (0..5).map(|i| chunk(&format!("c{i}"))).collect();
        let before = total(&c, &five);
        let six: Vec<_> = (0..6).map(|i| chunk(&format!("c{i}"))).collect();
        let after = total(&c, &six);
        let moved = before.iter().zip(&after).filter(|(a, b)| a != b).count();
        assert!(
            moved <= 1 && after[5] as usize == moved,
            "{before:?} {after:?}"
        );
        let four = &five[1..];
        let without = total(&c, four);
        let kept = before[1..]
            .iter()
            .zip(&without)
            .filter(|(a, b)| **a == 1 && **b == 1)
            .count();
        assert_eq!(
            kept,
            before[1..].iter().sum::<u32>() as usize,
            "survivors keep theirs"
        );
    }

    #[test]
    fn classes_spread_over_different_chunks() {
        let chunks: Vec<_> = (0..8).map(|i| chunk(&format!("c{i}"))).collect();
        let held: std::collections::HashSet<String> = (0..8)
            .flat_map(|i| {
                let mut c = class(1);
                c.name = format!("k{i}");
                chunks
                    .iter()
                    .filter(|x| !shares(&x.id, std::slice::from_ref(&c), &chunks, now()).is_empty())
                    .map(|x| x.id.clone())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert!(held.len() > 1, "eight classes of one slot all on {held:?}");
    }

    #[test]
    fn a_class_idles_when_nobody_wanted_it_and_comes_back_when_somebody_does() {
        let mut chunks: Vec<_> = (0..3).map(|i| chunk(&format!("c{i}"))).collect();
        let mut c = class(2);
        c.idle_after = Some(Duration::from_secs(3600));
        let ms = |s: i64| now().timestamp_millis() - s * 1000;
        c.updated_ms = ms(30 * 60);
        assert_eq!(
            total(&c, &chunks).iter().sum::<u32>(),
            2,
            "edited half an hour ago"
        );
        c.updated_ms = ms(2 * 3600);
        assert_eq!(
            total(&c, &chunks).iter().sum::<u32>(),
            0,
            "nobody for two hours"
        );
        chunks[1].warm_wanted.insert("t/c".into(), ms(60));
        assert_eq!(
            total(&c, &chunks).iter().sum::<u32>(),
            2,
            "one chunk saw it wanted a minute ago"
        );
        c.idle_after = None;
        chunks[1].warm_wanted.clear();
        assert_eq!(
            total(&c, &chunks).iter().sum::<u32>(),
            2,
            "no window: always kept"
        );
    }

    #[test]
    fn a_class_object_reads_its_pool_window_and_last_change() {
        let body = json!({
            "metadata": {"updatedAt": "2027-01-01T00:00:00Z"},
            "spec": {"runtimeClass": "light", "warmPool": 3, "warmIdleAfter": "2h", "placement": {"selector": {"a": "b"}}}
        });
        let c = WarmClass::from_object("t", "c", &body, vec!["p".into()]).unwrap();
        assert_eq!(c.size, 3);
        assert_eq!(c.idle_after, Some(Duration::from_secs(7200)));
        assert_eq!(c.updated_ms, now().timestamp_millis());
        assert_eq!(c.selector.get("a").map(String::as_str), Some("b"));
        assert!(WarmClass::from_object("t", "c", &json!({"spec": {}}), vec![]).is_none());
        let gpu = json!({"spec": {"runtimeClass": "gvisor", "warmPool": 1, "resources": {"accelerators": {"gpu": 1}}}});
        assert!(WarmClass::from_object("t", "c", &gpu, vec![]).is_none());
    }
}
