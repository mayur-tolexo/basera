//! Which chunk an agent goes to: the tenant's pools first (never optional), then the agent's
//! label selector, then a strategy: `spread` (power of two choices) or `pack` (fullest chunk
//! that fits first, so others stay empty and can be scaled away). Unless set, a scaled pool packs
//! and any other pool spreads.

use basera_cluster::Need;
use chrono::{DateTime, Utc};

pub use crate::state::ChunkView;

fn free(c: &ChunkView) -> (i64, i64) {
    let cpu_cap = (c.capacity.cpu_millis as f64 * c.capacity.cpu_overcommit.max(1.0)) as i64;
    (
        cpu_cap - c.reserved.cpu_millis - c.pending.cpu_millis,
        c.capacity.memory_bytes - c.reserved.memory_bytes - c.pending.memory_bytes,
    )
}

/// Whether `c`'s disk can take `need`: room for its checkpoint above the floor and the running
/// agents' checkpoints, and its disk sizes within what the chunk may promise. A chunk that
/// reports no disk passes.
pub(crate) fn disk_fits(c: &ChunkView, need: &Need) -> bool {
    let Some(d) = &c.capacity.disk else {
        return true;
    };
    // The store's count of running memory is fresher than the chunk's last renewal.
    let checkpoints = if d.reserve_checkpoints {
        d.checkpoint_reserve_bytes.max(c.reserved.memory_bytes) + c.pending.memory_bytes.max(0)
    } else {
        0
    };
    let room = d.free_bytes - d.floor_bytes - checkpoints;
    let promised = d.promised_bytes + c.pending.disk_bytes + need.disk_bytes;
    room >= need.memory_bytes && promised as f64 <= d.total_bytes as f64 * d.overcommit.max(1.0)
}

/// Whether `need` fits in what `c` has free: CPU, memory, disk and every device class it asks
/// for, a class the chunk doesn't report counting as none.
fn fits(c: &ChunkView, need: &Need) -> bool {
    let (cpu, mem) = free(c);
    let count = |d: &basera_cluster::Devices, class: &str| d.get(class).copied().unwrap_or(0);
    cpu >= need.cpu_millis
        && mem >= need.memory_bytes
        && disk_fits(c, need)
        && need.devices.iter().all(|(class, n)| {
            count(&c.capacity.devices, class)
                - count(&c.reserved.devices, class)
                - count(&c.pending.devices, class)
                >= *n
        })
}

/// The higher of CPU and memory use, in [0, 1].
fn load(c: &ChunkView) -> f64 {
    let cpu_cap = (c.capacity.cpu_millis as f64 * c.capacity.cpu_overcommit.max(1.0)).max(1.0);
    let cpu = (c.reserved.cpu_millis + c.pending.cpu_millis) as f64 / cpu_cap;
    let mem = (c.reserved.memory_bytes + c.pending.memory_bytes) as f64
        / c.capacity.memory_bytes.max(1) as f64;
    cpu.max(mem)
}

/// Chunk ids to try, best first, among the chunks of `pools`: the less loaded of two random
/// fits, the other, then every remaining fit by load. `pick(n)` returns an index in `0..n`.
pub fn candidates(
    chunks: &[ChunkView],
    pools: &[String],
    need: &Need,
    now: DateTime<Utc>,
    pick: &mut impl FnMut(usize) -> usize,
) -> Vec<String> {
    let mut fit: Vec<&ChunkView> = chunks
        .iter()
        // The pool filter comes first and is never optional: it is the tenant boundary.
        .filter(|c| pools.contains(&c.pool))
        .filter(|c| c.lease_until > now)
        .filter(|c| fits(c, need))
        .collect();
    let mut out = Vec::with_capacity(fit.len());
    if fit.len() >= 2 {
        let a = fit.remove(pick(fit.len()) % fit.len());
        let b = fit.remove(pick(fit.len()) % fit.len());
        let (first, second) = if load(b) < load(a) { (b, a) } else { (a, b) };
        out.push(first.id.clone());
        out.push(second.id.clone());
    }
    fit.sort_by(|x, y| load(x).total_cmp(&load(y)));
    out.extend(fit.into_iter().map(|c| c.id.clone()));
    out
}

/// How chunks that fit are ordered.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Strategy {
    #[default]
    Spread,
    Pack,
}

/// What an agent needs from a chunk.
#[derive(Debug, Clone, Default)]
pub struct PlacementRequest {
    pub pools: Vec<String>,
    pub need: Need,
    /// Labels a chunk must carry.
    pub selector: std::collections::BTreeMap<String, String>,
    /// The agent's warm slot key, when it can take one: chunks with a free slot come first.
    pub warm: Option<String>,
}

fn matches(c: &ChunkView, selector: &std::collections::BTreeMap<String, String>) -> bool {
    selector
        .iter()
        .all(|(k, v)| c.labels[k.as_str()].as_str() == Some(v.as_str()))
}

/// Chunk ids to try, best first. `strategy` names each pool's strategy; pools that differ are
/// tried in the request's pool order.
pub fn place(
    strategy: &dyn Fn(&str) -> Strategy,
    req: &PlacementRequest,
    chunks: &[ChunkView],
    now: DateTime<Utc>,
    pick: &mut impl FnMut(usize) -> usize,
) -> Vec<String> {
    let eligible: Vec<ChunkView> = chunks
        .iter()
        .filter(|c| req.pools.contains(&c.pool) && matches(c, &req.selector))
        .cloned()
        .collect();
    let first = req.pools.first().map(|p| strategy(p)).unwrap_or_default();
    let mut ids: Vec<String> = if req.pools.iter().all(|p| strategy(p) == first) {
        order(first, &eligible, &req.pools, &req.need, now, pick)
    } else {
        req.pools
            .iter()
            .flat_map(|p| {
                let one = std::slice::from_ref(p);
                order(strategy(p), &eligible, one, &req.need, now, pick)
            })
            .collect()
    };
    // A booted slot beats any boot: chunks with a free one go first, each group keeping the
    // strategy's order.
    if let Some(key) = &req.warm {
        let free = |id: &String| {
            eligible
                .iter()
                .find(|c| &c.id == id)
                .and_then(|c| c.warm.get(key))
                .is_some_and(|n| *n > 0)
        };
        ids.sort_by_key(|id| !free(id));
    }
    ids
}

fn order(
    strategy: Strategy,
    eligible: &[ChunkView],
    pools: &[String],
    need: &Need,
    now: DateTime<Utc>,
    pick: &mut impl FnMut(usize) -> usize,
) -> Vec<String> {
    match strategy {
        Strategy::Spread => candidates(eligible, pools, need, now, pick),
        Strategy::Pack => {
            let mut fit: Vec<&ChunkView> = eligible
                .iter()
                .filter(|c| pools.contains(&c.pool))
                .filter(|c| c.lease_until > now)
                .filter(|c| fits(c, need))
                .collect();
            fit.sort_by(|x, y| load(y).total_cmp(&load(x)).then_with(|| x.id.cmp(&y.id)));
            fit.into_iter().map(|c| c.id.clone()).collect()
        }
    }
}

/// An agent's label selector: its own, else its class's.
pub fn selector_of(
    spec: &serde_json::Value,
    class: Option<&serde_json::Value>,
) -> std::collections::BTreeMap<String, String> {
    let from = |v: &serde_json::Value| -> Option<std::collections::BTreeMap<String, String>> {
        let m = v["placement"]["selector"].as_object()?;
        Some(
            m.iter()
                .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned())))
                .collect(),
        )
    };
    from(spec)
        .or_else(|| class.and_then(|c| from(&c["spec"])))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use basera_cluster::{ChunkCapacity, Need};
    use chrono::{Duration, Utc};

    fn chunk(id: &str, mem_gib: i64, used_gib: i64, live: bool) -> ChunkView {
        ChunkView {
            stopping: false,
            id: id.into(),
            pool: "p".into(),
            endpoint: format!("{id}:1"),
            labels: serde_json::json!({}),
            capacity: ChunkCapacity {
                cpu_millis: 4000,
                memory_bytes: mem_gib << 30,
                cpu_overcommit: 1.0,
                disk: None,
                devices: Default::default(),
            },
            reserved: Need {
                cpu_millis: 0,
                memory_bytes: used_gib << 30,
                disk_bytes: 0,
                devices: Default::default(),
            },
            pending: Need::default(),
            lease_until: if live {
                Utc::now() + Duration::seconds(10)
            } else {
                Utc::now() - Duration::seconds(1)
            },
            warm: Default::default(),
            warm_wanted: Default::default(),
        }
    }

    fn p() -> Vec<String> {
        vec!["p".into()]
    }

    fn req(mem_gib: i64, selector: &[(&str, &str)]) -> PlacementRequest {
        PlacementRequest {
            pools: p(),
            need: Need {
                cpu_millis: 100,
                memory_bytes: mem_gib << 30,
                disk_bytes: 0,
                devices: Default::default(),
            },
            selector: selector
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            warm: None,
        }
    }

    fn all(s: Strategy) -> impl Fn(&str) -> Strategy {
        move |_| s
    }

    #[test]
    fn chunks_with_a_free_warm_slot_come_first() {
        // Pack alone would order full, half, warm (the emptiest).
        let mut warm = chunk("warm", 16, 0, true);
        warm.warm.insert("t/c".into(), 1);
        let mut half = chunk("half", 16, 8, true);
        half.warm.insert("t/c".into(), 0);
        let cs = vec![chunk("full", 16, 14, true), half, warm];
        let mut r = req(1, &[]);
        r.warm = Some("t/c".into());
        let got = place(&all(Strategy::Pack), &r, &cs, Utc::now(), &mut |_| 0);
        assert_eq!(
            got,
            vec!["warm", "full", "half"],
            "a free slot first, then pack's order"
        );
        r.warm = Some("t/other".into());
        let got = place(&all(Strategy::Pack), &r, &cs, Utc::now(), &mut |_| 0);
        assert_eq!(
            got,
            vec!["full", "half", "warm"],
            "no slot of its class: pack alone"
        );
    }

    #[test]
    fn pack_fills_the_fullest_chunk_that_fits() {
        let cs = vec![
            chunk("empty", 16, 0, true),
            chunk("half", 16, 8, true),
            chunk("nearly", 16, 15, true),
        ];
        let got = place(
            &all(Strategy::Pack),
            &req(1, &[]),
            &cs,
            Utc::now(),
            &mut |_| 0,
        );
        assert_eq!(got, vec!["nearly", "half", "empty"]);
        let got = place(
            &all(Strategy::Pack),
            &req(4, &[]),
            &cs,
            Utc::now(),
            &mut |_| 0,
        );
        assert_eq!(got, vec!["half", "empty"]);
    }

    #[test]
    fn each_pool_is_ordered_by_its_own_strategy() {
        let mut q1 = chunk("q-empty", 16, 0, true);
        q1.pool = "q".into();
        let mut q2 = chunk("q-half", 16, 8, true);
        q2.pool = "q".into();
        let cs = vec![
            chunk("p-empty", 16, 0, true),
            chunk("p-half", 16, 8, true),
            q1,
            q2,
        ];
        let mut r = req(1, &[]);
        r.pools = vec!["p".into(), "q".into()];
        // p packs (fullest first), q spreads (least loaded first), in the tenant's pool order.
        let s = |pool: &str| {
            if pool == "p" {
                Strategy::Pack
            } else {
                Strategy::Spread
            }
        };
        let mut seq = [0usize, 0].into_iter();
        let got = place(&s, &r, &cs, Utc::now(), &mut |_| seq.next().unwrap_or(0));
        assert_eq!(got, vec!["p-half", "p-empty", "q-empty", "q-half"]);
    }

    #[test]
    fn selectors_filter_by_label_and_never_leave_the_pools() {
        let mut gpu = chunk("gpu", 16, 0, true);
        gpu.labels = serde_json::json!({"accel": "gpu"});
        let mut other_pool = chunk("gpu-elsewhere", 64, 0, true);
        other_pool.labels = serde_json::json!({"accel": "gpu"});
        other_pool.pool = "q".into();
        let cs = vec![chunk("cpu", 16, 0, true), gpu, other_pool];
        for s in [Strategy::Spread, Strategy::Pack] {
            assert_eq!(
                place(
                    &all(s),
                    &req(1, &[("accel", "gpu")]),
                    &cs,
                    Utc::now(),
                    &mut |_| 0
                ),
                vec!["gpu"]
            );
            assert!(
                place(
                    &all(s),
                    &req(1, &[("accel", "tpu")]),
                    &cs,
                    Utc::now(),
                    &mut |_| 0
                )
                .is_empty()
            );
        }
    }

    #[test]
    fn only_chunks_of_the_given_pools() {
        let mut other = chunk("other", 64, 0, true);
        other.pool = "q".into();
        let cs = vec![other, chunk("mine", 4, 0, true)];
        let need = Need {
            cpu_millis: 100,
            memory_bytes: 1 << 30,
            disk_bytes: 0,
            devices: Default::default(),
        };
        assert_eq!(
            candidates(&cs, &p(), &need, Utc::now(), &mut |_| 0),
            vec!["mine"]
        );
        assert!(candidates(&cs, &[], &need, Utc::now(), &mut |_| 0).is_empty());
    }

    #[test]
    fn two_choices_picks_the_less_loaded_and_lists_the_rest() {
        let cs = vec![
            chunk("a", 16, 12, true),
            chunk("b", 16, 2, true),
            chunk("c", 16, 8, true),
        ];
        let need = Need {
            cpu_millis: 100,
            memory_bytes: 1 << 30,
            disk_bytes: 0,
            devices: Default::default(),
        };
        let mut seq = [0usize, 0].into_iter();
        let got = candidates(&cs, &p(), &need, Utc::now(), &mut |_| seq.next().unwrap());
        assert_eq!(got, vec!["b", "a", "c"]);
    }

    #[test]
    fn skips_full_and_expired_chunks() {
        let cs = vec![
            chunk("full", 4, 4, true),
            chunk("dead", 64, 0, false),
            chunk("ok", 4, 0, true),
        ];
        let need = Need {
            cpu_millis: 100,
            memory_bytes: 1 << 30,
            disk_bytes: 0,
            devices: Default::default(),
        };
        assert_eq!(
            candidates(&cs, &p(), &need, Utc::now(), &mut |_| 0),
            vec!["ok"]
        );
        let big = Need {
            cpu_millis: 100,
            memory_bytes: 8 << 30,
            disk_bytes: 0,
            devices: Default::default(),
        };
        assert!(candidates(&cs, &p(), &big, Utc::now(), &mut |_| 0).is_empty());
    }

    #[test]
    fn devices_are_counted_by_class_like_cpu_and_memory() {
        let gpu = |n: i64| -> basera_cluster::Devices { [("nvidia.com/gpu".to_owned(), n)].into() };
        let mut two = chunk("two", 16, 0, true);
        two.capacity.devices = gpu(2);
        let mut one_used = chunk("one-used", 16, 0, true);
        one_used.capacity.devices = gpu(2);
        one_used.reserved.devices = gpu(1);
        let mut pending = chunk("pending", 16, 0, true);
        pending.capacity.devices = gpu(1);
        pending.pending.devices = gpu(1);
        let cs = vec![chunk("cpu-only", 64, 0, true), two, one_used, pending];
        let mut r = req(1, &[]);
        r.need.devices = gpu(2);
        for s in [Strategy::Spread, Strategy::Pack] {
            assert_eq!(place(&all(s), &r, &cs, Utc::now(), &mut |_| 0), vec!["two"]);
        }
        r.need.devices = gpu(1);
        let mut got = place(&all(Strategy::Pack), &r, &cs, Utc::now(), &mut |_| 0);
        got.sort();
        assert_eq!(
            got,
            vec!["one-used", "two"],
            "pending devices count as taken"
        );
        r.need.devices = [("example.com/npu".to_owned(), 1)].into();
        assert!(
            place(&all(Strategy::Spread), &r, &cs, Utc::now(), &mut |_| 0).is_empty(),
            "a class no chunk reports is none"
        );
        let plain = req(1, &[]);
        assert_eq!(
            place(&all(Strategy::Pack), &plain, &cs, Utc::now(), &mut |_| 0).len(),
            4,
            "an agent without devices may go anywhere"
        );
    }

    #[test]
    fn pending_counts_against_room() {
        let mut c = chunk("a", 4, 0, true);
        c.pending = Need {
            cpu_millis: 0,
            memory_bytes: 4 << 30,
            disk_bytes: 0,
            devices: Default::default(),
        };
        assert!(
            candidates(
                &[c],
                &p(),
                &Need {
                    cpu_millis: 1,
                    memory_bytes: 1,
                    disk_bytes: 0,
                    devices: Default::default(),
                },
                Utc::now(),
                &mut |_| 0
            )
            .is_empty()
        );
    }

    const G: i64 = 1 << 30;

    fn disk(free_gib: i64, total_gib: i64, promised_gib: i64) -> basera_cluster::ChunkDisk {
        basera_cluster::ChunkDisk {
            free_bytes: free_gib * G,
            total_bytes: total_gib * G,
            promised_bytes: promised_gib * G,
            checkpoint_reserve_bytes: 0,
            floor_bytes: 50 * G,
            overcommit: 3.0,
            reserve_checkpoints: true,
        }
    }

    fn wants(mem_gib: i64, disk_gib: i64) -> Need {
        Need {
            cpu_millis: 100,
            memory_bytes: mem_gib * G,
            disk_bytes: disk_gib * G,
            devices: Default::default(),
        }
    }

    fn fit(c: ChunkView, need: Need) -> bool {
        !candidates(&[c], &p(), &need, Utc::now(), &mut |_| 0).is_empty()
    }

    #[test]
    fn a_chunk_that_reports_no_disk_takes_any_disk() {
        assert!(fit(chunk("old", 64, 0, true), wants(8, 10_000)));
    }

    #[test]
    fn the_floor_keeps_room_for_the_agents_checkpoint() {
        let mut c = chunk("a", 64, 0, true);
        c.capacity.disk = Some(disk(60, 1000, 0));
        assert!(fit(c.clone(), wants(8, 0)), "10 GiB above the floor");
        assert!(
            !fit(c.clone(), wants(16, 0)),
            "its checkpoint would dip into the floor"
        );
        c.capacity.disk = Some(disk(40, 1000, 0));
        assert!(!fit(c, wants(1, 0)), "already under the floor");
    }

    #[test]
    fn running_agents_checkpoints_are_kept_free() {
        let mut c = chunk("a", 64, 0, true);
        let mut d = disk(70, 1000, 0);
        d.checkpoint_reserve_bytes = 10 * G;
        c.capacity.disk = Some(d);
        assert!(fit(c.clone(), wants(8, 0)));
        assert!(!fit(c.clone(), wants(12, 0)));
        c.reserved.memory_bytes = 15 * G;
        assert!(!fit(c.clone(), wants(8, 0)), "the store's count is fresher");
        c.reserved.memory_bytes = 0;
        c.pending.memory_bytes = 5 * G;
        assert!(!fit(c.clone(), wants(8, 0)), "placed since the last read");
        d.reserve_checkpoints = false;
        c.capacity.disk = Some(d);
        assert!(fit(c, wants(12, 0)), "reservation off");
    }

    #[test]
    fn disk_promised_stays_within_the_overcommit() {
        let mut c = chunk("a", 64, 0, true);
        c.capacity.disk = Some(disk(500, 100, 290));
        assert!(fit(c.clone(), wants(1, 10)), "300 of 100 x 3");
        assert!(!fit(c, wants(1, 20)));
    }

    #[test]
    fn disk_placed_since_the_last_report_counts() {
        let mut c = chunk("a", 64, 0, true);
        c.capacity.disk = Some(disk(500, 100, 250));
        assert!(fit(c.clone(), wants(1, 20)));
        c.pending.disk_bytes = 40 * G;
        assert!(!fit(c, wants(1, 20)));
    }

    #[test]
    fn pack_skips_a_fuller_chunk_out_of_disk() {
        let mut starved = chunk("starved", 16, 14, true);
        starved.capacity.disk = Some(disk(51, 1000, 0));
        let mut half = chunk("half", 16, 8, true);
        half.capacity.disk = Some(disk(500, 1000, 0));
        let mut empty = chunk("empty", 16, 0, true);
        empty.capacity.disk = Some(disk(500, 1000, 0));
        let cs = vec![empty, starved, half];
        let mut r = req(1, &[]);
        r.need.disk_bytes = 10 * G;
        r.need.memory_bytes = 2 * G;
        let got = place(&all(Strategy::Pack), &r, &cs, Utc::now(), &mut |_| 0);
        assert_eq!(got, vec!["half", "empty"]);
    }
}
