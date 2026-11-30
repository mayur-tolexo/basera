//! Which chunk a new agent goes to: power of two choices over the chunks that fit.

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
        .filter(|c| {
            let (cpu, mem) = free(c);
            cpu >= need.cpu_millis && mem >= need.memory_bytes
        })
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

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use basera_cluster::{ChunkCapacity, Need};
    use chrono::{Duration, Utc};

    fn chunk(id: &str, mem_gib: i64, used_gib: i64, live: bool) -> ChunkView {
        ChunkView {
            id: id.into(),
            pool: "p".into(),
            endpoint: format!("{id}:1"),
            labels: serde_json::json!({}),
            capacity: ChunkCapacity {
                cpu_millis: 4000,
                memory_bytes: mem_gib << 30,
                cpu_overcommit: 1.0,
            },
            reserved: Need {
                cpu_millis: 0,
                memory_bytes: used_gib << 30,
            },
            pending: Need::default(),
            lease_until: if live {
                Utc::now() + Duration::seconds(10)
            } else {
                Utc::now() - Duration::seconds(1)
            },
        }
    }

    fn p() -> Vec<String> {
        vec!["p".into()]
    }

    #[test]
    fn only_chunks_of_the_given_pools() {
        let mut other = chunk("other", 64, 0, true);
        other.pool = "q".into();
        let cs = vec![other, chunk("mine", 4, 0, true)];
        let need = Need {
            cpu_millis: 100,
            memory_bytes: 1 << 30,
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
        };
        assert_eq!(
            candidates(&cs, &p(), &need, Utc::now(), &mut |_| 0),
            vec!["ok"]
        );
        let big = Need {
            cpu_millis: 100,
            memory_bytes: 8 << 30,
        };
        assert!(candidates(&cs, &p(), &big, Utc::now(), &mut |_| 0).is_empty());
    }

    #[test]
    fn pending_counts_against_room() {
        let mut c = chunk("a", 4, 0, true);
        c.pending = Need {
            cpu_millis: 0,
            memory_bytes: 4 << 30,
        };
        assert!(
            candidates(
                &[c],
                &p(),
                &Need {
                    cpu_millis: 1,
                    memory_bytes: 1
                },
                Utc::now(),
                &mut |_| 0
            )
            .is_empty()
        );
    }
}
