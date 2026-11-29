//! Journal write throughput with the production pragmas (WAL, synchronous=FULL), one event per
//! transaction. Usage: cargo run --release -p basera-store --example journal_bench [events]
use basera_store::{Key, NewEvent, Store};
use serde_json::json;
use std::time::Instant;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let n: usize = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(2000);
    let dir = tempfile::tempdir()?;
    let store = Store::open(&dir.path().join("bench.db"))?;
    let key = Key {
        tenant: "acme",
        group: "basera.dev",
        kind: "Agent",
        name: "bench",
    };
    let payload =
        json!({"tool": "exec", "args": {"program": "ls", "args": ["-la"]}, "pad": "x".repeat(400)});
    let mut lat = Vec::with_capacity(n);
    let start = Instant::now();
    for _ in 0..n {
        let t = Instant::now();
        store.append(NewEvent {
            key,
            uid: "u",
            event_type: "tool_call",
            principal: "bench",
            payload: &payload,
        })?;
        lat.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let total = start.elapsed().as_secs_f64();
    lat.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let p = |q: f64| lat[((lat.len() - 1) as f64 * q) as usize];
    println!(
        "{{\"events\":{n},\"events_per_s\":{:.0},\"p50_ms\":{:.3},\"p99_ms\":{:.3},\"os\":\"{}\"}}",
        n as f64 / total,
        p(0.5),
        p(0.99),
        std::env::consts::OS
    );
    Ok(())
}
