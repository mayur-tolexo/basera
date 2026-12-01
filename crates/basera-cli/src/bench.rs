//! `basera bench`: measures a running daemon end to end, through the same API and journal every
//! client uses, so the numbers include everything a caller waits for.

use crate::agent::call;
use crate::client::Client;
use anyhow::{Context, Result, bail};
use hyper::Method;
use serde::Serialize;
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const AGENTS: &str = "/apis/basera.dev/v1alpha1/agents";
const CLASS: &str = "bench";

#[derive(Debug, Clone, Copy)]
pub struct Options<'a> {
    /// RuntimeClass the bench agents use.
    pub runtime: &'a str,
    pub samples: usize,
    pub density: usize,
    pub concurrency: usize,
    pub seconds: u64,
}

#[derive(Debug, Serialize)]
pub struct Stat {
    pub name: &'static str,
    pub what: &'static str,
    pub n: usize,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub host: Value,
    pub latency: Vec<Stat>,
    pub throughput_calls_per_s: f64,
    pub throughput_fs_read_per_s: f64,
    pub throughput_concurrency: usize,
    pub density_agents: usize,
    pub density_wall_s: f64,
    pub density_sandboxes_per_s: f64,
    pub density_pss_kib_per_agent: Option<f64>,
    pub daemon_rss_kib: Option<u64>,
}

fn stat(name: &'static str, what: &'static str, mut ms: Vec<f64>) -> Stat {
    ms.sort_by(|a, b| a.total_cmp(b));
    let pick = |q: f64| {
        ms.get(((ms.len() as f64 - 1.0) * q).round() as usize)
            .copied()
            .unwrap_or(0.0)
    };
    Stat {
        name,
        what,
        n: ms.len(),
        p50_ms: pick(0.50),
        p95_ms: pick(0.95),
        p99_ms: pick(0.99),
        max_ms: pick(1.0),
    }
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

async fn put_agent(c: &Client, name: &str, state: &str) -> Result<()> {
    let body = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": name}, "spec": {"class": CLASS, "state": state}});
    // A blind write: the bench owns these agents.
    let current = c
        .send(Method::GET, &format!("{AGENTS}/{name}"), None)
        .await?;
    let mut body = body;
    if current.status().is_success() {
        let (_, v) = c
            .json(Method::GET, &format!("{AGENTS}/{name}"), None)
            .await?;
        body["metadata"]["resourceVersion"] = v["metadata"]["resourceVersion"].clone();
    }
    c.json(Method::PUT, &format!("{AGENTS}/{name}"), Some(&body))
        .await?;
    Ok(())
}

async fn phase(c: &Client, name: &str) -> Result<String> {
    let (_, v) = c
        .json(Method::GET, &format!("{AGENTS}/{name}"), None)
        .await?;
    Ok(v["status"]["phase"].as_str().unwrap_or("").to_string())
}

async fn exec_true(c: &Client, agent: &str) -> Result<()> {
    let out = call(c, agent, "exec", &json!({"program": "true"})).await?;
    if out["exit_code"] != 0 {
        bail!("exec true returned {out}");
    }
    Ok(())
}

async fn delete(c: &Client, name: &str) {
    let _ = c
        .send(Method::DELETE, &format!("{AGENTS}/{name}"), None)
        .await;
}

/// Proportional set size of every sandbox process (init, relay), and the daemon's RSS. Only
/// meaningful when the CLI runs on the daemon's host, which is how bench is meant to be run.
fn memory() -> (Option<u64>, Option<u64>) {
    let Ok(dir) = std::fs::read_dir("/proc") else {
        return (None, None);
    };
    let mut pss = 0u64;
    let mut found = false;
    let mut daemon = None;
    let me = std::process::id().to_string();
    for e in dir.flatten() {
        let pid = e.file_name().to_string_lossy().to_string();
        if !pid.bytes().all(|b| b.is_ascii_digit()) || pid == me {
            continue;
        }
        let comm = std::fs::read_to_string(format!("/proc/{pid}/comm")).unwrap_or_default();
        let comm = comm.trim();
        let field = |file: &str, key: &str| -> Option<u64> {
            std::fs::read_to_string(format!("/proc/{pid}/{file}"))
                .ok()?
                .lines()
                .find(|l| l.starts_with(key))?
                .split_whitespace()
                .nth(1)?
                .parse()
                .ok()
        };
        // Light: each agent's pid 1 and relay. gVisor: each sandbox's Sentry and gofer.
        // runsc re-executes itself, so its processes are told apart by argv[0], not comm.
        let argv0 = std::fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
        let argv0 = String::from_utf8_lossy(argv0.split(|b| *b == 0).next().unwrap_or_default())
            .into_owned();
        if comm == "basera-exec" || argv0 == "runsc-sandbox" || argv0 == "runsc-gofer" {
            if let Some(k) = field("smaps_rollup", "Pss:") {
                pss += k;
                found = true;
            }
        } else if (comm == "basera" || comm == "baserad") && daemon.is_none() {
            let cmd = std::fs::read_to_string(format!("/proc/{pid}/cmdline")).unwrap_or_default();
            if comm == "baserad" || cmd.contains("up") {
                daemon = field("status", "VmRSS:");
            }
        }
    }
    (found.then_some(pss), daemon)
}

/// Calls per second from `concurrency` callers spread over `agents` for `seconds`.
async fn measure_throughput(
    c: &Client,
    agents: &[String],
    concurrency: usize,
    seconds: u64,
    tool: &'static str,
    input: Value,
) -> f64 {
    let done = Arc::new(AtomicUsize::new(0));
    let stop = Instant::now() + Duration::from_secs(seconds);
    let mut tasks = vec![];
    for i in 0..concurrency {
        let (c, a, done, input) = (
            c.clone(),
            agents[i % agents.len()].clone(),
            done.clone(),
            input.clone(),
        );
        tasks.push(tokio::spawn(async move {
            while Instant::now() < stop {
                if call(&c, &a, tool, &input).await.is_ok() {
                    done.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    let started = Instant::now();
    for t in tasks {
        let _ = t.await;
    }
    done.load(Ordering::Relaxed) as f64 / started.elapsed().as_secs_f64()
}

/// Named snapshots, rollback and fork, each until the agent answers again. Skipped (with a
/// note) on a daemon without a snapshot store.
async fn lifecycle(
    c: &Client,
    n: usize,
    latency: &mut Vec<Stat>,
    say: &impl Fn(&str),
) -> Result<()> {
    say("snapshots, rollback and fork");
    let src = "bench-snap";
    put_agent(c, src, "Running").await?;
    call(
        c,
        src,
        "fs_write",
        &json!({"path": "state.txt", "content": "v1"}),
    )
    .await?;
    let take = |name: String| {
        let c = c.clone();
        async move {
            c.send(
                Method::POST,
                &format!("{AGENTS}/{src}/snapshots"),
                Some(&json!({"name": name})),
            )
            .await
        }
    };
    let probe = take("s0".into()).await?;
    if probe.status() == hyper::StatusCode::NOT_IMPLEMENTED {
        say("  skipped: this daemon keeps no snapshots (configure [snapshots])");
        delete(c, src).await;
        return Ok(());
    }
    if !probe.status().is_success() {
        bail!("snapshot failed: {}", probe.status());
    }
    let rounds = n.min(10);
    let mut v = vec![];
    for i in 1..=rounds {
        let t = Instant::now();
        let r = take(format!("s{i}")).await?;
        if !r.status().is_success() {
            bail!("snapshot failed: {}", r.status());
        }
        v.push(ms(t.elapsed()));
        exec_true(c, src).await?;
    }
    latency.push(stat(
        "snapshot",
        "named snapshot of a running agent (memory too on gvisor), until it answers again",
        v,
    ));

    let mut v = vec![];
    for _ in 0..rounds {
        call(
            c,
            src,
            "fs_write",
            &json!({"path": "state.txt", "content": "v2"}),
        )
        .await?;
        let t = Instant::now();
        c.json(
            Method::POST,
            &format!("{AGENTS}/{src}/rollback"),
            Some(&json!({"snapshot": "s0"})),
        )
        .await?;
        let out = call(
            c,
            src,
            "exec",
            &json!({"program": "cat", "args": ["state.txt"]}),
        )
        .await?;
        v.push(ms(t.elapsed()));
        if out["stdout"] != "v1" {
            bail!("rollback did not bring the files back: {out}");
        }
    }
    latency.push(stat(
        "rollback",
        "roll a running agent back to a snapshot + first exec",
        v,
    ));

    let mut v = vec![];
    for i in 0..rounds {
        let fork = format!("bench-fork-{i}");
        let body = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": fork},
            "spec": {"class": CLASS, "from": {"agent": src, "snapshot": "s0"}}});
        let t = Instant::now();
        c.json(Method::PUT, &format!("{AGENTS}/{fork}"), Some(&body))
            .await?;
        let out = call(
            c,
            &fork,
            "exec",
            &json!({"program": "cat", "args": ["state.txt"]}),
        )
        .await?;
        v.push(ms(t.elapsed()));
        if out["stdout"] != "v1" {
            bail!("the fork does not have the snapshot's files: {out}");
        }
        delete(c, &fork).await;
    }
    latency.push(stat(
        "fork",
        "new agent from a snapshot + first exec (resumes from its memory on gvisor)",
        v,
    ));

    // As it is now: Basera snapshots the running source itself, then forks from that.
    let mut v = vec![];
    for i in 0..rounds {
        let fork = format!("bench-fork-now-{i}");
        let body = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": fork},
            "spec": {"class": CLASS, "from": {"agent": src}}});
        let t = Instant::now();
        c.json(Method::PUT, &format!("{AGENTS}/{fork}"), Some(&body))
            .await?;
        let out = call(
            c,
            &fork,
            "exec",
            &json!({"program": "cat", "args": ["state.txt"]}),
        )
        .await?;
        v.push(ms(t.elapsed()));
        if out["stdout"] != "v1" {
            bail!("the fork does not have the source's files: {out}");
        }
        delete(c, &fork).await;
        exec_true(c, src).await?;
    }
    latency.push(stat(
        "fork_running",
        "new agent from a running one as it is now + first exec (memory too on gvisor)",
        v,
    ));

    let mut v = vec![];
    for i in 0..=rounds {
        let t = Instant::now();
        c.send(
            Method::DELETE,
            &format!("{AGENTS}/{src}/snapshots/s{i}"),
            None,
        )
        .await?;
        v.push(ms(t.elapsed()));
    }
    latency.push(stat("snapshot_delete", "delete a named snapshot", v));
    delete(c, src).await;
    Ok(())
}

pub async fn run(c: Client, opts: Options<'_>, as_json: bool) -> Result<()> {
    let (_, host) = c
        .json(Method::GET, "/doctor", None)
        .await
        .context("is the daemon running?")?;
    let class = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass", "metadata": {"name": CLASS}, "spec": {"runtimeClass": opts.runtime, "idleTimeout": "1h"}});
    if c.send(
        Method::GET,
        "/apis/basera.dev/v1alpha1/agentclasses/bench",
        None,
    )
    .await?
    .status()
    .is_success()
    {
        c.send(
            Method::DELETE,
            "/apis/basera.dev/v1alpha1/agentclasses/bench",
            None,
        )
        .await?;
    }
    c.json(
        Method::PUT,
        "/apis/basera.dev/v1alpha1/agentclasses/bench",
        Some(&class),
    )
    .await?;
    let say = |s: &str| {
        if !as_json {
            eprintln!("  {s}");
        }
    };
    let mut latency = vec![];
    let n = opts.samples;

    say("cold start: create an agent, then its first command");
    let mut v = vec![];
    for i in 0..n {
        let name = format!("bench-cold-{i}");
        put_agent(&c, &name, "Running").await?;
        let t = Instant::now();
        exec_true(&c, &name).await?;
        v.push(ms(t.elapsed()));
        delete(&c, &name).await;
    }
    latency.push(stat(
        "cold_start",
        "new agent: sandbox created + first exec `true`",
        v,
    ));

    let hot = "bench-hot";
    put_agent(&c, hot, "Running").await?;
    exec_true(&c, hot).await?;

    say("exec on a running agent");
    let mut v = vec![];
    for _ in 0..n * 5 {
        let t = Instant::now();
        exec_true(&c, hot).await?;
        v.push(ms(t.elapsed()));
    }
    latency.push(stat("exec", "exec `true` on a running agent", v));

    say("file tools");
    let content = "x".repeat(4096);
    let (mut w, mut r) = (vec![], vec![]);
    for i in 0..n * 5 {
        let path = format!("bench/{i}.txt");
        let t = Instant::now();
        call(
            &c,
            hot,
            "fs_write",
            &json!({"path": path, "content": content}),
        )
        .await?;
        w.push(ms(t.elapsed()));
        let t = Instant::now();
        call(&c, hot, "fs_read", &json!({"path": path})).await?;
        r.push(ms(t.elapsed()));
    }
    latency.push(stat("fs_write", "fs_write 4 KiB (journalled)", w));
    latency.push(stat("fs_read", "fs_read 4 KiB", r));

    say("python interpreter");
    let t = Instant::now();
    call(
        &c,
        hot,
        "interpreter_run",
        &json!({"code": "x = 1", "context_id": "bench"}),
    )
    .await?;
    let first = ms(t.elapsed());
    latency.push(stat(
        "interpreter_first",
        "first interpreter_run (starts python3)",
        vec![first],
    ));
    let mut v = vec![];
    for _ in 0..n * 5 {
        let t = Instant::now();
        call(
            &c,
            hot,
            "interpreter_run",
            &json!({"code": "x += 1", "context_id": "bench"}),
        )
        .await?;
        v.push(ms(t.elapsed()));
    }
    latency.push(stat(
        "interpreter",
        "interpreter_run on a warm interpreter",
        v,
    ));

    say("thaw a frozen agent (processes and memory kept)");
    let fc = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentClass", "metadata": {"name": "bench-freeze"}, "spec": {"runtimeClass": opts.runtime, "idleTimeout": "1s", "suspendAfter": "1h"}});
    if c.send(
        Method::GET,
        "/apis/basera.dev/v1alpha1/agentclasses/bench-freeze",
        None,
    )
    .await?
    .status()
    .is_success()
    {
        c.send(
            Method::DELETE,
            "/apis/basera.dev/v1alpha1/agentclasses/bench-freeze",
            None,
        )
        .await?;
    }
    c.json(
        Method::PUT,
        "/apis/basera.dev/v1alpha1/agentclasses/bench-freeze",
        Some(&fc),
    )
    .await?;
    let fz = "bench-freeze";
    let body = json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": fz}, "spec": {"class": "bench-freeze"}});
    c.json(Method::PUT, &format!("{AGENTS}/{fz}"), Some(&body))
        .await?;
    call(&c, fz, "interpreter_run", &json!({"code": "kept = 42"})).await?;
    let mut v = vec![];
    let mut thaw_supported = true;
    for _ in 0..n.min(10) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match phase(&c, fz).await?.as_str() {
                "Frozen" => break,
                "Suspended" => {
                    thaw_supported = false;
                    break;
                }
                _ if Instant::now() > deadline => bail!("agent was not parked within 10 s"),
                _ => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
        if !thaw_supported {
            break;
        }
        let t = Instant::now();
        let out = call(&c, fz, "interpreter_run", &json!({"code": "print(kept)"})).await?;
        v.push(ms(t.elapsed()));
        if out["stdout"] != "42\n" {
            bail!("interpreter state lost across freeze: {out}");
        }
    }
    if thaw_supported {
        latency.push(stat(
            "thaw",
            "frozen agent: thaw + interpreter_run, memory intact",
            v,
        ));
    }
    delete(&c, fz).await;
    let _ = c
        .send(
            Method::DELETE,
            "/apis/basera.dev/v1alpha1/agentclasses/bench-freeze",
            None,
        )
        .await;

    say("resume a suspended agent (workspace kept, processes restarted)");
    let parked = "bench-park";
    put_agent(&c, parked, "Running").await?;
    call(
        &c,
        parked,
        "fs_write",
        &json!({"path": "state.txt", "content": "kept"}),
    )
    .await?;
    let mut v = vec![];
    for _ in 0..n.min(20) {
        put_agent(&c, parked, "Suspended").await?;
        let deadline = Instant::now() + Duration::from_secs(10);
        while phase(&c, parked).await? != "Suspended" {
            if Instant::now() > deadline {
                bail!("agent did not park");
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        put_agent(&c, parked, "Running").await?;
        let t = Instant::now();
        let out = call(
            &c,
            parked,
            "exec",
            &json!({"program": "cat", "args": ["state.txt"]}),
        )
        .await?;
        v.push(ms(t.elapsed()));
        if out["stdout"] != "kept" {
            bail!("workspace not kept across park: {out}");
        }
    }
    latency.push(stat(
        "resume",
        "suspended agent: back to running + first exec (gvisor restores memory)",
        v,
    ));
    delete(&c, parked).await;

    lifecycle(&c, n, &mut latency, &say).await?;

    say("throughput: concurrent execs across agents");
    let pool: Vec<String> = (0..opts.concurrency.min(16))
        .map(|i| format!("bench-tp-{i}"))
        .collect();
    for a in &pool {
        put_agent(&c, a, "Running").await?;
        exec_true(&c, a).await?;
    }
    let throughput = measure_throughput(
        &c,
        &pool,
        opts.concurrency,
        opts.seconds,
        "exec",
        json!({"program": "true"}),
    )
    .await;
    call(
        &c,
        &pool[0],
        "fs_write",
        &json!({"path": "tp.txt", "content": "x"}),
    )
    .await?;
    for a in &pool {
        call(
            &c,
            a,
            "fs_write",
            &json!({"path": "tp.txt", "content": "x"}),
        )
        .await?;
    }
    let throughput_fs = measure_throughput(
        &c,
        &pool,
        opts.concurrency,
        opts.seconds,
        "fs_read",
        json!({"path": "tp.txt"}),
    )
    .await;
    for a in &pool {
        delete(&c, a).await;
    }

    say(&format!(
        "density: {} agents started concurrently",
        opts.density
    ));
    let names: Vec<String> = (0..opts.density).map(|i| format!("bench-d-{i}")).collect();
    for a in &names {
        put_agent(&c, a, "Running").await?;
    }
    let sem = Arc::new(tokio::sync::Semaphore::new(32));
    let t = Instant::now();
    let mut tasks = vec![];
    for a in names.clone() {
        let (c, sem) = (c.clone(), sem.clone());
        tasks.push(tokio::spawn(async move {
            let _p = sem.acquire_owned().await;
            exec_true(&c, &a).await
        }));
    }
    let mut failed = 0;
    for t in tasks {
        if !matches!(t.await, Ok(Ok(()))) {
            failed += 1;
        }
    }
    let wall = t.elapsed().as_secs_f64();
    if failed > 0 {
        eprintln!(
            "  warning: {failed} of {} agents failed to start",
            opts.density
        );
    }
    let (pss, daemon_rss) = memory();
    for a in &names {
        delete(&c, a).await;
    }
    delete(&c, hot).await;
    let ok = (opts.density - failed).max(1);

    let report = Report {
        host: json!({"runtime": opts.runtime, "os": host["os"], "arch": host["arch"], "kernel": host["kernel"], "cpus": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0)}),
        latency,
        throughput_calls_per_s: throughput,
        throughput_fs_read_per_s: throughput_fs,
        throughput_concurrency: opts.concurrency,
        density_agents: opts.density - failed,
        density_wall_s: wall,
        density_sandboxes_per_s: ok as f64 / wall,
        density_pss_kib_per_agent: pss.map(|p| p as f64 / ok as f64),
        daemon_rss_kib: daemon_rss,
    };
    if as_json {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }
    println!();
    println!("runtime: {}", opts.runtime);
    println!(
        "host: {} {} kernel {}, {} CPUs",
        report.host["os"].as_str().unwrap_or(""),
        report.host["arch"].as_str().unwrap_or(""),
        report.host["kernel"].as_str().unwrap_or(""),
        report.host["cpus"]
    );
    println!();
    println!(
        "{:<20} {:>6} {:>9} {:>9} {:>9} {:>9}  WHAT",
        "OPERATION", "N", "P50 ms", "P95 ms", "P99 ms", "MAX ms"
    );
    for s in &report.latency {
        println!(
            "{:<20} {:>6} {:>9.2} {:>9.2} {:>9.2} {:>9.2}  {}",
            s.name, s.n, s.p50_ms, s.p95_ms, s.p99_ms, s.max_ms, s.what
        );
    }
    println!();
    println!(
        "throughput        {:>9.0} exec calls/s ({} concurrent callers, {} agents)",
        report.throughput_calls_per_s,
        opts.concurrency,
        pool.len()
    );
    println!(
        "                  {:>9.0} fs_read calls/s (no process: API, policy check and journal only)",
        report.throughput_fs_read_per_s
    );
    println!(
        "density           {} agents running, started in {:.2}s ({:.0} sandboxes/s, 32 at a time)",
        report.density_agents, wall, report.density_sandboxes_per_s
    );
    if let Some(p) = report.density_pss_kib_per_agent {
        println!(
            "memory per agent  {:.0} KiB PSS (idle: pid 1 and relay, or gVisor's Sentry and gofer)",
            p
        );
    }
    if let Some(r) = report.daemon_rss_kib {
        println!("daemon RSS        {} KiB after the run", r);
    }
    Ok(())
}
