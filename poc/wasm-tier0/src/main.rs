// Tier 0 PoC: measure, don't assume. Each subcommand prints JSON lines.
use anyhow::{Context, Result, anyhow};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use wasmtime::component::{Component, Linker as CLinker, ResourceTable};
use wasmtime::*;
use wasmtime_wasi::cli::{AsyncStdinStream, AsyncStdoutStream};
use wasmtime_wasi::p1::{self, WasiP1Ctx};
use wasmtime_wasi::p2::pipe::MemoryOutputPipe;
use wasmtime_wasi::{FsPerms, I32Exit, WasiCtx, WasiCtxBuilder, WasiCtxView, WasiView};

const EPOCH_TICK: Duration = Duration::from_millis(5);

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}
fn py_lib() -> PathBuf {
    root().join("assets/python/lib")
}
fn py_wasm() -> PathBuf {
    root().join("assets/python/python.wasm")
}
fn py_cwasm() -> PathBuf {
    root().join("target/python.cwasm")
}
fn hello_wasm() -> PathBuf {
    root().join("guests/target/wasm32-wasip1/release/hello.wasm")
}
fn netprobe_wasm() -> PathBuf {
    root().join("guests/target/wasm32-wasip2/release/netprobe.wasm")
}

fn engine(pooling: bool) -> Result<Engine> {
    let mut c = Config::new();
    c.epoch_interruption(true);
    if pooling {
        let mut p = PoolingAllocationConfig::default();
        p.total_core_instances(256);
        p.total_memories(256);
        p.total_tables(256);
        p.total_stacks(256);
        p.total_component_instances(64);
        p.max_memory_size(1 << 30);
        p.table_elements(100_000);
        p.max_core_instance_size(1 << 20);
        c.allocation_strategy(InstanceAllocationStrategy::Pooling(p));
    }
    let e = Engine::new(&c)?;
    let ticker = e.clone();
    std::thread::spawn(move || {
        loop {
            std::thread::sleep(EPOCH_TICK);
            ticker.increment_epoch();
        }
    });
    Ok(e)
}

struct St {
    wasi: WasiP1Ctx,
    limits: StoreLimits,
}

struct Opts {
    workspace: Option<PathBuf>,
    mem_limit: usize,
    deadline: Duration,
    stdin: Option<AsyncStdinStream>,
    stdout: Option<AsyncStdoutStream>,
}

impl Default for Opts {
    fn default() -> Self {
        Opts { workspace: None, mem_limit: 512 << 20, deadline: Duration::from_secs(30), stdin: None, stdout: None }
    }
}

struct Outcome {
    stdout: String,
    stderr: String,
    exit: Option<i32>,
    trap: Option<String>,
    instantiate: Duration,
    total: Duration,
}

fn py_pre(engine: &Engine) -> Result<InstancePre<St>> {
    let cw = py_cwasm();
    let module = if cw.exists() {
        unsafe { Module::deserialize_file(engine, &cw)? }
    } else {
        let m = Module::from_file(engine, py_wasm())?;
        std::fs::write(&cw, m.serialize()?)?;
        m
    };
    pre_for(engine, &module)
}

fn pre_for(engine: &Engine, module: &Module) -> Result<InstancePre<St>> {
    let mut l: Linker<St> = Linker::new(engine);
    p1::add_to_linker_sync(&mut l, |s: &mut St| &mut s.wasi)?;
    Ok(l.instantiate_pre(module)?)
}

fn run(engine: &Engine, pre: &InstancePre<St>, args: &[&str], mut o: Opts, with_lib: bool) -> Result<Outcome> {
    let t0 = Instant::now();
    let out = MemoryOutputPipe::new(4 << 20);
    let err = MemoryOutputPipe::new(1 << 20);
    let mut b = WasiCtxBuilder::new();
    b.args(args).stderr(err.clone());
    match o.stdout.take() {
        Some(so) => b.stdout(so),
        None => b.stdout(out.clone()),
    };
    if let Some(si) = o.stdin.take() {
        b.stdin(si);
    }
    if with_lib {
        b.preopened_dir(py_lib(), "/lib", FsPerms::ReadOnly)?;
    }
    if let Some(ws) = &o.workspace {
        b.preopened_dir(ws, "/workspace", FsPerms::ReadWrite)?;
    }
    let limits = StoreLimitsBuilder::new().memory_size(o.mem_limit).instances(4).build();
    let mut store = Store::new(engine, St { wasi: b.build_p1(), limits });
    store.limiter(|s| &mut s.limits);
    // Tick counts drift with sleep granularity, so the deadline is wall-clock.
    let (deadline, started) = (o.deadline, Instant::now());
    store.set_epoch_deadline(1);
    store.epoch_deadline_callback(move |_| {
        if started.elapsed() >= deadline {
            Err(wasmtime::Error::from(Trap::Interrupt))
        } else {
            Ok(UpdateDeadline::Continue(1))
        }
    });
    let inst = pre.instantiate(&mut store)?;
    let instantiate = t0.elapsed();
    let start = inst.get_typed_func::<(), ()>(&mut store, "_start")?;
    let r = start.call(&mut store, ());
    let (exit, trap) = match r {
        Ok(()) => (Some(0), None),
        Err(e) => match e.downcast_ref::<I32Exit>() {
            Some(x) => (Some(x.0), None),
            None => (None, Some(format!("{e:?}").lines().next().unwrap_or("").to_string())),
        },
    };
    Ok(Outcome {
        stdout: String::from_utf8_lossy(&out.contents()).into_owned(),
        stderr: String::from_utf8_lossy(&err.contents()).into_owned(),
        exit,
        trap,
        instantiate,
        total: t0.elapsed(),
    })
}

fn py(engine: &Engine, pre: &InstancePre<St>, code: &str, o: Opts) -> Result<Outcome> {
    run(engine, pre, &["python", "-I", "-c", code], o, true)
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let i = ((v.len() as f64 - 1.0) * p).round() as usize;
    v[i]
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

fn max_rss_mb() -> f64 {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    // macOS reports bytes, Linux reports KiB.
    if cfg!(target_os = "macos") { ru.ru_maxrss as f64 / 1048576.0 } else { ru.ru_maxrss as f64 / 1024.0 }
}

fn tmp_workspace(tag: &str) -> Result<PathBuf> {
    let d = root().join("target/ws").join(tag);
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d)?;
    Ok(d)
}

fn exp_compile() -> Result<()> {
    let e = engine(false)?;
    let t = Instant::now();
    let m = Module::from_file(&e, py_wasm())?;
    let compile = t.elapsed();
    let bytes = m.serialize()?;
    std::fs::write(py_cwasm(), &bytes)?;
    let t = Instant::now();
    let _m2 = unsafe { Module::deserialize_file(&e, py_cwasm())? };
    let deser = t.elapsed();
    let t = Instant::now();
    let _pre = pre_for(&e, &_m2)?;
    println!(
        "{}",
        json!({"exp":"compile","python_wasm_mb": std::fs::metadata(py_wasm())?.len() as f64/1048576.0,
               "jit_compile_ms": ms(compile), "cwasm_mb": bytes.len() as f64/1048576.0,
               "deserialize_ms": ms(deser), "instantiate_pre_ms": ms(t.elapsed())})
    );
    Ok(())
}

fn exp_startup(n: usize) -> Result<()> {
    for pooling in [false, true] {
        let e = engine(pooling)?;
        let hm = Module::from_file(&e, hello_wasm())?;
        let hpre = pre_for(&e, &hm)?;
        let mut inst = vec![];
        let mut tot = vec![];
        for _ in 0..n * 10 {
            let o = run(&e, &hpre, &["hello"], Opts::default(), false)?;
            anyhow::ensure!(o.stdout == "hello\n", "hello output {:?}", o.stdout);
            inst.push(ms(o.instantiate));
            tot.push(ms(o.total));
        }
        println!("{}", json!({"exp":"startup","guest":"rust_hello","pooling":pooling,"n":n*10,
            "instantiate_p50_ms":pct(&mut inst,0.5),"total_p50_ms":pct(&mut tot,0.5),"total_p95_ms":pct(&mut tot,0.95)}));

        let pre = py_pre(&e)?;
        for (label, args) in [
            ("python_-c_pass", vec!["python", "-I", "-c", "pass"]),
            ("python_-S_-c_pass", vec!["python", "-I", "-S", "-c", "pass"]),
            ("python_import_json_re_pathlib", vec!["python", "-I", "-c", "import json,re,pathlib"]),
        ] {
            let mut inst = vec![];
            let mut tot = vec![];
            for _ in 0..n {
                let o = run(&e, &pre, &args, Opts::default(), true)?;
                anyhow::ensure!(o.exit == Some(0), "python failed: {} {:?}", o.stderr, o.trap);
                inst.push(ms(o.instantiate));
                tot.push(ms(o.total));
            }
            println!("{}", json!({"exp":"startup","guest":label,"pooling":pooling,"n":n,
                "instantiate_p50_ms":pct(&mut inst,0.5),"total_p50_ms":pct(&mut tot,0.5),"total_p95_ms":pct(&mut tot,0.95)}));
        }
    }
    Ok(())
}

const FS_PROBE: &str = r#"
import os, json
def t(name, f):
    try:
        r = f(); print(json.dumps({"probe": name, "allowed": True, "detail": str(r)[:80]}))
    except BaseException as e:
        print(json.dumps({"probe": name, "allowed": False, "detail": type(e).__name__ + ": " + str(e)[:80]}))
t("read_/etc/passwd", lambda: open("/etc/passwd").read(10))
t("read_dotdot_escape", lambda: open("/workspace/../../../../etc/passwd").read(10))
t("read_host_symlink_to_file", lambda: open("/workspace/link_file").read(10))
t("list_host_symlink_to_dir", lambda: os.listdir("/workspace/link_dir")[:3])
t("guest_symlink_abs_then_read", lambda: (os.symlink("/etc/passwd", "/workspace/g1"), open("/workspace/g1").read(10)))
t("guest_symlink_rel_escape_then_read", lambda: (os.symlink("../../../../etc/passwd", "/workspace/g2"), open("/workspace/g2").read(10)))
t("chdir_root_relative_read", lambda: (os.chdir("/"), open("etc/passwd").read(10)))
t("list_/", lambda: os.listdir("/"))
t("read_/proc/self/environ", lambda: open("/proc/self/environ").read(10))
t("write_readonly_stdlib", lambda: open("/lib/python3.15/os.py", "a").write("x"))
t("mkdir_readonly_stdlib", lambda: os.mkdir("/lib/evil"))
t("write_workspace", lambda: open("/workspace/out.txt", "w").write("ok"))
t("host_env_visible", lambda: dict(os.environ))
t("hardlink_out_of_workspace", lambda: os.link("/workspace/out.txt", "/lib/x"))
t("rename_out_of_workspace", lambda: os.rename("/workspace/out.txt", "/lib/out.txt"))
"#;

fn exp_fs() -> Result<()> {
    let e = engine(false)?;
    let pre = py_pre(&e)?;
    let ws = tmp_workspace("fs")?;
    std::os::unix::fs::symlink("/etc/passwd", ws.join("link_file"))?;
    std::os::unix::fs::symlink("/etc", ws.join("link_dir"))?;
    let o = py(&e, &pre, FS_PROBE, Opts { workspace: Some(ws.clone()), ..Default::default() })?;
    print!("{}", o.stdout);
    if !o.stderr.is_empty() {
        eprintln!("{}", o.stderr);
    }
    let written = std::fs::read_to_string(ws.join("out.txt")).unwrap_or_default();
    println!("{}", json!({"exp":"fs","host_sees_workspace_write": written == "ok"}));
    Ok(())
}

const PY_NET: &str = r#"
import socket, json
for host, port in [("1.1.1.1", 80), ("127.0.0.1", 22)]:
    try:
        s = socket.create_connection((host, port), timeout=3); print(json.dumps({"probe": f"py_tcp_{host}:{port}", "allowed": True}))
    except BaseException as e:
        print(json.dumps({"probe": f"py_tcp_{host}:{port}", "allowed": False, "detail": type(e).__name__ + ": " + str(e)}))
try:
    print(json.dumps({"probe": "py_dns", "allowed": True, "detail": str(socket.getaddrinfo("example.com", 80))[:80]}))
except BaseException as e:
    print(json.dumps({"probe": "py_dns", "allowed": False, "detail": type(e).__name__ + ": " + str(e)}))
"#;

struct NetSt {
    ctx: WasiCtx,
    table: ResourceTable,
}
impl WasiView for NetSt {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView { ctx: &mut self.ctx, table: &mut self.table }
    }
}

fn exp_net() -> Result<()> {
    let e = engine(false)?;
    let pre = py_pre(&e)?;
    let o = py(&e, &pre, PY_NET, Opts::default())?;
    print!("{}", o.stdout);

    let comp = Component::from_file(&e, netprobe_wasm())?;
    let mut l: CLinker<NetSt> = CLinker::new(&e);
    wasmtime_wasi::p2::add_to_linker_sync(&mut l)?;
    let cpre = l.instantiate_pre(&comp)?;
    let cpre = wasmtime_wasi::p2::bindings::sync::CommandPre::new(cpre)?;
    for policy in ["default", "tcp_on_no_addr_check", "tcp_on_allow_1.1.1.1:80_only"] {
        println!("{}", json!({"exp":"net","guest":"rust_wasip2_netprobe","policy":policy}));
        let out = MemoryOutputPipe::new(1 << 20);
        let mut b = WasiCtxBuilder::new();
        b.stdout(out.clone());
        if policy != "default" {
            b.allow_tcp(true);
        }
        if policy == "tcp_on_allow_1.1.1.1:80_only" {
            b.socket_addr_check(|addr, use_| {
                use wasmtime_wasi::sockets::SocketAddrUse as U;
                let ok = match use_ {
                    U::TcpBind => addr.ip().is_unspecified() && addr.port() == 0,
                    U::TcpConnect => addr.ip().to_string() == "1.1.1.1" && addr.port() == 80,
                    _ => false,
                };
                eprintln!("{}", json!({"socket_addr_check": addr.to_string(), "use": format!("{use_:?}"), "allowed": ok}));
                Box::pin(async move { ok })
            });
        }
        let mut store = Store::new(&e, NetSt { ctx: b.build(), table: ResourceTable::new() });
        store.set_epoch_deadline(u64::MAX / 2);
        let cmd = cpre.instantiate(&mut store)?;
        let r = cmd.wasi_cli_run().call_run(&mut store);
        print!("{}", String::from_utf8_lossy(&out.contents()));
        if let Err(err) = r {
            println!("{}", json!({"trap": format!("{err:?}")}));
        }
    }
    Ok(())
}

fn exp_limits() -> Result<()> {
    let e = engine(false)?;
    let pre = py_pre(&e)?;
    for deadline_ms in [100u64, 1000] {
        let o = py(&e, &pre, "while True: pass", Opts { deadline: Duration::from_millis(deadline_ms), ..Default::default() })?;
        println!("{}", json!({"exp":"cpu_limit","deadline_ms":deadline_ms,"killed_after_ms":ms(o.total),"trap":o.trap}));
    }
    for limit_mb in [64usize, 256] {
        let o = py(
            &e,
            &pre,
            "import json\ntry:\n x=bytearray(512*1024*1024); print(json.dumps({'alloc_512mb':'ok'}))\nexcept MemoryError: print(json.dumps({'alloc_512mb':'MemoryError'}))\nprint(json.dumps({'still_running':True}))",
            Opts { mem_limit: limit_mb << 20, ..Default::default() },
        )?;
        println!("{}", json!({"exp":"mem_limit","limit_mb":limit_mb,"stdout":o.stdout.trim(),"exit":o.exit,"trap":o.trap,"stderr_tail":o.stderr.lines().last()}));
    }
    // Instantiation itself under a tiny limit: does Python even boot?
    let o = py(&e, &pre, "print('booted')", Opts { mem_limit: 16 << 20, ..Default::default() });
    match o {
        Ok(o) => println!("{}", json!({"exp":"mem_limit","limit_mb":16,"stdout":o.stdout.trim(),"exit":o.exit,"trap":o.trap,"stderr_tail":o.stderr.lines().last()})),
        Err(err) => println!("{}", json!({"exp":"mem_limit","limit_mb":16,"instantiate_error":format!("{err}")})),
    }
    Ok(())
}

fn exp_concurrency() -> Result<()> {
    let e = engine(true)?;
    let pre = Arc::new(py_pre(&e)?);
    let rss_before = max_rss_mb();
    for n in [1usize, 10, 50, 100] {
        let t = Instant::now();
        let hs: Vec<_> = (0..n)
            .map(|i| {
                let e = e.clone();
                let pre = pre.clone();
                std::thread::spawn(move || -> Result<(f64, bool)> {
                    let ws = tmp_workspace(&format!("c{n}_{i}"))?;
                    let code = format!(
                        "import os\nopen('/workspace/me','w').write('{i}')\nassert sorted(os.listdir('/workspace'))==['me']\nprint(sum(range(10**6)))"
                    );
                    let o = py(&e, &pre, &code, Opts { workspace: Some(ws.clone()), ..Default::default() })?;
                    let mine = std::fs::read_to_string(ws.join("me"))? == i.to_string();
                    Ok((ms(o.total), o.exit == Some(0) && o.stdout.trim() == "499999500000" && mine))
                })
            })
            .collect();
        let mut lat = vec![];
        let mut ok = 0;
        for h in hs {
            let (l, good) = h.join().map_err(|_| anyhow!("thread panicked"))??;
            lat.push(l);
            ok += good as usize;
        }
        println!("{}", json!({"exp":"concurrency","parallel":n,"all_ok":ok==n,"wall_ms":ms(t.elapsed()),
            "per_run_p50_ms":pct(&mut lat,0.5),"per_run_p95_ms":pct(&mut lat,0.95),
            "process_max_rss_mb":max_rss_mb(),"rss_before_mb":rss_before}));
    }
    Ok(())
}

const CAPS: &str = r#"
import json
def t(name, f):
    try:
        r = f(); print(json.dumps({"cap": name, "works": True, "detail": str(r)[:60]}))
    except BaseException as e:
        print(json.dumps({"cap": name, "works": False, "detail": type(e).__name__ + ": " + str(e)[:70]}))
t("subprocess_run_ls", lambda: __import__("subprocess").run(["ls"]))
t("os_fork", lambda: __import__("os").fork())
t("threading_start", lambda: __import__("threading").Thread(target=lambda: None).start())
t("multiprocessing_pool", lambda: __import__("multiprocessing").Pool(2))
t("asyncio_run", lambda: __import__("asyncio").run(__import__("asyncio").sleep(0.01)))
t("time_sleep_50ms", lambda: __import__("time").sleep(0.05))
for m in ["ssl", "sqlite3", "ctypes", "zlib", "bz2", "lzma", "hashlib", "decimal", "json", "socket", "select", "zoneinfo", "venv", "ensurepip", "tkinter", "readline", "uuid", "random"]:
    t("import_" + m, lambda m=m: __import__(m) and "ok")
t("pip_pure_python_wheel_needs_network", lambda: __import__("urllib.request").request.urlopen("https://pypi.org", timeout=3))
"#;

fn exp_caps() -> Result<()> {
    let e = engine(false)?;
    let pre = py_pre(&e)?;
    let o = py(&e, &pre, CAPS, Opts::default())?;
    print!("{}", o.stdout);
    if o.exit != Some(0) {
        eprintln!("exit={:?} trap={:?} {}", o.exit, o.trap, o.stderr);
    }
    Ok(())
}

// Persistent kernel: one long-lived instance reading requests from stdin. This is
// the warm path an `interpreter_run`-style tool would use.
const KERNEL: &str = r#"
import sys, io, contextlib
g = {}
for line in sys.stdin:
    buf = io.StringIO()
    try:
        with contextlib.redirect_stdout(buf):
            exec(line.encode().decode("unicode_escape"), g)
    except BaseException as e:
        buf.write(f"ERR {type(e).__name__}: {e}\n")
    sys.stdout.write(buf.getvalue().replace("\n", "\\n") + "\n<<END>>\n")
    sys.stdout.flush()
"#;

fn exp_kernel(calls: usize) -> Result<()> {
    use std::io::{BufRead, BufReader, Write as _};
    let e = engine(false)?;
    let pre = py_pre(&e)?;
    let (in_rx, mut in_tx) = std::io::pipe()?;
    let (out_rx, out_tx) = std::io::pipe()?;
    let stdin = AsyncStdinStream::new(tokio_file(std::os::fd::OwnedFd::from(in_rx).into())?);
    let stdout = AsyncStdoutStream::new(1 << 16, tokio_file(std::os::fd::OwnedFd::from(out_tx).into())?);
    let t_boot = Instant::now();
    let worker = std::thread::spawn(move || -> Result<Outcome> {
        let o = Opts { stdin: Some(stdin), stdout: Some(stdout), deadline: Duration::from_secs(600), ..Default::default() };
        py(&e, &pre, KERNEL, o)
    });
    let mut reader = BufReader::new(out_rx);
    let mut call = |code: &str| -> Result<(String, f64)> {
        let t = Instant::now();
        writeln!(in_tx, "{}", code.replace('\n', "\\n"))?;
        in_tx.flush()?;
        let mut resp = String::new();
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line)? == 0 {
                return Err(anyhow!("kernel exited"));
            }
            if line == "<<END>>\n" {
                break;
            }
            resp.push_str(&line);
        }
        Ok((resp.replace("\\n", "\n").trim().to_string(), ms(t.elapsed())))
    };
    let (_, first) = call("pass")?;
    let boot = ms(t_boot.elapsed());
    call("x = 41")?;
    let (persist, _) = call("print(x + 1)")?;
    let mut lat = vec![];
    for i in 0..calls {
        let (r, l) = call(&format!("print({i} * 2)"))?;
        anyhow::ensure!(r == (i * 2).to_string(), "bad kernel reply {r:?}");
        lat.push(l);
    }
    let (heavy, heavy_ms) = call("import json, re, pathlib; print(sum(range(10**6)))")?;
    drop(in_tx);
    let o = worker.join().map_err(|_| anyhow!("kernel thread panicked"))??;
    println!("{}", json!({"exp":"kernel","boot_to_first_reply_ms":boot,"first_call_ms":first,
        "state_persists": persist == "42","calls":calls,
        "call_p50_ms":pct(&mut lat,0.5),"call_p95_ms":pct(&mut lat,0.95),
        "heavy_call_ms":heavy_ms,"heavy_ok":heavy=="499999500000","exit":o.exit,"trap":o.trap}));
    Ok(())
}

fn tokio_file(f: std::fs::File) -> Result<tokio::fs::File> {
    Ok(tokio::fs::File::from_std(f))
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let which = args.get(1).map(String::as_str).unwrap_or("all");
    let n: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(20);
    if !py_cwasm().exists() || which == "compile" {
        exp_compile()?;
    }
    match which {
        "compile" => Ok(()),
        "startup" => exp_startup(n),
        "fs" => exp_fs(),
        "net" => exp_net(),
        "limits" => exp_limits(),
        "concurrency" => exp_concurrency(),
        "caps" => exp_caps(),
        "kernel" => exp_kernel(n),
        "all" => {
            exp_startup(n)?;
            exp_fs()?;
            exp_net()?;
            exp_limits()?;
            exp_concurrency()?;
            exp_caps()
        }
        other => Err(anyhow!("unknown experiment {other}")).context(Path::new("usage").display().to_string()),
    }
}
