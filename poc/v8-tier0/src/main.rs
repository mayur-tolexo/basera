// V8 half of Tier 0: measure isolate startup, termination, heap caps and density.
use serde_json::json;
use std::ffi::c_void;
use std::time::{Duration, Instant};

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    v[((v.len() as f64 - 1.0) * p).round() as usize]
}

fn rss_mb() -> f64 {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    if cfg!(target_os = "macos") { ru.ru_maxrss as f64 / 1048576.0 } else { ru.ru_maxrss as f64 / 1024.0 }
}

fn eval(isolate: &mut v8::Isolate, src: &str) -> Option<String> {
    v8::scope!(let hs, isolate);
    let ctx = v8::Context::new(hs, Default::default());
    let scope = &mut v8::ContextScope::new(hs, ctx);
    let code = v8::String::new(scope, src)?;
    let script = v8::Script::compile(scope, code, None)?;
    let r = script.run(scope)?;
    Some(r.to_rust_string_lossy(scope))
}

extern "C" fn near_heap_limit(data: *mut c_void, current: usize, _initial: usize) -> usize {
    // Terminate instead of letting V8 abort the whole process on OOM.
    let handle = unsafe { &*(data as *const v8::IsolateHandle) };
    handle.terminate_execution();
    current * 2
}

fn main() {
    let platform = v8::new_default_platform(0, false).make_shared();
    v8::V8::initialize_platform(platform);
    v8::V8::initialize();

    let mut cold = vec![];
    for _ in 0..200 {
        let t = Instant::now();
        let isolate = &mut v8::Isolate::new(v8::CreateParams::default());
        let r = eval(isolate, "1 + 1");
        assert_eq!(r.as_deref(), Some("2"));
        cold.push(ms(t.elapsed()));
    }
    println!("{}", json!({"exp":"v8_startup","what":"new isolate + context + eval","n":200,
        "p50_ms":pct(&mut cold,0.5),"p95_ms":pct(&mut cold,0.95)}));

    let isolate = &mut v8::Isolate::new(v8::CreateParams::default());
    let mut warm = vec![];
    for _ in 0..1000 {
        let t = Instant::now();
        let r = eval(isolate, "1 + 1");
        assert_eq!(r.as_deref(), Some("2"));
        warm.push(ms(t.elapsed()));
    }
    println!("{}", json!({"exp":"v8_startup","what":"fresh context in warm isolate + eval","n":1000,
        "p50_ms":pct(&mut warm,0.5),"p95_ms":pct(&mut warm,0.95)}));

    let caps = eval(isolate, "JSON.stringify({require: typeof require, process: typeof process, fetch: typeof fetch, Deno: typeof Deno, WebAssembly: typeof WebAssembly, setTimeout: typeof setTimeout})");
    println!("{}", json!({"exp":"v8_ambient_capabilities","globals":caps}));

    let handle = isolate.thread_safe_handle();
    let killer = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        handle.terminate_execution();
    });
    let t = Instant::now();
    let r = eval(isolate, "while (true) {}");
    let killed = ms(t.elapsed());
    let _ = killer.join();
    isolate.cancel_terminate_execution();
    let survives = eval(isolate, "'alive'");
    println!("{}", json!({"exp":"v8_cpu_limit","deadline_ms":100,"killed_after_ms":killed,"result":r,"isolate_reusable_after":survives}));

    let capped = &mut v8::Isolate::new(v8::CreateParams::default().heap_limits(0, 64 << 20));
    let h = Box::new(capped.thread_safe_handle());
    let hp = Box::into_raw(h);
    capped.add_near_heap_limit_callback(near_heap_limit, hp as *mut c_void);
    let t = Instant::now();
    let r = eval(capped, "let a = []; while (true) a.push(new Array(1e5).fill(1)); 'unreachable'");
    println!("{}", json!({"exp":"v8_mem_limit","limit_mb":64,"result":r,"terminated_after_ms":ms(t.elapsed()),"process_alive":true}));

    let before = rss_mb();
    let mut held = vec![];
    for _ in 0..100 {
        let mut iso = v8::Isolate::new(v8::CreateParams::default());
        let _ = eval(&mut iso, "globalThis.x = 1");
        held.push(iso);
    }
    println!("{}", json!({"exp":"v8_density","isolates":100,"rss_delta_mb":rss_mb()-before,"per_isolate_mb":(rss_mb()-before)/100.0}));
    while let Some(iso) = held.pop() {
        drop(iso);
    }
}
