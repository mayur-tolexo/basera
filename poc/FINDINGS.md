# Tier 0 (Wasm + V8) PoC — findings

> Tier 0 was dropped (ADR-020). This file is kept as the record of the experiment.

Measured 2026-11-29 on an Apple M4 Pro (12 cores, 24 GB), macOS 26.2, Rust 1.100.1,
Wasmtime 51.0.0, wasmtime-wasi 51.0.0, CPython 3.15.2 (wasi-sdk 33, WASIp1),
CPython 3.16.0a2 (WASIp3), v8 crate 152.2.0. Every number below came from a run; nothing is
carried over from vendor claims. Linux numbers will differ and must be re-measured on the target
host before they go into a plan.

Reproduce: `poc/fetch-assets.sh`, then
`cargo run --release --manifest-path poc/wasm-tier0/Cargo.toml -- <compile|startup|fs|net|limits|concurrency|caps|kernel>`
and `cargo run --release --manifest-path poc/v8-tier0/Cargo.toml`.
The two wasm guests build with
`cargo build --release --manifest-path poc/wasm-tier0/guests/Cargo.toml -p hello --target wasm32-wasip1`
and `-p netprobe --target wasm32-wasip2`.

## Startup

| What | p50 | p95 |
|---|---|---|
| Compile python.wasm (31 MB) with Cranelift, once | 398 ms | — |
| Load precompiled `.cwasm` (17 MB) | 2.3 ms | — |
| Rust hello guest: instantiate + run | 0.007 ms | 0.013 ms |
| Python `-c pass` | 12.3 ms | 13.8 ms |
| Python `-S -c pass` (no `site`) | 9.6 ms | 10.4 ms |
| Python `import json, re, pathlib` | 31.9 ms | 34.2 ms |
| Warm Python kernel: boot to first reply | 30.6 ms | — |
| Warm Python kernel: one call after boot | 0.046 ms | 0.062 ms |
| V8: new isolate + context + eval | 0.37 ms | 0.50 ms |
| V8: new context in a warm isolate + eval | 0.10 ms | 0.13 ms |

- Instantiation itself costs about 30 µs for CPython, and the pooling allocator made no measurable
  difference at this scale. The 12 ms is CPython's own interpreter start-up.
- "Python in ~5–10 ms" holds only with `-S` and no imports. Real agent code that imports a few
  modules lands at 30 ms or more per cold run. A persistent kernel per actor brings the per-call
  cost to about 50 µs.
- Pre-initialising stock CPython with Wizer **does not work**. It exports only `_start`, so Wizer
  snapshots an interpreter that has already finalised. The output exports only `memory` and has no
  entry point. Getting a snapshot needs a CPython build with a separate init export, which is the
  componentize-py approach.

## Isolation

**Filesystem.** Preopens were `/workspace` (read-write) and the stdlib at `/lib` (read-only).
Every escape was refused:
- `/etc/passwd`, `..` traversal, and `chdir("/")`
- host symlinks to a file and to a directory, planted inside the workspace
- absolute and relative symlinks created by the guest
- `/proc`, and writes or mkdir in the read-only stdlib
- hardlinks and renames across preopens

The workspace write was visible on the host. No host environment variables leaked in (`{}`).
One limit: the guest can't create absolute symlinks at all, which will break some tools.

**Network.** Two independent gates: protocol flags (`allow_tcp`, `allow_udp`,
`allow_ip_name_lookup`, all off by default) and then a per-address `socket_addr_check` callback.
- **Default:** everything is denied (TCP connect to 1.1.1.1 / 127.0.0.1 / 169.254.169.254, listen,
  UDP, DNS).
- **Allowlist 1.1.1.1:80:** that connect succeeded, and every other destination was refused.
- **Ephemeral bind:** Rust std's `connect` first issues an implicit `TcpBind` to `0.0.0.0:0`, so a
  connect-only allowlist blocks everything. Policy must allow ephemeral binds and filter on
  `TcpConnect`.
- **Denial events:** every decision is a host callback with the address and the use. Denial
  events are exact and free, with no kernel audit needed.
- **Hostnames:** the gate sees IPs only. A hostname allowlist still needs DNS control or the
  egress gateway.

**Python networking.**
- **CPython 3.15 on WASIp1** has no sockets at all (`_socket` has no `getaddrinfo`), and no `ssl`.
- **CPython 3.16.0a2 on WASIp3** has working sockets: denied by default, connected when allowed.
  It is an alpha, it still has no `ssl`, and `getaddrinfo` returned a malformed address. HTTPS from
  inside the guest isn't possible yet; the host would have to handle TLS (wasi-http or the gateway).

## Limits

| Limit | Result |
|---|---|
| CPU, Wasm, epoch ticks counted (5 ms ticker) | killed at 142 ms for a 100 ms deadline, and 1427 ms for 1 s |
| CPU, Wasm, wall-clock check in the epoch callback | killed at 101.5 ms and 1003 ms |
| CPU, V8 `terminate_execution` from another thread | killed at 105 ms; the isolate is reusable afterwards |
| Memory, Wasm, `StoreLimits` 64 or 256 MB, allocating 512 MB | Python raises `MemoryError` and keeps running |
| Memory, Wasm, 16 MB | refused at instantiation: CPython needs ≥ 640 pages (40 MB) to boot |
| Memory, V8 heap cap 64 MB with a near-limit callback that terminates | stopped after 17 ms, process alive |

With counted ticks the overshoot comes from sleep granularity, so deadlines must be wall-clock.

## Concurrency and density

The workload was a CPython instance per call, with its own workspace, running `sum(range(10**6))`.
Each run asserted that its workspace held only its own file.

| Parallel | Wall | Per-run p50 | Max RSS |
|---|---|---|---|
| 1 | 83 ms | 83 ms | 22 MB |
| 10 | 144 ms | 135 ms | 52 MB |
| 50 | 611 ms | 580 ms | 173 MB |
| 100 | 1165 ms | 1092 ms | 282 MB |

- All runs were correct and isolated.
- Scaling is CPU-bound and linear.
- Each extra concurrent CPython instance cost about 2.6 MB RSS, because untouched memory is
  copy-on-write.
- V8 used about 0.94 MB RSS per idle isolate.
- The v8 crate binds each isolate to the thread that created it (they must be dropped in reverse
  creation order). That means one isolate per worker thread, never moved between tokio tasks.

## What Tier 0 can't do (measured, Python on WASI)

- **Processes:** `subprocess` ("wasi does not support processes") and `os.fork` (absent).
- **Concurrency inside the guest:** threads ("can't start new thread"), `multiprocessing` (absent),
  and `asyncio.run` (`ENOTSUP`).
- **Missing modules:** `ssl`, `sqlite3`, `ctypes`, `zlib`, `bz2`, `lzma`, `venv`, `ensurepip`, so no
  `pip install` inside the guest.
- **Present modules:** `hashlib`, `decimal`, `json`, `socket` (module only), `select`, `zoneinfo`,
  `uuid` and `random`.

Consequences for the MCP tool surface:
- **`exec`** of arbitrary programs (`ls`, `git`, `npm`) can't work in Tier 0. It can run only
  programs compiled to Wasm and the bundled interpreter.
- **`process_*`** has the same limit.
- **`fs_*`** maps cleanly onto preopens.
- **`interpreter_run`** maps cleanly onto the warm kernel: 30 ms boot, 50 µs per call, state kept
  across calls.

## Suspend / resume

- Wasmtime has no API to capture a running instance's stack. A kernel waiting on stdin is blocked
  inside a host call, so it can't be serialised mid-flight.
- Wizer can't snapshot stock CPython (above).
- Deterministic record/replay exists in Wasmtime 51 only behind the experimental `rr` cargo
  feature. It isn't in the release CLI ("support for rr disabled at compile time") and is built on
  the component model. **Not validated** in this PoC.

So the honest Tier 0 suspend in Phase 1 is "drop the instance, keep the workspace, reboot in
12–30 ms". That is cheaper than any memory snapshot would be at these sizes.

## Bottom line

Tier 0 is real and fast, and it gives the strongest default-deny of any tier: no ambient
filesystem, network or environment, and exact per-call policy decisions.
- **Strengths:** cold start in milliseconds, about 1–3 MB per extra instance, kills within about
  3 ms of a deadline.
- **Fit:** "run this snippet / this tool call" workloads.
- **Not a fit:** a general agent sandbox. No subprocesses, no HTTPS from Python, no pip, no
  threads, and the gaps can't be configured away.

Recommendation: keep Tier 0 as the trait slot it was in the plan. When it's built, scope it to
`fs_*` + `interpreter_run` + Wasm-compiled tools, and advertise only those tools for Tier 0 actors.
Don't pull it into Phase 1 ahead of Light and gVisor.
