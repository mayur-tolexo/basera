# Contributing

Thanks for helping. Basera is early, so the best contributions right now are bug reports, host
reports from `basera doctor` on unusual kernels, and reviews of the design documents.

## Before you write code

Anything that changes the API, the storage format or a driver trait starts as a discussion or an
RFC in `docs/rfcs/`. Smaller changes can go straight to a pull request. Start with
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for how the pieces fit and
[docs/EXTENDING.md](docs/EXTENDING.md) for where new tools, drivers and kinds plug in.

## Rules the code follows

- Stable Rust (the version in `rust-toolchain.toml`).
- No `unwrap()`, `expect()` or `panic!` outside tests. Clippy enforces this.
- Library errors use `thiserror`. `anyhow` is only for binaries.
- Comments explain *why*, not what. One line is usually enough.
- Tests that need root, `runsc`, user namespaces or a particular Landlock ABI are gated, and skip
  with a message saying what was missing.
- Never test on production hosts.

## Checks

Run these before opening a pull request. CI runs the same ones:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
scripts/linux-test.sh   # if you are not on Linux
scripts/e2e.sh target/debug   # a real daemon: languages, isolation, egress, MCP, journal
```

If you change the Helm chart, the Dockerfile or anything the daemon reads at start, also run
`scripts/k8s-smoke.sh` (and `RUNTIME=gvisor scripts/k8s-smoke.sh`). It needs docker, kind, helm
and kubectl, and CI runs it for both runtimes.

## Pull requests

Keep each one to one change that a reviewer can read in a sitting. Say what changed and why. If it
changes behaviour, say how you tested it. Record any assumption in `docs/DECISIONS.md`.

## Licensing

By contributing you agree that your contribution is licensed under Apache-2.0.
