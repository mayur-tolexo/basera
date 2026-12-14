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
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
scripts/linux-test.sh   # if you are not on Linux
cargo build -p basera-cli -p basera-exec
scripts/e2e.sh target/debug   # a real daemon: languages, isolation, egress, MCP, journal, snapshots
```

Some tests need a service and skip without it. CI sets them all:

| Tests | Set | For example |
|---|---|---|
| Postgres cluster store, leases and the router (`basera-cluster`, `basera-router`) | `BASERA_TEST_PG` | `docker run -d -p 5432:5432 -e POSTGRES_PASSWORD=basera -e POSTGRES_DB=basera postgres:17`, then `BASERA_TEST_PG=postgres://postgres:basera@127.0.0.1:5432/basera` |
| The S3 snapshot store | `BASERA_TEST_S3`, `BASERA_TEST_S3_KEY`, `BASERA_TEST_S3_SECRET` | Any S3-compatible server at `http://127.0.0.1:9000` with a bucket named `basera-test` |
| Real gVisor sandboxes (`basera-exec --test gvisor`) | root and `runsc` on `PATH`; `BASERA_TEST_GVISOR_CGROUPS=1` where the daemon's cgroup is delegated | `sudo` the built test binary with `--test-threads 1`, as the `gvisor` job in [ci.yml](.github/workflows/ci.yml) does; `E2E_GVISOR=1 scripts/e2e.sh`, as root with the environment that job sets, runs the end-to-end checks on gVisor |

Router tests share one database and reset it, so point `BASERA_TEST_PG` at a database you can
throw away.

If you change the Helm chart, the Dockerfile or anything the daemon reads at start, also run
`scripts/k8s-smoke.sh` (and `RUNTIME=gvisor scripts/k8s-smoke.sh`). It needs docker, kind, helm
and kubectl, and CI runs it for both runtimes. CI also runs `scripts/cluster-e2e.sh` (Postgres, a
router and real chunks in Docker Compose), `scripts/k8s-upgrade.sh` (the previous release
upgraded to this checkout, agents keeping their files and memory) and `scripts/k8s-ha.sh` (cluster
mode on three kind nodes: a router pod and a chunk pod deleted under load, with no call failing).

The image pins what sandboxes run: its Debian base and packages (`DEBIAN_DIGEST`,
`DEBIAN_SNAPSHOT`) and runsc (`GVISOR_RELEASE`, also in `scripts/install.sh` and
`scripts/linux-test.sh`). Security updates arrive only with a bump, so bump each at least every 30
days; the weekly `pins` workflow ([pins.yml](.github/workflows/pins.yml), `scripts/pin-age.sh`)
fails once one is older. Each bump is a release note:

- **Debian:** `DEBIAN_SNAPSHOT` to a recent snapshot.debian.org timestamp, `DEBIAN_DIGEST` to
  `docker buildx imagetools inspect debian:trixie-slim`'s digest. Suspended agents without an
  image, and root agents on the default root image, come back from their files once (ADR-053).
- **runsc:** `GVISOR_RELEASE` in all three places, and `GVISOR_PREVIOUS` to the release it
  replaces, for one release, so checkpoints restore with the runsc that wrote them.

To try a change on real work, `scripts/workloads.py` runs everyday agent workloads (a build, an
install, running out of memory, filling a disk, suspending mid-work) against a running Basera and
prints one JSON line per workload:

```sh
BASERA_URL=http://127.0.0.1:7878 BASERA_TOKEN=... python3 scripts/workloads.py [names...]
```

## Pull requests

Keep each one to one change that a reviewer can read in a sitting. Say what changed and why. If it
changes behaviour, say how you tested it. Record any assumption in `docs/DECISIONS.md`.

## Licensing

By contributing you agree that your contribution is licensed under Apache-2.0.
