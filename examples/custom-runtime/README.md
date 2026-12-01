# Custom runtime

A runtime (also called a driver) is what turns an agent into an isolated place to run programs.
Basera ships two: Light (Linux namespaces, Landlock and seccomp on the host kernel) and gVisor (a
user-space kernel per agent). To run agents on something else, such as a microVM or a remote
machine, implement the `Isolator` trait from `basera-platform`.

[`src/lib.rs`](src/lib.rs) is a skeleton driver you can copy. It compiles, keeps a table of
running sandboxes, and marks the four places you fill in with `YOUR ISOLATION`:

| Place | What you write |
|---|---|
| 1. `capabilities()` | Probe the host; return `unavailable: None` once your isolation works there, and say what it supports |
| 2. `start_sandbox` | Start a sandbox with the workspace at `/workspace`, enforcing every policy layer and limit |
| 3. `exec` | Run one program inside it: stream output, honour the timeout and output cap, kill the whole process tree |
| 4. `stop` | Tear it down so nothing it started survives |

As shipped it reports itself unavailable and refuses every sandbox, so an agent pointed at it gets
a clear error instead of running without isolation. That is the rule for every driver: if you
can't enforce something the spec asks for, fail.

## Build and test it

The crate is part of the workspace, so the normal checks cover it:

```sh
cargo test -p basera-example-runtime
```

```text
running 2 tests
..
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out
```

## Register it

1. Copy this directory into `crates/` (or keep it in your own repository and depend on
   `basera-platform`), and rename the crate and `ExampleRuntime`.
2. Add it to `runtimes()` in `crates/baserad/src/bootstrap.rs` under a driver name, next to
   `light` and `gvisor`. At start-up the daemon creates a `RuntimeClass` for it and publishes what
   `capabilities()` reports.
3. Point an `AgentClass` at it:

   ```yaml
   apiVersion: basera.dev/v1alpha1
   kind: AgentClass
   metadata: {name: microvm}
   spec:
     runtimeClass: my-runtime
   ```

[Add a sandbox driver](../../docs/EXTENDING.md#6-add-a-sandbox-driver) lists everything the
daemon expects of a driver, and the Light and gVisor drivers in `crates/basera-linux` are complete
ones to learn from.
