# Custom accelerator

An accelerator driver is what lets agents ask for another vendor's devices by class
(`spec.resources.accelerators: {"example.com/npu": 1}`, [RFC-0007](../../docs/rfcs/0007-accelerators.md)).
Basera ships one, NVIDIA GPUs through gVisor's nvproxy. Everything above the driver (the API,
the router's placement, capacity, metrics and `basera doctor`) works by class and count, so a
new vendor is one implementation of the `Accelerator` trait from `basera-platform`.

[`src/lib.rs`](src/lib.rs) is a skeleton you can copy. It works for any device class described
by CDI specs, and marks the three places you fill in with `YOUR VENDOR`:

| Place | What you write |
|---|---|
| 1. `proxy_supports` | The driver versions gVisor's proxy for your devices supports under a given runsc |
| 2. `PROXY_FLAGS` | The global runsc flags that turn that proxy on |
| 3. `discover` | Each device's model and memory, for the chunk labels `placement.selector` matches |

A device reaches a sandbox only through a gVisor proxy for its vendor: without one, leave
`proxy_supports` refusing every driver, and the devices are reported unavailable with that
reason rather than handed to sandboxes.

## Build and test it

The crate is part of the workspace, so the normal checks cover it:

```sh
cargo test -p basera-example-accelerator
```

```text
running 2 tests
..
test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out
```

## Register it

1. Copy this directory into `crates/` (or keep it in your own repository and depend on
   `basera-platform`), and rename the crate and `ExampleAccelerator`.
2. Add it to `accelerator_drivers()` in `crates/baserad/src/bootstrap.rs`, next to the NVIDIA
   driver, with any settings it needs under `[accelerators]` in `crates/baserad/src/config.rs`.
3. Ask for it: `spec.resources.accelerators: {"example.com/npu": 1}` on an agent of a gvisor
   class. `basera doctor --accelerators` lists its devices and which runsc drives them.
