# RFC-0006: Interpreters that show results, stream and can be managed

| | |
|---|---|
| Status | Implemented: results, streaming, `timeout_ms` and `envs`, fd-level output. Next: context management, concurrency, the context cap and a generation that survives restarts |
| Builds on | RFC-0001 (core model), ADR-026 and ADR-027 (interpreters across freeze and checkpoint) |

## Summary

`interpreter_run` keeps a Python session per context, but returns only text when the cell ends.
This RFC makes it show what a notebook shows (the last expression's value, figures and HTML as
MIME bundles), stream output as it happens, honour a per-call `timeout_ms` and `envs`, and lets a
caller list, restart and delete contexts. It extends Basera's own small kernel rather than running
Jupyter in every sandbox.

## Problem

| Today | Effect |
|---|---|
| A cell's value is printed only when the whole cell is one expression | `df = load(); df.head()` shows nothing |
| No MIME output; `results` is always empty | No charts, tables or HTML: an agent can't see a plot it made |
| The reply comes when the cell ends | A long cell is silent for minutes; proxies drop idle streams |
| A fixed 300 s timeout, then a kill | No shorter limit for quick cells, no Ctrl-C before the kill, so state is lost on every overrun |
| Contexts are created on first use, never listed, restarted or deleted | A caller can't reset a broken session or free its memory |
| One lock per sandbox for every context | Two contexts of one agent run one at a time |
| `generation` restarts at 1 when the agent restarts | A caller can't tell that its variables are gone |
| On Light a subprocess writing to fd 1 writes into the reply pipe | `os.system("ls")` can break the interpreter's protocol |

Platforms that offer a notebook-like API on Basera answer most of these as unsupported today.

## Goals and non-goals

Goals, each testable:

1. **F1.** A cell's last expression is its result, as in a notebook, whatever comes before it.
2. **F2.** Results carry MIME bundles: `text/plain` always, plus `text/html`, `image/png`,
   `image/svg+xml`, `application/json` and `text/markdown` where the object offers them
   (`_repr_html_`, `_repr_png_`, `_repr_mimebundle_`, ...). `display(obj)` adds results mid-cell.
   Open matplotlib figures are shown as `image/png` when the cell ends; PNG only, since SVG
   would double the work per figure (an object that offers SVG itself still gets it).
3. **F3.** A streamed `interpreter/run` sends `stream`, `result` and `error` events as they
   happen, a `keepalive` every 30 s of silence, and an `end` event last. `interpreter_run`, the
   tool, keeps returning one reply, now with `results`.
4. **F4.** `timeout_ms` (default and ceiling 300 s) interrupts the cell with `KeyboardInterrupt`;
   if it is still running 5 s later the kernel is killed and the context's generation changes.
5. **F5.** `envs` (names to values, at most 64) apply to one cell and to processes it starts.
6. **F6.** Contexts can be created with a `cwd`, listed (state, generation, memory), restarted and
   deleted. Deleting `default` restarts it. An agent has at most 16 contexts; one more is
   `429 too_many_contexts`, since on Light without cgroups no memory limit bounds them.
7. **F7.** Contexts of one agent run concurrently. The streamed run on a busy context answers
   `context_busy` (as its only event, the stream having started) rather than queueing, as
   notebook APIs do; the `interpreter_run` tool waits for the context, as it does today, so MCP
   clients that send cells back to back see no change.
8. **F8.** `generation` changes whenever a context loses its state, including across an agent
   restart, so a caller can always tell.
9. **F9.** Output written to file descriptors 1 and 2, by the cell or its subprocesses, reaches
   the caller and never the protocol.

Non-goals: languages other than Python (PLAN keeps them as their own item), Jupyter wire
compatibility, widgets and comms, stdin to a running cell, and per-context memory limits (the
agent's own limit applies to all of them).

## Proposal

### The kernel

The kernel stays Basera's own Python program, started as `python3 -u -c SCRIPT`, so it needs
nothing but `python3` in the image. Three changes inside it:

- **Results.** The cell is parsed with `ast`. If its last statement is an expression, the rest is
  run with `exec` and that expression with `eval`, as IPython does. A value becomes a MIME bundle
  through `_repr_mimebundle_`, then the `_repr_*_` methods, then `repr` as `text/plain`. A
  builtin `display()` emits a result at once. After the cell, open matplotlib figures (only if
  `matplotlib` was imported) are saved as PNG and closed, with the backend set to `Agg` at start.
- **Output.** At start the kernel duplicates its stdout for the protocol, then points file
  descriptors 1 and 2 at pipes it reads on a thread, so everything the cell and its children
  write arrives as `stream` frames and nothing but the kernel writes protocol frames. No runtime
  changes how it starts the kernel.
- **Frames.** Instead of one reply line, the kernel writes a frame per event:
  `{"stream": "stdout"|"stderr", "text"}`, `{"result": {mime: data}, "main": bool}`,
  `{"error": {name, value, traceback}}`, then `{"end": "ok"|"error", "count": n}`. Requests gain
  `envs`. A cell interrupted by the daemon (`SIGINT`) ends with `KeyboardInterrupt` as its error.

### The daemon

| Change | Where |
|---|---|
| Frames are read and forwarded as they arrive; the tool collects them into one reply | `Isolator::interpreter_run` gets an event sink, as `exec` has one |
| `POST /agents/{name}/interpreter/run` streams NDJSON events, with `keepalive` | `streams.rs`, beside streamed `exec` |
| `timeout_ms`: `SIGINT` at the deadline, a kill 5 s later | the drivers |
| A lock per context instead of per sandbox; a busy context is `context_busy` on the streamed run, while the tool waits | the drivers |
| `GET /agents/{name}/interpreters`, `POST .../interpreters` (`context_id`, `cwd`), `POST .../interpreters/{id}/restart`, `DELETE .../interpreters/{id}` | `handlers.rs`, `streams.rs` |
| `generation` is `<context start>.<n>`: when the context was made and how many interpreters it has lost. A checkpoint keeps both, so a resume that keeps the state keeps the generation, and a context made again after a restart has a new one | the drivers |
| Output is capped at 1 MiB per cell, streamed or not: past it, output frames are dropped and `end` says `truncated` | the drivers |
| A context's memory in the list: the kernel reports its own resident size in each `end` frame, so every runtime can show it | the kernel |

The tool's input gains `timeout_ms` and `envs`; its output keeps its fields and fills `results`
and `truncated`. On gVisor, frozen and checkpointed contexts keep working as ADR-026 and ADR-027
describe; their ids move with the checkpoint as today.

## Alternatives considered

| Option | For | Against | Verdict |
|---|---|---|---|
| **Extend Basera's kernel** (this RFC) | Needs only `python3`; starts in tens of milliseconds (estimated, as today's kernel); one small script to own | Re-implements the parts of IPython we need | Chosen |
| Run `ipykernel` with `jupyter_client` in the sandbox | Every Jupyter feature, exact notebook behaviour | Needs `ipykernel`, `jupyter_client` and `pyzmq` in every image that wants an interpreter; about a second to start a kernel (estimated, unmeasured here); a second process tree per context | Rejected: Basera runs arbitrary images |
| Keep the reply as is and let adapters fake results | No change to Basera | Adapters can't see a figure the kernel never captured | Rejected |

The one load-bearing number not measured is the kernel's start time with the new script; it
should stay within 2× of today's. The implementation PR measures both.

## Compatibility

- The tool's input and output only gain fields; `interpreter_run` callers see `results` filled
  where it was empty, and a value shown for cells that end in an expression after other
  statements, where nothing was shown. A cell that was one expression used to print its value to
  `stdout`; the value is now in `results` instead. `basera python` prints results' text, so its
  output is unchanged.
- The kernel's protocol is internal to a daemon and its sandbox, but a gVisor checkpoint holds a
  running kernel, so a sandbox restored after an upgrade may still run the old script. Parked
  interpreters now record their protocol version; one without it is restarted on its next cell
  and reports a new generation, so its variables are lost once, visibly, rather than misread.
- Concurrency: the tool still waits for a busy context; the streamed endpoint answers
  `context_busy` instead.
- `generation` was always a string, but read `"1"`, `"2"`, ...; it now reads like
  `"1764950400000.0"`. Callers that compare it, as documented, see no change.
- The context cap is the one change for existing callers: a 17th context, made by the tool on
  first use or by the API, is refused with 429.
