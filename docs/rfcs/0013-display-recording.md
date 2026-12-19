# RFC-0013: Record what an agent did on its display

| | |
|---|---|
| Status | Built for 0.7.0 (ADR-076); recordings that survive their chunk follow |
| Builds on | RFC-0010 (displays), RFC-0011 (display v2), RFC-0004 (cluster mode), ADR-036 (journal) |

## Summary

An agent driving a desktop through Basera's display API or tools can be recorded: each call
becomes a **step** with its time, its caller, what it did and the screen before and after it.
The steps can be read back or exported as one file. Recording is opt-in per agent or class,
keeps no typed text, and adds nothing to a step's reply.

## Problem

| Today | Effect |
|---|---|
| The journal keeps a display call's action kinds and counts only | An auditor can see that an agent clicked and typed, not on what |
| Screenshots go to the caller and nowhere else | A run can't be replayed or reviewed after the fact unless the platform keeps them |
| Each platform that wants an audit trail builds one in front of Basera | Frames taken outside the sandbox miss tool calls and race with the agent's own steps |

## Goals

| # | Goal |
|---|---|
| G1 | `spec.recording` on an Agent or AgentClass turns recording on: `{display: true, frameSize?, retainDays?}`. It applies to the next step without a restart and changes no warm slot |
| G2 | Every `display/actions` call and `display_act` tool call is a step: its number, start, duration, principal, action kinds and counts, characters typed (never the text), whether it failed, and a **before** and **after** frame |
| G3 | No screen capture runs before a step's reply, so a step that follows another after any pause costs what it did. Only a step sent right behind another waits, for that one's after frame |
| G4 | `GET .../recording` pages the steps; `GET .../recording/frames/{id}` returns a frame; `GET .../recording/export` streams a tar of `steps.jsonl` and `frames/` |
| G5 | Frames expire after `retainDays` (default 30) and are then deleted; expired steps leave the export |
| G6 | A recording outlives rollbacks, moves between chunks and the agent's deletion, until it expires |

Non-goals: video, recording a person's input through the live view (`display/vnc`), and
recording screens no call touched.

## Design

### Frames without a capture on the reply path

A capture costs 5–12 ms against a step of 1–30 ms, so a step never waits for one:

- **Before** is the frame the caller last saw: its last screenshot (from any display call or
  tool), else the previous step's after frame. That is the screen the caller acted on.
- **After** is the step's own last screenshot when the step ends with one. Otherwise the daemon
  captures one once it has replied. A per-agent recorder lock is held from the step's start
  until that capture, so the next step can't change the screen first.

Frames are scaled down to `frameSize` (longest edge, default 640) and stored as JPEG on the
blocking pool, after the reply.

Measured through the API with a display that answers at once (the worst case for relative cost):
with 20 ms between steps, no change at p50. Back to back, a step waits 2.5 ms for the one before
it when that one ended with a screenshot, and 6.4 ms (its after capture) when it didn't. A frame's id is its content hash, so an unchanged screen is
stored once.

### Steps in the journal

A step is a `display_step` journal entry, written in place of `display_actions` when recording
is on. The journal is append-only, already reaches the cluster store (`cluster.audit`), and keeps
the principal, so steps need no store of their own. `type` actions count characters; `key`
actions count presses, never names.

### Where frames live

```
<state>/recordings/<tenant>/<uid>/<expires YYYY-MM-DD>/<hash>.jpg      a daemon on its own
recordings/<tenant>/<cluster uid>/<expires YYYY-MM-DD>/<hash>.jpg      a cluster's snapshot store
```

The expiry day is in the path, so retention deletes whole days and needs no per-agent setting. In
a cluster a chunk uploads frames in batches through URLs the router presigns
(`POST /cluster/v1/recordings/upload`), fenced by the agent's uid and epoch like a backup. The
router then serves the recording from the `journal` table and the store, so it survives the
chunk. A cluster without `audit` or a snapshot store refuses `spec.recording` with `422`.

Frames sit outside the workspace and snapshots: a rollback restores the agent, not its record.

### Metering

`GET .../stats` reports `recording_bytes`, so a platform can bill storage.
`basera_recording_steps_total` and `basera_recording_frame_bytes_total` count steps and frame
bytes written.

## Security

- Typed text and key names never reach a step. Frames can show what was typed on screen; that is
  the point of a frame, and why recording is opt-in and frames expire.
- Recordings are read with the agent's read permission, in its tenant. Upload URLs name one
  agent's prefix and are fenced like backups.

## Alternatives considered

| Alternative | Why not |
|---|---|
| Capture before every step | 5–12 ms per step: 2–10× the 10% budget for short steps |
| Video of the display | Large, and steps can't be found in it; frames per step answer "what did this call do" |
| Frames inside the agent's snapshots | A rollback would rewrite the record it should keep |
| Recording in the platform, in front of Basera | Misses tool calls and races with the agent's own steps |
