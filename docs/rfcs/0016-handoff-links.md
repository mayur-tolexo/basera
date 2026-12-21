# RFC-0016: Handoff links

| | |
|---|---|
| Status | Built for 0.8.0 (ADR-081) |
| Builds on | RFC-0014 (people on an agent's display) |

## Summary

A handoff to a person returns a link. Whoever gets it opens a page with the agent's screen,
gives input there, and presses Done. The agent waits for control without polling. Handoffs
last up to a day and survive the agent suspending. While the agent holds its display, live
views are view only.

## Problem

| Today (RFC-0014) | Effect |
|---|---|
| A handoff only changes who may give input; the person needs an API token and a VNC client | An agent can't just send someone "please log in here" |
| Handing back needs `POST display/control` with an owner's token | The person who solved the CAPTCHA can't say they're done |
| The agent learns the person finished by polling screenshots or `display/control` | Wasted calls, and slow to notice |
| Control lives in the running agent's memory, 10 minutes by default | A wait of hours keeps the agent running, or a suspend drops the handoff |
| Live views may give input unless the agent holds the display, and `shared` is the default | A viewer can race the agent by default |

## Goals

| # | Goal |
|---|---|
| G1 | `POST display/control {holder: human}` and the tool `display_handoff` answer `link`: a URL with a secret, valid until the handoff ends |
| G2 | The link serves a page with the screen (input on), the agent's message and Done, from the daemon, needing nothing else |
| G3 | One person at a time: a second viewer of the link is refused `409 handoff_in_use` |
| G4 | A handoff ends by `done` (the page), `cancelled` (an owner takes control back) or `timeout` (30 minutes by default, up to 24 hours); the link dies with it; `end` is journalled |
| G5 | `GET display/control/wait?timeout_s=N` (up to 300) answers as soon as the agent holds control again, or with the current control at `N`; tool `display_wait_control` |
| G6 | The agent may suspend during a handoff. The handoff is kept; opening the link wakes the agent, and only once the secret checks out |
| G7 | The default holder becomes `agent`: owners' live views are view only until someone takes the display |

Non-goals: delivering the link (the caller sends it however its product does), accounts for
the person, and more than one person on a handoff.

## Design

```mermaid
flowchart LR
  A["agent: display_handoff"]:::cp --> D["daemon: holder human<br/>record in state dir"]:::dp
  D -->|link| A
  A -->|"sends the link"| P["person"]:::star
  P -->|"GET /handoffs/.../secret"| R["router or daemon<br/>wakes the agent"]:::dp
  R --> V["page: screen with input<br/>and Done"]:::dp
  V -->|Done| D
  W["agent: display/control/wait"]:::cp -->|"returns on done, cancel or timeout"| D

  classDef cp fill:#e7e6fb,stroke:#6b6be0,color:#20233a
  classDef dp fill:#cdeee7,stroke:#12a594,color:#10302b
  classDef star fill:#ffe6a7,stroke:#d99a1c,stroke-width:2px,color:#3a2c07
  classDef store fill:#e6e9ef,stroke:#5b6472,color:#20233a
```

- **The link** is `/handoffs/{tenant}/{agent}/{secret}`, under the API's own URL as the caller
  reached it. The secret is 32 random bytes. The routes under it need no API token: the secret
  is the credential, compared in constant time, and only for the handoff that is open.
- **The record** (`<state>/handoffs/<tenant>/<uid>.json`, mode 0600) holds the secret, the
  message, who asked and the wall-clock deadline. It is what a suspended agent keeps and what
  a link is checked against before anything wakes. Owners see the current link in
  `GET display/control`, so a notifier that hears the journal's `display_control` event can
  fetch it; the event itself never carries it.
- **The page** is a small HTML page with noVNC (MPL-2.0, embedded in `baserad`). It sends no
  referrer and isn't cached. Its view is a live view whose input passes because it came
  through the link. An owner's live view passes input only while the holder is `shared`.
- **Cluster mode.** Routers forward `/handoffs/...` without a token to the agent's chunk, as
  for any call, waking it the same way; the chunk checks the secret against the record. An
  agent moved to another chunk while suspended loses its handoff: the link answers `404`.
- **Waiting** doesn't mark the agent busy and reads the record when the agent is suspended,
  so a waiting agent can still suspend.

## Alternatives considered

| Alternative | Why not |
|---|---|
| A link per viewer, or several links | Two people on one CAPTCHA race each other; one link, one person matches the job |
| Short-lived signed tokens instead of a stored secret | Can't be revoked on Done or cancel without a store anyway |
| Load noVNC from a CDN | The page would depend on a third party being up, and leak each handoff to it; embedding costs about 0.7 MiB |
| Keep `shared` as the default | Viewers keep racing the agent; `shared` stays one call away for those who want it |

## Compatibility

- `display/control` answers gain `link` and `end`. `display_handoff` gains `link`.
- The default holder changes from `shared` to `agent`. An owner's live view no longer gives
  input until someone sets `shared` or takes the display. This is the one behaviour change.
- The default handoff timeout goes from 600 s to 1800 s. Calls that set `timeout_s` see no
  change.
- No change to the controller or to sandboxes. Records are new files, and an agent without
  one behaves as before.
