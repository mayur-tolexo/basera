# RFC-0015: Finding things on an agent's display

| | |
|---|---|
| Status | Built for 0.7.0 (ADR-080) |
| Builds on | RFC-0010 (displays), RFC-0011 (display v2) |

## Summary

Agents find what to act on by name instead of by pixel. A display reads its programs'
accessibility tree, reads text with OCR, and draws numbered boxes (set-of-marks) on a screenshot,
so a model picks a number and the daemon clicks it.

## Problem

| Today | Effect |
|---|---|
| A model guesses coordinates from pixels | Missed clicks, retries, more screenshots |
| No way to press a button by name | A small layout change breaks a scripted flow |
| No text with positions | "Where is Pay now?" needs a vision model call |

## Goals

| # | Goal |
|---|---|
| G1 | `GET display/a11y`: the accessibility nodes (role, name, states, box, id), filtered by role, name, interactive and visible |
| G2 | Actions `a11y_invoke` (a node's action, its first by default) and `a11y_focus` |
| G3 | `GET display/text`: each word OCR reads with its box; with `find`, where that text is |
| G4 | `GET display/marks`: a screenshot with numbered boxes from the tree and OCR, and the list; `{"type": "click", "mark": N}` clicks a mark's centre |
| G5 | OCR runs in the agent's sandbox on its CPU, at most `[agents] display_ocr_cpu` (15 s) a minute; past it, `429 ocr_budget_exceeded` |
| G6 | Tools `display_find`, `display_read_text`, and `marks` on `display_screenshot` |
| G7 | Displays started by an older release keep working; the new calls answer `409 display_outdated` |

Non-goals: a vision model for marks, other OCR languages, and the tree of programs that don't
publish one.

## Design

```mermaid
flowchart LR
  D[daemon] -->|a11y / ocr ops, protocol 3| C[basera-display]
  C -->|D-Bus| B["accessibility bus (dbus-daemon + registry)"]
  P[agent's programs] -->|AT_SPI_BUS on X's root| B
  C -->|frame as PGM| T[tesseract]
  D -->|draws marks, keeps them| M[last marks]
```

- **The bundle carries it.** `dbus-daemon`, `at-spi2-registryd` and `tesseract` with English
  data join the display bundle, with their libraries. Each is optional: a bundle without them
  reports no `features`, and the calls answer `409 display_feature_unavailable`.
- **The bus.** The controller starts a bus on an abstract socket and names it on X's root window
  (`AT_SPI_BUS`), where AT-SPI clients look first, so any image's programs find it. GTK and Qt
  programs publish their tree; Chromium needs `--force-renderer-accessibility` and
  `ACCESSIBILITY_ENABLED=1`.
- **The walk.** Breadth first, one batch of calls per level, at most 20,000 nodes read and 2,000
  returned, within the call's deadline. Hidden subtrees are skipped when `visible` is asked.
  Node ids are `<bus name>|<object path>`, valid while the program keeps the node.
- **Interactive** means a named action, the `focusable` state, or a control's role: browsers give
  every node unnamed actions.
- **OCR** gets one capture as grey PGM, doubled (screen text is small), single threaded; its CPU
  is read from the child's rusage and returned. The daemon keeps a minute of it per agent.
- **Marks.** The daemon asks for interactive visible nodes and the words, joins words into
  lines, drops lines a node already covers, numbers up to 300, draws them after scaling so the
  numbers stay legible, and keeps them in display pixels for the next click by mark.
- **Untrusted.** Names, roles and OCR text are the programs' text: clipped, never journalled
  (tools journal counts only), and labelled untrusted in the tool descriptions.

## Compatibility

Controller protocol 3 adds the `a11y` and `ocr` ops, the two actions and `features`; the runtime
refuses them to an older controller with `not_supported`, so a display restored from an older
checkpoint keeps every earlier call. `click` with `mark` never reaches a controller.

## Alternatives considered

| Alternative | Why not |
|---|---|
| OCR in the daemon | Its CPU would be the host's, not the agent's, and unbounded per node |
| A vision model for marks | A model and GPU per daemon; the tree and OCR cover most screens |
| Chrome DevTools only | Pages only; the tree also covers native apps and the browser's own UI |
| libatspi in the controller | Pulls glib into a static controller; the few calls needed fit a small D-Bus client |
