# RFC-0015: Reading an agent's screen

| | |
|---|---|
| Status | Text and marks built for 0.7.0 (ADR-080); the accessibility tree follows |
| Builds on | RFC-0010 (displays), RFC-0011 (display v2) |

## Summary

Finding the thing to act on is the hard part of computer use: a model guessing coordinates off
pixels misses. Basera reads the screen for it: the words on it with their boxes, a screenshot
with numbered boxes to point at, and, next, the accessibility tree of the apps on it.

## Goals

| # | Goal |
|---|---|
| G1 | `GET display/text` (tool `display_find_text`): every word on the screen, or in a region, with its box and confidence; with `find`, where a phrase is. Boxes follow `scale_to` like screenshots |
| G2 | `GET display/marks` (tool `display_marks`): a screenshot with a numbered box on each window and each run of text, and the boxes. `click {mark: N}` clicks a box's centre |
| G3 | Reading runs inside the sandbox, on the agent's CPU, one thread, with a deadline; a display whose bundle has no reader, or that predates it, says so |
| G4 | What the screen says stays out of the journal: a call is kept as counts |
| G5 | The accessibility tree (AT-SPI) of the apps on the display: find, focus and invoke its elements, and marks from it |

## Design

The display controller reads text with the bundle's tesseract and English data (protocol 3,
`text`): it captures the screen, hands the pixels over as a PPM, and parses tesseract's TSV into
words grouped by line. The daemon finds phrases across a line's words, groups nearby words into
runs for marks, draws the numbered boxes on the screenshot, and keeps the latest boxes for
`click {mark}`, which it turns into coordinates before a controller sees the action.

The accessibility tree needs a D-Bus accessibility bus that apps on the display find; the
bundle starts one, on an abstract socket the agent's apps reach, and the controller reads the
tree over it.

## Alternatives considered

| Alternative | Why not |
|---|---|
| Reading text in the daemon | Its CPU is the node's, not the agent's: one agent's reads would slow every other's |
| Sending images to a hosted OCR service | Screens leave the machine |
| Marks drawn by the model's client | Every client would redo it; the daemon has the screen and the boxes already |
