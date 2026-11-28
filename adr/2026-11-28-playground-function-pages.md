# ADR: A playground page per function category, whose unchanged examples compile alone

Date: 2026-11-28 · PR #2620

## Context

- A function opened as its own notebook, so reading the 39 date functions took 39 clicks. One page per category needs up to 48 query cells.
- A cell compiles with the text of every cell above it. As ordinary cells, the date page blocked for 2.2 s on a Mac and 11.6 s on a 4x slowed CPU, quadratic in the number of cells.
- Every example should show as a query cell with its result table, without a click: text with a Try button and one-line results were tried and turned down as less readable.

## Decision

- An unchanged example compiles alone, and other cells compile without it (`FunctionPage.compiledWith`). This is safe because no bundled example defines a `val` or model. A skipped cell becomes blank comment lines, so line numbers stay. A changed example is an ordinary cell.
- Examples run one per browser task after the page shows, starting from the function that was opened. A page keeps the place of each result from the row count its query implies (`FunctionExample.expectedRows`), so a jump stays where it landed.
- A Monaco editor is built when its cell comes near the visible part of the page (`WhenNear`).
- A `#function=` link opens the category page at that function, so there is one page kind. Share ignores unchanged examples, also when a language switch converted them, and otherwise copies only the reader's cells: the text of the whole date page would be an 18,000-character URL.

## Consequences

- An example added to the standard library that defines a `val` would not be visible to the cells below it until it is edited.
- `FunctionPageTest` fails when an example returns another number of rows than its query implies, except for `group by` examples.
- In SQL mode, an example whose converted SQL doesn't run shows an error until the language is switched back.
- Rejected: ordinary cells run on opening (too slow), one combined query per function (examples differ in shape), and results stored at build time (a generated file to keep fresh).
