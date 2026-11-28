# Playground tutorial follow-ups (#2606)

## Goals

- Wvlet code in notebook cells is colored the moment a page opens and while typing, with no visible flash of plain text.
- Readers of the functions page can open the full stdlib list (the Docs tab) in one click from the tutorial.
- A date/time tutorial page covers what event and stream data need: truncation, formatting, time-range filters, and time zones.
- The Lineage tab draws a graph for queries over inline data instead of an empty view.
- Bundled tutorial pages read like documentation: their text cells are not edited by accident.

## Background

- Each notebook cell is its own Monaco editor. Every mount redefines the four color themes and calls `setTheme` twice, and `setTheme`/`defineTheme` restyle every editor on the page, so opening an N-cell page does O(N²) restyling.
- The Wvlet tokenizer is registered through an async `registerTokensProviderFactory`, then replaced by `setFunctionNames` (`setMonarchTokensProvider`), which re-tokenizes every open editor. Either can show uncolored text first.
- Each cell editor also polls its text every 150 ms, so a 15-cell page runs ~100 `getValue()` calls per second.
- Suspects only: the fix follows a Playwright measurement (time from page open to colored tokens in every cell, and keypress-to-recolor latency).
- `ModelLineage.of` adds a query node only when the query reads a model, seed, or catalog table; `from [[...]] as t(...)` and `select` without `from` read none, so the graph is empty.
- Links in text cells already route through the URL hash (`#example=`, `#function=`).

## Design

Lane: UI — changes to existing playground screens plus one new tutorial page, with the direction given in the request; the prototype gate decides.

- **Coloring:** measured with Playwright: each cell showed plain text for ~100 ms (330–410 ms at 4x CPU throttle) because Monaco tokenizes visible lines 50 ms after they appear and the rest when the page is idle, while the notebook's runs keep it busy. Typing recolored in under 25 ms already. Fix: tokenize a cell's whole text when its editor is created or its text replaced (cells are small), and define themes / set the theme only when they change.
- **Docs link:** a new hash link `#docs` (optionally `#docs=<search>`) opens the right panel on the Docs tab, with the search filled in, and leaves the notebook as it is. The functions page gets a "Standard library" section that links to it.
- **Date/time page:** new `01_tutorial/12_dates_and_times.wv` before the sales analysis page (renamed to 13, with an `Examples.movedTo` entry for the old path). It uses an inline event log of timestamps so every cell runs in the browser: parse, parts, truncate and bucket, format, time-range filters, durations from Unix time and `diff_days`, and `to_time_zone`/`from_time_zone`. The engine lacks `add_hours`, `diff_minutes`, and `%a`/`%b` formats, so the page avoids them (follow-up).
- **Cells are separate statements:** found while testing: cells were joined as plain text, so a cell starting with `select` continued the query above it. Each code cell after the first now starts after a `;` in the compiled text, with line numbers unchanged.
- **Lineage:** a model or query that names no table gets a placeholder source node (a new `inline` kind, dashed, seed-colored): "inline values" for `from [[...]] as t(...)`, "constants" for `select` without `from`. A query reading any input (an unknown table, a file, raw SQL) gets none. Covered in `ModelLineageTest`.
- **Read-only text:** text cells of a bundled example or function page are read-only (no double-click, no "double-click to edit" hint). Text cells the user adds, and every cell of a notebook opened from a share link or typed in, stay editable.
- Docs: `website/docs/usage/playground.md` lists the new page and the read-only rule.

## Alternatives and Why Not?

- **Static colorizer (`monaco.editor.colorize`) for unfocused cells:** a larger change that swaps DOM on focus; only worth it if the measurement shows Monaco tokenization itself is slow.
- **Docs tab as a button action instead of a link:** text cells are markdown; a hash link needs no new markdown syntax and also works when shared.
- **Read-only for all text cells:** users writing their own notebooks need to edit text.
