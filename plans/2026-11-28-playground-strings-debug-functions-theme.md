# Playground strings page, debug markers, Functions sidebar, system theme (#2611 follow-up)

## Goals

- Readers learn string manipulation on its own tutorial page, as they learn dates and times on theirs.
- Clicking a ◆ debug marker in a cell's gutter shows that debug block's rows, so readers don't have to find the Debug tab themselves.
- The standard library functions are reachable from the left sidebar, where readers look for reference material.
- A first visit follows the system's light or dark setting instead of always opening dark.

## Background

- `01_tutorial/11_functions.wv` covers text in two small sections ("Text", "Patterns and padding"); the stdlib string module has many more functions (trim, split, regexp_replace, padding, `format`, hashing, distance).
- Gutter markers are drawn by Monaco's glyph margin (`MonacoEditor.setLineMarkers`), hover-only today. The Debug tab lists each block with its notebook line (`data-line`), the same numbering `revealLine` uses.
- The sidebar has Examples and Tables tabs; the stdlib is only reachable from the Docs tab of the right panel or a `#docs` link in the functions page.
- `theme` is `Storage.local(..., ColorScheme.Dark)`; uni's `StorageVar` writes only on change, so a user who never picked a theme has no stored value. The CSS already follows `prefers-color-scheme` when `data-theme` is absent (System). Monaco reads the OS preference once per theme change.

## Design

Lane: UI. The direction comes from the request, which asks to show the sidebar design at the prototype gate; no always-gate area.

- **Strings page:** new `01_tutorial/12_strings.wv` before dates and times (now 13) and sales analysis (now 14). Sections: case and trimming, substring and split, search and replace, regex match and extract, padding and formatting, concatenation and interpolation, `string_agg`-style aggregation, and links to the string docs (`#docs=string`). It uses inline data plus TPC-H `part`/`nation` names. Only functions whose outputs were checked in the JS engine go in.
- **Functions page:** its text sections shrink to one short cell that links to the strings page; numbers and dates stay.
- **Old links:** `Examples.movedTo` maps `12_dates_and_times`, `13_sales_analysis`, and the older `12_sales_analysis` to the new paths. The "Next →" chain and `website/docs/usage/playground.md` list the new order.
- **Debug markers:** clicking a ◆ marker focuses its cell, opens the right panel on the Debug tab, scrolls to that block, and highlights it briefly. A failed debug block (red marker) does the same. Test markers (✓ ✗ !) keep their current behavior.
- **Functions sidebar tab:** a third tab "Functions" next to Examples and Tables, with a search box and a tree of stdlib categories (string, double, date, …) holding their functions, collapsed until searched. Clicking a function opens its notebook (`openFunction`); a link at the top opens the full Docs tab.
- **Theme:** the default becomes System, so a first visit follows the OS; light and dark picks persist as before. Monaco also follows a live OS switch while System is selected.
- **Sampling (asked during the work):** Getting started gains a "Sample rows" section with `sample 10%` and `sample rendezvous (10%) by key`. `sample n` is left out: the engine runs it as a limit, so it would show the first rows.
- **Dates page (asked with the merge approval):** it teaches one rule, record in UTC and convert to local time only for display: `_utc` column names, `from_time_zone` at ingestion, local days and formats at the last step, and filters and durations in UTC.
- Tests: every new cell runs in `playground/test`; the theme and marker click are checked in headless Chromium with emulated light/dark schemes.

## Alternatives and Why Not?

- **A "Functions" link in the Examples tree instead of a tab:** hidden inside a long tree; a tab is visible at a glance and fits the existing tab bar.
- **Jump the editor to the debug line instead of the Debug tab:** the marker is already on that line; the rows are what the reader wants.
