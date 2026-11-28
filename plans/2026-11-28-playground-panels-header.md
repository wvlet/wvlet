# Playground: several output panels at once, fewer header buttons (#2612 follow-up)

## Goals

- A reader can compare the views of one query (e.g. SQL next to Plan, or Plan next to Engine) without switching tabs back and forth.
- The header holds only controls the notebook needs; Describe and Run all look unnecessary since cells run on their own.

## Background

- The right panel shows one tab at a time out of SQL, Plan, Engine, Lineage, Debug, and Docs. All but Docs describe the focused cell.
- Every run already computes all of the views (SQL, plans, lineage, debug rows) whichever tab shows, so opening several adds only page rendering.
- Debug switching is decided per cell: each cell of a newly opened notebook switches to Debug if it has `debug` blocks and from Debug back to SQL if not, so the last cell wins. Adding a first block by editing also switches to Debug. A ◆ marker and a `#docs` link switch to their tab. With several panels these must add their panel and scroll to it.
- **Describe** is also Shift+Enter. A touch device has no Shift+Enter, but a result header already lists each column's name and type. Only describing a query other than the one shown would need the key.
- **Run all** is the only one-click way to refresh cells below an edited one: an edit runs its own cell only, so a cell that reads an edited `val` or model keeps a stale result. Removing the button alone would leave Cmd/Ctrl + Enter or an edit in each cell below (only an edit on touch).
- Measured on a Mac in headless Chromium (development build), running a whole page takes 70–570 ms for 5–12 cells at the default SF 0.01 and 140–1,010 ms at SF 0.1. That is the upper bound for a rerun of the cells below.
- Changing the dialect or an optimization reruns only the focused cell. Other cells keep output made with the old settings until they run again, which Run all fixes today.

## Design

Lane: Standard. It changes user-facing behavior and the saved layout state.

User flow:

- A reader clicks **SQL** and **Plan** in the right panel's bar: both stay on, stacked in one scrolling column. Clicking a lit name hides its panel.
- They click another cell; every open panel follows it. They reload; the same panels are open.
- They edit a `val` in the first cell: the cells below that use the notebook's definitions refresh too, with no button to find.
- To recover, they click a name again. With none on, the panel says to pick one.

Right panel:

- The tab bar becomes a row of toggle buttons with the same names, order, and Debug count (the first one still reads **Wvlet** in SQL mode). The order of the panels is fixed, so toggling never reshuffles them.
- Each open panel has a header that stays visible while scrolling, with its title, its own controls (dialect, Columns, Copy), and ✕. Panels are as tall as their content, including the SQL editor.
- All six views are toggles, including SQL and Docs: SQL beside Plan is the most useful pair, and a single rule is easier to learn. Docs comes last because it is long.
- A closed panel renders nothing, as today; the SQL editor stays mounted but hidden.
- Opening a notebook with `debug` blocks in any cell, or typing a cell's first one, adds Debug to what is open and, when the next notebook has none, only the automatically added Debug goes away. A Debug panel the reader opened stays. The automatic one is not saved.
- ◆ markers and `#docs` links open their panel if needed and scroll to it.
- The saved layout moves to a new key. A visitor without it starts with the tab they last used; the old key is left alone.
- On a phone the same stack shows below the notebook, scrolling inside the pane's current 60% of the screen height.

Header:

- Remove **Describe** and **Run all**. Keep Shift+Enter, Cmd/Ctrl + Enter, Ctrl + Enter, and their hints in the status bar.
- When a cell's definitions (`val`, model, and so on) change, by an edit that compiles, emptying the cell, or deleting it, rerun the Wvlet query cells below it. "Change" compares with the cell's last error-free run. SQL cells run independently, so they don't rerun.
- Reruns below go one cell at a time between browser tasks, and further typing cancels the rest, so they don't block the editor for the whole second. They repeat each cell's last statement and kind of run, and leave focus, the right panel, and the status on the edited cell.
- Focusing a cell whose output used another dialect or other optimizations reruns it, so the panels never show outdated SQL or plans.
- A cell with no definitions reruns alone, so typing an ordinary query costs what it costs today.

Tests cover restoring the saved panels (including the old tab), the automatic Debug rule, and which edits rerun the cells below; the flow itself is checked in headless Chromium at desktop and phone widths. `website/docs/usage/playground.md` follows.

## Alternatives and Why Not?

- **Six always-visible collapsible sections:** closed headers take about 200px of the panel even when one view is open.
- **Split view (two tabbed halves):** shows at most two views, and each half is cramped in a 440px panel or on a phone.
- **Keep tabs and add a pin per tab:** two kinds of click to learn for the same result.
- **Keep SQL and Docs as exclusive tabs:** fewer things to stack, but the most useful pair (SQL and Plan) could not show together.
- **Remove Run all without rerunning:** simplest, but leaves stale results below an edited definition.
- **Keep Run all, remove only Describe:** leaves the stale results for the reader to notice.
