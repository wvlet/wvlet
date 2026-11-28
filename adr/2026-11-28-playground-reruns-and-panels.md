# ADR: Rerun playground cells below a changed definition, and stack the output panels

Date: 2026-11-28 · PR #2617

## Context

- A playground edit ran only its own cell, so cells reading an edited `val` or model kept stale results until **Run all**. The button was going away.
- A cell compiles with the text of every cell above it, and runs are synchronous in the browser. Rerunning a page takes up to about 1 s at SF 0.1.
- The right panel showed one tab at a time, though every run already computes all of its views.

## Decision

- Staleness follows definitions, not data flow: when the text of a cell's parsed definitions changes, all Wvlet cells below it rerun (`StaleCells`). Query edits rerun one cell, and SQL cells never cascade.
- Stale cells run one per browser task, after any edit that hasn't run yet. A cell below one that doesn't parse waits, so half-typed code never replaces good results.
- A cell that ran with another dialect, other optimizations, or at another line offset reruns when it gets the focus, instead of rerunning every cell on each settings change.
- Open panels are a saved set (`OutputPanels`). The Debug panel that opens by itself is kept apart from that set, so a notebook with debug blocks doesn't change the user's layout. This replaces the switch to the Debug tab of ADR 2026-11-27-playground-file-checks.

## Consequences

- A definition edit also reruns cells that don't read it. Tracking each cell's references would avoid that, but is not worth it at the measured cost.
- Rejected: keeping Run all (readers must notice stale results), rerunning everything below every edit (typing a query would cost the whole page), and always-visible collapsible panel headers (they take about 200px).
