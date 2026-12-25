# cdp-bench: sweeps in bounded, resumable chunks

## Goals

- Measure `L0`, `L1`, `L2-auto`, and `B` at sf1 and sf10 without holding a shared bench host's lock for more than 30 minutes at a time.
- Lose at most one strategy's epoch when a run is stopped or killed.
- Keep the measurements honest: a restart must not change the tables, the metric rows, or the steady-state medians.

## Background

- A sweep cell runs init, every epoch, and every strategy in one process and deletes the databases at the end, so stopping it loses everything.
- `L0` took about 50 s per epoch at sf1 (2026-12-05). If cost grows with scale, one sf10 epoch of all four strategies doesn't fit in 30 minutes, so an epoch boundary alone is too coarse a place to stop.
- Besides its database, an arm keeps the following in memory: the metrics so far, the rules and the rule and probe streams, the applied rule changes, the audiences each build counted, the replay clock, the output tables' data files and versions, and every identifier's ids after the last epoch.
- L-Store writes its data files once and never changes them.

## Design

Lane: Standard, pre-approved by the goal's authorization. Three PRs: resume, the merged report, the runner script.

- `cdp-bench sweep --name <name> --budget 25m` stops after the budget and exits with status 75. The same command continues it, and exits with 0 once every cell is finished. Finished cells are kept, so adding an interval to a finished sweep runs only the new cell.
- The work is a list of units: each strategy's init, each strategy's epoch, and the check after each epoch. A unit starts only if its expected time, taken from earlier units, fits in the budget. An epoch starts only if all of it fits, so strategies normally stop on the same epoch. If a whole epoch is longer than the budget, the sweep stops between strategies instead. Every process runs at least one unit.
- After each unit, the arm's state and a snapshot of its database (hard links to the data files) go to the cell's `checkpoint/` folder. A restart always goes back to the snapshot, so it doesn't matter whether the process stopped or was killed.
- A sweep continues only with the same build, run parameters, and strategies.
- Metrics mark the epoch a restarted process begins with. Steady medians and `k*` leave that epoch out for every strategy, unless no other epoch is left; the report says when that happens.
- The previous epoch's identifiers move from the driver's memory to a Parquet file. The restart needs them, and at sf10 they would be tens of millions of rows per strategy on the driver's heap.
- Each sweep writes its per-job medians, and `cdp-bench report` merges them across sweeps.
- The runner script takes the bench lock for one chunk, releases it, and waits before the next chunk, so queued sessions get a turn.

## Alternatives and why not

- Rolling a database back with `restore table`: it adds versions, so versions and file counts would differ from an uninterrupted run.
- Stopping only at epoch boundaries: one sf10 epoch may already exceed the limit.
- A warm-up workload in each process: it would spend lock time on work that isn't measured.
