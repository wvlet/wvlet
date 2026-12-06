# cdp-bench M3: sustainable epoch rate and crossover change-set fraction

Roadmap row M3 of [`2026-12-05-cdp-bench-survey.md`](2026-12-05-cdp-bench-survey.md). Lane: Express (the roadmap is the approved direction; harness and report only, no Flow change).

## Goals

- Per application × strategy × interval × scale, report the sustainable epoch rate: the highest arrival rate at which epochs finish within the interval and the backlog doesn't grow.
- Per application and incremental strategy, report the crossover change-set fraction: the share of an application's state one epoch changes at which the strategy stops beating L0.
- Extend `CdpBenchSweep` (no second sweep), run it on the bench hosts, and record results.

## Background

- M1's replay clock gives each epoch's queue delay and commit time from measured step durations. A replay doesn't wait on wall time, so an epoch's measured cost doesn't depend on how fast arrivals come.
- The sf1 sweep of #2855 found no crossover from 1m to 24h: L1/L0 stayed 0.21–0.23× and flat, so the interval alone never made the change set large enough.
- `maintenance.tsv` (M1) has rows inserted, deleted, and total per output table and epoch, so the change-set fraction per application is measured, not estimated.

## Design

### Sustainable epoch rate

- Speed-up `k`: the same stream replayed `k` times faster, so epoch `b` is ready at `origin + b·interval/k`. With the measured durations `d_b` (prep + journey + lazy stats) the replay clock gives queue delays `q_b(k)`.
- Sustainable at `k` when the steady epochs' p95 of `d_b` is at most `interval/k` and the backlog doesn't grow: the last epoch's queue delay is at most one shortened interval. A cell with one epoch (7d) uses that epoch.
- `k*` = the largest sustainable `k`, by bisection on the simulated queue (no extra runs). Reported as epochs per hour, arrivals per second (`k*` × the dataset's arrivals over the horizon), and the shortest sustainable interval (`interval/k*`).
- Per application too: the same calculation over the application's flow times alone; the report names the application with the shortest sustainable interval as the bottleneck.
- Valid when per-epoch cost doesn't depend on the arrival rate, which holds for a fixed batch content. A denser stream changes batch content: `WVLET_CDP_BENCH_RATE` (a generator variable) gives a second dataset, and the report names each cell's rate.

### Crossover change-set fraction

- Change-set fraction of a cell: the median over steady epochs of the epoch's accepted events over the events in state, from L0's states. One measure for every application, so cells line up across applications; per-table rows changed stay in `maintenance.tsv`.
- Paired with the strategy's steady cost ratio to L0 per application (epoch 1 when the cell has one epoch). Applications whose flow is the same as L0's are skipped.
- Crossover: interpolate (log fraction) between the last cell with ratio < 1 and the first with ratio ≥ 1; `> f_max` when the strategy wins at every fraction run (with the largest fraction reached), `< f_min` when it never wins.
- To reach large fractions without a week of epochs, the sweep adds longer intervals (`2d`, `7d` = one epoch of the horizon) to `all`.

### Report

- `summary.md` gains "Sustainable rate" (scale × interval × strategy: `k*`, shortest sustainable interval, epochs/h, arrivals/s, whether the run's own interval was sustained, and the bottleneck application) and "Crossover change-set fraction" (scale × strategy × application: fractions run, steady ratios, crossover).
- `sweep.tsv` is one row per cell × strategy × application with `change_fraction`, `k_star`, `arrivals_per_sec`, `max_epochs_per_hour`, `max_arrivals_per_sec`.
- Scale: one sweep per dataset; `summary.md` of a sweep folder covers its scale, and `CdpBenchSweep` with `WVLET_CDP_BENCH_SWEEP_REPORT=<dir>,<dir>` merges finished sweeps into one application × strategy × interval × scale table without re-running.
- An optional geometric mean of the steady ratios per strategy appears only next to the per-application table, never alone.
- The sweep records freshness and maintenance, so the TSVs of a cell match a test run's.
- Intervals: `7d, 2d, 24h, 1h, 30m, 5m, 1m`; 7d and 2d cells run 7 and 6 days.

### Runs

- On spark1/spark2 under `flock ~/wvlet-bench.lock`, a fresh tree per run: CI scale (all intervals), sf0.1, and sf1 (24h, 1h, 30m, and the new 2d/7d); sf10 only if `cdp_init` fits in heap. Results go in the PR description and a workspace note.

## Alternatives and why not

- **Re-run at several real arrival rates to find the sustainable rate.** Many runs per cell; the replay clock gives the same answer from one run while batch content is fixed. The rate axis is still available through the generator.
- **Change fraction from rows changed per output table.** Closer to each application's work, but a different denominator per application makes crossovers incomparable; `maintenance.tsv` keeps the per-table counts for a later refinement.
- **A growing-backlog test from first-half vs last-half delays.** Equivalent on these runs and harder to read than the last epoch's delay.

## Out of scope

- The L3 decision log (candidates, applicability, estimated and actual cost, reject reason, regret) waits for L3.
