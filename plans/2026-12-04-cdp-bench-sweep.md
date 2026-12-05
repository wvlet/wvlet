# cdp-bench: interval sweep and sf1 timings

Status: direction approved by the user on 2026-12-04 (card "Sweep + sf1 timings"). Parent plan: [`2026-12-04-cdp-bench.md`](2026-12-04-cdp-bench.md) (Next, item 3).

## Goal

Find, per application and scale, the batch interval at which the incremental strategies (`L1`, `L1-retract`, `L1-lazy`) stop beating full recompute (`L0`).

## Approach

- `CdpBenchSweep` (runner JVM tests), skipped unless `WVLET_CDP_BENCH_SWEEP` is set. It generates or reuses one dataset (the CI dataset by default, `WVLET_CDP_BENCH_SF` otherwise) and runs every strategy over it at 24h, 1h, 30m, 5m, and 1m.
- Every strategy is checked against `L0` after every epoch. At scale, the check compares per-table fingerprints (row count and an order-independent sum of row hashes over the columns as text) plus the statistics exactly; a mismatch fails the run and names the table.
- Policy per interval, recorded in `run.tsv`: cart window 24h at every interval; journey wait `max(1h, interval)` (a shorter wait expires at the next epoch anyway, so this is what a 1h wait becomes at 24h); frequency cap 24h.
- Horizon per interval bounds wall time: the dataset's 7 days at 24h, 1h, and 30m; 1 day at 5m; 6 hours at 1m. `WVLET_CDP_BENCH_SWEEP_HORIZON` overrides it (`1m=6h,5m=1d`). The results say which horizon each cell ran.
- Per-application cost: each arm gets its own work folder, so its flow-run records stay out of `~/.cache/wvlet` and the driver reads each run's per-stage durations and row counts after every step (`flows.tsv`). Per epoch it also records arrivals, accepted events (the delta), events in state, database bytes on disk, and head version (`state.tsv`).
- Summary per scale: per interval, strategy, and application, the init time, the median steady-state cost per epoch (epochs after the first), cost per stream hour, delta and state size, final bytes and versions; and the crossover interval per application: the shortest interval where the strategy's median epoch is no faster than `L0`'s, or none in the swept range. Written to `target/cdp-bench/<sweep>/summary.md`.
- Scales: the CI dataset on the Mac (smoke), then the CI dataset and sf1 on spark2 under `flock ~/wvlet-bench.lock`. sf10 only if sf1 runs in reasonable time; anything bigger needs the user.

## Not in scope

- Compaction during the run, concurrency, freshness percentiles, and resource metrics.
- L2/L3 strategies.

## Gates

- `./sbt "runnerJVM/testOnly *CdpBenchTest *CdpGenTest *CdpBenchSweep"` (the sweep is skipped without the variable).
- Results go to the PR description and a dated section of the parent plan; raw output stays under `target/`.
