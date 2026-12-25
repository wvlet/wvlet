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

## Results (2026-12-05, stopped early)

The sweep was stopped on spark2 to free the host. Measured: sf1 at every interval on the workload before #2857, and the CI dataset. sf1 on the #2857 workload and sf10 did not run.

| sf1 interval | horizon | accepted/epoch | L0 steady ms | L1 | L1-retract | L1-lazy |
| --- | --- | --- | --- | --- | --- | --- |
| 24h | 7d | 110,151 | 48,593 | 11,401 | 11,332 | 11,387 |
| 1h | 1d | 3,223 | 50,201 | 10,786 | 10,705 | 10,717 |
| 30m | 12h | 1,544 | 49,851 | 10,588 | 10,517 | 10,619 |
| 5m | 2h | 321 | 49,579 | 11,002 | 10,852 | 10,952 |
| 1m | 30m | 59 | 49,629 | 11,172 | 10,901 | 11,149 |

- No crossover from 1m to 24h at sf1: incremental strategies cost 0.21–0.23× of L0 at every interval, because even a 24h delta is about 1% of state.
- Both costs are flat across intervals. L0 is bound by state size (events 19 s, identity 26 s). L1 has an 11 s floor that doesn't depend on the delta, set mostly by identity relabeling over the whole map (6 s) and the journeys. Delta-proportional identity and journeys are the next step.
- On the 100-person CI dataset, fixed per-stage overhead dominates and L1/L0 is 1.0–1.15.
