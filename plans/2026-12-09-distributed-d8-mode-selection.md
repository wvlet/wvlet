# Distributed D8: mode selection and racing a local run

Goal milestone D8 of distributed execution (`design/distributed.md`): choose per query whether to run on the local engine or the cluster, and at which exchange durability, from the pruned input size and the cluster's size, and race a local run near the threshold (DuckDB Scales style).

## Today

- `ClusterAccelerator` takes the root of every plan the planner lowers, so a cluster runs every query, however small.
- Durability is a cluster setting (`ClusterOptions.durability`), not a per-query choice.

## PRs

1. **Mode selector** (`distributed_mode_selection`):
   - `InputSize`: the bytes a plan reads after partition and row-group pruning, summed over its scans' `ScanSplits.bytes` (sources without splits: estimated rows × column widths). Shared CTE bodies count once.
   - `ModeSelector` compares the expected local time (bytes over the local threads' scan rate) with the expected cluster time (start-up plus bytes × the cluster's CPU overhead over the cluster's threads). It goes distributed only past `distributeBytes` and when the cluster is expected to be faster. Durability is `durable` when the expected cluster time passes `durableMillis` and the cluster has an exchange store, `none` otherwise.
   - Overrides: `ModeOptions.withMode(...)` and `withDurability(...)`.
   - `PlanAccelerator.offers(root)`: an accelerator may decline a whole plan before lowering, so a local choice runs the plan the local engine would (CTE re-planning included), not its subtrees on the cluster.
   - Toggle off: every query runs on the cluster, as before.
2. **Per-query durability**: the coordinator runs each query at its own durability (journal, store commits and id prefix per run), so the selector's choice applies.
3. **Racing** (`distributed_race_local`): when the two estimates are within a band, start the local and the distributed run together, return the first to finish, and cancel the other: the coordinator stops the query's tasks (heartbeat *cancel*), workers drop buffers and spools, a durable query's prefix is purged. Tests check no task, buffer, or spool file outlives the race.
4. **Calibration**: run TPC-H/DS SF1, SF10, SF100 on the Sparks, local vs c2/c4/c8 (plus the goal Log's numbers), fit the scan rate, the cluster overhead, and the race band, set the defaults, and document the rule in `design/distributed.md`.

## Gates

- TPC-H 22 and TPC-DS 99 match DuckDB on `LocalCluster` c2/c4 with each toggle on.
- No golden plan changes: the GPU accelerator offers every plan, as before.
