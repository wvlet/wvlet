# OLTP key ranges in engine scans

## Goals

- Scope note: a range in the filter right above a scan already narrows at staging (`KeyFilters.boundsOf`, `OltpSourceQueryTest`), so the item's premise is out of date there. This PR covers the rest: ranges and keys that reach a scan only in the engine.
- An engine query that filters an OLTP table on its key reads only the matching key range or keys, even when the filter isn't the one right above the table's scan in the logical plan.
- Cases that read the whole table today: a filter that reaches the scan only after the engine pushes it through a join, projection, or subquery; and a table the statement scans more than once (a self-join, a CTE read twice).
- Fewer rows read and a narrower recorded read range, so SSI transactions conflict less.

## Background

- Since #3198, #3206, and #3212, `QueryExecutor.stageSourceTables` picks each keyed table's access (`KeyFilters.accessOf`: point gets, a key range, an index lookup, or the whole table) before the engine plans. It looks only at a `Filter` directly over the `TableScan`, and only when the statement scans the table once.
- The engine already moves conjuncts down to scans (`PushDownFilters`) and hands each scan the filter its source can use (`PushScanFilters` → `ScanSpec.filter`, a `ParquetFilter` the source may use to skip data; the engine still filters the rows).
- `KeyedFragmentSource` ignores `ScanSpec.filter` and reads one precomputed access, once per source.
- Keys order text as UTF-8 bytes and the engine as UTF-16 (#3198), so text key columns narrow only by equality.

## Design

- Lane: Express. A non-UI engine optimization behind a new toggle, with the direction set by the work item; it changes no OLTP protocol (point and range reads already exist) and no always-gate area.
- Lean gate: `PushDownFilters` doesn't change (the pushdown model covers it); `PushScanFilters` only attaches implied filters; commit checks and read recording don't change. The rows read stay a superset of the answer.
- New `Optimization.KeyRangeScans` (`key_range_scans`, on by default), at the end of the scans group and listed in `OptimizerOptionsTest`, with a `noPlanChange` entry in `EngineOptimizerToggleTest` (no TPC-H or TPC-DS table is keyed) and in `changesOtherPlans`.
- New `TableSource.takesKeyRanges` (default false). With the toggle on, `PushScanFilters` also gives the scan filter to such a source, restricted to its key and indexed columns (`KeyedFragmentSource.canFilterOn`); wrappers that delegate to a source forward it. `supportsFilter` stays false, so the other paths that read it (join runtime filters, the distributed planner) don't change, and with the toggle off every plan is the same as today.
- `KeyedFragmentSource` takes key ranges. When the access staging chose is the whole table and the scan has a filter, it reads the access the filter implies. It reads each access once and caches the rows, in the statement's shared transaction, so two scans of one table (a self-join) can read different ranges of the same version.
- `KeyFilters` turns the filter into an access with the same rules as for a logical filter: leading key equalities, then a range on the next key column, or point gets for `or` of equalities on every key column. It shares its logic with `accessOf` through one list of (column, comparison, value) terms. Int key values arrive as longs and narrow when they fit. Text key columns narrow only by equality (`toParquet` emits only text equalities, and `KeyFilters` checks it again); doubles don't narrow, since their scan filter bounds are only implied.
- The rows read stay a superset of the answer, so the result never changes; the engine still applies the whole filter.
- `design/oltp.md` gets one line on engine-time narrowing. Golden plans are over Parquet sources, so they should not change; regenerate if they do.
- Tests: `EnginePushScanFiltersTest` checks that a key-range source gets its scan filter only with the toggle on; `OltpSourceQueryTest` checks the access each scan filter implies, the rows a scan reads, and the results of pushdown-only queries (a filter above a join, a self-join) with the toggle on and off.

## Alternatives and Why Not?

- Run the engine optimizer before staging and read its filters there: staging happens before planning, and the planner needs the source registered first.
- Set `supportsFilter` on the OLTP source: the join runtime filters and the distributed planner would also start passing filters, and the toggle couldn't switch them off together.
- Share code with #3212's DuckDB copy: that path stages before any plan exists, so it keeps using `accessOf`; both use the same `KeyFilters` rules.
