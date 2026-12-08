# Incremental materialization of models

## Goals

- Add `materialized: 'incremental'` to models. Each `wvlet build` then applies only the source changes since the last build, and the result is always the same as a full rebuild of the model.
- Users write only the model's defining query, plus an optional key declared with `extends`. They don't write the `is_incremental()` filters or `this` references that dbt requires. The compiler derives the incremental plan, as Databricks Enzyme and Snowflake Dynamic Tables do.
- Make L-Store the default storage of `wvlet build`, so incremental refresh works without a profile.
- Fill the "Incremental models" gap in `syntax/model-pipelines.md` and replace the `subscribe()` example in the docs front page's "Incremental Processing" section.
- Give cdp-bench a compiler-maintained arm to measure next to the hand-written `L1` strategies, both checked against `L0` (full recompute).

## Background

- **Models today:**
  - Materializations are `ephemeral`, `view`, and `table` (`ModelBuild.scala`). A `table` model is replaced on every build.
  - A model can name its result type (`model m: T = { ... }`) but has no `extends`. `table` and `type` declarations already compose with `extends`, and their columns can declare `primary key`.
  - `Incrementalize` turns only scan, filter, and project under `subscribe()` into an append. No model uses it, and the front page shows it with an old `@config(watermark_column=...)` example.
  - Users can upsert by key with `append to t on keys`. It updates or inserts rows; it can't delete a group that disappeared, and NULL keys never match.
  - The merged dbt plan (`2026-11-18-dbt-style-model-pipelines.md`) planned `unique_key:` with `is_incremental` and `this`. This plan supersedes that item.
- **Where builds write:**
  - `wvlet build` runs on the engine and writes Iceberg tables to `target/warehouse` by default.
  - A connector with `lstore` can't be used for builds today: the build adds a default `warehouse` to it, and the session rejects a connector that sets both.
  - On L-Store, a build stages every model's writes and commits them at one version per database at the end. Other databases write as they go.
- **What L-Store records:**
  - Every version records its operations: `AddFiles`, `AttachPartitionSet`, `RetireFiles`, `RetireAll`, `SetSchema`, and `RewriteFiles`.
  - After each commit, the tiered rewrite compacts the newest small files, possibly together with older ones. A compacted file dates its rows from the newest retired file, so new rows can't be separated by date.
  - A table can be read at any retained version (`LogWarehouse.tableAtVersion`). Retention defaults to 7 days, and older versions fail with `VERSION_EXPIRED`.
  - `SetProperties` stores key/value pairs on a table in the same transaction as its data.
- **Functions:** the engine already marks `random`, `uuid`, `uuidv7`, and `nanoid` as volatile (`ScalarFunctions.volatileFunctions`). The optimizer won't move or duplicate them.
- **What the literature says (Enzyme, Dynamic Tables, Dataflow Revisited):**
  - **Enzyme (SIGMOD '26):**
    - It compiles first-order delta rules over the logical plan: filter and project pass changes through; an inner join is ΔL ⋈ R + L′ ⋈ ΔR; an aggregate recomputes only the groups whose keys changed.
    - It merges aggregates into the stored view, refreshes `current_date()` windows from the previous and current refresh times, and falls back to a full recompute on any planning error.
    - It checks that incremental output equals a full recompute over random queries and random source changes.
    - Lessons: incremental refresh lost on a dataset where more than 95% of rows change each batch; the cost model chose correctly on 7 of 8 TPC-DI datasets.
  - **Snowflake Dynamic Tables (SIGMOD '25):**
    - Delayed view semantics: the table equals its query at some recorded past data time, and every table in a DAG refreshes at the same data time.
    - Refresh actions are `NO_DATA`, `INCREMENTAL`, `FULL`, and `REINITIALIZE`.
    - Production: over 90% of refreshes find no new data, and 67% of incremental refreshes change under 1% of rows.
  - **The Dataflow Model Revisited (PVLDB '26)**, by the authors of the 2015 Dataflow paper, from xerial/streamdb-readings' watermark section:
    - Triggers were over-engineered. What users wanted was a freshness contract, such as Snowflake's `TARGET_LAG`.
    - Each table should stay internally consistent: at every moment it reflects a single snapshot of its inputs, even while it lags them.
    - Watermarks are one kind of completion signal. The more general framing is declared constraints on change, above all finalization: a predicate marking rows that can no longer change, like Snowflake's frozen regions.

## Design

Lane: **Standard**, approved by the user on 2026-12-07. It adds model syntax and build behavior. Making L-Store the default build storage changes a data storage path, an always-gate area that the user chose explicitly.

**User flow**

- A user marks a model: `model daily_sales with { materialized: 'incremental' } = { from orders join customers ... group by ... }`. Builds store tables in L-Store by default.
- A model that isn't an aggregate can name its key by extending a declaration with `primary key` columns: `model active_users extends user_key with { materialized: 'incremental' } = { ... }`.
- The first `wvlet build` builds the model fully. Later builds show one action per model:
  - `no data`: the sources are unchanged, and nothing runs;
  - `incremental (N changes)`;
  - `full (<reason>)`, for example a changed definition, an operator without a delta rule, an expired version, or too many changes.
- `wvlet build --dry-run` prints each model's action, its reason, and the incremental plan.
- To recover or force a rebuild, run `wvlet build --full-refresh`: it rebuilds every incremental model, or only the selected ones with `-s`.
- A failed build commits nothing, so the models stay at their previous consistent state, and rerunning `wvlet build` is always safe.

**Semantics**

- After a build, the model's table equals its defining query evaluated at the source versions recorded with it. These are Snowflake's delayed view semantics. Incremental refresh is an optimization only, and any case it can't handle becomes a full rebuild of the same result.
- Sources in the model's own L-Store database are read at the build transaction's base version, so models built together are consistent with each other, as the Dataflow Revisited paper and Dynamic Tables require. A source in another database or connector makes the model `full`.
- Refresh state is stored as table properties of the model's table, staged in the build's transaction:
  - each external source's table id and the transaction's read base, which is not the commit version, because appends to sources may commit during the build;
  - a "same commit" marker for upstream models built in the same build;
  - the refresh time;
  - a fingerprint of the normalized plan and the version of the delta rules.
  - A crash can't leave the data and the state out of step.

**Storage and keys**

- `wvlet build` stores tables in an L-Store database under `target/` by default. A `wvlet` connector that sets `warehouse` keeps Iceberg. Iceberg tables from earlier builds are left in place, unread, and the first build after the switch builds every materialized model fully.
- `model m extends a, b` composes the model's declared shape as `table ... extends` does. The compiler checks that the query's output has every declared column with a compatible type.
- The `primary key` columns of the extended declarations are the model's key, used to apply deletes. An aggregate's key is its grouping columns, so it needs no declaration.
- A key is the user's claim. Each build checks that the rows it writes have no duplicate keys, and it fails without committing if they do.
- There is no `unique_key:` config, `is_incremental()`, or `this`. The compiler derives every delta.

**Change source**

- For an external source, the changes are the difference in its live files between the recorded version and the current one:
  - When only `AddFiles` and `AttachPartitionSet` follow the recorded version, the changes are inserts only.
  - Otherwise, retired files are read as deletes (−1), added files as inserts (+1), and rows that cancel out are dropped.
  - A `RewriteFiles` after the recorded version is treated the same way, because compaction may have merged new rows into older files. Its unchanged rows cancel out, and the tiered rewrite keeps such groups small.
- For an upstream model built in the same build, the change set is the one its own delta plan just produced. It is passed downstream without a reread, which is Enzyme's pipeline-aware incremental refresh.
- No L-Store format change and no row ids are needed.
- These cases fall back to a full rebuild, with the reason: `RetireAll` or `SetSchema` on a source, a dropped or restored table, or a recorded version past retention.
  - Builds more than 7 days apart need a longer `retention.days` on their sources. `design/incremental.md` says so.

**Delta rules**

- A new compiler phase derives the incremental plan on the typed `LogicalPlan`. Delta rules run bottom-up, and each node yields its change set. The delta plans are ordinary plans, and any engine planner or operator change they need goes behind an `Optimization` toggle, per `design/engine.md`.
- Output is applied in one of two ways:
  - insert-only changes are appended;
  - changes with deletes are applied by key with a new writer operation: delete the affected keys with NULL-safe matching, then insert their new rows. It is copy-on-write guarded by `NoMatchingFileSince`.
  - A non-aggregate model without a key that receives deletes gets a full rebuild.
- Operators come in this order:
  1. Scan, filter, deterministic project, and `union all`.
  2. Inner join.
  3. Group-by aggregates: recompute only the changed groups.
  4. Partitioned windows (recompute the changed partitions), `distinct`, and outer joins.
  - Any other operator gives `full (<operator>)`.
- Functions: the engine's volatile set gains a "context" class for `current_date` and `current_timestamp`, so the optimizer and the incremental planner share one classification.
  - A context function in a filter uses Enzyme's time-window filter rule with the stored refresh time.
  - Any other context or volatile use gives a full rebuild.
- Choosing between incremental and full starts with one rule: a full rebuild when the change rows exceed a fraction of the source rows. L-Store file entries hold the row counts. Using past build metrics to choose comes later.

**Correctness and rollout**

- A Lean model of the delta rules and a conformance test come before the engine code, following `design/formal-verification.md`.
- A randomized checker applies random change sequences to `spec/` queries, including compactions. After each step it compares the incremental table with a full rebuild, as Enzyme does.
- A cdp-bench arm `L2-auto` runs the compiler-maintained models against `L0` in every epoch.
- Incremental refresh needs L-Store. Iceberg and in-memory engine tables, and SQL connectors (DuckDB, Trino, Snowflake), build an `incremental` model as `full (no change feed on <target>)`. Snowflake `CHANGES` or Delta change feeds could later serve as change sources there.
- Later work, kept out of these PRs:
  - a `frozen:` finalization predicate (Snowflake frozen regions; Dataflow Revisited's declared constraints on change), so late source changes to finalized rows can be ignored or rejected;
  - a freshness contract (`target_lag`) for flows that schedule builds;
  - pinning recorded versions with snapshots, if retention-based fallbacks prove common.
- Docs update `model-pipelines.md`, the front page, `for-ai-agents.md`, and the bundled skill. A new `design/incremental.md` holds the contracts: the semantics, the state properties, the change-source rules, and the delta-rule gate.

**PR split**

1. Builds on L-Store: let `wvlet build` target an `lstore` connector, and make L-Store the default build storage.
2. Semantics and state:
   - the `incremental` materialization;
   - the `no data` and `full` actions with their reasons;
   - the state in table properties and `--full-refresh`.
3. File-diff change source, including compactions and in-build upstreams, with delta rules for scan, filter, project, and `union all`, and the Lean model.
4. Inner join.
5. Aggregates and `model ... extends` keys with keyed delete-and-insert, the context-function class, and the time-window filter rule.
6. The randomized checker, the cdp-bench arm, and the docs.
7. Remove `subscribe()`, `Incrementalize`'s old rules, and the `IncrementalTableScan` and `IncrementalAppend` nodes. Rewrite the front-page example.

## Alternatives and Why Not?

- **dbt-style `unique_key:`, `is_incremental()`, and `this` written by hand.** The user writes and maintains the delta logic, and nothing checks that it is correct. Wvlet's typed plans let the compiler derive it, and `extends` declares keys with the existing `primary key` syntax.
- **Keep Iceberg as the default and make L-Store opt-in.** Default builds would never refresh incrementally.
- **Row ids in L-Store, like Delta row tracking.** This is a protocol feature with a golden database. Insert-only changes and keyed output don't need row ids. Revisit if the full rebuilds of keyless models matter.
- **Skipping `RewriteFiles` in the diff.** It would lose inserts that the tiered rewrite compacted together with older files.
- **DBSP-style stateful operators in the engine runtime.** The engine runs one batch at a time. A rewrite to ordinary plans also runs on SQL connectors once they have a change source, as OpenIVM's SQL-to-SQL compiler shows.
- **Triggers and watermarks as user syntax.** Their own authors judged triggers over-engineered and recommend freshness contracts and finalization predicates instead.

## Preferences learned

- Context: how a non-aggregate incremental model names its key. Chose: compiler-derived only, no key. User chose: compiler-derived deltas, with keys declared by `extends` on a declaration with `primary key` columns. Principle: reuse existing declaration syntax rather than adding config keys.
- Context: default build storage. Chose: left open. User chose: L-Store as the default. Principle: the default path should get the new capability.
- Context: unused `subscribe()` syntax. User chose: remove it.
