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
- **What the literature says (DBSP, Comet, Enzyme, Dynamic Tables, Dataflow Revisited):**
  - **DBSP (VLDB '23):**
    - A change is a Z-set: rows with integer weights, so an insert is +1 and a delete is −1. A table is the integral (running sum) of its changes, and no row ids are needed.
    - The incremental version of a query Q is Q^Δ = D ∘ Q ∘ I: integrate the changes, apply Q, then take the difference. The chain rule (Q1 ∘ Q2)^Δ = Q1^Δ ∘ Q2^Δ builds a whole plan's delta operator by operator.
    - Linear operators are their own incremental version: filter, project, `union all`, grouping, and the aggregates SUM and COUNT, which take weights into account.
    - A join is bilinear: Δ(a ⋈ b) = Δa ⋈ Δb + a ⋈ Δb + Δa ⋈ b, where a and b are the integrated inputs before the change.
    - `distinct`, MIN, and MAX are not linear. They need the integrated input and are recomputed only for the groups that changed. Antijoin is a join followed by a set difference. ORDER BY is left to future work.
  - **Feldera** (DBSP as a product, docs.feldera.com):
    - It compiles SQL to a DBSP circuit through Calcite and keeps each operator's integral as state, spilled to disk. It has no full recompute to fall back on, so every operator it accepts must be incremental with bounded state. That is why it leaves out many aggregates (PERCENTILE, LISTAGG, CORR, ...) and window functions (NTILE, NTH_VALUE, CUME_DIST, ...), and calls RANK and ROW_NUMBER "very expensive".
    - SUM, AVG, STDDEV, and VAR are linear only over integers and DECIMAL. Over DOUBLE they aren't, because summation order changes the result.
    - MIN and MAX are cheap when the input is append-only.
    - Deleting a row that doesn't exist from a table without a primary key is undefined behavior.
    - Its Delta Lake follow mode reads exactly the file difference this plan uses: it retracts every removed file and inserts every added one. Updating 10 rows in a 1 GiB file reads 2 GiB.
  - **Comet (SoCC '10):**
    - Batched stream processing: recurring queries over data appended in bulk segments, for example daily.
    - Normalization splits a query over a window into one sub-query per segment, plus a final merge (partial aggregation, then a final merge node). It keeps the per-segment results as materialized views, so later instances of the query reuse them.
    - Sub-queries that run at the same time are grouped into one "jumbo query" with shared scans. This cut I/O by more than 40% in a 40-node benchmark, with an estimated saving of over 50% on a production trace.
    - Custom functions blocked decomposition. The authors call for constraints on them.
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
  - Revised on 2026-12-08: a source in another L-Store database under the build's storage root (another schema with `lstoreSchemas`) is followed too, read at that database's own build base and recorded with it. See `design/incremental.md`.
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

- Changes are Z-sets, as in DBSP: rows with an integer weight column.
- For an external source, the changes are the difference in its live files between the recorded version and the current one:
  - When only `AddFiles` and `AttachPartitionSet` follow the recorded version, the changes are inserts only.
  - Otherwise, retired files are read with weight −1 and added files with weight +1, and rows whose weights sum to 0 are dropped.
  - A `RewriteFiles` after the recorded version is treated the same way, because compaction may have merged new rows into older files. Its unchanged rows cancel out, and the tiered rewrite keeps such groups small.
- For an upstream model built in the same build, the change set is the one its own delta plan just produced. It is passed downstream without a reread, which is Enzyme's pipeline-aware incremental refresh.
- No L-Store format change and no row ids are needed.
- These cases fall back to a full rebuild, with the reason: `RetireAll` or `SetSchema` on a source, a dropped or restored table, or a recorded version past retention.
  - Builds more than 7 days apart need a longer `retention.days` on their sources. `design/incremental.md` says so.

**Delta rules**

- The foundation is DBSP's algebra. A model's incremental plan is Q^Δ = D ∘ Q ∘ I, derived operator by operator with the chain rule.
- A new compiler phase builds it on the typed `LogicalPlan`. The delta plans are ordinary plans, and any engine planner or operator change they need goes behind an `Optimization` toggle, per `design/engine.md`.
- The integrals DBSP keeps as operator state already exist: a source at the recorded and at the current version (`tableAtVersion`), and the model's own table. No state store is needed.
- The same chain rule passes an upstream model's change set straight to the models that read it in the same build.
- Rules by operator class:
  - Linear operators pass weighted changes through: scan, filter, deterministic project, and `union all`.
  - Inner join is the bilinear rule ΔL ⋈ R + L ⋈ ΔR + ΔL ⋈ ΔR, with L and R read at the recorded versions.
  - Linear aggregates are computed over the weighted changes and added to the stored group rows, without rereading the sources: count, count_if, and sum, sum_if, and avg (kept as a hidden sum and count) over integers and decimals. A hidden per-group row count drops a group when it reaches 0.
  - Sums and averages over doubles count as non-linear, as in Feldera: merging a change would change the summation order, and the result could differ from a full rebuild.
  - With insert-only changes, min and max merge the change into the stored value without rereading.
  - Other aggregates recompute only the changed groups from the current sources: min and max when there are deletes, median, percentiles, count distinct, string_agg, and so on. This is DBSP's per-group D ∘ a ∘ I and Enzyme's rule. The sources stay in L-Store, so any aggregate is supported, not only the ones Feldera can maintain as state.
  - `distinct` is a group-by on every column with a hidden count.
  - Partitioned windows recompute the changed partitions from the current sources, so every window function, rank and ntile included, is supported.
  - Antijoin, `except`, and outer joins are built from join, difference, and `distinct`, as DBSP does.
  - `order by` and `limit` aren't incremental, so they give `full (<operator>)`, as does any other operator.
- Output is applied as a Z-set:
  - positive weights insert that many copies, and negative weights delete that many copies;
  - with a key (group columns, or `primary key` columns from `extends`), deletes match by key, using NULL-safe matching;
  - without a key, deletes match whole rows. This replaces the earlier "full rebuild for keyless models with deletes".
  - A delete that matches fewer rows than its weight means the change set is wrong. The build fails without committing, rather than leaving undefined results as Feldera does.
  - Writes are copy-on-write, guarded by `NoMatchingFileSince`. Key columns let file statistics narrow which files are rewritten.
- Functions: the engine's volatile set gains a "context" class for `current_date` and `current_timestamp`, so the optimizer and the incremental planner share one classification.
  - A context function in a filter uses Enzyme's time-window filter rule with the stored refresh time. Rows leaving the window become a −1 change, read from the source.
  - Any other context or volatile use gives a full rebuild.
- Choosing between incremental and full starts with one rule: a full rebuild when the bytes of changed files (retired plus added) exceed a fraction of the source bytes. As in Feldera's Delta follow mode, the cost of a file diff grows with the size of rewritten files, not with the number of changed rows. L-Store file entries hold the sizes. Using past build metrics to choose comes later.

**Correctness and rollout**

- A Lean model of the Z-set algebra comes before the engine code, following `design/formal-verification.md`. It covers the linear rules, the join rule, the aggregate and `distinct` rules, the chain rule, and applying a Z-set to a table. A conformance test replays it.
- A randomized checker applies random change sequences to `spec/` queries, including compactions. After each step it compares the incremental table with a full rebuild, as Enzyme does.
- A cdp-bench arm `L2-auto` runs the compiler-maintained models against `L0` in every epoch.
- Incremental refresh needs L-Store. Iceberg and in-memory engine tables, and SQL connectors (DuckDB, Trino, Snowflake), build an `incremental` model as `full (no change feed on <target>)`. Snowflake `CHANGES` or Delta change feeds could later serve as change sources there.
- Later work, kept out of these PRs:
  - delta rules for outer joins and partitioned windows (DBSP's join, difference, and `distinct`; per-partition recompute), each with its Lean model, then the cdp-bench arm `L2-auto`;
  - a `frozen:` finalization predicate (Snowflake frozen regions; Dataflow Revisited's declared constraints on change), so late source changes to finalized rows can be ignored or rejected;
  - a freshness contract (`target_lag`) for flows that schedule builds;
  - pinning recorded versions with snapshots, if retention-based fallbacks prove common;
  - Comet's per-segment partial aggregates for windows over non-linear aggregates (for example a 7-day max): keep one partial per segment, so rows leaving the window cost nothing to remove;
  - Comet's shared scans: models in one build that read the same source share one scan of its changes.
- Docs update `model-pipelines.md`, the front page, `for-ai-agents.md`, and the bundled skill. A new `design/incremental.md` holds the contracts: the semantics, the state properties, the change-source rules, and the delta-rule gate.

**PR split**

1. Builds on L-Store: let `wvlet build` target an `lstore` connector, and make L-Store the default build storage.
2. Semantics and state:
   - the `incremental` materialization;
   - the `no data` and `full` actions with their reasons;
   - the state in table properties and `--full-refresh`.
3. The Lean model of the Z-set algebra; the file-diff change source, including compactions and in-build upstreams; delta rules for the linear operators; and Z-set apply by whole-row match.
4. Inner join.
5. Linear and per-group aggregates, `distinct`, `model ... extends` keys with keyed apply, the context-function class, and the time-window filter rule.
6. The randomized checker, the cdp-bench arm, and the docs.
   - Revised on 2026-12-11: split into 6a (the randomized checker, `spec/incremental/`) and 6c (the docs). The user deferred 6b, the cdp-bench arm `L2-auto`: most `L0` Flows use outer joins, window functions, or repeated unification passes, which have no delta rule yet, so the arm would rebuild nearly every output. It follows delta rules for outer joins and partitioned windows.
   - Done on 2026-12-22: the user lifted the hold. #3476 added the rules for left joins and partitioned windows, #3480 passes a rebuilt model's difference to its readers, and `L2-auto` runs `L0`'s queries as 62 incremental models (`spec/cdp-bench/auto/`). On the tiny fixture only `connected_components` is rebuilt after the first epoch.
   - Revised on 2026-12-22: the user lifted the hold on 6b. Left joins, partitioned windows, and constant rows have delta rules; right and full joins keep rebuilding, as no cdp-bench Flow uses them.
7. Remove `subscribe()`, `Incrementalize`'s old rules, and the `IncrementalTableScan` and `IncrementalAppend` nodes. Rewrite the front-page example.

## Alternatives and Why Not?

- **dbt-style `unique_key:`, `is_incremental()`, and `this` written by hand.** The user writes and maintains the delta logic, and nothing checks that it is correct. Wvlet's typed plans let the compiler derive it, and `extends` declares keys with the existing `primary key` syntax.
- **Keep Iceberg as the default and make L-Store opt-in.** Default builds would never refresh incrementally.
- **Row ids in L-Store, like Delta row tracking.** This is a protocol feature with a golden database. Z-sets don't need row ids: deletes match by key or by whole row.
- **Enzyme's rules on their own.** They are a set of separate cases. DBSP's algebra gives each rule a proof obligation and composes them with the chain rule, which a Lean model can check.
- **Skipping `RewriteFiles` in the diff.** It would lose inserts that the tiered rewrite compacted together with older files.
- **Feldera's operator coverage.** Its gaps come from keeping state for every operator. Wvlet can always recompute the changed groups or partitions from retained sources, so it doesn't need those gaps; what it pays is cost, which the full-rebuild rule bounds.
- **DBSP's runtime with stateful operators.** The algebra is adopted, but its integrals are L-Store versions and model tables, not state the engine keeps between batches. The engine runs one batch at a time, and a rewrite to ordinary plans also runs on SQL connectors once they have a change source, as OpenIVM's SQL-to-SQL compiler shows.
- **Triggers and watermarks as user syntax.** Their own authors judged triggers over-engineered and recommend freshness contracts and finalization predicates instead.

## Preferences learned

- Context: how a non-aggregate incremental model names its key. Chose: compiler-derived only, no key. User chose: compiler-derived deltas, with keys declared by `extends` on a declaration with `primary key` columns. Principle: reuse existing declaration syntax rather than adding config keys.
- Context: default build storage. Chose: left open. User chose: L-Store as the default. Principle: the default path should get the new capability.
- Context: unused `subscribe()` syntax. User chose: remove it.
- Context: the theory behind the delta rules. Chose: Enzyme's separate rules. User pointed to DBSP and Comet as closer to delta-based computation. Now: DBSP's Z-set algebra as the foundation, with Comet's per-segment partials and shared scans as later work. Principle: start from the composable formalism, then add a system's cases on top.
