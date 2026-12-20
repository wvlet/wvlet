# Query fusion: extract shared models from many queries

## Goals

- Find work that several queries repeat (the same scans, joins, and aggregations, with different filters, columns, or aggregates) and compute it once.
- First use: **model extraction**. A user hands Wvlet a set of queries (`.wv` files, or `.sql` from a query log) and gets back proposed shared `model`s, with each query rewritten to read one of them.
- Later use: the same primitive drives engine rewrites inside one query (TPC-DS q9-style scalar subqueries, self-joins of aggregations). The papers report up to 6× on those patterns.

## Background

- **Query fusion** comes from Bruno et al., *Computation Reuse via Fusion in Amazon Athena* (ICDE 2022), extended in *Optimizing Queries with Approximate Common Subexpressions* (PVLDB 20, 2026). `Fuse(P1, P2)` returns either ⊥ or `(P, M, L, R)`:
  - `P` is a shared plan whose output covers both inputs.
  - `M` maps P2's columns to P's columns.
  - `L` and `R` are compensating filters, so that `P1 = select(where(P, L))` and `P2 = select_M(where(P, R))`.
- Fusion is defined per operator:
  - **Scan:** two scans fuse only when they read the same table.
  - **Filter:** the shared plan keeps `C1 or C2`; `L` becomes `C1` and `R` becomes `C2`.
  - **Project:** the shared projection holds the union of both inputs' expressions, with duplicate expressions reused.
  - **Inner join:** both sides fuse pairwise and the conditions must be equal.
  - **Aggregation:** the group keys must be equal. Each aggregate gets the mask `filter (where L)` or `filter (where R)`. A grouped aggregation adds `count(*) filter (where L)` as a compensating column, and the restore step filters on it being greater than 0, so groups that only the other query has don't appear.
- What Wvlet already has: exact sharing only.
  - The planner merges uncorrelated scalar subqueries whose inputs are *equal* (`prefetchScalarSubqueries`, `ShareSubplans.key` and `looseKey`).
  - `CommonSubexpressions` works within one operator.
  - In TPC-DS q9, the planner already merges each bucket's three subqueries (count, avg, avg). The five buckets' subquery inputs differ in their `between` range, so the query reads `store_sales` five times today. Fusion would read it once.
- `FunctionApply.filter` holds SQL's `agg(...) filter (where ...)`, but only SqlParser sets it. Wvlet has no syntax for it, and `WvletGenerator` drops it. Existing forms express a mask: `x.count_if(L)`, and `(if L then x else null).sum` for sum, avg, min, and max, which skip NULLs.
- Wvlet already parses SQL into the same `LogicalPlan`, which `wvlet to_wvlet` uses, so `.sql` query logs need no new frontend.

## Design

Lane: Standard. This adds a new user-facing CLI command and a new optimizer primitive. It touches no always-gate area.

**User flow (this PR)**

- **Who:** an analyst or data engineer with a folder of ad-hoc or dashboard queries that keep re-joining and re-filtering the same tables.
- **Start:** `wvlet model extract <files or folders...>`, which accepts `.wv` and `.sql` files.
- **Output:** a report that lists each proposed model. For each one it shows:
  - the `model` definition;
  - the queries that use it, each rewritten as `from <model> | where ... | select ...`;
  - which input tables the model reads once instead of N times.
- **Write mode:** with `-o <dir>`, the command writes `<dir>/<model>.wv` and the rewritten queries as new files. It never edits the input files, so backing out means deleting the output folder.
- **Checking the result:** with `--verify`, the command runs every original query and its rewrite on the active profile (`--profile`, so a Trino query log checks against Trino) and compares the rows. The tests do this on DuckDB over spec data.

**Decisions**

- **Where fusion lives:** `Fuse` runs on the typed `LogicalPlan` in wvlet-lang, so it is engine-neutral and its output prints back as Wvlet source through `WvletGenerator`. The engine rewrites in a later PR reuse its rules over `RuntimePlan`.
- **Normal form first:** before fusing, both `.wv` and `.sql` plans are lowered to one shape: `add`, `exclude`, `rename`, and `select` become one projection (they stay separate nodes after typing), and SQL's `GroupBy` plus projection becomes `Agg`. Fuse compares only that form.
- **Masks in the output:** fused aggregates print with existing functions (`count_if(L)`, `if L then x else null`), so this PR changes no syntax. Fuse therefore refuses aggregates that don't skip NULLs (`array_agg`/`list`, `arbitrary`, ordered or distinct aggregates), whose `if`-masked form would change results. A Wvlet mask syntax is a follow-up with its own design note: the user leans to `x.filter(L).sum` (told apart from the array `filter(lambda)` by its boolean argument), with `.scan_if(L)` and other names still open. `WvletGenerator` will fail on an aggregate `filter` it can't print instead of silently dropping it.
- **The command** is a new `model` subcommand group in wvlet-cli-core, so the JVM, Native, and npm CLIs all have it. Extraction itself is pure compiler work and runs everywhere; `--verify` runs wherever the profile's connector does.
- **Operators covered first:**
  - scans of tables and files, and `TableRef`s to the same table;
  - filters;
  - projections (`select`, `add`, `exclude`, and `rename`, after the normal-form step);
  - inner joins with equal conditions;
  - `group by` / `agg` with equal keys.
  - Any other operator, or an operator with an outer reference or a volatile call (`random()`, `now()`), returns ⊥.
- **Mismatched roots:** when one side has a filter or projection and the other doesn't, Fuse inserts a trivial one (`where true`, identity select), as in Athena §III.G. It does nothing more.
- **More than two queries:** fusion folds over a cluster. Queries are grouped by the tables they read, each group is fused greedily, and a query that would make the result ⊥ is left out.
- **When to propose a model:**
  - The fused plan holds at least one join or aggregation; a lone `from t | where ...` isn't worth a model.
  - At least two queries use the model.
  - The model's widened filter (`C1 or C2 or ...`) doesn't drop to `true` on a table that every query filtered. That would turn the model into a full-table copy, so the report shows it as a warning rather than as a proposal.
- **Exact matches come first:** queries whose subplans are equal share that subplan as-is. Fusion only extends the shared part above that point.
- **Model names** come from the main table and the group keys (for example `store_sales_by_item`). They can be renamed after writing.
- **Correctness:**
  - NULL: compensating filters keep three-valued logic. `where L` drops rows where `L` is NULL, exactly as the original filter did.
  - Duplicates: masked aggregates and `count > 0` compensation follow the paper's rule.
  - Tests check each operator rule and each refusal.
  - A DuckDB differential test compares every original query with its rewrite over the spec queries.
  - A Lean model of the fusion laws comes with the engine PR, which is the point where the optimizer starts relying on them.
- **Docs:** `website/docs/usage/cli-reference.md`, a section in `website/docs/syntax/model-pipelines.md` on extracting models, `for-ai-agents.md`, and the bundled skill with a `SkillSnippetTest`-checked example.

**Next PRs (not in this one)**

- Engine rules built on Fuse, each behind an `Optimization` toggle with golden plans:
  - fuse scalar aggregate subqueries over *approximately* equal inputs (TPC-DS q9, q28, q88);
  - JoinOnKeys for self-joined aggregations;
  - GroupByJoinToWindow.
- Multi-statement execution: when one `.wv` file runs several queries, run their fused plan once and split its rows by `L` and `R`.

## Alternatives and Why Not?

- **Exact common-subexpression extraction only:** this misses the main case, queries over the same tables with different filters and aggregates, which is what dashboards and query logs repeat.
- **Fuse in the engine's `RuntimePlan` only:** the result can't be printed as a Wvlet model, and it would help only the Wvlet engine, not DuckDB or Trino users.
- **Materialized-view matching (rewrite queries against views the user already has):** it needs the views first. Fusion is the step that proposes them, and view matching can follow on top.
- **A full memo-based optimizer search over fusion alternatives (PVLDB paper §4):** the engine has no memo ([engine-optimizer](../design/engine-optimizer.md)), so this PR uses greedy rules and heuristics.
