# Graph operators: a shared graph layer and `reachable`

## Goals

- Grow `connected_components` into a small set of graph operators that share one edge mapping, one engine graph build, and one docs section, instead of each algorithm being a one-off.
- First PR: add `reachable`, which walks a directed graph. It covers the most common reason people write recursive SQL: hierarchies (org charts, bills of materials, category trees), lineage, and "everything downstream of X".
- Wvlet has no recursive queries today. The Wvlet engine rejects `WITH RECURSIVE`, and the graph survey (`plans/2026-12-06-graph-engine-survey.md`, option (c)) put general recursion off because it lands in Lean-gated name lookup and planner code. Graph operators give users these walks without that cost.

## Background

- `connected_components(src, dst)` (#2897, #2904) is a partial-query name. `FunctionInliner` turns it into a `ConnectedComponents` relation when the user hasn't defined a partial query of that name. With no arguments, it takes its columns from an `extend X as edge[A]` mapping (`TypeClasses`).
- On the engine, `ConnectedComponentsOp` gives each node a dense id in key order (a `GroupTable` plus a sort, run in parallel by `ParallelComponentIds`), then runs union-find. Union-find never needs adjacency lists. A walk does, so the part both operators share is the node dictionary.
- SQL generation: DuckDB gets a `WITH RECURSIVE … USING KEY` CTE. Trino, Snowflake and Hive fail, because the min-label pass aggregates inside the recursion.
- A walk needs no aggregation inside the recursion. It is plain `UNION ALL` recursion with a depth column, which DuckDB, Trino (with its recursion depth limit) and Snowflake all support. Hive has no recursion.

## Design

Lane: Standard. This adds a new user-facing operator, its SQL output, and moves a docs page.

### User flow

- A user with a `(parent, child)` or `(from, to)` table writes `from org | reachable(manager_id, employee_id)` to get every (origin, node, depth) pair: each manager, everyone below them, and how many levels down.
- To start the walk from chosen nodes, they add `where origin = 'alice'` (or `origin in (...)`). The compiler moves that filter into the walk's starting nodes, so the walk explores only from those nodes and doesn't compute the whole closure first. Without it, the output is the full closure, which can be very large on a graph with hubs; the docs say so up front.
- `reachable(src, dst, max_depth = 3)` stops after 3 hops.
- With an `extend reports_to as edge[string]` mapping, `from reports_to reachable` needs no arguments, as with `connected_components`.
- To check the result, users read the rows or compare with `connected_components`. Errors name the operator: endpoints of different types, an unsupported engine (Hive), or Trino/Snowflake without `max_depth` (see below).

### Semantics

- Edges are directed, `src → dst`. Rows with a NULL endpoint are dropped, as in `connected_components`.
- Output columns: `origin`, `node` (the endpoint type) and `depth` (long). There is one row per (origin, node) pair reachable by a path of length ≥ 1, and `depth` is the shortest path length. A node reaches itself only through a cycle.
- Cycles are safe: each pair appears once, at its shortest depth.
- `max_depth` is an optional named argument and must be a positive integer literal. The inlining case for `reachable` accepts it; today's `connected_components` case rejects named arguments.

### Engine

- A shared graph build: the endpoints get dense ids through the dictionary code `connected_components` already uses, moved into a reusable helper. The build then adds a CSR adjacency list (offsets plus targets) for operators that walk the graph. `connected_components` keeps its plan text, output and toggles.
- `ReachableOp` runs one BFS per starting node over the CSR, with a reused visited array, and emits rows in (start, depth, node) order. BFS gives the shortest depth directly.
- Starting nodes default to every `src`. A compiler rewrite before SQL generation and engine binding folds a `where` directly above the operator, if it reads only `origin`, into the `Reachable` node's seed condition. Both backends then read the seed from the node, so `SqlGenerator.relation`'s Filter-to-FoldOp mapping (Lean-gated `SqlFold`) and the engine's `PushDownFilters` stay unchanged.
- BFS from different starting nodes runs as parallel tasks on the JVM.
- New `Optimization` toggles, listed in `OptimizerOptionsTest`:
  - `reachable_seeds`: off makes the engine apply the seed condition as a filter after a full walk, for A/B and as a correctness check.
  - `parallel_reachable`: off runs the BFS on one thread.
- No change to Lean-gated passes: `PushDownFilters`, `SQLBlock.accepts` and the `SqlGenerator.relation` FoldOp mapping are untouched.

### SQL generation

- DuckDB, Trino, Snowflake: `WITH RECURSIVE w(origin, node, depth) AS (seed edges UNION ALL step)`, then `group by origin, node` with `min(depth)`. The seed condition goes into the seed query.
- DuckDB without `max_depth` uses `USING KEY (origin, node)`, keeping the smallest depth so cycles end.
- Trino and Snowflake without `max_depth`: a cyclic graph would recurse until the engine's limit. Two options:
  - (a) require `max_depth` on these engines, with an error that says so;
  - (b) add a path-based visited check (`NOT contains(path, node)`), which ends on cycles but costs more per row.
  - I recommend (a), since hierarchies usually have a known depth bound.
- Default recursion limits still apply: Trino's `max_recursion_depth` is 10 and Snowflake's `MAX_RECURSIONS` is 100. The error message and the docs name these session settings; the compiler doesn't check `max_depth` against them, since they can be raised per session.
- Hive: `NOT_IMPLEMENTED`, as for `connected_components`.

### Docs

- A new **Graphs** category in `website/sidebars.ts`. Pages keep their files and URLs: the sidebar can group pages without moving them, so no redirects or link updates are needed.
  - `syntax/graphs.md`: the `edge[A]` mapping, when to use which operator, and an engine-support table.
  - `syntax/connected-components.md`: unchanged URL, now listed under Graphs.
  - `syntax/reachable.md`: the new operator, with a warning that the full closure grows quadratically per component and a recommendation to filter on `origin` or set `max_depth` on large graphs.
- Update `for-ai-agents.md` and the bundled skill in the same PR.
- Tests: SQL golden tests per dialect; engine results checked against DuckDB's on random graphs (chains, trees, cycles, self loops, NULL endpoints); a `spec/basic` case.

### Follow-ups (not in this PR)

- `shortest_path` hop counts or weighted distance, which needs an optional `edge_weight` member on the mapping.
- `strongly_connected_components` for directed graphs.
- `pagerank` and `label_propagation` as fixed-round iterations, only once a workload needs them.

## Alternatives and Why Not?

- **Seeds as a relation argument (`reachable(edges, seeds)`).** The typer doesn't take relation-valued arguments, and pushing a `where` filter into the walk covers the common "from these nodes" case.
- **Name it `traverse` or `descendants`.** `reachable` describes the output (pairs) and doesn't suggest tree-only use. `traverse` reads like a path enumerator.
- **Include each start at depth 0.** That is handy for "self and descendants" but adds a row per start that users must filter out for pure closure. It can be added later as an option without changing the default.
- **General `WITH RECURSIVE` support instead.** Already put off in the graph survey. Its cost lands in Lean-gated areas, and operators cover the common cases.
- **SQL/PGQ `GRAPH_TABLE` path matching.** A much larger feature with no workload asking for it.
