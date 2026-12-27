# Connected-components operator (graph survey phase G2)

Phase G2 of [the graph-engine survey](2026-12-06-graph-engine-survey.md), option (a): a relation operator that cdp-bench ID unification can use instead of O(diameter) self-join passes.

## Syntax

- A pipe operator over the edge relation: `from edges | connected_components(src, dst)`.
- It is not a new keyword. The parser already reads `| name(args)` as a partial-query application, and the typer turns `connected_components` with two positional column arguments into a `ConnectedComponents` relation when no partial query of that name is in scope, so a user's own `def connected_components` still wins. This keeps the reserved-keyword list, completion, and the formatter unchanged.
- A table function (`from connected_components(edges, src, dst)`) would need a relation-valued argument the typer doesn't take today, for no gain in what can be written.

## Output

- Columns `node` and `component`, both of the endpoints' type. The typer rejects endpoints of two types (`TYPE_ERROR`, "cast one").
- `component` is the smallest node of the component under the key type's sort order: cdp-bench `L0`'s min-label ids, and deterministic across engines.
- Edges are undirected. Rows with a NULL endpoint are dropped, so an id without links appears only through a self edge `(id, id)`, which is how unification lists every identifier.
- One row per node, in node order on the engine.

## Engine

- `RuntimePlan.Components` lowers to `ConnectedComponentsOp`: endpoints are dictionary-encoded by a `GroupTable`, the distinct keys sorted with `SortOp.comparator` to renumber ids in key order, then union-find with union by smaller root (the root is the min node) and path halving, and one pass to flatten roots. Single thread on all platforms; the edges' input is parallelized as any child.
- Toggle `union_find_components`: off runs in-place min-label propagation in the same operator with the same output, so `WVLET_ENGINE_BENCH_AB=union_find_components` compares the algorithms in one JVM. No plan text changes, so `EngineOptimizerToggleTest` lists it in `noPlanChange`.

## SQL generation

- DuckDB (and the Wvlet and in-memory dialects, whose SQL is DuckDB's): `WITH RECURSIVE … USING KEY (node)` min-label CTE reading the current labels from `recurring`; checked against the engine on random graphs with duckdb_jdbc 2.0.1.
- Trino, Snowflake, Hive: `NOT_IMPLEMENTED` naming the engine, suggesting the Wvlet engine or a `for … until` loop of pass queries.

## Not in scope

- Parallel union-find (G4), cdp-bench strategy `L2-uf` (the U track adopts the operator after U1), and L-Store incremental state (G3).
