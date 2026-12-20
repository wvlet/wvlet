# Query fusion

`wvlet model extract` proposes shared models for the work that several queries repeat, and rewrites each query to read its model. The fusion is in [`wvlet.lang.compiler.fusion`](../wvlet-lang/src/main/scala/wvlet/lang/compiler/fusion/) in `wvlet-lang`, so every CLI has it; the command is [`WvletModelCommand`](../wvlet-cli-core/src/main/scala/wvlet/lang/cli/WvletModelCommand.scala). The plan is [`plans/2026-12-19-query-fusion.md`](../plans/2026-12-19-query-fusion.md).

## Contract

- Fusion works on parsed plans, not typed ones: query logs name tables the local catalog doesn't have. Columns match by name, tables by name, and aliases by the table they name ([`QueryBlock`](../wvlet-lang/src/main/scala/wvlet/lang/compiler/fusion/QueryBlock.scala)). Expressions compare by [`ExprKey`](../wvlet-lang/src/main/scala/wvlet/lang/compiler/fusion/ExprKey.scala), never by printed SQL, and a subquery or volatile call has no key, so it never fuses.
- A rewrite returns the original rows or isn't proposed. A query is left out, with its reason in the report, whenever a rule can't show that:
  - Aggregate fusion masks only sum, avg, min, max, count, and count_if, which skip NULLs, as `f(if W then x else null)` or `count_if(W)`. Any other call over a non-key column under a mask (`array_agg`, an unknown function) leaves the query out: the `if` form would change its value.
  - A grouped query whose filter differs from the shared one is restored by `count_if(W) > 0`. Without it, a masked aggregation returns groups that only the other queries' rows formed.
  - Join conditions (and filter conjuncts over two tables) must be equal across the fused queries. Otherwise the model's `or` of them would compute a cross join.
- `where W` drops rows where `W` is NULL, as the original filter did. Keep compensations as filters over flag or count columns, never as `W = true` or `coalesce`.
- Only the outermost block of each query fuses; the nodes above it (`order by`, `limit`, `add`, ...) stay in the rewrite as they were, so a query whose tail reads anything but its output columns (SQL's `order by sum(x.b)`) is left out.
- A rewrite reads the model only by names: grouping keys and every column are named in the model's `select`, and a query is left out when it reads a model or value its own file defines.
- Masks print with existing functions, so the output is Wvlet any release parses. The formatter writes `count_if((c = 1))`: in a call, `c = 1` would otherwise name an argument.

## Gates

- `./sbt "langJVM/testOnly *QueryFusionTest *ModelExtractionDuckDBTest"`. The DuckDB test runs each query and its rewrite and compares rows over data with NULLs in filter and key columns and groups only one query keeps. Add a case there for every new rule or operator.
