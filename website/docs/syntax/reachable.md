---
description: Find every node below or downstream of each node in a graph, with the number of steps to reach it, using reachable.
---

# Reachable

`reachable(src, dst)` follows the rows as links from `src` to `dst` and returns every node each start node leads to, with the number of steps on the shortest way there. Use it for org charts, bills of materials, category trees, and lineage: anything you would otherwise write as a recursive query.

```wvlet run
val reports_to(manager, employee) = [
  ['ann', 'bob'],
  ['ann', 'cat'],
  ['bob', 'dan'],
  ['dan', 'eve'],
]

from reports_to
| reachable(manager, employee)
order by origin, depth, node
```

```
┌────────┬────────┬───────┐
│ origin │  node  │ depth │
│ string │ string │ long  │
├────────┼────────┼───────┤
│ ann    │ bob    │     1 │
│ ann    │ cat    │     1 │
│ ann    │ dan    │     2 │
│ ann    │ eve    │     3 │
│ bob    │ dan    │     1 │
│ bob    │ eve    │     2 │
│ dan    │ eve    │     1 │
├────────┴────────┴───────┤
│ 7 rows                  │
└─────────────────────────┘
```

## Start from chosen nodes

Add a `where` on `origin` right after `reachable` to walk only from those nodes:

```wvlet
from reports_to
| reachable(manager, employee)
| where origin = 'ann'
```

The condition picks where the walk begins, so the query never computes the walks from the other nodes. Conditions on other columns, such as `depth > 1`, filter the rows afterwards.

:::warning Large graphs
Without a condition on `origin`, `reachable` returns every pair of linked nodes. In a large or densely linked graph this can be far more rows than edges: a chain of 10,000 nodes alone gives about 50 million pairs. Filter on `origin`, or limit the steps with `max_depth`, when you don't need all pairs.
:::

## Limit the steps

`max_depth = n` stops after n steps:

```wvlet
from reports_to
| reachable(manager, employee, max_depth = 2)
```

## What it returns

- One row per pair of nodes linked by one or more steps: `origin`, `node`, and `depth`, the number of steps on the shortest way from `origin` to `node` (a `long`).
- A start node appears as its own `node` only when the links lead back to it, at the length of that cycle. Cycles never repeat the walk.
- Rows with a NULL in either column are dropped.
- Both columns must have one type. Cast one of them if they differ, for example `reachable(parent_id::string, child_id)`.
- To name the columns once with an `edge` mapping, see [graphs](graphs.md#name-the-edge-columns-once).

## Engines

| Engine | Runs as |
|--------|---------|
| Wvlet engine | A breadth-first search from each start node, in memory. |
| DuckDB | A `WITH RECURSIVE ... USING KEY` query that adds one step per round and keeps each pair once. |
| Trino, Snowflake | A `WITH RECURSIVE` query; `max_depth` is required, as a cycle would otherwise repeat until the engine's recursion limit stops it. Trino stops at 10 rounds unless you raise the session property `max_recursion_depth`, and Snowflake at 100 unless you raise `MAX_RECURSIONS`, so a `max_depth` above those limits needs the setting raised too. |
| Hive | Not supported: compiling the query fails. |

A partial query of your own named `reachable` takes precedence over this operator.
