---
description: Treat rows as the edges of a graph to unify linked ids, walk hierarchies, and find everything downstream of a node.
---

# Graphs

When each row links two ids (a manager and a report, a part and its component, an email and a device), the rows are the edges of a graph. Graph operators answer questions that would otherwise need a recursive query:

| Operator | Question it answers | Returns |
|----------|--------------------|---------|
| [`connected_components(src, dst)`](connected-components.md) | Which ids are linked, directly or through others? For example, all the emails and devices of one customer. | `(node, component)` |
| [`reachable(src, dst)`](reachable.md) | What is below or downstream of each node, and how many steps away? For example, everyone in a manager's org. | `(origin, node, depth)` |

```wvlet
from reports_to
apply reachable(manager, employee)
where origin = 'ann'
```

- `connected_components` treats each row as an undirected link; `reachable` follows each row from `src` to `dst`.
- Both columns must have one type. Rows with a NULL in either column are dropped.

## Name the edge columns once

Map rows to edges once with `extend`, then apply a graph operator with no column arguments:

```wvlet
extend reports_to as edge[string] = {
  def edge_src = manager_id
  def edge_dst = employee_id
}

from reports_to apply reachable
```

- `edge[A]` has two members, `edge_src` and `edge_dst`, both of type `A`. Each def is an expression over the columns.
- When the name of a mapping is a table, a model, or a `val` table, its rows have the mapping. For other rows, add `cast as reports_to` before the operator. The mapping holds through `where`, `order by`, and `limit`, and ends at `select`, `join`, or `agg`.
- Other arguments still go in parentheses: `from reports_to apply reachable(max_depth = 3)`.
- The same mapping form gives interval operators their columns; see [intervals](intervals.md#name-the-interval-columns-once).

## Engines

| Operator | Wvlet engine | DuckDB | Trino, Snowflake | Hive |
|----------|--------------|--------|------------------|------|
| `connected_components` | Yes | Yes | No | No |
| `reachable` | Yes | Yes | With `max_depth` | No |

On engines that can't run an operator, compiling the query fails with a message that names the engine.
