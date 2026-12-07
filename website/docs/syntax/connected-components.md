---
description: Group ids that are linked directly or through other ids, such as emails and devices of one person, with connected_components.
---

# Connected Components

`connected_components(src, dst)` groups the ids of a graph into connected components: two ids are in one component when a chain of rows links them. Use it to unify identifiers, for example to give every email and device of one customer the same id.

```wvlet
val links(id, other) = [
  ['ann@mail', 'device-1'],
  ['ann@work', 'device-1'],
  ['ann@work', 'phone-7'],
  ['bob@mail', 'device-2'],
  ['carol@mail', 'carol@mail'],
]

from links
| connected_components(id, other)
order by component, node
```

```
┌────────────┬────────────┐
│    node    │ component  │
│   string   │   string   │
├────────────┼────────────┤
│ ann@mail   │ ann@mail   │
│ ann@work   │ ann@mail   │
│ device-1   │ ann@mail   │
│ phone-7    │ ann@mail   │
│ bob@mail   │ bob@mail   │
│ device-2   │ bob@mail   │
│ carol@mail │ carol@mail │
├────────────┴────────────┤
│ 7 rows                  │
└─────────────────────────┘
```

## What it returns

- One row per id (`node`), with `component`: the smallest id of its component, by the sort order of the column type (string order for strings). The same edges give the same component ids on every run and engine.
- Each row is an undirected edge: `(a, b)` and `(b, a)` link the same ids.
- Rows with a NULL in either column are dropped, so an id appears only through a row that links it. To list an id that has no links, add a self edge `(id, id)`, as for `carol@mail` above.
- Both columns must have one type. Cast one of them if they differ, for example `connected_components(user_id::string, email)`.
- The output has only `node` and `component`. Join it back to your rows to attach the component:

```wvlet
from accounts
join {
  from links
  | connected_components(id, other)
} as c on accounts.email = c.node
select accounts.email, accounts.name, c.component as person_id
```

## Name the edge columns once

Map rows to edges once with `extend`, then call `connected_components` with no arguments:

```wvlet
extend shared_device as edge[string] = {
  def edge_src = email
  def edge_dst = device_id
}

from logins
cast as shared_device
connected_components
```

- `edge[A]` has two members, `edge_src` and `edge_dst`, both of type `A`. Each def is an expression over the columns.
- `cast as shared_device` gives the rows the mapping without changing them. It holds through `where`, `order by`, and `limit`, and ends at `select`, `join`, or `agg`.
- When the name of a mapping is a table, a model, or a `val` table, its rows have the mapping without a cast: `from links connected_components`.
- The same mapping form gives interval operators their columns; see [intervals](intervals.md#name-the-interval-columns-once).

## Engines

| Engine | Runs as |
|--------|---------|
| Wvlet engine | One union-find pass over the edges, held in memory. |
| DuckDB | A `WITH RECURSIVE ... USING KEY` query. Each round moves the smallest id one link further, so long chains of links take many rounds. |
| Trino, Snowflake, Hive | Not supported: compiling the query fails, as these engines can't aggregate inside a recursive query. Run the query on the Wvlet engine, or repeat a pass that gives each id the smallest id of its neighbors in a `for ... until` loop. |

A partial query of your own named `connected_components` takes precedence over this operator.
