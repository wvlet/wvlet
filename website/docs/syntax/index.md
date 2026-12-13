---
description: "A map of the Wvlet language docs: the query operators, window functions, joins, graphs, the standard library, tables, models, flows, and tests."
sidebar_label: Syntax
---

import MovedAnchors from '@site/src/components/MovedAnchors';

<MovedAnchors to="/docs/syntax/query-syntax" />

# Syntax

A Wvlet query starts from a table and applies one operator per line, in the order the data flows:

```wvlet run
from nation
where n_regionkey = 1
add n_name.length as name_len
order by name_len desc
```

Use this page to find the syntax for a task. If you are new to Wvlet, start with the [Quick Start](./quick-start.md); if you know SQL, start with [Coming from SQL](./coming-from-sql.md).

## Queries

- [Query Syntax](./query-syntax.md): every operator and expression, from `from`, `where`, and `select` through `group by`, `agg`, joins, `concat`, and `order by`, with examples.
- [Window Functions](./window.md): running totals and rankings that keep every input row.
- [AsOf Join](./asof-join.md): match each row with the latest row of another table at that time.
- [Unnest](./unnest.md): expand arrays into rows.
- [Intervals](./intervals.md): count overlapping intervals and merge them into covered ranges.
- [Graphs](./graphs.md): unify linked ids with [`connected_components`](./connected-components.md) and walk hierarchies with [`reachable`](./reachable.md).

## Functions

- [Standard Library Functions](./stdlib.md): a tour of the functions you call on values, such as `name.upper` or `price.round(2)`.
- [Standard Library Reference](./stdlib-reference.md): every function, generated from the library sources.
- [Functions in the playground](pathname:///playground/#functions): browse and search every function by category, and run and edit each example in your browser.

## Tables and pipelines

- [Managing Tables and Schemas](./table-management.md): create, write, change, and drop tables and views.
- [Data Models](./data-models.md): reusable queries, functions, and typed tables.
- [Model Pipelines](./model-pipelines.md): build a folder of models in dependency order, like a dbt project, including incremental models.
- [Flow & Stage Syntax](./flow.md): run stages in dependency order, with retries, timeouts, and schedules (experimental).
- [Test Syntax](./test-syntax.md): check a query's result as it runs.

## Grammar

- [Language grammar](../development/grammar.md): the grammar of the Wvlet parser, for contributors.
- [SQL grammar](../development/sql-grammar.md): the SQL that Wvlet's SQL parser accepts, for contributors.
