---
description: "How a Wvlet query works: a table flows down through one operator per line, each line sees only the columns of the line above, and describe shows the schema at any line."
sidebar_label: How Queries Work
title: How a Wvlet query works
---

import MovedAnchors from '@site/src/components/MovedAnchors';
import {querySyntaxAnchors} from '@site/src/components/MovedAnchors/syntaxAnchors';

<MovedAnchors to="/docs/syntax/query-syntax" anchors={querySyntaxAnchors} />

# How a Wvlet query works

A Wvlet query reads a table and passes it down through a list of operators, one per line, in the order the data flows. Once you know three rules, you can read any Wvlet query from top to bottom: each operator returns a table, each line sees only the line above, and you can stop at any line to look at what it holds.

This page explains those rules. The pages after it in the Language section build on them one topic at a time. To look up an operator by name, use the [Syntax Cheat Sheet](./query-syntax.md).

```wvlet run
from nation
where n_regionkey = 1
add n_name.length as name_len
order by name_len desc
```

Read it as four steps:

1. `from nation` reads the `nation` table.
2. `where n_regionkey = 1` keeps the nations in region 1.
3. `add n_name.length as name_len` adds a column with the length of each name.
4. `order by name_len desc` sorts the rows, longest name first.

## Every operator takes a table and returns a table

`from` starts a query by producing a table, called a relation. Every operator after it takes the relation from the line above and returns a new one. `where` returns fewer rows. `add` returns one more column. `group by` returns one row per group.

Because every operator returns a relation, any operator can follow any other. You add steps to the end of a query, and you can remove the last steps to see an earlier result. SQL fixes the order of its clauses (`SELECT ... FROM ... WHERE ... GROUP BY ... HAVING ... ORDER BY ... LIMIT`). Wvlet has no fixed order, so you write the steps in the order you want them to run:

```wvlet
from ...         -- Scan the input data
where ...        -- Apply filtering conditions
where ...        -- [optional] Apply more filtering conditions
add   ... as ... -- Add new columns
group by ...     -- Group rows by the given columns
agg ...          -- Add group aggregation expressions, such as _.count and amount.sum
where ...        -- Apply filtering conditions for groups (HAVING clause in SQL)
exclude ...      -- Remove columns from the output
shift ...        -- Shift the column position to the left
select ...       -- Select columns to output
order by ...     -- Sort the rows by the given columns
limit ...        -- Limit the number of rows to output
```

A query needs a `from` to read data, but it doesn't need a `select`. Without one, the query returns every column of the last line.

## Each line sees only the line above

An operator reads the columns of the relation it receives, not the columns of the original table. After `rename`, the next line uses the new name. After `exclude`, the column is gone:

```wvlet run
from nation
rename n_name as name
where name like 'U%'
select name
```

If a later line uses `n_name` after the `rename`, or `n_comment` after `exclude n_comment`, the query fails with a "Column not found" error that lists the columns that line can see. When a query fails this way, look at the line above the error and check which columns it returns.

The same rule explains a `where` that follows `agg`. After `group by` and `agg`, the relation holds one row per group. A `where` at that point filters groups, the same as SQL's `HAVING`. See [Grouping and Aggregation](./aggregation.md).

## Look at any line with describe

`describe` is an operator too. It returns the column names and types of the relation it receives, so you can put it after any line to see what that line holds:

```wvlet run
from nation
where n_regionkey = 1
select n_name, n_regionkey
describe
```

In the [`wvlet` shell](../usage/repl.md), you don't need to type it. Put the cursor on a line and press `ctrl-j ctrl-d` to describe the query up to that line, or `ctrl-j ctrl-t` to run it and see the rows. The [Quick Start](./quick-start.md#exploring-data) walks through both.

## Write operators in lower case, one step per line

Operator keywords are lower case: `from`, `where`, `group by`. A line break between operators is optional, so a short query fits on one line:

```wvlet run
from nation where n_regionkey = 1 limit 3
```

Put each operator on its own line when the query grows, so you can add a comment to each step. When one line holds several operators, `|` can separate them. `|` is required after a line that ends with a trailing comma:

```wvlet run
from nation
select n_name, n_regionkey,
| count
```

## Refer to the current input with `_` {#current-input}

An underscore `_` stands for the relation the line receives. `_.count` counts its rows, and `_.price` reads its `price` column when a plain name would be unclear. After `group by`, `_` is the rows of each group, so `_.count` counts the rows of each group:

```wvlet run
from nation
group by n_regionkey
agg _.count as nations
```

## Where to go next

The Language section covers one topic per page, in this order:

- [Syntax Cheat Sheet](./query-syntax.md): every operator and statement on one page, with its SQL equivalent.
- [Rows and Columns](./rows-and-columns.md): read tables and files, filter rows, and add, drop, rename, and reorder columns.
- [Expressions and Types](./expressions.md): literals, quoting, casts, NULL, conditions, arrays, structs, lambdas, and durations.
- [Grouping and Aggregation](./aggregation.md): `group by`, `agg`, filtering groups, and `pivot`.
- [Combining Tables](./joins.md): joins and set operations, with [AsOf Join](./asof-join.md) and [Unnest](./unnest.md).
- [Window Functions](./window.md): running totals and rankings that keep every input row.
- [Naming and Reusing Queries](./data-models.md): `val`, `with`, saved queries, models, and functions.
- [Declaring Types](./types.md): `table`, `trait`, and `type` declarations.
- [Statements and Scripts](./statements.md): statements, comments, `for` loops, catalog commands, and [tests](./test-syntax.md).
- [Graphs](./graphs.md) and [Intervals](./intervals.md): unify linked ids with [`connected_components`](./connected-components.md), walk hierarchies with [`reachable`](./reachable.md), and count or merge overlapping intervals.
- [Standard Library Functions](./stdlib.md): a tour of the functions you call on values, such as `name.upper` or `price.round(2)`, with the [full reference](./stdlib-reference.md) and the [function list in the playground](pathname:///playground/#functions), where you can browse, search, and run each example in your browser. [User-Defined Functions](./user-defined-functions.md) add your own.

Other sections build on the language:

- [Managing Tables and Schemas](./table-management.md): create, write, change, and drop tables and views.
- [Model Pipelines](./model-pipelines.md): build a folder of models in dependency order, like a dbt project, including incremental models.
- [Flow & Stage Syntax](./flow.md): run stages in dependency order, with retries, timeouts, and schedules (experimental).

If you are new to Wvlet, the [Quick Start](./quick-start.md) is a hands-on tour. If you know SQL, [Coming from SQL](./coming-from-sql.md) maps each SQL clause to its operator.

For contributors, the [language grammar](../development/grammar.md) describes the Wvlet parser, and the [SQL grammar](../development/sql-grammar.md) describes the SQL that Wvlet's SQL parser accepts.
