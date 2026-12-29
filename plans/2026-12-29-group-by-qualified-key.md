# Qualified keys of a group by without an agg

## Goals

- `group by a.id, b.id` without an `agg` returns the same rows and column names on the Wvlet engine and on DuckDB, also through the operators after it.

## Background

- The two reported failures no longer happen on develop: since #3650 a bare `group by` returns its keys by position and names them by their column. No test covered the column names or the samples that the REPL shows.
- One wrong result is left: over two keys named `id`, `exclude id` drops both on the engine, and only one on DuckDB. `exclude` drops every column of the name (decided in #3619).

## Design

- Lane: Express, a fix with a clear diagnosis.
- The SQL generator lists the columns of a `group by` by name also when they include `_`, the rows of the group. It took `_` for a column without a name, and fell back to `* exclude (id)`.
- After a `limit` or an `order by`, `exclude`, `rename`, and `shift` over the groups become the equivalent `select`, which already computes the rows where the groups are. They used to put their columns into the SELECT of the grouping, which has no column `_`.
- Tests compare names and rows on both engines, with and without a join, for results and for samples.
- With an `agg`, two keys of the same name are named `a.id` and `b.id` by the engine and both `id` by SQL. Either choice changes existing queries, so this is left to the maintainer.
