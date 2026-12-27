# Iceberg writes of an open session keep columns that others added

## Goals

- A write to an Iceberg warehouse table by an open session never drops a column, or the values of a column, that another process added.
- It uses the table's current columns, or fails with `COMMIT_CONFLICT`.

## Background

- A session registers its warehouse tables when it opens, and a registered table keeps the columns it read first. L-Store registers changed tables again before each statement; an Iceberg warehouse doesn't.
- `from t save to t` then drops the new column. `delete` and a keyed `append to` rewrite files without it, so its values become NULL.
- The tests of #3009 for changes by another session opened a new session per statement, so they didn't see this.
- An Iceberg warehouse is always a local folder.

## Design

Lane: Express, a fix with a clear diagnosis that is pre-approved under the auto-goal run.

- A write opens its target again before its query runs, and records the table's state before reading its columns. A write whose query reads the target fails if the table left that state by the commit.
- A write that rewrites some of the table's files fails if the table's columns aren't those the write started with.
- Statements that only read pay nothing, and may still show the older columns.
- A table made again under a name in another case counts as the same table.

## Alternatives and Why Not?

- Refresh every table before each statement, as L-Store does: a folder listing per table and statement, also for reads.
- Only fail, and register the table again: the first write after every schema change would fail for no reason.
