# ADR: A declared unique key identifies rows only where it holds no NULL

Date: 2026-11-29 · PR #2649

## Context

- `TableSource.uniqueKeys` holds primary keys and unique constraints alike. A unique constraint allows any number of NULLs, but the rewrites read "unique" as "one row per value", and GROUP BY and PARTITION BY put all NULLs in one group.
- A table with three NULL keys returned wrong rows through six rewrites: `dependent_group_keys` merged the rows, `reduce_window_keys` and `collapse_window_frames` took a partition by the key as one row, window filters moved below the window, `eager_lookup_projection` returned a row per input row instead of one group, and `cte_determining_join_keys` split the NULL group by the long key.
- TPC-H and TPC-DS keys hold no NULL, so the conformance tests and golden plans could not show it.

## Decision

- `TableSource.noNulls(column)` says when a column is known to hold no NULL: Parquet row-group and Iceberg file null counts, or the rows of an in-memory table. Unknown counts as nullable. A single file's counts are read from its current footer, as the source outlives rewrites of it. No declaration is trusted: other Iceberg writers don't know the table's `not null`, and a sidecar file is never checked.
- `DependentGroupKeys.determines` and `uniqueOn` use a declared key only if each of its columns has no NULL. An inner equi-join on the column also counts, as it drops the NULL rows.
- Join lookups (`looksUp`, `dimension_group_ids`) keep nullable keys: a NULL matches nothing.
- `cte_determining_join_keys` adds the long key to a grouping only if the string key has no NULL or the group keys determine the long key.

## Consequences

- No golden plan changes.
- Keys of files without null counts, and partition columns, lose these rewrites.
