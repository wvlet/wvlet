# Reject unparsed SQL

## Goals

- A SQL statement either runs as written or fails with a syntax error. It never runs with a part ignored.

## Background

- `SqlParser.statementList` returned after a statement without checking for EOF. A misspelled `WHERE` or a `QUALIFY` ran unfiltered, and specs passed while their later statements were never parsed.
- The same parser reads SQL files for every engine, so valid SQL that was dropped until now starts to fail unless the grammar covers it.

## Design

Lane: Standard (users notice new syntax errors).

- Error on any token left after a statement; name the workaround for `QUALIFY`.
- Parse the valid SQL that was being dropped: `OFFSET`, `FETCH`, and Hive `CLUSTER`/`DISTRIBUTE`/`SORT BY` after a relation, `OFFSET` before `LIMIT`, table function calls, and an alias after `TABLESAMPLE`.
- A trailing `ORDER BY` / `LIMIT` belongs to the whole set operation, not to its right side.
- Sampling forms that never parsed move to a spec marked as ignored; #2628 works on that syntax.

## Alternatives and Why Not?

- Evaluating `QUALIFY`: a feature of its own; the wrong answers should stop first.
- Warning instead of failing: the query would still return wrong rows.
