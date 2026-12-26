# L-Store: writes that read their own table conflict with changes they didn't see

## Goals

- `from orders save to orders` (also through a view, model, or subquery, on workers, or in `wvlet build`) never drops rows that another process committed after the query read `orders`. It fails with `COMMIT_CONFLICT`, as the docs say.
- A save that doesn't read its target replaces whatever is there, as before, without new conflicts.

## Background

- `save to` runs its query first, on the table versions the session registered, and opens its transaction afterwards. The conflict check starts at the transaction's base, so a commit during the query goes unseen.
- #3805 fixed this for `alter table`, delete, and merge from the version the warehouse has pinned at the commit. The clients of a server share a session, so another statement may move that version during the query.
- Keyed appends and merges whose query reads the target have the same gap: they list the table's files at the latest version, after the query ran.
- `append to` and `save to ... if not exists` on a new name replace a table that another process creates meanwhile.
- `wvlet build` stages on the latest version, while its models read the tables registered before.

## Design

Lane: Standard, pre-approved by the goal's `/auto-goal`.

- Each registered L-Store table carries the version it was read at (database, branch, table id, schema version). A table read at a version that the query names carries none.
- The planner reports every catalog table it resolves. Views, models, raw SQL, and subqueries are in place by then, on the coordinator of a cluster too, so there is no second analysis of the query that could miss a case.
- A write passes the versions its query read to the warehouse. Those of the target become the base of the existing condition `NoFileChangeSince`. If the name now means another table, or its columns changed, the write fails.
- A keyed append or merge that reads its target lists the files at the version read, so disjoint keys still don't conflict.
- `append to` a new name creates the table or conflicts. `save to ... if not exists` keeps the table that the other process made.
- `beginBuild` registers the tables at the version it stages on.
- No stored-format change, and no change of the commit rules that the Lean models cover.

## Alternatives and Why Not?

- Look for the target's name in the query's logical plan: misses views, raw SQL, and aliases of the same database unless each is handled.
- Always check from the version registered before the query: saves that don't read their target would get new conflicts.
