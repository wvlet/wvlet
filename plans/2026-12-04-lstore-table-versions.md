# See an L-Store table's versions, and manage databases from Get Started

## Goals

- A user who saved a table in an L-Store database can answer "which version is `nation` at, and when did it change?" with one obvious command, without knowing the catalog's system tables.
- Readers of Get Started learn that wvlet can create a database, save tables in it, and read them back at earlier versions; today that is only in the L-Store engine guide.

## Background

- A database version is a commit number shared by all its tables. A table's latest version is the version of the last commit that changed it.
- Today it is only in `from system.tables select name, last_change_seq`. The column name is internal (it comes from the catalog's incremental validation), and the user must know `system.tables` exists.
- `system.commits` (`tx_id, version, author, kind, time_millis`) does not say which tables a commit changed, so there is no per-table history.
- `describe mydb.nation` lists columns only (`column_name`, `column_type`); `system.catalogs` shows the database's version, not a table's.
- The catalog keeps every relation versioned, so the commits that changed a table can be found by reading its change record at each commit's version. No storage change is needed.
- `show tables` and `describe` have one output shape across DuckDB, Trino, and the wvlet engine; `show branches` is an L-Store-only show that the engine turns into a system relation.
- L-Store is not in any release yet (absent from v2026.12.0), so renaming one of its system columns breaks no released user.
- Several commits can land at one version (group commit), and a commit's `kind` is an internal op list for all the tables it touched (e.g. `retire_all,add_files`), so the per-table view has to be derived per version, not copied from `system.commits`.
- A parallel session is designing `import database|catalog 'path' [as x]`; this work leaves `import` alone, and the docs will use whatever form is on main when written.

## Design

Lane: Standard — new user-facing syntax (`show versions`) and a renamed system column.

User flow:

- After `save to nation` or `append to nation`, the user runs `show versions in nation` (or `show versions in mydb.nation`, as with `show columns in t`).
- They get one row per version that changed the table, newest first: `version`, `time`, `change`, `rows` (the table's row count at that version), and `author`.
- The top row is the current version; they read an older one with `from nation at version 7`, as today.
- A table that doesn't exist fails with the usual table-not-found error; on every SQL engine (DuckDB, Trino, Snowflake, …) `show versions` fails with "not supported".

Decisions:

- Add `show versions in <table>`, reusing the `show ... in <name>` form. It reads the session's current branch at the statement's version, like other reads.
- `change` is derived for this table by comparing it before and after the version: `create`, `append` (files only added), `replace` (all files replaced, as `save to`), `update` (some rows removed or rewritten), or `alter` (schema only). `author` and `time` come from the version's commits; when a group commit holds several, `author` joins the distinct authors and `time` is the latest.
- History follows the table, not its name: it continues across a rename, a dropped and re-created name starts a new history, and a clone's history starts at the clone (its source's earlier versions are listed with `show versions in <source>`). On a branch, the list is what the branch sees: the history up to the fork plus the branch's own versions.
- Rename `system.tables.last_change_seq` to `version` and add a `rows` column, so a query over all tables gets both without a join.
- Leave `describe` and `show tables` as they are: their shape is shared by every engine, and versions are data history, not structure.
- Give `system.commits` no `tables` column: it would need an array column, and `show versions` answers the per-table question.
- Fix `describe nation` right after another query in a script (PARTIAL_QUERY_NOT_FOUND). The cause isn't `use`: the parser reads `describe` as the pipe operator on the previous query (`from t describe`) and `nation` as a partial-query call. Reproduced on main with `show tables` or `from nation` on the line before; a `;` works around it. Fix: at the operator position, `describe` followed by a name starts a new `describe <table>` statement; a bare `describe` stays the operator.
- Docs in the same PR: the L-Store guide's "Read earlier versions" leads with `show versions`, plus `for-ai-agents.md`, the bundled skill's syntax reference, and the L-Store session contract in `design/engine.md`.
- Tests cover history across save, append, and delete, a cloned table, a branch, and the renamed column.

Part 2 (docs, separate PR after Part 1 merges, Express lane):

- Add a Get Started page "Save tables in a database" after the REPL page: create and use a database, `save to` / `append to`, `show databases` / `show tables`, `show versions`, `at version`, and a link to the L-Store guide.
- State up front that this needs the `wvlet` CLI (JVM), not the playground or the npm CLI.
- Keep `syntax/quick-start.md` playground-runnable; add one line there pointing to the new page.
- Before writing `import` examples, check main for the parallel `import database|catalog` change and use its form.

## Alternatives and Why Not?

- **`show history of t`**: reads well, but adds an `of` form that no other `show` uses; `versions` also matches the `at version` read.
- **`version` column in `show tables` / `describe`**: changes a shape every engine shares, and shows only the latest version, not history.
- **Keep `last_change_seq`, add `version` as an alias**: keeps the internal name on a feature that is days old.
- **Quick-start section instead of a page**: quick-start runs in the playground, which can't open an L-Store database.
