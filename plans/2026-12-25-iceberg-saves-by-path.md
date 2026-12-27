# Iceberg saves by path keep rows that others commit

## Goals

- `from '<dir>' save to '<dir>' with format: 'iceberg'` never drops rows or columns that another writer committed while its query ran: it fails with `COMMIT_CONFLICT`.
- The same holds when only one side names the table by its folder: `from t save to '<dir>'`, `from '<dir>' save to t`.

## Background

- #3872 gave writes to warehouse and hosted tables this check. A folder read or written by its path had none.
- A test with a commit between the query and the write lost it in all 16 combinations of path, table, and change.

## Design

Lane: Express, a fix with a clear diagnosis that is pre-approved under the auto-goal run.

- A query of a write records the state of each Iceberg folder that it reads by path, as it does for warehouse tables.
- The save compares that state before its commit, and removes only the files that were read when the columns stay the same.
- Folders are compared without symbolic links and `..`, so any name of the folder counts.
- An append by path to a table with unique keys fails when the table changed after its keys were checked.
- A folder that the query didn't read is replaced whatever it holds, as before.

## Alternatives and Why Not?

- Comparing table ids instead of folders: a copied folder has the same id, so restoring a table from its copy would always fail.
