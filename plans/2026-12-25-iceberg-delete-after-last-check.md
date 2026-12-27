# Iceberg: keep a delete that lands between the last check and the commit

## Goals

- No copy-on-write write of wvlet to an Iceberg table brings back a row that another engine deleted, whenever that delete commits.
- Writes beside plain appends still commit.

## Background

- An engine that deletes merge-on-read (Spark, Trino) adds a delete file and leaves the data file in the table. A replace of that data file by path then still succeeds, and the new copy holds the deleted rows again.
- wvlet checks for such deletes right before its commit (#3901). uni rebases a commit that loses a race onto any newer snapshot, so a delete in that last moment is missed.
- It concerns `delete`, keyed `append to`, merge, incremental changes, and a replace of a table by its own rows. Hosted (REST) tables only take the last one.
- uni 2026.12.16 can commit only on an expected snapshot (`withExpectedSnapshot`), and says for sure that such a conflict didn't land.

## Design

Lane: Express. A fix with a clear diagnosis, and the auto-goal pre-approved it.

- Every commit that replaces given files expects the snapshot that the last check looked at.
- When another one is there, the check runs again on it. Only appends since: commit again. Deletes, other columns, or another table: `COMMIT_CONFLICT`.
- The data files are written once, before the check, so a try costs only metadata and appends rarely get in its way: up to 10 tries. A partitioned table, or one in a REST catalog that vends keys, writes its files again for each try: up to 4.
- A commit that may have landed is neither tried again nor called a conflict.
- Tests commit a real delete file at each step of every kind of write, on local and REST tables, and an update that would leave a key twice.

## Alternatives and Why Not?

- Let uni check for deletes when it rebases: smaller here, but needs a uni release.
- Fail on any other snapshot: simple, but a table that gets appends all the time could never be changed.
