# L-Store garbage collection and dropped-table recovery

Follow-up to [2026-12-05-lstore-expiry.md](2026-12-05-lstore-expiry.md) (PR #2866), within phase 2 of [2026-12-05-lstore-reliability.md](2026-12-05-lstore-reliability.md). Two PRs: garbage collection first, then `restore table`.

## Goals

- Storage holds only what some retained version, snapshot, branch, or recoverable dropped table needs: no leftovers from failed or discarded writes, stale staging, dropped branches, or old roots.
- A table dropped by mistake can be restored in one call, with its history, for a guaranteed period, even under a short retention policy for ETL tables.

## Background

- #2866 deletes files that the log names and that no retained version reads. Files the log never names stay forever: data files of failed, discarded, or crashed transactions, staging changesets of abandoned blocks, logs and roots of dropped branches, superseded roots and their partition sets, and old retention records.
- Today a dropped table can be read back with `create table t clone t at version <before the drop>` while that version is retained. The user has to find the version in `system.commits`, the clone starts a new history, and with `set_retention(days: 0)` the files are gone at the next expiry.
- ETL tables are recreated with `save to`, which retires files but is not a drop. So a longer protection for drops does not slow down storage reclaim for recreated tables.

## Design

Lane: Standard (deletes user data; a non-reserved `restore` statement and a system table).

User flow, garbage collection:

- Nothing to schedule: `call expire()` (and automatic expiry after writes) also removes garbage older than a grace period (default 3 days, longer than any write or transaction block). `call remove_orphans()` and `wvlet catalog remove-orphans <path>` run just that part.
- The result row adds orphan files and bytes deleted, stale staging changesets discarded, and dropped branches removed.

User flow, recovery:

- No new reserved keywords: `restore` is a non-reserved keyword, like `call`, so a table or column named `restore` still works. The listing is a system table.
- `from system.dropped_tables` lists dropped tables still recoverable: name, table id, dropped at version and time, row count, and when it stops being recoverable.
- `restore table orders` restores the most recently dropped `orders` as a commit, with its table id, so `show versions in orders` and `at version` reads continue across the drop. `restore table orders as orders_old` restores it under another name when `orders` exists again.
- `restore table orders at version 120` rolls a live table back to an older version (or restores a dropped one as of that version), also as a commit, so a bad `save to` or `delete` is undone the same way.
- After the recovery period, `restore` fails with `VERSION_EXPIRED`, naming the oldest version it can restore.

Decisions:

- **Dropped tables keep their files for a separate period**, `dropped_days` (default 7), counted from the drop and independent of `days`/`versions`, **but only the latest drop of each name**. `call set_retention(dropped_days: 30)` changes it; `dropped_days: 0` turns protection off. Expiry keeps that dropped table's files as read just before its drop until then.
- **A name dropped and re-created over and over** (an hourly `drop table orders` + `create table orders`): each new drop of `orders` supersedes the previous one, which then follows the regular window like any old version. Storage holds the live table, the latest dropped copy, and whatever `days`/`versions` keep, not one copy per run. An accidental drop followed by a re-create is still covered: that drop is the latest one until the name is dropped again. `system.dropped_tables` shows every incarnation still readable, with its table id and drop version; `restore table orders` takes the latest, and `restore table orders at version 120` takes the table named `orders` at version 120, whichever incarnation that was.
- **Undrop is a commit** that re-adds the table row (same id, name, schema, properties) and its files as of the version before the drop. It conflicts only with a concurrent create of the same name. A clone of the dropped table, or a branch, is unaffected.
- **Garbage = files under `data/`, `partition_sets/`, `staging/`, `root/`, and `retention/` that no branch's log, retained root, or latest retention record names, and that are older than the grace period** by their storage modification time. Stale staging changesets are discarded before their files are considered. A dropped branch's log and roots go once its drop is older than the grace period.
- **Superseded roots**: keep the latest root per branch and any at or above the floor; older roots and their partition sets are garbage.
- **Lean first**: extend `WvletFormal/LogCatalog/Expiry` so a dropped table's reads before its drop are kept until `dropped_days`, and a restore reads the same files as before the drop. Orphan removal needs no model change (it only deletes paths no log names); a test lists every path a model run names and checks none is deleted.
- Tests: crashed and discarded writes leave files that go after the grace period and not before; a dropped table survives `days: 0` expiry and restores with its history; restore fails after `dropped_days`; `restore … as` and `restore … at version` on a live table; a table named `restore` still parses; an hourly drop-and-recreate loop keeps one dropped copy, and `at version` restores an earlier incarnation inside the window; a dropped branch's log goes.

## Alternatives and Why Not?

- **`undrop table`**: covers only drops; `restore table … at version` also undoes a bad write, as Delta's `RESTORE TABLE` does.
- **`call undrop(...)` procedure**: works, but recovery is common enough to deserve a statement, and a non-reserved keyword costs no identifier.
- **`show dropped tables`**: needs a two-word `show` form; `system.dropped_tables` can be filtered and joined like the other system tables.
- **Recover with `clone … at version` only**: works today, but needs the version and breaks history, and short retention removes it.
- **Protect every drop for `dropped_days`**: a drop-and-recreate pipeline would keep one copy per run for the whole period, undoing expiry.
- **Count drops under the normal window**: ETL databases that set `days: 0` would lose every accidental drop at the next write.
- **Delete orphans with no grace period**: would delete the files of a write that is still running.
