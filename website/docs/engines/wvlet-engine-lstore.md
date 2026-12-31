---
sidebar_label: Versioned Tables (L-Store)
description: "Keep Wvlet engine tables in a database folder where every commit is a version: read earlier versions, make snapshots, clones, and branches, commit several tables at once, and run the database on local disk or object storage."
---

# L-Store: versioned tables on the Wvlet engine

L-Store keeps the Wvlet engine's tables in a database folder where every commit is a numbered version. You can read any table as it was at an earlier version, name versions with snapshots, try changes on a branch, and commit writes to several tables at once, after checks, so readers never see half of an update.

For a first run, follow [Save Tables in a Database](../usage/databases.md). This page covers every feature and how to run a database.

## Create a database

No setup is needed. `create database` makes a database in a folder, and `use` makes it the current one:

```wvlet
create database 'data/mydb' if not exists   -- the alias is mydb, the folder's name
use mydb

from 'raw/orders.parquet'
save to orders                     -- mydb.main.orders, at a new version

from orders
where o_totalprice > 1000
append to big_orders               -- the next version
```

With `if not exists`, the same script works on every run: it creates the database on the first run and opens it on later ones. Without it, `create database` fails when the folder already holds a database. To open a database that must already exist, use `import database 'data/mydb'`, which fails when the folder holds none.

The alias defaults to the last part of the path, so `'data/mydb'` is `mydb` and `'archive.duckdb'` is `archive`. Add `as <alias>` to choose another name, or when that part isn't a plain name such as `2024-sales` or `sales.v2`.

- Each write commits at one database version. A write that conflicts with another writer's change, such as a `delete` after another session appended to the same table, fails instead of losing rows. Two `append to ... on` that insert the same new key conflict too, so a key is never inserted twice.
- Tables are in schema `main` unless you [create other schemas](#schemas), so `mydb.orders` and `mydb.main.orders` name the same table, and after `use mydb` so do `orders` and `main.orders`.
- `drop table` removes a table from the database but keeps its files, so earlier versions stay readable.

### Make it the default

To skip `create database` and `use` in every script, set `lstore` to the folder (or an `s3://`, `gs://`, or `az://` URI) in the `wvlet` connector of your profile (`~/.wvlet/profiles.json`), in place of `warehouse`:

```json
{
  "profiles": [
    {
      "name": "local",
      "connectors": [
        { "name": "wvlet", "type": "wvlet", "properties": { "lstore": "data/mydb" } }
      ]
    }
  ]
}
```

Sessions of this profile then open the database at the start, creating it if the folder is empty, and `wvlet build` saves its models there, committing them at one version (see [Builds](#builds)).

:::note
L-Store databases work in every `wvlet` CLI (JVM, npm, and native), on local folders, and the CLIs open each other's databases. The browser playground doesn't open them.
:::

## Group tables in schemas {#schemas}

A database can group its tables in schemas, such as `sales` and `crm`, and still commit them together: a `transaction` block or a build that writes to several schemas commits one version, and time travel and branches cover every schema.

```wvlet
create schema mydb.sales
from 'raw/orders.parquet'
save to mydb.sales.orders          -- a table of schema sales

show schemas in mydb               -- main, sales, and system
rename schema mydb.sales to crm    -- its tables move with it: mydb.crm.orders
drop schema mydb.crm               -- fails while it has tables
drop schema mydb.crm with cascade: true   -- drops the schema and its tables in one commit
```

- `main` always exists: it can't be created, dropped, or renamed, and `mydb.t` means `mydb.main.t`. Schema names are unique ignoring case, and `system`, `information_schema`, and names starting with `$` are reserved.
- A table name is unique within its schema, so `mydb.main.orders` and `mydb.sales.orders` are two tables. `rename table mydb.main.orders to mydb.sales.orders` moves a table to another schema, and `restore table` restores into the schema its target names.
- After `use mydb`, `sales.orders` names `mydb.sales.orders`, and `create schema sales` creates it in `mydb`. With the connector's `lstore` property, `create schema sales` creates it in the connector's database, whose tables are `sales.<table>`.
- `drop schema … with cascade: true`, `create schema`, and `rename schema` inside a `transaction` block or a build commit with the block's other writes.
- `from system.schemas` lists the schemas by `schema_id` (null for `main`), and `system.tables` and `system.dropped_tables` show each table's `schema`.

## Read earlier versions

The database numbers its commits 1, 2, 3, and so on, across all of its tables. `show versions in` lists the versions that changed a table, newest first, so the top row is its current version:

```wvlet
show versions in orders
```

After `save to orders`, an `append to orders`, and a `delete`:

```
┌─────────┬────────────────────────────┬────────┬───────────┬────────┬─────────┐
│ version │            time            │ change │ row_count │ author │ expired │
│  long   │         timestamp          │ string │   long    │ string │ boolean │
├─────────┼────────────────────────────┼────────┼───────────┼────────┼─────────┤
│       3 │ 2026-12-04 23:13:25.408+00 │ update │         2 │ wvlet  │ false   │
│       2 │ 2026-12-04 23:13:25.241+00 │ append │         3 │ wvlet  │ false   │
│       1 │ 2026-12-04 23:13:25.172+00 │ create │         2 │ wvlet  │ false   │
├─────────┴────────────────────────────┴────────┴───────────┴────────┴─────────┤
│ 3 rows                                                                       │
└──────────────────────────────────────────────────────────────────────────────┘
```

- `change` says what the version did to this table: `create`, `append`, `replace` (all rows replaced, as `save to` does), `update` (rows deleted, as `delete` does), `alter` (a schema change, as `reshape` makes), `rename`, `properties`, `restore` (as `restore table` does), or `rewrite` (small files merged, with the same rows).
- `row_count` is the table's row count at that version. It is null when a keyed upsert may have replaced rows that are still in the table's files, until the files are compacted. The `row_count` of `system.tables` and `system.dropped_tables` is, too.
- `expired` is true for a version that [retention](#retention-and-expiry) no longer keeps. Its `row_count` is null.
- History follows the table across a rename. A dropped and re-created name starts a new history, and a clone's history starts at the clone.

Every version within the [retention window](#retention-and-expiry) (7 days by default) stays readable:

```wvlet
from orders at version 120         -- the rows of version 120
```

In SQL files, write `FOR VERSION AS OF`:

```sql
select * from orders FOR VERSION AS OF 120
```

To find a version, read the database's own catalog. `tables`, `schemas`, `columns`, `partitions`, `partition_stats`, `partition_sets`, `partition_set_stats`, `snapshots`, `commits`, `changesets`, and `dropped_tables` take `at version` too; `catalogs`, `branches`, and `roots` always show the current state:

| Table | Lists |
| --- | --- |
| `system.commits` | Commits: `version`, `author`, `kind`, and `time_millis` |
| `system.changesets` | One row per committed transaction, newest first: `version`, `tx_ordinal` (its order within the version), `tx_id`, `author`, `time`, and `relations`, the tables, schemas, and snapshots it changed as `[id, name, kind, change]` (see [Changesets](#changesets)) |
| `system.tables` | Tables, with each one's `schema`, latest `version`, and `row_count` |
| `system.schemas` | [Schemas](#schemas), by `schema_id` (null for `main`) and `name` |
| `system.columns` | Columns of each table |
| `system.partitions` | Data files of each table, with `rows`, `bytes`, and the CRC32 `checksum` that [`check`](#check) verifies (null for files written before databases kept checksums) |
| `system.partition_stats` | Min, max, and null count of each column of each data file |
| `system.partition_sets` | Partition sets: Parquet files that list the data files of a large write |
| `system.partition_set_stats` | Min, max, and null count of each column over each partition set |
| `system.snapshots` | Named snapshots |
| `system.dropped_tables` | Dropped tables that [`restore table`](#restore) can still restore |
| `system.catalogs` | Imported databases, with their path, version, and whether each is current |
| `system.branches` | Branches (also `show branches`) |
| `system.merge_conflicts` | Conflicts of the [merges](#merge) staged into the current branch |
| `system.roots` | Partition sets of the latest root, which [catalog compaction](#compaction) writes: `root_version`, table, `path`, `state` (`live` or `history`), `files`, and `rows` |

```wvlet
from system.commits
order by version desc
limit 5
```

### Changesets

Each committed transaction is a changeset. Several transactions can commit at one version when writers commit at the same time, so `tx_ordinal` orders them within it, in the order they were applied. `system.changesets` shows what each one did:

```wvlet
from system.changesets
select version, tx_ordinal, author, relations
limit 10
```

- `change` in `relations` is `create`, `drop`, `rename`, `alter` (a schema change), `append`, `delete`, `update` (rows deleted and added in one transaction), `replace` (every row replaced or removed, as `save to` and `truncate` do), `rewrite` ([merging small files](#rewrite-files), which keeps the rows), `restore` (a [restore](#restore)), or `properties`, as `show versions` names them, joined by commas when a transaction did several to one table.
- `message` is the commit's message, if it has one. `merge_from` is the branch and version a merge took its changes from, such as `dev@12`, and null for other commits.
- `metadata` is what the writer recorded about the transaction, as `[key, value]` pairs such as `[['attempt', '2'], ['task', 'load']]`, and null when it recorded nothing. Programs that write through the engine's API can set it. After the first commit with metadata, wvlet releases before the one that added it can't open the database.
- For versions whose log entries [expiry](#retention-and-expiry) deleted, only the commit is known: their `tx_ordinal`, `relations`, and `metadata` are null. At the oldest version still listed with its `relations`, the name of something it dropped can be null.

### Row changes

`changes(t, from: v)` reads the rows a table gained and lost after version `v`, one transaction at a time in commit order. `v` is the last version you already have; find it with [`show versions in t`](#read-earlier-versions) or `system.changesets`:

```wvlet
from changes(orders, from: 120)
select order_id, status, _change, _version
```

- Each row has the table's columns, then `_change` (`insert` or `delete`), `_version`, `_tx_ordinal`, `_tx_id`, `_author`, and `_time` of the transaction that made it.
- `to: 130` stops at version 130; without it, `changes` reads up to the version the statement reads.
- A copy-on-write `delete` rewrites a file, and the rows it keeps cancel out, so only the deleted rows appear. Merging small files ([`rewrite_files`](#rewrite-files)) changes no row and appears nowhere.
- `key: [order_id]` (or `key: order_id`) pairs a deleted and an inserted row of one key in one transaction as `update_before` and `update_after`. Without `key`, a table with one declared key (`primary key` or `unique`) pairs by it, and otherwise a keyed upsert (such as an OLTP mirror cut) pairs by the key of its delete files.
- Tables with delete files work too: a keyed upsert's delete file shows as deletes of the older rows it hides, and merging files that applies delete files changes nothing.
- `net: true` sums the whole range: each row that differs between the two versions once, with null transaction columns. It works even after expiry deleted the log entries in between.
- A result is a table: filter, join, aggregate, or `save to` it like any other.
- From a shell, [`wvlet changes <database> <table> --from <v>`](../usage/cli-reference.md#wvlet-changes) prints the same rows as JSON lines, or with `--format debezium` as Debezium-style envelopes (`before`, `after`, `op`, `source`, `ts_ms`); `--sink <uri>` sends them to a webhook or a Kafka topic instead.
- Every row reads in the table's columns at the end of the range, even across [`reshape`](#columns): a renamed column keeps its values under its new name, an added one is NULL in older rows, a dropped one is gone, and a widened one is read in its new type. A schema change itself has no rows. A type change that rewrites the files shows each row as an update of that column when a key is known, and otherwise as a delete and an insert.
- A [`restore table`](#restore) shows as the rows it removes and brings back. Restoring a dropped table shows its rows as inserts, when `from` is after the drop.
- Inside a range, each `update_after` row comes right after its `update_before` row.
- `changes` fails when the range holds a drop of the table, or a replace by another table of the same name. A `from` older than the retention window fails with `VERSION_EXPIRED`, as does a `from` whose log entries expiry deleted (use `net: true`). It needs an L-Store table and the wvlet engine.

### Subscriptions

A subscription remembers where a consumer of changes is, so you don't have to keep the version yourself, and keeps the changes after it from expiring:

```wvlet
create subscription etl on orders, customers   -- starts at the current version
from changes(orders, since: subscription 'etl')
advance subscription etl to version 130         -- after you processed the changes up to 130
```

- `since: subscription 'etl'` reads the changes after the subscription's version, up to the version the statement reads. Reading doesn't move it: `advance subscription` does, after your consumer has written what it read, so a consumer that crashes in between reads the same changes again.
- Without `on`, a subscription follows every table of the database. It can also follow a [workspace](#workspaces), waking on its commits. It belongs to the current [branch](#branches).
- While a consumer keeps up, [expiry](#retention-and-expiry) keeps every file and log entry its next read needs, whatever the retention window says.
- A consumer that falls more than `max_lag` behind (7 days by default; `create subscription etl on orders with max_lag: '3 days'`) makes its subscription stale: expiry stops keeping its changes, and reads and advances fail with `SUBSCRIPTION_EXPIRED`. Drop it, create it again, and rebuild what it fed. A consumer of a table that doesn't change never lags.
- `show subscriptions` (or `from system.subscriptions`) lists each one's `tables` (`*` for every table), `version`, `state` (`live` or `stale`), `max_lag_millis`, and `lag_millis`, how far its consumer is behind now.
- From a shell, [`wvlet changes <database> <table> --subscription etl [--follow]`](../usage/cli-reference.md#wvlet-changes) writes the changes as JSON lines and advances the subscription after each batch.
- An [incremental model](../syntax/model-pipelines.md#when-a-model-rebuilds) reading a table of this database from another one keeps a subscription named `model-...` here, which its builds advance and `drop table` of the model removes.
- `drop subscription etl` removes one. On a server with an access policy, creating, advancing, dropping, and showing subscriptions needs an admin.

## Snapshots and clones

A snapshot names a version, so you don't have to remember its number:

```wvlet
create snapshot month_close        -- name the current version
from orders at snapshot month_close
```

A clone is a new table with the rows of a table at some version. No data is copied:

```wvlet
create table orders_test clone orders at version 120
```

A clone stays in its source table's database.

## Branches

A branch is a writable copy of the connector's database that costs nothing to make: it shares the data files and the history up to the version it starts from, and its own commits stay off `main`. Use it as a sandbox, for example for an agent, and drop it when you are done. You can [merge](#merge) a branch's workspace files back, but not its tables.

```wvlet
create branch exp                  -- from the current branch at its latest version
create branch old at version 120   -- or from an older version
use branch exp                     -- reads and writes now go to exp

from 'raw/orders.parquet'
save to orders                     -- main doesn't see this

from orders at branch main         -- read main without switching
use branch main
show branches                      -- name, parent, fork_version, version, current,
                                   -- last_commit_millis, own_files, own_bytes
drop branch exp
```

- Versions keep counting on a branch: one started at version 120 commits 121, 122, and so on, independent of `main`'s.
- `drop branch` refuses `main`, the branch that your session or another session of the same server uses, and a branch that other branches start from.
- `from system.tables at branch exp` reads a branch's catalog.

### Find forgotten branches {#forgotten-branches}

A branch keeps the data files it wrote, and the files its retained versions read, until you drop it. Files it shares with `main` cost nothing extra, but files written on it, and files `main` has since replaced that it still reads, stay as long as it exists. `show branches` shows what each branch costs:

- `last_commit_millis`: when the branch was last written (its latest commit, or its creation when it has none), in milliseconds since the epoch, like `system.commits.time_millis`.
- `own_files`, `own_bytes`: the data files only this branch reads (its retained versions and the snapshots made on it), which dropping it frees.

```wvlet
-- Branches not written for 30 days, largest first
from system.branches
where last_commit_millis < 1764547200000
order by own_bytes desc
select name, own_bytes
```

After `drop branch`, the next expiry deletes the files `main` replaced that the branch still read, and removes the files written on the branch as [garbage](#garbage-collection), once they are older than 3 days. Two cases free more than the numbers show:

- A branch that other branches start from can't be dropped until they are, and the files it shares with them count toward none of them.
- Files that only two branches share (siblings forked after the same writes) count toward neither, so dropping both frees more than the sum of their `own_bytes`.

## Workspaces: versioned files {#workspaces}

A workspace keeps files, such as notes, configs, models, or a run's outputs, in a database next to its tables. Every `put` and `remove` is a commit, so the files have the same versions, history, and retention as the tables:

```wvlet
create workspace docs                                 -- named like a table: prod.main.docs
put 'notes' to docs with message: 'first import'      -- a local folder's files, paths kept below it
put 'out/**/*.json' to docs/'runs/'                   -- a glob's matches under folder runs/
put 'out/report.md' to docs/'reports/latest.md'       -- one file at a path
remove docs/'tmp/', docs/'old.md'                     -- a folder (ending in /) and a file; docs/'/' removes all
drop workspace docs                                   -- restore table docs brings it back while retention keeps it
```

- `put` reads local files, uploads the changed ones, and commits them as one version. Files whose content, mode, and metadata equal their entries are skipped, and when none changed nothing is committed, not even the message.
- Paths are relative, separated by `/`, and can't hold `.` or `..` parts. A workspace and a table can't share a name; names are compared ignoring case.
- On a server with an access policy, `put` reads local files and needs an admin, as `from 'file.parquet'` does. A workspace is secured as a table of its name: `put` and `remove` need `write`, reads need `read`.

Read the files as tables:

```wvlet
from docs                                  -- one row per file: path, bytes, sha256, content_type, mode, metadata, object_path, version
from docs at version 120                   -- the files as of a version
from files(docs, 'notes/')                 -- only the paths a glob matches: * and ? within a folder, ** across folders, a trailing / for a folder
from read_text(docs, '**/*.md')            -- the columns of files(...), then text, each file as UTF-8
from read_bytes(docs, 'img/*.png')         -- then base64, each file's bytes in Base64
```

`version` is the version that last wrote the file, and `object_path` the object that holds its bytes in the database folder.

### Small files and repack {#repack}

A commit stores files under 256 KB together in pack objects of up to 64 MB, and each larger file in an object of its own. A commit of 10,000 small files then makes a few uploads instead of 10,000, and a clone downloads a few objects. Reads fetch only a file's range of its pack.

When most files of a pack are replaced or removed, the pack still holds their old bytes for older versions. `repack` moves the live files of such packs, and small files stored one per object, into new packs:

```wvlet
call repack('docs')                        -- one commit; returns {"version","objects","entries","bytes_before","bytes_after"}
```

- It rewrites a pack when its live files take less than half its bytes. Contents, SHA-256, modes, and metadata stay the same, so `show log` and `changes(docs, ...)` show no change.
- The old packs are deleted once [expiry](#retention-and-expiry) no longer keeps a version that reads them. A workspace with long retention gains nothing from a repack until then, and one that keeps every version (`retention.days = inf`) refuses it.
- It commits at most 256 MB of files at a time, so a large repack is several commits.
- On `main` of a workspace with `main_commits: 'merges'`, run it on a branch and merge, as for any change.
- A working copy whose files a repack moved commits as before: see [working copies](#working-copies).
- From a shell: `wvlet workspace repack <database path> <workspace>`.

### History and diffs

```wvlet
show log in docs                           -- the commits that changed docs, newest first: message, added, modified, deleted, paths
from changes(docs, from: 120)              -- each path change after version 120, per transaction
show diff in docs from version 120 to version 130  -- the net changes: changes(docs, from: 120, to: 130, net: true)
from system.workspace_log                  -- the log of every workspace; system.workspace_files lists every file
from blame(docs, 'notes/*.md')             -- each line of the matching text files with the commit that last changed it
```

- A row of `changes(docs, ...)` has `path`, `old_mode`, `new_mode`, `old_sha256`, `new_sha256`, `old_object_path`, `new_object_path`, and `bytes` (the new size, or the old one for a delete), then the [change columns](#columns) with `_change` set to `add`, `modify`, or `delete`.
- Files are compared by content, mode, and metadata, so moving bytes into another object changes nothing, and a file put back as it was is no change.
- A row of `blame(docs[, 'glob'])` has `path`, `line` (from 1), `text`, then `version`, `tx_ordinal`, `tx_id`, `author`, `time`, and `message` of the commit that last changed the line. Binary files are left out. Lines are matched by a line diff of each version, along the branch's own history: a line that came in by a merge names the merge, and a renamed file starts over. A line older than the history the database keeps names the version before it, with null commit columns.
- Within a transaction each change is taken against the state the earlier ones left. `net: true` compares the two versions directly: `_version` is the last version, and the other transaction columns are null.
- `from` older than the retention window fails with `VERSION_EXPIRED`, as does a `from` whose log entries expiry deleted (use `net: true`).
- `show log` lists the commits whose log entries are still kept.

### Merge branches {#merge}

Agents and people can each change files on a [branch](#branches) of their own, then merge it back:

```wvlet
create branch dev
use branch dev
put 'notes' to docs
use branch main
merge branch dev with message: 'take the notes of dev'  -- or, from any branch: merge branch dev into main
```

A merge compares both branches with the version they last had in common, for each file:

- A file only one branch changed takes that branch's version. If both changed a text file, their changes merge by lines.
- Workspaces created, renamed, or dropped on the merged branch are created, renamed, or dropped too.
- Everything lands as one commit. If the target branch moves meanwhile, the merge runs again from its new version.

When both branches changed the same lines, or one deleted a file the other changed, `merge` fails with `MERGE_CONFLICT` and commits nothing. It keeps the merge staged until you settle each conflict:

```wvlet
from system.merge_conflicts                  -- merge_id, operation, source, workspace, path, reason, text with git's conflict markers, ...
resolve docs/'a.md' using ours               -- keep the target branch's version
resolve docs/'b.md' using theirs             -- take the merged branch's version; base: the one both started from
resolve docs/'c.md' using 'fixed/c.md'       -- or a local file you edited
abort merge                                  -- or drop the merge
```

- The last `resolve` commits the merge. Run these on the branch the merge goes to.
- If a branch changes a file again after you settled it, the file conflicts again.
- A staged merge expires after about 3 days. Merge again to start over.
- When several staged merges have the same conflict, name one: `resolve docs/'a.md' using ours with merge_id: '<id>'` or `abort merge '<id>'`.

#### Settle conflicts with a resolver {#merge-resolver}

A resolver is a command, such as a coding agent or a script, that settles a merge's conflicts as soon as they appear, so a fleet of agents doesn't wait on a person:

```wvlet
merge branch dev with resolver: 'python3 resolve.py'
```

- The command runs with `sh -c` when the merge conflicts. It reads one JSON object per conflict on standard input: `merge_id`, `workspace`, `path`, `reason`, and `base`, `ours`, `theirs`, and `text` (with git's markers) as UTF-8 text, null for a missing side or a binary file.
- It writes one JSON object per conflict it settles: `workspace`, `path`, and `using` (`ours`, `theirs`, or `base`), `text`, or `base64` with the file's content. Each counts as a `resolve`, so a text that still has conflict markers is refused.
- When it settles every conflict, the merge commits. Conflicts it leaves out stay staged, and the merge fails with MERGE_CONFLICT as without a resolver. A command that exits non-zero or runs over 10 minutes fails the merge, which stays staged.
- The resolver runs where Wvlet runs, as user code: it is refused where user-defined functions are off (`udf.enabled = false`, as on a server).

Merges work on files only. A merge fails, and names the table, when either branch changed a table since the version they had in common. Keep workspaces you want to merge in a database of their own.

To let `main` change only by merges, set `main_commits`. A `put`, `remove`, or working copy commit on `main` then fails:

```wvlet
create workspace docs with main_commits: 'merges'
call set_workspace('docs', main_commits: 'direct')   -- change it later
```

A workspace that holds source code keeps its whole history, as a git repository does. `template: 'source'` sets both `main_commits: 'merges'` and `retention_days: 'inf'`, which keeps every version of the workspace from its creation, whatever the database's retention:

```wvlet
create workspace src with template: 'source'
```

From the shell, `wvlet workspace create <database path> src --template source` does the same.

With an access policy on a server, `merge`, `resolve`, `abort`, `revert`, `cherry-pick`, and `rebase` need an admin.

### Sync with a git repository {#git-sync}

A source workspace can sync both ways with a git branch, so people keep using git and pull requests while agents commit on L-Store branches. Make the workspace with `--template source`, then run a round:

```bash
wvlet workspace create ./db src --template source
wvlet workspace sync ./db src --remote https://github.com/org/repo.git --branch main
```

Each round does three things:

- It imports the branch's new commits (first parents only) as changesets on branch `github_main` (for git branch `feature/X`: `github_feature_x_` and a short hash), each with a `Git-Commit: <sha>` trailer, then merges that branch into `main`. A conflict stays staged as any merge's: settle it with `merge-resolve`, and the next round exports the result.
- It exports `main`'s new changesets as git commits, each with a `Wvlet-Changeset` trailer. Changesets without a message fold into the next one with a message. A merge of imported commits that changed nothing else exports nothing; one with changes on both sides becomes a git merge commit.
- It pushes only when the branch hasn't moved since the round read it. When someone pushed meanwhile, the round imports again and retries. When the remote refuses the push although the branch hasn't moved, such as to a protected branch, the sync stops with the remote's message.

Every commit crosses once, even after a crash or when two rounds run at once. The first round imports the whole branch into an empty workspace, or exports the whole workspace into an empty repository. When both have history, it stops unless you pass `--allow-unrelated`, which merges the two; paths both sides added differently conflict.

Symlinks, submodules, and paths a workspace can't hold are skipped with a warning. The round's bookkeeping is the table `src$git` on each branch; names ending in `$git` are reserved for it, and merges leave these tables out. `sync` runs `git` (it keeps a mirror under `~/.cache/wvlet/git`) on the JVM and native CLIs, and uses the credentials your `git` has.

To keep syncing, add `--every` or `--follow`:

```bash
wvlet workspace sync ./db src --remote https://github.com/org/repo.git --every 5m
wvlet workspace sync ./db src --remote https://github.com/org/repo.git --follow
```

- `--every <duration>` (`30s`, `5m`, `1h`, or `2 hours`) runs a round that often.
- `--follow` also runs a round as soon as the workspace changes on `main`, so new changesets reach git within a second or so. It checks the remote every minute, or every `--every`. It waits on a subscription of the workspace named `git_` and a hash, which it creates and advances itself.
- A round that fails because `git` or the remote failed is tried again at the next check. Merge conflicts stop the loop: settle them, then start it again.

#### Sync through the GitHub API {#git-sync-api}

Where no `git` binary is installed, such as in a sandbox, `sync` talks to GitHub's Git Database API instead. `--via api` picks it; without `--via`, `sync` uses `git` when it is installed, and otherwise the API for a github.com remote (or one with `--api-url`).

```bash
export GITHUB_TOKEN=...   # a token that can write the repository's contents
wvlet workspace sync ./db src --remote github.com/org/repo --via api
```

- The token comes from `GITHUB_TOKEN`. It goes only into request headers, never into a commit, a mirror, or `src$git`.
- The API needs no clone: a round reads the commits and trees it needs, and uploads only the files the repository doesn't hold yet.
- GitHub allows about 80 writes a minute, so a round paces itself and waits out rate limits. Large rounds take longer but finish.
- `--api-url` sets the API's address for GitHub Enterprise (default `https://<host>/api/v3`).
- The API can't write to an empty repository: push a first commit with git, or run the first round with `--via git`.
- The API gives commit times in UTC, so an imported commit keeps its time but not its time zone.

#### Large files with Git LFS {#git-sync-lfs}

GitHub refuses files over 100 MB. When a repository tracks a path with Git LFS in `.gitattributes` (`*.bin filter=lfs diff=lfs merge=lfs -text`), `sync` stores such files on the LFS server and commits a pointer, as `git lfs` does:

- On export, a file over `--lfs-threshold` (default `50MB`) that `.gitattributes` tracks is uploaded to the LFS server and exported as a pointer. The server reports the files it holds already, so an unchanged file is never uploaded twice. A file over the threshold that LFS doesn't track is skipped, with a warning in the round's output.
- On import, each pointer at a tracked path becomes the file it points to, downloaded from the LFS server, so the workspace holds the files, not pointers. When the server can't be reached, the round fails, and the next round tries again.
- The LFS server is `<remote>.git/info/lfs` for an HTTPS or SSH remote, as `git lfs` finds it; `--lfs-url` sets another one. Both `--via git` and `--via api` use it, with no `git lfs` installed. `GITHUB_TOKEN` authorizes the default endpoint of a GitHub remote (github.com, `--via api`, or `--api-url`); it never goes to another LFS server.

### Clone, fetch, and push with git {#git-remote}

To work on a workspace with git directly, with no git server in between, clone it through `git-remote-wvlet`, which the JVM package installs next to `wvlet`. The URL is `wvlet::<database>#<workspace>`, where the database is a folder (an absolute path) or an `s3://`, `gs://`, or `az://` URI:

```bash
git clone 'wvlet::/data/db#src' src
cd src
git switch -c fix_typo
# edit, then
git commit -am "Fix a typo"
git push origin fix_typo
```

- The clone has one git branch per L-Store branch that has the workspace, and checks out `main`. Its commits are the ones `wvlet workspace sync` exports, so a clone and a synced repository agree on commit ids. A changeset that came from git keeps the commit id it had, unless the commit was signed or a merge.
- `git fetch` brings only the new commits.
- `git push` turns each pushed commit into one changeset on the branch, with a `Git-Commit: <sha>` trailer. A new branch starts at the commit it was based on. A later fetch, here or in another clone, gives back the same commit ids.
- A push fails with `fetch first` when the branch's workspace changed since your last fetch: `git pull --rebase`, then push again.
- A push is refused for a merge commit (rebase or squash the branch), for a git branch name that isn't an L-Store branch name (`[a-z_][a-z0-9_]*`), and for `main` of a workspace that takes changes only by merges (`--template source`): push a branch, then merge it.
- Files over the LFS threshold that `.gitattributes` tracks come as Git LFS pointers, as `sync` exports them, and pushed pointers become the files they point to. A pushed commit comes back as git-lfs wrote it: every file `.gitattributes` tracks is a pointer, whatever its size. The helper reads its LFS settings from git's configuration: `lfs.url` (or `remote.<name>.lfsurl`) names the LFS server, and `wvlet.lfsThreshold` the threshold (default `50MB`), as in `git clone -c lfs.url=https://lfs.example.com/repo -c wvlet.lfsThreshold=50MB 'wvlet::/data/db#src' src`. With `lfs.url` set, `git lfs` in the clone uses the same server. The helper sends no credentials to it. Without an LFS server, such files are skipped, and a push of a pointer fails.
- Tags, branch deletes, symlinks, and submodules aren't supported. The helper runs on the JVM CLI; its state is under `.git/wvlet/` of the clone.

### Revert and cherry-pick {#revert}

A changeset is a version, or one transaction of it (`version.tx_ordinal`, as `show log in docs` lists them). Undo one, or apply it to another branch, as a new commit on the current branch:

```wvlet
revert changeset 12                                 -- undo version 12's file changes
revert changeset 12.1 with message: 'undo the fix'  -- only its transaction 1
cherry-pick changeset 30 from branch dev            -- apply a changeset of branch dev here
```

- Each file merges as in a merge, with the changeset's versions as the base: later changes to the same file stay, and their lines merge. When they overlap, the revert or cherry-pick is staged, and you settle it with `resolve` or drop it with `abort merge`, as a merge.
- Running it again when nothing would change commits nothing.
- Only changesets that put or remove files can be picked. A changeset that creates, drops, or renames a workspace, or changes a table, fails, and so does picking one transaction when another transaction of the same version changed the same file.
- On a `main` that takes only merges, revert on a branch, then merge it.

### Rebase {#rebase}

A rebase replays a branch's changesets on top of another branch's latest version, so its history reads as if it had started there:

```wvlet
rebase branch dev onto main as dev2   -- a new branch dev2 from main, with dev's changesets cherry-picked in order
rebase branch dev onto main           -- re-create dev itself with the result
```

- Each version of `dev` since it last met `main` becomes one commit with its messages. Merges of versions `main` already has are skipped.
- On a conflict, the rebase stops with that version staged on the new branch. `use branch dev2`, settle it with `resolve`, then run the same `rebase` again to go on.
- Without `as`, a conflict leaves `dev` as it was: rebase it `as` another branch to settle the conflicts. `dev` is re-created only when no other branch starts from it and nobody committed to it during the rebase, as a new branch of the same name. If that step fails, the error names the branch `dev_rebase_…` that holds the result.
- As with cherry-pick, a branch whose changesets create, drop, or rename workspaces, or change tables, can't be rebased: merge it instead.

### Working copies {#working-copies}

To edit files with editors, agents, or other tools, clone a workspace into a local folder, then commit and pull with [`wvlet workspace`](../usage/cli-reference.md#wvlet-workspace):

```bash
wvlet workspace clone data/prod docs docs-wc
# edit files in docs-wc with any tool
wvlet workspace commit -m 'Update notes' --dir docs-wc
```

- The folder holds one version of a branch plus your edits. `commit` makes one commit of every changed file. If another writer changed one of those files since your folder's version, `commit` fails, and you run `pull` first. Nothing is overwritten silently.
- `pull` merges text files by lines, as `git merge-file` does. Overlapping edits leave conflict markers, and `resolve` marks them done.
- On macOS and Windows, `Notes.md` and `notes.md` are one file. `clone` refuses a workspace with two such names and lists them: rename one in the workspace first. When a `pull` brings a name that differs only in case from one in the folder, it leaves the folder's file as it is and records a conflict: rename or delete yours, then run `resolve --theirs` for the new one. *Not released yet: newer than 2026.12.3 (in 2026.12.3, one of the two files replaces the other).*
- `branch exp` starts branch `exp` at the folder's version and switches the folder to it, keeping your edits, so the next `commit` goes to `exp`. `merge exp` merges branch `exp` into the folder's branch and pulls the result. `log [path]` lists the commits of the folder's branch, or those that changed one file or folder.
- A committed file whose content the workspace already holds, such as a renamed or copied file, points to the stored copy instead of uploading the bytes again.
- `clone --lazy` leaves out files of 256 KB or more, such as models and images, until you need them. `status` counts them, `fetch [glob...]` downloads them, and a program using Wvlet's engine API reads one with `WorkingCopy.read`, which fetches it first. A file left out counts as unchanged. A `pull` keeps it left out at the branch's new version, and leaves out the branch's new large files too. Writing a file at its path is an ordinary edit.
- A file that changed on the branch only in where its bytes are stored, as after a [repack](#repack), isn't a conflict: `commit` moves the folder to the branch's latest version and commits. So does a commit that landed before the process stopped, when the folder didn't record it.

### Mounts {#mounts}

A mount is a working copy that commits itself. Give an agent or a sandbox a folder, and a daemon commits its edits as checkpoints, with no `commit` command:

```bash
wvlet workspace mount data/prod docs /work/docs --fork agent_1   # runs until unmounted
wvlet workspace checkpoint -m 'Draft done' --dir /work/docs     # from another shell: commit now
wvlet workspace unmount --dir /work/docs                         # commit the last edits and stop
```

- After the folder has been quiet for 30 seconds, the mount commits every change, without a message. `--checkpoint 5s` changes the quiet time, and `--checkpoint manual` commits only on `checkpoint` and at unmount. When edits never stop, the mount commits every five quiet times anyway.
- `--fork agent_1` creates branch `agent_1` from the branch (`main` by default) and follows it, so the agent's work stays apart until you [merge](#merge) it. `--branch b` follows an existing branch.
- If a mount was killed, mounting the same folder again commits the edits it left and continues. Only one mount runs per folder.
- When another writer changed a file the mount also changed, the checkpoint doesn't merge. It commits the folder's version to a new branch `<branch>_conflict_<n>` and commits the other changes. The file stays as it is, `status` lists it as parked, and later checkpoints leave it out. Merge that branch, or run `resolve <path>` to commit the folder's version on the next checkpoint, or `resolve --theirs <path>` to take the branch's. With `--resolver <command>`, the mount merges the conflict branch with that [merge resolver](#merge) right away.
- `--read-only` follows the branch without committing: the files have no write permission, and the mount pulls each quiet time. `--at <version>` and `--snapshot <name>` mount one version read-only, for reproducible runs. Unmount restores write permission.
- `--lazy` works as it does for [`clone`](#working-copies).
- For build outputs, downloaded packages, or other files you can make again, mount a cache drive: a workspace created with `template: 'cache'` (`wvlet workspace create <database path> deps --template cache`) keeps only its latest version, so [expiry](#retention-and-expiry) deletes replaced files soon, whatever the database keeps.
- The mount runs on the JVM and native CLIs. A program can drive one through Wvlet's engine API (`WorkspaceMount`).

## Commit several tables at once {#transactions}

A `transaction { … }` block makes all of its writes visible together, at one version of the database:

```wvlet
transaction {
  from 'raw/orders.parquet'
  save to orders

  from orders
  group by order_date
  agg _.count as n
  save to daily_orders

  -- an audit: it reads the block's own writes, and a failure publishes nothing
  from daily_orders
  test _.size should not be 0
}
```

- Statements in the block read the database as of the version the block started on, plus the block's own writes. Other sessions see none of them until the block ends.
- A failed `test` or an error discards every write of the block. This is the write-audit-publish pattern: put the checks at the end of the block.
- If another session commits a conflicting change first, for example a `save to` of the same table, the block runs again on the new version, up to 3 times, before it reports `COMMIT_CONFLICT`. A plain `append to` conflicts only with a dropped table, a change of the table's columns, or new rows that may have the same [declared unique key](../syntax/table-management.md#column-constraints), even when its query [reads the same table](../syntax/table-management.md#append-from-same-table). A `delete` or a keyed `append to` conflicts with a concurrent append only when the appended files can hold rows it changes, by their column statistics.
- A block writes to one L-Store database, and blocks don't nest. `import database '<path>'`, `create database`, `use database x` (or `use x`), `create snapshot`, `create branch`, and `drop branch` can't run inside a block.

- `run flow` in a block commits the `save to` and `append to` writes of the flow's stages with the block. See [Writing Tables from a Stage](../syntax/flow.md#writing-tables-from-a-stage).

In SQL files, write `BEGIN; … COMMIT;`, or end with `ROLLBACK;` to discard the writes.

## Builds commit at one version {#builds}

`wvlet build` on an L-Store database commits all the models it builds together, at one version, when the build ends. If a model fails, none of them is published, and readers keep seeing the previous build.

## Other databases: `import` and `use` {#databases}

A session can open more L-Store databases by path, each under an alias. `import` names a database that exists, `create database` makes a new one, and `create database … if not exists` does whichever applies:

```wvlet
import database 'data/prod'        -- an existing database, as prod
create database 'scratch' as dev   -- a new one, named dev

from prod.main.orders as o
join dev.main.labels as l on o.id = l.id
save to dev.main.labeled_orders

use database prod                  -- prod is now the current database (or just: use prod)
from orders at version 120         -- prod.main.orders as of version 120
```

The rule: `import` gives a name, `use` switches to a name that exists, and versions go only on reads.

- `import database '<path>' [as x]` can be shortened to `import '<path>' [as x]`.
- Name an imported database's tables `<alias>.<table>` or `<alias>.main.<table>`, and those of its other [schemas](#schemas) `<alias>.<schema>.<table>`. After `use database prod`, `orders` and `main.orders` name `prod.main.orders`, and `sales.orders` names `prod.sales.orders`. `use database <connector catalog>` (`use database wvlet` by default) returns to the connector's tables.
- `use` takes an explicit kind: `use database prod`, `use connector c`, `use schema s`, `use branch b`, or `use device gpu`. The short form `use prod` works too. `use database nope` fails with `CATALOG_NOT_FOUND` when no database is imported as `nope`.
- With an access policy, `use database prod` needs `usage` on `prod`, and gives you no other rights: each table you name is still checked against your grants. On a server, the switch applies to your own session only. Run it as a statement of its own: in the same script, the names after it need their database, such as `prod.main.orders`. *Not released yet: newer than 2026.12.3 (in 2026.12.3, only an admin can run it).*
- `import` and `use` take no version. A database has no version of its own: read a table of it at a version with `from prod.main.orders at version 120`.
- An alias can't be a connector name of the profile, a device (`gpu`, `cpu`), another catalog (`system`, `tpch`, `tpcds`, the connector's own catalog), or a schema of the connector. `import` and `create database` report an error, and you choose another alias with `as`. `create schema` likewise refuses the name of an imported database.
- `show databases` (or `show catalogs`) lists the connector's catalog, the imported databases, and the built-in `tpch` and `tpcds` catalogs, `show schemas` the schemas of the connector's catalog and the imported databases (`show schemas in tpch` lists the [sample data](wvlet-engine-sample-data.md) sizes), and `show tables in prod` a database's tables. `show tables in prod.system` lists prod's catalog relations, and `show tables in system` those of the current database with `catalogs` and `branches`. After `use prod`, `show tables` lists prod's tables.
- A write goes to one database: a single statement or `transaction` block never writes to two. Saving to `<alias>.main.<table>` with an alias that isn't imported is an error. `save to <alias>.<table>` makes a schema of that name in the connector's own database instead.

### On S3, GCS, or Azure {#object-stores}

A database can live under a bucket prefix instead of a local folder, so several machines and agents can share it without a server:

```wvlet
create database 's3://my-bucket/warehouse/prod' as prod if not exists with profile: 'analytics'
import database 'gs://my-bucket/warehouse/events' as events
```

- `s3://`, `gs://`, and `az://<container>/<path>` work, with every feature of a local database: versions, branches, `transaction` blocks, `check`, `expire`, and `rewrite_files`. Concurrent writers from any number of processes commit safely. Each commit is one conditional write.
- Credentials never go in a query. On S3, `profile` names an AWS profile in `~/.aws/config` (SSO profiles too). Without it, the AWS environment and default profile are used. `region`, `endpoint` (an S3-compatible service such as MinIO or R2), and `path_style: true` set how to reach the bucket. GCS and Azure use their default credentials (Application Default Credentials, and the Azure environment).
- A commit on S3 takes about two round trips to the bucket (about 160 ms from outside its region), so prefer fewer, larger writes, or group them in a `transaction` block.
- Concurrent writers in one process share commits: with hundreds of writers, a database takes hundreds of commits per second. Writers in separate processes take turns on the database's one log instead, so together they commit only a few times per second however many there are, and one may wait several seconds. Send frequent writes through one process, such as a `wvlet server`, rather than from many processes to one database.
- `wvlet catalog check`, `expire`, `remove-orphans`, `compact-catalog`, `rewrite-files`, and `export-iceberg` take the URI too, and `--aws-profile` names the AWS profile as `profile` does (`wvlet catalog check s3://my-bucket/warehouse/prod --aws-profile analytics`). Without it, they use the AWS environment's credentials (`AWS_PROFILE`).
- A `wvlet server` opens only databases under its `--allow-remote` prefixes, with its own S3 settings: it refuses `profile`, `region`, `endpoint`, and `path_style` in a query.

## Which engine runs what

| Feature | Wvlet engine | DuckDB | Trino | Snowflake |
| --- | --- | --- | --- | --- |
| `at version` | Yes | No | Compiles to `FOR VERSION AS OF` | No |
| Snapshots, branches | Yes | No | No | No |
| Clones | Yes | No | No | `clone` without `at version` |
| `transaction { … }` | Yes, one version | Compiles to `BEGIN TRANSACTION; … COMMIT;` | Rejected | Compiles to `BEGIN TRANSACTION; … COMMIT;` |
| `import database '<path>'` of an L-Store database | Yes | Attaches a DuckDB file instead | Opens on the profile's Wvlet engine | Opens on the profile's Wvlet engine |

- While Trino or Snowflake is active, `import` and `create database` open the database on the profile's Wvlet engine (its `wvlet` connector, or a default one). A query that reads only `<alias>.main.<table>` runs there, and one that joins those tables with the active connector's tables runs as a [federated query](../usage/federated-queries.md).
- `use database`, writes, and snapshots of an imported database need the Wvlet engine to be the active connector.
- `wvlet run` runs `transaction` blocks only on the Wvlet engine, except blocks that write only [OLTP tables](../connectors/oltp.md).

## Change columns {#columns}

`reshape` (or SQL `alter table`) adds, drops, and renames columns of an L-Store table, or widens a column's type (`int` to `long`), without rewriting its data files: the change is one small commit however large the table is.

```wvlet
reshape events {
  rename note as memo
  add rank: int        -- NULL in existing rows
  exclude flag         -- drop a column
}
```

- Each data file records the id of every column it holds, so files written before a change still read correctly: a renamed column keeps its values, an added one is NULL in older rows, and a widened one is read in the new type. `from events at version 120` still reads the columns that version had.
- File statistics follow the column, so a filter on a renamed column still skips files.
- Changes that need new values in existing rows still rewrite the files: an added column with a default or `not null`, and a type change other than a widening (`cast id as string`).
- Once a database has such a change, wvlet releases before this one can't open it (`UNSUPPORTED_LOG_FORMAT`). Databases without one stay readable by them.

## File statistics

The database records the min, max, and null count of each column of every data file it writes. A query with a filter reads only the files whose values can match, without opening the others, and `explain` shows how many it kept (`catalog files: 1 of 3`). To see the statistics:

```wvlet
from system.partition_stats
where column_name = 'order_date'
```

Files written before the database kept statistics are always read.

A statement whose data files would take more than 64 KB of catalog rows lists them in a partition set, a Parquet file under `partition_sets/` in the database folder, instead of one catalog row per file. The catalog keeps the min and max over each partition set, so a filter skips whole partition sets without reading them. `system.partitions` lists the data files either way. As a database grows by many small writes, it moves the entries of older files into Parquet files under `partition_sets/`, named by a file under `roots/`, and reads them only when a query needs them. A table loaded by a million small commits then opens as fast, and takes as little memory, as one loaded in bulk. This changes no query result and isn't a version. A root also holds the whole catalog as of its version under `segments/`, so opening the database reads the latest root and only the commits after it instead of every commit since the database was created.

### Compact the catalog {#compaction}

A database compacts its catalog by itself after a write once the statistics written since the last root take more than 4 MB of the log, or once more than 512 log entries (one for a commit, or for several that were committed together) follow that root. Each compaction writes a root, which later opens of the database start from. To compact now, for example after a bulk load or before handing a database to readers, call `compact_catalog` on the database:

```wvlet
call compact_catalog()          -- the current database (after use prod)
call prod.compact_catalog()     -- an imported database
```

The result is one row whose `content` names the root's version and the tables it rewrote, such as `{"root":120,"tables":["orders"]}`. Calling it again with no new writes rewrites nothing. After `use branch`, it compacts that branch. It can't run inside a `transaction` block. From the shell, `wvlet catalog compact-catalog <database path>` does the same and prints the root. `from system.roots` shows what the latest root holds. The other `system.*` tables look the same before and after compaction, since it changes no query result. After you upgrade Wvlet, the first compaction rewrites the root in the current format; until then a database of many small commits takes as much memory to open as before. Compacting the catalog never touches data files. To merge small data files, see [Merge small files](#rewrite-files).

### Merge small files {#rewrite-files}

Every append writes at least one data file, so a table that receives many small appends, such as an event log written row by row, ends up with thousands of tiny files that slow down planning and scans. `rewrite_files` merges a table's small files into larger ones:

```wvlet
call rewrite_files('events')                    -- one table of the current database
call rewrite_files('events', sort_by: 'time')   -- sort merged files by time, and remember it
call prod.rewrite_files()                       -- every table of an imported database
```

- Files under 32 MB are small. They are merged in the order they were written, into files of up to 128 MB of small files each. Change these with `small_bytes:` and `target_bytes:` (in bytes).
- `sort_by:` names the columns (comma-separated, ascending) to sort merged files by. The table keeps it as its property `rewrite.sort_by`, so later rewrites sort the same way. Without it, merged files keep the order rows were appended in.
- Merged files hold the table's current columns, so a table whose files span [column changes](#columns) reads as fast as before them.
- The result is one row whose `content` lists, per table, the version it committed and the files and bytes before and after, such as `{"tables":[{"table":"events","version":12,"files_before":40,"files_after":1,"bytes_before":81920,"bytes_after":20480,"files_merged":40}]}`. A table with fewer than two small files is left as it is (`"version":null`), unless it reads [MPC1 files](#mpc1-files), which are always rewritten.

A rewrite is a version: `show versions` lists it as `rewrite`, and `at version` reads before it still see the old files. Those files stay until [expiry](#retention-and-expiry) removes them, once no retained version reads them. A rewrite never conflicts with appends. A `delete` that runs at the same time fails only when it touches one of the merged files, and it can run again. It can't run inside a `transaction` block. From the shell, `wvlet catalog rewrite-files <database path> [table]` does the same and prints a table of files and bytes before and after.

After a write leaves a table with more than 32 small files, the database rewrites that table by itself (after a `transaction` block or a `wvlet build`, once it commits). These automatic rewrites merge the newest small files and leave much larger older files alone until enough new data has built up, so a frequently appended table doesn't copy its whole history on every rewrite. The first rewrite adds the format feature `rewrite_files` to the database, so builds older than this release can no longer open it.

### Read MPC1 files in place {#mpc1-files}

A table can read existing MPC1 files, the columnar files of Plazma, without copying them. The files stay where they are, outside the database folder, and the table reads their rows together with those of its own Parquet files. Create the table first, then add the files:

```wvlet
table events in prod.main = {
  id: long
  name: string
}
create table prod.main.events

call prod.add_files('events', files: '/data/plazma/2026-12/*.mpc1')
from prod.main.events
```

- `files:` is one file, a folder (the files directly in it), or a path with `*` in its last part, on the local disk or on `s3://`. A folder or a `*` leaves out files whose names start with `.` or `_`: name such a file in full. A relative path starts at the folder you run Wvlet in. A database on an object store can add only files on S3, and `gs://` and `az://` files aren't supported.
- A column of the table takes the values of the file's column with exactly the same name, and is NULL where the file has none. Renaming the column later keeps the values.
- Columns can be `int`, `long`, `double`, `boolean`, `string`, or `binary`. MPC1 has no dates or decimals. Keep such values as they are stored, and convert them in a query.
- `add_files` reads each file once. It fails, and adds nothing, when a value doesn't fit its column or when a file has a column that the table lacks. Pass `ignore_extra_columns: true` to leave those columns out.
- A table records the real path of a local file: a symbolic link is followed when the file is added, and later changes of the link have no effect.
- Files that the table already has are skipped, so you can call it again for a folder that got new files. A file that the table had earlier is refused, because its rows may be in other files by now. Pass `add_again: true` to add it anyway.
- The result's `content` gives the new `version`, `files_added`, `rows_added`, `bytes_added`, and `files_skipped`.
- A table with a declared unique key can't take files, and neither procedure runs inside a `transaction` block.

**Wvlet never changes or deletes these files**, also when you drop the table or its versions expire. Keep them as long as a version reads them: a query on a missing or replaced file fails with `CORRUPTED_DATA_FILE`. To take files out of the table, whether they still exist or not:

```wvlet
call prod.remove_files('events', files: '/data/plazma/2026-12/01.mpc1')
```

`delete`, `update`, time travel, clones, and branches work as for other tables. Queries on MPC1 files are slower than on Parquet, since a filter can skip a whole file but no part of one. [`call rewrite_files('events')`](#rewrite-files) copies their rows into Parquet files of the database, and leaves the MPC1 files where they are. Do it before you [export the table to Iceberg](#iceberg-export), which reads only Parquet. Automatic rewrites don't touch MPC1 files.

The first `add_files` adds the format feature `data_file_mpc1` to the database, so [older releases](#upgrade) can no longer open it. A copy of the database folder doesn't contain the MPC1 files: back them up too, and keep their paths. On a [cluster](wvlet-engine-cluster.md), every worker must reach them by the same path.

### Index text columns {#text-index}

A text index holds the words of a table's string columns, one file per data file, for [full-text search](../syntax/full-text-search.md):

```wvlet
call create_text_index('articles', columns: 'title, body')   -- declare it, and build it for all files
call build_text_index('articles')                            -- build it for the files that lack it
call drop_text_index('articles')                             -- the table has no index any more
```

- `search` over the table uses the index by itself when it searches only indexed columns with the same tokenizer. Rows and scores are the same with and without it. `explain` shows how many files it reads through the index and how many it scans.
- A `where` before `search` changes which rows are scored, so such a search reads the text of the rows instead. Filter after `search` when you can.
- `tokenizer:` takes the [tokenizers of `search`](../syntax/full-text-search.md#choose-a-tokenizer). A table has one index; another `create_text_index` replaces it.
- Each write builds the index for the files it adds, after its commit, and [`rewrite_files`](#rewrite-files) for the files it merges. Files that another version of Wvlet or an interrupted write left out are picked up by `build_text_index` or a later write.
- A table that mirrors an [OLTP table](../connectors/oltp.md) gets the index for new files in the background, shortly after they arrive, and searches read the text of those files until then. `create_text_index` and `drop_text_index` can't change the index of such a table, since only the mirror writes it. Whoever runs the mirror names the columns in its configuration instead (`MirrorTable.withTextIndex` in Scala), and the mirror adds the index with the next changes it copies; while nothing changes in the OLTP table's store, the index waits. An index declared before the mirror's first copy stays.
- The index follows the table through column renames, restores, clones, and branches. [Expiry](#retention-and-expiry) deletes its files with the data files, and those of a dropped index after three days.
- `call check()` reports a damaged index file; `call build_text_index('articles', rebuild: true)` writes all of them again.
- These calls can't run inside a `transaction` block.

### Index a vector column {#vector-index}

A vector index speeds up [`nearest`](../syntax/vector-search.md) over a large table, by making its result [approximate](../syntax/vector-search.md#search-a-large-table-through-an-index). Each index covers one column of arrays of numbers and one metric, and a table can have several:

```wvlet
call create_vector_index('docs', column: 'embedding')                        -- by cosine distance
call create_vector_index('docs', column: 'embedding', metric: 'euclidean')   -- add another, by 'euclidean' or 'inner_product'
call build_vector_index('docs')                                              -- build them for the files that lack them
call drop_vector_index('docs', column: 'embedding', metric: 'euclidean')     -- drop this one
call drop_vector_index('docs')                                               -- the table has no vector index any more
```

- It is built, kept, checked, and deleted as a [text index](#text-index) is: writes and `rewrite_files` build it for their new files, `build_vector_index` for files left out, and with `rebuild: true` for all. A table can have a text index and vector indexes.
- Declaring an index keeps the others. To change the metric of a column, drop the old index too, or writes keep building both.
- `drop_vector_index` takes `column`, `metric`, or both, and drops the indexes that match.
- For a table that mirrors an [OLTP table](../connectors/oltp.md), whoever runs the mirror names the columns and the metrics in its configuration (`MirrorTable.withVectorIndexes` in Scala), as for a text index. `create_vector_index` and `drop_vector_index` can't change the indexes of such a table. The mirror adds and drops them with the next changes it copies.
- Files without an index are scanned, so a search never misses new rows.
- An index takes about one byte per number of each vector: about 850 MB for a million vectors of 768 numbers.
- A search reads the vectors of its best candidates from the table. That is fastest when the table also has an integer column with many different values, such as an id.

### Retention and expiry

Every `save to` keeps the table's previous files so older versions stay readable. Without cleanup, a table that a pipeline replaces every hour would keep one copy per run. Expiry deletes the files that no retained version reads:

- A database keeps every version committed in the last 7 days, and at least its latest version. Older versions expire.
- A named snapshot (`create snapshot`) keeps its version, and a branch keeps what its versions read, so files shared with a branch stay.
- A dropped table or workspace stays [restorable](#restore) for 7 days after its drop, whatever the window, but only the latest drop of each name.
- After a write, once writes have retired more than 256 MB or more than 1,000 data files since the last expiry, the database expires by itself. A `transaction` block or a `wvlet build` checks once, after its commit. The `wvlet` connector properties `lstoreExpiryBytes` and `lstoreExpiryFiles` change the two limits.

To change the policy, or to expire now:

```wvlet
call set_retention(days: 30, versions: 5)               -- the database keeps 30 days, and at least 5 versions
call set_retention(table: 'events', days: 90)           -- one table or workspace keeps more (or fewer) of its own versions
call set_retention(table: 'src', days: 'inf')           -- one table or workspace keeps every version from its creation
call set_retention(dropped_days: 30)                    -- keep dropped tables restorable for 30 days (0 turns it off)
call expire()                                           -- expire now (call prod.expire() for an imported database)
call remove_orphans()                                   -- remove only the garbage (see below)
```

`call expire()` returns one row whose `content` gives the oldest version still readable and, per table, the versions expired and the files and bytes deleted, then the garbage removed, such as `{"floor":120,"tables":[{"table":"orders","versions":3,"files":3,"bytes":5120}],"partition_sets":0,"orphan_files":2,"orphan_bytes":4096,"staging":1,"branches":0,"log_batches_deleted":40}`. A table's own policy counts that table's versions and is stored as table properties (`retention.days`, `retention.versions`). `days: 'inf'` is for one table or workspace, not the database: it keeps every version since the table or workspace was created, and its dropped copies show no `restorable_until`. `days: 0` keeps only the last versions. From the shell, `wvlet catalog expire <database path>` does the same and prints a table of what it deleted. When a `create branch` stopped halfway and the version it started from has expired, or the branch it started from was dropped, the output also names the branch in `unusable_branches`: remove it with `drop branch <name>`.

Expiry can't be undone. Reading an expired version, with `at version` or `create table … clone … at version`, fails with `VERSION_EXPIRED` and names the oldest readable version. A long-running reader that holds a version past the window can lose its files, so keep the window longer than your longest query or job, or create a snapshot for a version you need later.

Expiry also shortens the log, so opening a database doesn't read every commit since it was created. Once a version is older than every retained version and the 3-day grace period, expiry deletes its log entry and writes a root that holds what the retained versions read (`log_batches_deleted` counts them). `system.commits` then starts at the oldest retained version, a branch keeps the versions it forked from, and `call check()` still checks the whole database. Older wvlet releases can't open a database once its log is shortened (`UNSUPPORTED_LOG_FORMAT`). Upgrade every process that opens it, and restart long-running ones, before the first expiry with this release. A process that misses a deleted log entry fails and asks you to open the database again. Retrying a write that committed before the oldest retained version commits it again.

### Restoring tables {#restore}

`restore table` brings back a dropped table, or rolls a table back to an older version. Either way it is a new version, so the table keeps its history:

```wvlet
from system.dropped_tables                       -- dropped tables you can still restore
restore table orders                             -- the most recently dropped orders
restore table orders as orders_old               -- under another name, when orders exists again
restore table orders at version 120              -- the table named orders at version 120, dropped or not
```

A restored table keeps its id, so `show versions in orders` and `from orders at version …` continue across the drop, and the restore shows as a `restore` version. `restore table orders at version 120` also undoes a bad `save to` or `delete` of a live table. Later versions stay readable. `at snapshot` works too. A restore copies no data files, except for a table that mirrors an [OLTP table](../connectors/oltp.md), where the rows left of files with deleted rows are written to new files.

`system.dropped_tables` lists each dropped table with its `name`, `table_id`, `dropped_version`, `dropped_at`, `row_count`, and `restorable_until`, the time after which expiry may delete its files. A table dropped and re-created several times appears once per drop, while each is still readable.

How long a dropped table stays restorable:

- The latest drop of each name stays restorable for `dropped_days` (7 days by default) after the drop, even when the database keeps only its latest version (`days: 0`). `call set_retention(dropped_days: 30)` changes it for the database, and `dropped_days: 0` turns it off.
- A newer drop of the same name replaces that protection: a pipeline that drops and re-creates `orders` every hour keeps one dropped copy, not one per run. The earlier drops stay readable only while the regular window keeps the version before their drop.
- After that, `restore table` fails with `VERSION_EXPIRED`, naming the oldest version it can restore, if any.

`restore table docs` also restores a dropped [workspace](#workspaces) when the latest drop of the name is a workspace's, with its files as they were at the drop. Tables and workspaces share names, so a later drop of a table named `docs` ends the workspace's `dropped_days` protection. Restoring a workspace `at version` whose files changed since fails with `NOT_IMPLEMENTED`; `system.dropped_tables` lists tables only.

`restore table` can't run inside a `transaction` block. Restoring a table under a name that another table has fails with `TABLE_ALREADY_EXISTS`: add `as <name>`.

### Garbage collection

Some files are named by no version at all: the files of a write that failed or crashed before its commit, of a `transaction` block that was discarded, the staged changes of a block whose process stopped, the logs of dropped branches, older roots that compaction replaced, and older retention records. Expiry also removes this garbage, once it is older than a grace period of 3 days, so a write or a transaction block still running never loses its files:

- Staged changes of a `transaction` block untouched for 3 days are discarded first, and their files then go too. Such a block fails at its end instead of committing.
- A dropped branch's log and roots go 3 days after the first expiry that sees the drop.
- Of each branch's roots, the latest one and those at or above the oldest retained version stay.
- In an [Iceberg export](#iceberg-export)'s folder, the metadata files of earlier exports and of exports that failed or crashed go. The current export's files stay.
- In a local database, the temporary files that a killed process left in the folder `.tmp` go, too.

`call remove_orphans()` (`call prod.remove_orphans()` for an imported database) removes only the garbage, without expiring versions. It returns one row whose `content` counts the files and bytes deleted, the staged changes discarded, and the dropped branches removed, such as `{"orphan_files":2,"orphan_bytes":4096,"staging":1,"branches":0}`. From the shell, `wvlet catalog remove-orphans <database path>` does the same. Files a branch that still exists reads are never garbage: drop a branch you no longer need, so its own files go. [`show branches`](#forgotten-branches) shows what each branch holds alone.

## Durability and checks {#check}

A database never commits a version whose files aren't safely on disk: every data file and partition set is synced to the disk, with its folder, before the commit that names it. If the process or the machine stops in the middle of a write, the database opens at the version before it, and the half-written file is left unused.

The catalog records each data file's size and a CRC32 checksum. A query checks a file's size before reading it, so a truncated or missing file fails with a `CORRUPTED_DATA_FILE` error naming the file, rather than a Parquet error or fewer rows. Files written before the database kept checksums have none, and only their size is checked.

To check a whole database, for example after copying it or before a backup, call `check`:

```wvlet
call check()          -- the current database (after use prod)
call prod.check()     -- an imported database
```

It reads every branch: the log's checksums and that no version is missing, every data file and partition set any version names (it exists, with the size and checksum its entry records), every root against reading the log without it, and that each table is in a schema that exists, with a name no other table of that schema has. Its row's `status` is `ok` or `failed`, and `content` is a report such as `{"ok":true,"log_records":120,"data_files":340,"partition_sets":2,"branches":[{"branch":"main","version":120,"state_hash":"2598719ba5a05acf","roots":[100]}],"issues":[]}`, with one issue (`kind`, `path`, `detail`) per problem. The state hash summarizes what queries see at the latest version, so two copies of a database at the same version have the same hash on every CLI. From the shell, `wvlet catalog check <database path>` prints the same report and fails when it finds an issue. A check only reads. It reads every data file once, a chunk at a time, so it takes about as long as reading the database, with little memory.

## Upgrading wvlet {#upgrade}

A newer wvlet always opens databases that older releases wrote from the L-Store 1.0 format on. The reverse doesn't hold once a newer release adds a format feature: the first write that needs the feature records it in the database's `protocol/` folder, and from then on releases without it fail with `UNSUPPORTED_LOG_FORMAT`, naming the feature and the release to upgrade to. Reading never adds a feature. Upgrade every process that opens the database, including scheduled jobs and other machines that share it, before using a new feature.

The first release of the 1.0 format had no such features. Databases made by development builds before 1.0 don't open: copy their tables out with the build that wrote them, and save them to a new database.

## Read tables from other engines {#iceberg-export}

DuckDB, Trino, Spark, and Snowflake read Iceberg tables. `export_iceberg` writes a table of the database as a read-only Iceberg table that points at the same data files, so other engines read it without a copy, while writes stay in wvlet:

```wvlet
call export_iceberg('orders')                  -- the latest version; refreshed after each write
call export_iceberg('orders', version: 120)    -- a fixed version
call prod.export_iceberg('orders')             -- a table of an imported database
call export_iceberg('sales.orders')            -- a table of schema sales
call drop_iceberg_export('orders')             -- remove it
```

The export is the folder `iceberg/orders/` in the database. Its row's `content` gives its `path`, `version`, `files`, and `rows`. Read it from DuckDB:

```sql
install iceberg; load iceberg;
select * from iceberg_scan('/data/prod/iceberg/orders');
```

Other engines take the metadata file the result names (`iceberg/orders/metadata/v<N>.metadata.json`) by registering it in their catalog. In Trino, with `iceberg.register-table-procedure.enabled=true` in the Iceberg catalog:

```sql
call iceberg.system.register_table(schema_name => 'lstore', table_name => 'orders',
  table_location => 's3://bucket/prod/iceberg/orders', metadata_file_name => 'v3.metadata.json');
```

Each refresh writes a new metadata file and deletes the one it replaces, so re-register the table (or point the catalog at the newest file) after the export moves.

- An export without a version follows the table: each write to the table through wvlet, `reshape` / `alter table` and `rename table` included, rewrites it at the new version, in the same folder after the table is renamed. A `transaction` block or `wvlet build` refreshes it once, when it commits. One with a version stays there. Run `export_iceberg` again to move it.
- Expiry keeps the files an export reads until the export is replaced or dropped, even after that version expires for wvlet queries.
- Renamed, added, and dropped columns and widened ints read correctly in other engines too, since each data file records its columns' ids. The file statistics go with the export, so other engines also skip files a filter can't match.
- Only types Iceberg has exactly can be exported: boolean, int, long, double, string, binary, date, timestamp, timestamptz, and decimal, and arrays, structs, and maps of them. A table with another column type, or whose older files hold an int or long column since widened to double, is refused with an error naming the column. Rewrite the table first: `from orders save to orders`.
- On a branch (`use branch exp`), the export goes under the branch's folder, `branches/exp/<branch id>/iceberg/orders/`, apart from main's: writes on the branch refresh it, and dropping the branch drops it. Its `path` is in the result.
- Databases on S3, GCS, or Azure export there too, and the metadata names the data files by their `s3://` (`gs://`, `az://`) URIs. Refreshing an export after a write reads only objects it can name, with no listing.
- A table of another [schema](#schemas) exports to `iceberg/<schema>.<table>/`, such as `iceberg/sales.orders/`, so it never shares a folder with a `main` table of the same name. Register it in the Iceberg namespace of its schema (`schema_name => 'sales'` in Trino). After `rename schema`, a following export stays in its folder, as after `rename table`; drop it by that folder's name, `drop_iceberg_export('sales.orders')`.
- From the shell, `wvlet catalog export-iceberg <database path> <table> [--at <version>]` does the same; `<table>` is `<schema>.<table>` outside `main`.

## Limits

- Not in the browser playground.
- Databases live in local folders or under S3, GCS, or Azure prefixes, not on https.
- One database per write and per `transaction` block.
- Merges between branches cover [workspace files](#merge), not tables.
- Workspaces take files from the local file system only, and no statement writes a workspace file back to a local file: use [`wvlet workspace get`](../usage/cli-reference.md#wvlet-workspace), or read it with `read_text` or `read_bytes`.

## Next

- [OLTP Tables](../connectors/oltp.md#copy-the-tables-into-l-store): run analytics on tables that an application writes row by row.
- [Tables and Files](wvlet-engine-tables.md): query files, save results, and choose where to keep tables.
- [Managing Tables and Schemas](../syntax/table-management.md): the statements that create, write, and change tables.
- [Table and File Reference](wvlet-engine-tables-reference.md): connector properties.
- [Federated Queries](../usage/federated-queries.md): join imported databases with Trino or Snowflake tables.
