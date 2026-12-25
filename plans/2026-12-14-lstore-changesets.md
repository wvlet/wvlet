# L-Store changesets: change data capture for tables and workspaces

Exploration and plan only. It is the companion of [2026-12-14-lstore-workspaces.md](2026-12-14-lstore-workspaces.md), whose path-level history, git sync, and derived blame read the changesets defined here. It builds on the change source of incremental models ([design/incremental.md](../design/incremental.md#change-source)). No `design/` page changes until a phase lands.

## Goals

- Every committed transaction is a **changeset** that people, agents, and programs can address and read: which relations it changed, and how, as rows (tables) or paths (workspaces), with its version, transaction id, author, time, and message.
- **Change data capture (CDC)** reads the changes of a table, or of a workspace, between two versions, or since a consumer's cursor, in commit order, with insert, delete, and update rows. It covers tables with delete files (keyed upserts and OLTP mirrors), where today's file diff gives up.
- Consumers keep **cursors** that hold retention, so a consumer that resumes within its lag limit never misses a change. Consumers that write into the same database advance their cursor in the same commit, so they process each change exactly once.
- Incremental models, workspace history and diffs, the git bridge, and external sinks (Kafka, webhooks) all read one change mechanism.

Not goals:
- row lineage ids (Iceberg v3 `_row_id`) or write-time change files (Delta `_change_data`), unless measurements ask for them (see Alternatives)
- streaming SQL over changes beyond what incremental models already do
- CDC from external databases into L-Store (the OLTP mirror already brings `wvlet-oltp` in)

## Decisions

- **2026-12-14:**
  - The CLI writes flat JSON lines by default: one object per changed row, holding the row's columns and the `_change`, `_version`, `_tx_ordinal`, `_tx_id`, `_author`, and `_time` columns. Flat rows are what queries, agents, and `jq` read most easily.
  - Debezium-style envelopes are `--format debezium`, and the default for the Kafka sink, since Kafka Connect sinks read them.
  - `max_lag` defaults to 7 days (the retention default) and can be set per subscription. The user was unsure; since lag counts only unconsumed changes, a caught-up consumer never goes stale, so the default rarely matters.

## Survey

- **Delta Lake Change Data Feed** ([CDF](https://docs.delta.io/latest/delta-change-data-feed.html), [protocol](https://github.com/delta-io/delta/blob/master/PROTOCOL.md)) is enabled per table (`delta.enableChangeDataFeed`). It adds `_change_type` (`insert`, `update_preimage`, `update_postimage`, `delete`), `_commit_version`, and `_commit_timestamp`. UPDATE, DELETE, and MERGE write change files under `_change_data/`. A version with `cdc` actions is read only from them; other versions are read from `add` / `remove` as inserts and deletes. A range across a non-additive schema change fails.
- **Iceberg** has a changelog view ([`create_changelog_view`](https://iceberg.apache.org/docs/latest/spark-procedures/)) computed from snapshots: `_change_type` (`INSERT`, `DELETE`, `UPDATE_BEFORE`, `UPDATE_AFTER`), `_change_ordinal`, and `_commit_snapshot_id`. Carry-over rows (unchanged rows that copy-on-write rewrites delete and re-insert) are hidden by default, and deletes and inserts pair into updates by identifier columns; `net_changes` consolidates a range. v3 row lineage (`_row_id`, `_last_updated_sequence_number`) tracks rows across rewrites, but equality deletes lose it ([spec](https://iceberg.apache.org/spec/)).
- **DuckLake** has `table_changes(table, start, end)` with `snapshot_id`, `rowid`, and `change_type` in Delta's four values ([change feed](https://ducklake.select/docs/stable/duckdb/advanced_features/data_change_feed)).
- **Snowflake streams** store only an offset into the table's versions. Updates appear as a delete and an insert with `METADATA$ISUPDATE`, and the offset advances only when a DML transaction consumes the stream. A stream goes stale once its offset leaves retention, which Snowflake extends for unconsumed streams up to `MAX_DATA_EXTENSION_TIME_IN_DAYS` (14 by default) ([streams](https://docs.snowflake.com/en/user-guide/streams-intro)).
- **PostgreSQL replication slots** keep WAL until consumed, "even when there is no connection using them". `max_slot_wal_keep_size` (unlimited by default) and `idle_replication_slot_timeout` (off by default) bound them ([logical decoding](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html), [settings](https://www.postgresql.org/docs/current/runtime-config-replication.html)).
- **Debezium** events carry `before`, `after`, `source` (including the transaction and log position), `op` (`c`, `u`, `d`, `r`), and `ts_ms` ([PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)). It is the envelope most sinks read.
- **What L-Store takes:**
  - Delta's and DuckLake's four change types.
  - Iceberg's read-time derivation, carry-over removal, and key-paired updates.
  - Snowflake's offset-only cursor that consumption advances.
  - Postgres's lesson that cursors need a bound.
  - Debezium's envelope as an output format.

## What L-Store already has

- **The log is a changeset log.** A batch at `log/<seq>` holds transactions `[tx_id, author, reads, conditions, operations]`, and its batch time strictly increases along a branch. Followers tail it by reading `log/<seq + 1>` without listing ([lstore-format.md](../design/lstore-format.md)). `system.commits` lists commits.
- **Row changes are derived from files.** `LogWarehouse.fileChanges` turns the file diff of a table between two versions into rows: retired files' rows are deletes, and added files' rows are inserts. A compaction (`RewriteFiles`) retires and adds the same rows, which cancel. `formal/WvletFormal/Incremental/ZSet.lean` proves that this change, as a Z-set, carries one version's rows to the other's (`diff_split`, `delta_correct`).
- **Consolidation exists.** Incremental builds cancel rows common to both sides and apply the rest by whole-row match (`TableWriter.applyChanges`).
- **Retention keeps what a diff needs.** Expiry keeps every file live at a branch's floor and every file added after it. So the change from any retained version to a later one is computable, and a version below the floor fails with `VERSION_EXPIRED`.
- **Gaps:**
  - The diff gives up when either version has delete files (`AddDeletes`, keyed upserts, OLTP mirror cuts), and when the schema changed or the table was replaced.
  - It is one net change for a range of versions, with no per-transaction order or metadata, and no updates (only deletes and inserts).
  - A copy-on-write delete or keyed merge retires a file and re-adds its untouched rows, which show up as deletes and inserts until consolidated.
  - Nothing outside a build keeps a cursor, and nothing pins retention for a consumer.

## Design

### Changesets

- A **changeset** is one committed transaction: `(branch, version, tx_ordinal, tx_id, author, time_millis, message)`, plus the relations it touched. The message is the workspaces plan's `CommitMessage`, nil before it. Group commit puts several transactions in one version, so `tx_ordinal` orders them within it. Replay already applies them in that order.
- `system.changesets` lists changesets at the pinned version of a branch, newest first:
  - columns `version`, `tx_ordinal`, `tx_id`, `author`, `time`, `message`, `merge_from`
  - `relations`: an array of `[relation id, name, kind, change]`, where `change` is `create`, `drop`, `rename`, `schema`, `append`, `delete`, `update`, `replace`, `rewrite`, or `files` for workspaces

  It reads operations already in the log, so it needs no format change. Full detail reaches back to the horizon (log truncation); below it, see Cost.
- `system.commits` stays as is. `system.changesets` adds the per-relation summary and is the entry point for "what happened" (a git-log view of the whole database).

### Row changes of a table

`changes(t, from: a [, to: b])` returns the rows that changed between versions `a` and `b` (the pinned version by default) in commit order, with these metadata columns:

| Column | Content |
| --- | --- |
| `_change` | `insert`, `delete`, `update_before`, `update_after` (Delta's and DuckLake's four types) |
| `_version`, `_tx_ordinal` | The changeset that made the change |
| `_tx_id`, `_author`, `_time` | From the changeset |

How each operation contributes, for a transaction at version `v`. "Before the transaction" means the state at `v - 1` plus the earlier transactions of the same batch, as replay applies them. Group commit puts several transactions in one version, so `v - 1` alone would count a row twice:

| Operation | Rows |
| --- | --- |
| `AddFiles`, `AttachPartitionSet` | Inserts: the added files' rows (a delete file never hides rows of its own commit). Nothing for an add operation that a `RewriteFiles` names |
| `RetireFiles`, `RetireAll` of data files | Deletes: the retired files' rows visible before the transaction, so rows a live delete file already hid aren't deleted twice |
| `RetireFiles`, `RetireAll` of delete files | Inserts: the rows of data files that stay live which the retired delete file hid before the transaction and no other live delete file still hides (retiring a delete file un-hides rows) |
| `AddDeletes` | Deletes: the rows of data files live before the transaction whose rows date before `v`, whose key equals a key of the delete file, and that no earlier delete file already hid. Found by a key join of the delete file with those files, pruned by the files' key statistics |
| `RewriteFiles` | Nothing, for it and the add operation it names: the format states that the added files hold exactly the retired rows (and drop rows hidden by the delete files it applied, which were already deleted when those delete files landed) |
| `SetSchema`, `RenameTable`, `SetProperties` | No rows. A schema change ends a range: changes across it read each side in its own schema, and `changes` fails with a message, as incremental models rebuild today. Phase 5 maps across metadata-only column changes by column id |
| `DropTable`, `CloneTable`, `RestoreTable` | A range across a drop, replace, or restore fails with a message. Phase 5 can render a restore as its file changes |

- **Consolidation within a transaction.** A copy-on-write delete or keyed merge retires a file and adds a new one holding the kept rows. Rows equal in value on both sides of one transaction cancel (whole-row match, NULL equal to NULL), so only real deletes and inserts remain. This reads both files, as incremental models do today.
- **Updates.** When a key is known, a delete and an insert of the same key in one transaction pair up as `update_before` / `update_after`. The key comes from the delete file's key columns (`AddDeletes`), from a `primary key` the table or model declares, or from `key: [...]` given to `changes`. Without a key there are no updates, only deletes and inserts, as Iceberg's changelog view does without identifier columns.
- **Net changes.** `changes(t, from: a, net: true)` consolidates across the whole range: a row inserted and then deleted inside it disappears, and the result is one Z-set from `a` to `b`. Incremental models read this form, which is today's `fileChanges` extended to delete files.
- **Branches.** Changes follow the branch's log: up to the fork they are the parent's changesets, and after it the branch's own. A workspace merge (`MergeFrom`) is an ordinary changeset on the target, so its changes appear there.
- **Retention.** `from` must be retained on the branch, or the call fails with `VERSION_EXPIRED`. Every file the range reads is kept, since expiry keeps all files live at the floor or added after it. A subscription pins the floor (below).

### Path changes of a workspace

- `changes(ws, from: a [, to: b])` on a workspace returns one row per changed path: `path`, `_change` (`add`, `modify`, `delete`; modify when `sha256`, `mode`, or metadata differs), `old_mode`, `new_mode`, `old_sha256`, `new_sha256`, `old_object_path`, `new_object_path`, `bytes`, and the changeset columns. It reads only entries, never file contents.
- Renames aren't recorded; a rename is a delete plus an add of the same `sha256`, and a consumer can pair them, as git infers renames.
- The workspaces plan builds `show log`, `show diff`, path history, blame (`system.workspace_blame`, derived from path changes plus line diffs of text files), and the git export on this feed.

### Subscriptions (cursors)

- A **subscription** is a named cursor on a branch: `(name, branch, relations, version)`, where `version` is the last version the consumer finished.
- **Storage.** `subscriptions/<branch id>/<name>/<n>.json`, put-if-absent with `n` from 1, as retention records are. Keying by branch id keeps a name reused on another branch, or on a re-created one, apart. Records other than each subscription's latest are removed by garbage collection after the grace period, as superseded retention records are. The latest record is in force, and a writer advancing a cursor puts `n + 1`, with a version that never moves back. Advancing a cursor is not a commit: it changes no read, so it stays out of the log, as expiry's records do. It costs one put.
- **Retention.** Expiry treats each live subscription's version as a floor for the relations it follows: their files and versions at or after it stay. This is the risk Postgres replication slots have: a stalled consumer holds storage forever. So every subscription has a `max_lag` (default 7 days, the retention default).
  - Lag counts from the batch time of the oldest changeset after the cursor that touches a followed relation. A consumer caught up on a quiet table has no lag, however old its cursor.
  - Once the lag passes `max_lag`, expiry puts a stale mark (`subscriptions/<branch id>/<name>/stale`, put-if-absent) and stops pinning. The files it no longer keeps go through two-phase deletion, so they outlive the mark by at least a grace period.
  - A read checks the mark first and fails with `SUBSCRIPTION_EXPIRED`, as a Snowflake stream goes stale. A read that started before the mark finishes within the grace period, the contract every reader already has.
- **Exactly once inside the database.** A consumer that writes its results into the same L-Store database (an incremental model, a derived table, a workspace index) keeps its cursor as properties of its output, staged in the same transaction as its writes. This is what incremental models already do (`wvlet.incremental.*`). A retry then either sees its own commit or none. Such consumers need no `subscriptions/` record in their own database. Only their retention pin is new: their recorded versions join the floors, with the same `max_lag`. A source in another database (incremental models may read one) can't see that pin, so the build also keeps a subscription record in the source's database, named after the model, and advances it after its commit.
- **At least once outside it.** An external consumer reads `changes since subscription s`, processes the rows, and then advances the cursor. After a crash, it re-reads from the last cursor, and deduplicates by whole changesets, `(_version, _tx_ordinal)`, when it must. The cursor advances only past whole versions, so a consumer never sees part of a changeset twice.
- **Waiting.** `changes since subscription s wait <duration>` returns as soon as a version past the cursor touches a followed relation. It reuses the follower's tail read (`log/<seq + 1>`, in windows), so waiting costs one GET per poll interval and never lists.

### Delivery

- Wvlet:
  - `from changes(orders, from: 120)` and `from changes(orders, since: subscription 'etl')`.
  - `create subscription etl on orders, customers [max_lag 3 days]` and `drop subscription etl`.
  - `show subscriptions`.
- The query engine evaluates `changes` like any table function, so filters, projections, and joins over changes work, and `save to` / `append to` writes them out.
- CLI: `wvlet changes <db> <table> --from <v> | --subscription <s> [--follow] [--format jsonl|debezium]`. It writes flat JSON lines by default (decided), or Debezium-style envelopes (`before`, `after`, `op`, `source`, `ts_ms`) so existing sinks can read them. `--follow` keeps waiting and advances the cursor after each batch it wrote.
- Sinks: a later phase adds `--to kafka://…` and webhooks in `wvlet server`. Each is a consumer loop over the same feed.

### Incremental models on the feed

- Incremental builds switch from `fileChanges` to the net form of `changes`, which removes "has delete files" from their `full (...)` reasons. Mirrored OLTP tables and keyed upserts can then feed incremental models.
- Their state (`wvlet.incremental.*`) is the in-database cursor above, so the build's retention pin covers models that `retention.days` doesn't. Without the pin, a recorded version past retention means `full`, as today.

### Cost

- Inserts and plain deletes read only the changed files, as today.
- A delete file costs a key join against the files live before it, pruned by key statistics. For OLTP mirrors, whose keys cluster by time, most files prune.
- Copy-on-write consolidation reads each retired file and its replacement. If profiles show this dominates (frequent small deletes in large files), a writer can record, per added file, the retired file it carries rows from and how many rows it dropped. That is a hint, not a change file, so the feed can skip rows that were carried over.
- `system.changesets` reads only the log's batches. For versions below the horizon that a full root covers, the root's commit rows hold only version, `tx_id`, author, kind, and time; there, `tx_ordinal`, `message`, and `relations` are null.

## Phases

| Phase | Content | Depends on |
| --- | --- | --- |
| 1 | `system.changesets`, and `changes(t, …)` for tables without delete files: per-transaction order, consolidation, updates by declared key, net form. CLI `wvlet changes` (no subscriptions). Lean first | — |
| 2 | Delete files in `changes`: `AddDeletes` as key-joined deletes, update pairing by delete-file keys, `RewriteFiles` with delete files. Incremental models move to the feed | 1 |
| 3 | Subscriptions: records, retention pin with `max_lag`, `since subscription`, `--follow`, waiting; in-database cursors pin retention | 1 |
| 4 | Workspace path changes (with the workspaces plan's phase 2), which the workspaces plan's history, blame, and git bridge read | 1, workspaces phase 1 |
| 5 | Schema changes inside a range by column id; restores rendered as file changes; Debezium output; Kafka and webhook sinks | 3 |

Each phase gets its own plan note when it starts, and updates `design/lstore-format.md` (the `subscriptions/` path and its retention rule in phase 3), `design/engine.md`, and `design/incremental.md` in its PR. Syntax and CLI changes update `website/docs/for-ai-agents.md` and the bundled skill.

## Lean work

Extend `formal/WvletFormal/Incremental/ZSet.lean` and `LogCatalog/DeleteFiles.lean` before each phase's code:

- **Per-transaction changes compose** (each transaction's change taken against the state before it, earlier transactions of its batch included): the sum, as Z-sets, of the changes of the transactions in `(a, b]`, applied to the rows at `a`, gives the rows at `b` (`changes_compose`). This extends `diff_split` from one diff to a sequence.
- **Delete files (phase 2):** an `AddDeletes` contributes exactly the rows visible before its transaction that it hides after it, retiring a delete file contributes exactly the rows it un-hides, (with `later_delete_applies` and the `since` dating rule), and a `RewriteFiles` that applies delete files contributes nothing beyond what they already did.
- **Consolidation:** cancelling equal rows within a transaction, and pairing deletes and inserts by key into updates, don't change the Z-set.
- **Retention (phase 3):** with a subscription's version as a floor, every file that `changes(t, from: cursor)` reads is kept by expiry, under concurrent expiry passes (`keep_mono`), and a stale subscription's read fails instead of reading a deleted file.
- Regenerate fixtures and run the conformance tests as `design/formal-verification.md` says.

## Tests

- Model test: random batches of several transactions (group commit), with appends, `save to`, copy-on-write deletes, keyed upserts with delete files, retires of delete files, compactions, and expiry. Applying `changes(t, from: a)` to the rows at `a` equals the rows at `b` for every retained pair, and per-transaction changes sum to the net form.
- An OLTP mirror (`wvlet-oltp` subscriber) cut by cut: `changes` equals the OLTP store's own changes between the two OLTP versions.
- Update pairing: by delete-file keys, by a declared primary key, and with no key (deletes and inserts only).
- Subscriptions: a consumer crashing between reading and advancing re-reads the same changes. A stalled consumer past `max_lag` turns stale and stops pinning retention, while a caught-up consumer of a quiet table never does. A cursor advance racing an expiry pass never reads a deleted file.
- Incremental models over a mirrored table refresh incrementally instead of `full (… has delete files)`.
- Golden database for the `subscriptions/` records, replayed on JVM, JS, and Native.

## Risks

- **Consolidation cost** for copy-on-write deletes in large files can make a small change read a lot. The cost rule of incremental models applies to the net form. The per-transaction form should report its bytes, and the carry-over hint stays ready.
- **Retention pins** are a new way to hold storage. `max_lag` bounds them, and `show subscriptions` must show lag and pinned bytes, as `system.branches` shows a branch's own bytes.
- **Key semantics.** A declared primary key that isn't actually unique makes update pairing ambiguous. Pair only one-to-one matches, and leave the rest as deletes and inserts.
- **Group commit ordering.** `tx_ordinal` order is replay order, not wall-clock order. Consumers must order by `(_version, _tx_ordinal)`, never by `_time`.

## Alternatives and why not

- **Write-time change files (Delta Change Data Feed).** Precise, and cheap to read. But every write pays for them, they duplicate rows that files already hold, and they need a new file kind that expiry, `check`, and roots must learn. Read-time derivation already works for incremental models. The carry-over hint covers the costly case if it shows up.
- **Row ids (Iceberg v3 row lineage).** They give exact updates without a key, but every data file needs `_row_id` columns and every rewrite must carry them. Keys are available where updates matter (delete files, declared keys).
- **Cursors as commits.** Exactly-once for everyone, but each consumer's progress would add a log record per poll and show up in `show versions`. Put-if-absent records give the same monotonic cursor without touching the log, and in-database consumers already get exactly-once through their own commits.
- **Tail the raw log.** Consumers could read `log/<seq>` and the files themselves, but they would have to reimplement visibility, delete files, consolidation, and retention. The feed is the supported contract, and the log format stays internal to readers that implement the spec.

## Open questions

1. Should `changes` on a range with a schema change fail (phase 1), or split into per-schema segments?
2. Where should Kafka/webhook sinks run: `wvlet server` only, or also as a `wvlet changes --follow --to` client loop?
