# L-Store format

The normative spec of an L-Store database on disk: every file, its encoding, what a reader must reject, and what a commit may do. The code is `wvlet-lstore` (log, roots, branches) and `wvlet-engine`'s `catalog/lstore` (the catalog consumer); [engine.md](engine.md) describes how the engine uses it, and `WvletFormal/LogCatalog/` models the commit rules.

## Gate

- Any change to a codec (`catalog.json`, `LogBatchCodec`, `LogRootCodec`, `LogSegmentCodec`, `CatalogCodec`, `CatalogRoots`, `CatalogSegments`, `PartitionSets`, `ColumnStatistics`, `LogBranches`, `CatalogStateHash`) updates this page and adds a golden database (`spec/lstore/<release>/`) in the same PR.
- A golden database is never edited or regenerated after merge. `LogGoldenDatabaseTest` replays every one on JVM, JS, and Native and compares its `expected.txt` (state hash at every version, the rows of every table at every version, and `check`). Add one with `WVLET_LSTORE_GOLDEN=<release> ./sbt "engineJVM/testOnly *LogGoldenWriteTest"` after extending `LogGoldenDatabases.write` with the new feature, and append the release to `LogGoldenDatabases.releases`.
- A change that older builds would misread needs a feature (see Protocol), not only a new golden database.

| Golden database | Written by |
| --- | --- |
| `legacy-0` | the format before the protocol: `catalog.json` is `{"id","format":1}` |
| `format-1` | protocol reader and writer version 1, no features |
| `format-1-expired` | `format-1` with retention records and an expiry pass: versions below the floor are expired and their files deleted |
| `restore-table-1` | `format-1` plus `restore table` of a dropped table under another name and a rollback of a live table: reader feature `restore_table` |
| `format-1-column-ids` | `restore-table-1`'s writes, then metadata-only column changes (rename, add, widen, drop) with appends between them: reader features `restore_table` and `column_ids` |
| `format-1-full-root` | `format-1`'s operations with a full root (payload format 3) and its segments |
| `rewrite-files-1` | `format-1-full-root`'s writes, then a rewrite of a table's files of every schema version into one sorted by `id`, a full root, and an append after it: reader features `restore_table`, `column_ids`, and `rewrite_files` |
| `format-1-truncated` | `rewrite-files-1`'s writes, then an expiry past the grace period: a `SetHorizon`, batches below it deleted, and a full root pruned under it: reader features `restore_table`, `column_ids`, `rewrite_files`, and `log_truncation` |
| `field-id-base-1` | `rewrite-files-1`'s writes with data files whose `field_id`s start at 1: reader features `restore_table`, `column_ids`, `field_id_base`, and `rewrite_files` |
| `feature-builds-1` | `field-id-base-1`'s writes, by a build that records `featureBuilds` in `catalog.json` |
| `format-1-marks-truncated` | `format-1-truncated`'s writes and expiry, by a build that keeps `root/latest` and puts a truncation mark before deleting batches: readers open from the hinted root and tell the log's start from the mark, without listing |
| `format-1-retired-bytes-truncated` | `format-1-marks-truncated`'s writes and expiry, by a build that records each branch's `retired_bytes` in the retention record |
| `iceberg-export-1` | `format-1-retired-bytes-truncated`'s writes, then an Iceberg export on main and one on a branch, with their indexes |
| `iceberg-export-2` | `iceberg-export-1`'s writes by a build that changes an index through revision claims, then the branch's export dropped and exported again |
| `format-1-retired-files-truncated` | `iceberg-export-1`'s writes and expiry, by a build that records `retired_files` in the retention record and in full roots' state |
| `format-1-retention-hint-truncated` | the same writes and expiry by a build that puts retention record 1 at creation and keeps `retention-latest`: readers find the latest record without listing `retention/` |
| `oltp-mirror-1` | the same writes, then a table mirrored from an OLTP source, created and changed by two commits that record `oltp:<id>` in `reads`: writer feature `oltp_mirror` |
| `schemas-1` | `oltp-mirror-1`'s writes, then schemas: a table moved into a schema and its name reused in `main`, a restore of a dropped schema table into `main`, a schema renamed and an empty one dropped in one transaction, a clone into a schema, and a schema of a branch's own: reader feature `schemas` |

## Layout

All paths are relative to the database folder and use `/`. A storage path must not be empty, start or end with `/`, contain `\`, or have an empty segment or one starting with `.` (local storage keeps its temporary files under `.`-names). A data file path recorded in the log must also not contain `:` or a `.` / `..` segment; a partition set path must be a `.parquet` file under `partition_sets/`. Readers reject a log entry with any other path. The names of data files and partition sets below are what writers use; readers rely only on the paths the log records.

| Path | Content | Written |
| --- | --- | --- |
| `catalog.json` | the protocol | put-if-absent at creation, then replaced only after a claim |
| `catalog/<revision>.json` | a claim of protocol revision `revision` (20 digits) | put-if-absent |
| `log/<seq>` | the batch at version `seq` (20 digits, from 1) | put-if-absent |
| `root/<seq>` | a root of version `seq` | put-if-absent |
| `root/latest` | a hint: the seq of the latest root as ASCII digits, `0` before the first root | put at creation and after each root a writer puts, while the root's seq is younger than half the grace period |
| `branches/<name>/branch.json` | a branch | put-if-absent |
| `branches/<name>/<branch_id>/log/<seq>`, `.../root/<seq>` | the branch's own versions after its fork | put-if-absent |
| `branches/<name>/<branch_id>/root/latest` | the branch's root hint, as `root/latest` (absent until the branch's first own root) | put |
| `truncation/<n>` | a truncation mark: the horizon one truncation deleted batches below, as ASCII digits; `n` is 20 digits, from 1 without gaps | put-if-absent, before the truncation deletes any batch; never deleted |
| `branches/<name>/<branch_id>/truncation/<n>` | the marks of truncations of the branch's own batches | put-if-absent |
| `data/<table>/<tx_id>-<k>.parquet` | a data file (`k` tells apart the files of one transaction); `<table>` is the table id `seq.tx.ord`, or `<tx_id>.<ord>` for a table the same transaction creates | put, before the commit that names it |
| `partition_sets/<table>/<tx_id>-<k>.parquet` | a partition set | put, before its commit |
| `partition_sets/<table>/root-<seq>-<ulid>-<n>.parquet` | a root partition set | put, before its root |
| `segments/<seq>-<ulid>.seg` | a segment of a full root (root `seq` wrote it; later roots may name it too) | put-if-absent, before its root |
| `retention/<n>.json` | retention record `n` (20 digits, from 1); the latest is the one in force | put-if-absent, never replaced; record 1 (the default policy, no floors) at creation |
| `retention-latest` | a hint: the number of a retention record a writer put, as ASCII digits | put after record 1 at creation and after each record a writer puts |
| `staging/<tx_id>` | staged changes of an open transaction | put; removed after commit |
| `iceberg/<table>/`, `iceberg/<schema>.<table>/` | a read-only Iceberg v2 view of a main-branch table at a version, of schema `main` or of another schema (see Iceberg export) | put; replaced by the next export of the table |
| `exports/<table_id>.json` | the index of a main-branch table's exports: `{"iceberg":["<folder name>", …],"revision":r}` | put, after its claim |
| `exports/<table_id>/<revision>.json` | a claim of index revision `revision` (20 digits, from 1), with the index's content | put-if-absent |
| `branches/<name>/<branch_id>/iceberg/<table>/`, `.../exports/` | a branch's exports, their indexes, and claims, as `iceberg/` and `exports/` | as on main; removed with the branch's folder |

Every put is durable before the call returns (synced file and folder). A version never names a file that isn't durable.

On an object store (`ObjectLogStorage`: S3, GCS, Azure, or an S3-compatible service), a database is a key prefix and each path is a key under it. Put-if-absent is the store's conditional create (S3 and Azure `If-None-Match: *`, GCS `ifGenerationMatch=0`); a put is a plain put, which every store applies atomically, and an acknowledged put is durable. No step renames. A request that times out, loses its connection, is throttled, or fails with a server error may have landed: a writer must read the path back before it decides, as the committer does for `log/<seq>` (same batch id: committed; another: a lost race; none: put the same bytes at the same seq again; after its tries run out, the result is unknown and names the transaction id). Listings return keys in order; keys that aren't valid storage paths are ignored. Opening, catching up, and committing find files by name, not by listing (listings on object stores are slow and paged): the latest root by `root/latest`, the log's tail by reading `log/<seq + 1>`, `log/<seq + 2>`, … until one is missing, and the latest protocol claim by reading `catalog/<revision + 1>.json`, … the same way. A reader tells the log's head from a gap that truncation left by the truncation marks, read the same way. Only maintenance (garbage collection, truncation, expiry, `check`), an open without a usable hint, and a log truncated before the marks (see Log truncation) list. Files no version names (failed commits, discarded staging) may exist and are ignored; garbage collection removes them after a grace period ([engine.md](engine.md)), so a writer must commit within that period of writing a file.

## Protocol (`catalog.json`)

```json
{"id":"<ulid>","format":1,"minReaderVersion":1,"minWriterVersion":1,"readerFeatures":[],"writerFeatures":[],"revision":0}
```

- `featureBuilds` (optional; absent while no feature is listed) maps each feature to the wvlet version that added it, e.g. `"featureBuilds":{"column_ids":"2026.12.1"}`. A writer that adds features records its own version for each new one and keeps the existing entries. A build that lacks a feature names the newest of those versions as the one to upgrade to; a feature without an entry (added before `featureBuilds`) is named without a version. Builds that don't know the key ignore it.

- `id` names the database (`[A-Za-z0-9_]+`, a ULID when created). `revision` counts protocol changes; creation writes 0.
- `format` is for builds before the protocol, which read only `id` and `format` and open only `format` 1: writers set it to 1 while no feature is listed and 2 once any is. A `catalog.json` without `minReaderVersion` is the legacy form and means version 1 with no features; its `format` must be 1.
- A build opens a database when `minReaderVersion` is at most the reader version it supports and it knows every reader feature. It commits when, in addition, `minWriterVersion` is at most its writer version and it knows every writer feature. Otherwise it fails with `UNSUPPORTED_LOG_FORMAT`.
- Reader and writer version 1 is the format this page describes. A new version is only for a change features can't express (a new batch envelope); everything else is a feature.
- A feature that adds an operation or condition tag, a field a reader rejects, or a file a reader must understand is a reader feature. A feature that only constrains what writers may commit is a writer feature. Feature names are `[A-Za-z0-9_]+`.
- Features are added only by an explicit upgrade (`LogCatalog.enableFeatures`) or by the first commit that needs one, never by a read. To change the protocol from revision `r`, a writer puts `catalog/<r+1>.json` with the new content if absent (losing means another writer changed it: re-read and retry), then replaces `catalog.json` with it. The protocol is the newer of `catalog.json` and the latest claim; a writer that finds a claim newer than `catalog.json` replaces `catalog.json` before it commits, so builds before the protocol see `format` 2 before any commit uses the feature.
- A transaction committed under revision `r > 0` records `"catalog.json": r` in its `reads`. Commit validation rejects a transaction whose recorded revision (0 when absent) is below the newest revision any committed transaction of the same log (the branch's, its parent's prefix included) recorded, unless the committing build can write that newer protocol. A writer that checked an older protocol therefore can't commit to a log after that log's first commit under a newer one. A writer feature's rules apply per log: a branch's log may still take commits from such a writer until a commit under the newer revision lands on it.

## Features

| Feature | Kind | Adds |
| --- | --- | --- |
| `restore_table` | reader | operation tag 12, `RestoreTable`; the first commit with one adds the feature |
| `rewrite_files` | reader | operation tag 13, `RewriteFiles`; the first commit with one adds the feature |
| `log_truncation` | reader | operation tag 14, `SetHorizon`; the log may start at a seq above 1 (see Log truncation); the first commit with one adds the feature |
| `field_id_base` | reader | data files whose footer key `wvlet.lstore.field_id_base` is `1` number their fields from 1 (see Data files); every transaction that adds files adds the feature, since builds before it read a field id as the column id |
| `oltp_mirror` | writer | the commit rule of tables mirrored from an OLTP source (see Mirrored tables); the first commit whose `reads` has an `oltp:` key adds the feature |
| `schemas` | reader | operation tags 15–17, `CreateSchema`, `DropSchema`, and `RenameSchema`, and the schema field of `CreateTable`, `RenameTable`, `CloneTable`, and `RestoreTable` (see Schemas); the first commit with a schema operation adds it (a non-nil schema field names a live schema, so one came first), and it stays after every schema is dropped |
| `column_ids` | reader | a table's live files may hold the columns of older schema versions, which readers map by column id (see Data files); a transaction with a `SetSchema` of a table and no `RetireAll` of it after it adds the feature |

## Batches (`log/<seq>`)

```
"WVLG" | MessagePack body | CRC32 (big-endian, 4 bytes)
body = envelope version (int, 1), batch_id (string), committer_id (string), time_millis (int), transactions (array)
transaction = [tx_id (string), author (string), reads (map string → int), conditions (array), operations (array)]
condition, operation = [tag (int), field...]
```

- The CRC32 (IEEE, as uni's `CRC32`) covers the magic and the body. A record that is too short or fails the CRC is `CORRUPTED_LOG_RECORD`; bad magic, an unknown envelope version, a transaction that isn't five fields, or an unknown tag is `UNSUPPORTED_LOG_FORMAT`. Trailing bytes are corrupt.
- Field values are MessagePack nil, boolean, integer (64-bit), float (64-bit), UTF-8 string, or array. Writers pack integers in their shortest form and `reads` with sorted keys, so equal batches encode to equal bytes.
- `tx_id` is unique per transaction; a transaction whose `tx_id` is already committed is rejected, which makes retries idempotent.
- `time_millis` is the committer's wall clock in epoch milliseconds, but at least the previous batch's time + 1 in the same log, so times strictly increase along a log (a branch continues from its fork's time). Replay never reads a clock.
- Seqs are dense from 1, or, once the database lists `log_truncation`, from the oldest kept batch (see Log truncation). A branch reads its parent's `log/<seq>` up to its `fork_seq` and its own after it.
- A field list only grows at its end; a tag is never reused.

## Operations

A table id is `[seq, tx, ord]`: the version, transaction index in the batch, and operation index of the `CreateTable` or `CloneTable` that made it. `[0, 0, ord]` refers to the table created by operation `ord` of the same transaction, which must come earlier. A file id is `[seq, tx, op, n]`: file `n` of operation `op`; in `RetireFiles`, seq 0 means the same transaction. Statistics are an array of `[column_id, min, max, nulls]` (see Statistics). A data file entry is `[path, rows, bytes, stats]` or, with its CRC32 (unsigned 32-bit), `[path, rows, bytes, stats, crc32]`; readers accept both.

| Tag | Operation | Fields | Fails when |
| --- | --- | --- | --- |
| 1 | `CreateTable` | name, `[[name, type]...]`, schema | the schema isn't live, the name is taken in it or empty, or a column name repeats |
| 2 | `DropTable` | table | the table doesn't exist |
| 3 | `RenameTable` | table, name, schema | the table doesn't exist, the schema isn't live, or the name is taken in it or empty |
| 4 | `SetSchema` | table, base schema version, `[[column_id or nil, name, type]...]` | the table isn't at the base version, a column id isn't in it, a type change isn't a widening, or a name repeats; nil makes a new column id |
| 5 | `AddFiles` | table, schema version, `[file entry...]` | the table doesn't exist, the version is not in 1..current, a path is refused, or a size is negative |
| 6 | `RetireFiles` | table, `[file id...]` | a file isn't live in the table or appears twice |
| 7 | `RetireAll` | table | the table doesn't exist |
| 8 | `CreateSnapshot` | name, table or nil, seq | the name is taken or empty, the seq isn't before this one, or the table doesn't exist at it |
| 9 | `CloneTable` | name, parent table, fork seq, schema | the schema isn't live, the name is taken in it, the seq isn't committed, the parent doesn't exist at it, or the clone chain would pass 8 |
| 10 | `AttachPartitionSet` | table, schema version, path, file count, row count, CRC32 of the set, merged statistics | as `AddFiles`, for the set's path and counts |
| 11 | `SetProperties` | table, `[[key, value]...]` sorted by key | the table doesn't exist |
| 12 | `RestoreTable` | table, name, seq, schema | the seq isn't before this one, the table doesn't exist at it, the schema isn't live, or the name is empty or taken in it by another table; needs reader feature `restore_table` |
| 13 | `RewriteFiles` | table, `[file id...]`, ordinal of the add operation | as `RetireFiles`; or no file id, or a file id has seq 0; or the ordinal isn't an earlier `AddFiles` or `AttachPartitionSet` of the table in the same transaction that added files, or another `RewriteFiles` names it; needs reader feature `rewrite_files` |
| 14 | `SetHorizon` | horizon | the horizon is below the current one or not before this seq; needs reader feature `log_truncation` |
| 15 | `CreateSchema` | name | the name is reserved or another schema has it, ignoring ASCII case; needs reader feature `schemas` |
| 16 | `DropSchema` | schema | the schema isn't live, or a live table is in it; needs reader feature `schemas` |
| 17 | `RenameSchema` | schema, name | the schema isn't live, or the name is reserved or a schema has it (itself included), ignoring ASCII case; needs reader feature `schemas` |

- Schemas: a schema is a named group of tables, identified by the id of its `CreateSchema` (`[0, 0, ord]` for one the same transaction creates, as tables). The schema field of the table operations is the last and optional: absent or nil is the implicit `main` schema, which has no row and can't be created, dropped, or renamed, so a log without schema operations means what it meant before schemas. A table name is unique per schema (exact match, as before); schema names are unique ignoring ASCII case (the same on every platform and locale), and empty names, names starting with `$`, and `main`, `system`, and `information_schema` (ignoring ASCII case) are reserved. `RenameTable` names the table's schema too, so it moves the table there; `RestoreTable` puts the table in its schema field's schema, whatever its schema at `seq`. A schema rename changes no table, and `DropSchema` keeps every live table in `main` or a live schema (`WvletFormal/LogCatalog/Commit.lean`, `commit_scoped`). Snapshot names stay database-wide.
- `CreateSnapshot`, `CloneTable` (its fork seq), and `RestoreTable` (its seq, and for a dropped table the version before its drop) also fail when that version is below the horizon and isn't a snapshot's version.
- `RestoreTable` makes the table (live or dropped) table `name` again with its row as of `seq`: same id, parent, and properties. When its schema version at `seq` differs from its last one, the columns at `seq` become the next schema version. It frees the table's current name when that differs, and changes no file: a restore whose files differ also retires all and re-adds `seq`'s files, with their paths, in the same transaction.

- `RewriteFiles` retires its files as `RetireFiles` does and states that the files its add operation added hold exactly their rows (a data compaction). Each of those files dates its rows from the newest seq among the retired files, where a file a `RewriteFiles` added counts its own date and an inherited file its seq. Readers apply it as `RetireFiles`; the date is kept only in full roots' segments (see Partition sets and roots), and only `NoMatchingFileSince` uses it.

- Schema version 1 is the `CreateTable` columns with ids 0..n-1; each `SetSchema` makes the next version. Files keep the schema version they were written with.
- `AttachPartitionSet`'s file `n` has id `[seq, tx, op, n]`, the same as inline file `n` of an `AddFiles` at that position. Retiring a file of a set, or one a clone inherits, records a removal; `RetireAll` on a clone retires inherited sets whole.
- A transaction's operations apply in order, each against the state the earlier ones left; any failure rejects the whole transaction.

| Tag | Condition | Fields | Holds when, at the version before the commit |
| --- | --- | --- | --- |
| 1 | `NoFileChangeSince` | table, base seq | the table exists and its files didn't change after the base |
| 2 | `NoMatchingFileSince` | table, base seq, `[[column_id, lo, hi]...]` | the table exists, and no file or partition set added after the base may match every range (by its statistics; a set by its merged statistics, a file a root covers by its root sets' merged statistics), except one a `RewriteFiles` added whose rows date from the base or before |

## Isolation and conflicts

- Commits are serial: version `seq` is the one batch put at `log/<seq>`, and each transaction is validated against the state at `seq - 1` plus the transactions before it in the batch. A read at a version sees exactly the batches up to it (snapshot isolation).
- Writers declare what they read through conditions, so write skew between tables is possible: two transactions that each read one table and write another both commit.
- What conflicts: appends (`AddFiles`) never conflict unless the table or schema version is gone. `save to` (`RetireAll` + `AddFiles` under `NoFileChangeSince`) conflicts with any file change after its base. A copy-on-write delete or keyed append (`RetireFiles` + `AddFiles` under `NoMatchingFileSince`) conflicts with a later file that may hold a matching row, or a retire of a file it read. A data compaction (`AddFiles` + `RewriteFiles`, no condition) never conflicts with appends, and with a delete only when both retire the same file: the files it adds hold rows of files live at the delete's base, which the delete read (`WvletFormal/LogCatalog/Rewrite.lean`). `SetSchema` conflicts with any other schema change. Name changes conflict on names. A conflict is `COMMIT_CONFLICT`; the writer may re-run on the new version.

## Mirrored tables

An OLTP store (`wvlet-oltp`) publishes tables into L-Store through a subscriber (`MirrorSubscriber` in `wvlet-oltp`, package `wvlet.lang.oltp.mirror`), which applies whole OLTP transactions up to a cut version V in one commit ([plans/2026-12-13-oltp-m3-lstore-mirror.md](../plans/2026-12-13-oltp-m3-lstore-mirror.md)). Under writer feature `oltp_mirror`:

- A mirrored table has the property `wvlet.oltp.source`, the source's id, and `wvlet.oltp.version`, the OLTP version its rows hold (a decimal integer). Every commit of a source sets the version of all its tables, so they share one version.
- A commit that writes the tables of source `<id>` records `"oltp:<id>": V` in its `reads`.
- Commit validation rejects a transaction when a table it changes has, as of the version before it (for a dropped table, its last row before the drop), `wvlet.oltp.source` = `<id>` and the transaction records no `oltp:<id>`, records a V at or below the table's `wvlet.oltp.version`, or doesn't set the table's `wvlet.oltp.version` to V. So a retry of a commit that landed, or a commit built from an older version of the mirror, is rejected, and nobody else writes a mirror. The check reads only the tables the transaction changes, and builds skip it while the database doesn't list `oltp_mirror` and the transaction records no `oltp:` key.
- Changing means `RenameTable`, `SetSchema`, `AddFiles`, `AttachPartitionSet`, `RetireFiles`, `RetireAll`, `SetProperties`, or `RestoreTable` of the table. A `DropTable`, a `RewriteFiles`, and the adds a `RewriteFiles` names (a data compaction, which keeps the rows) are allowed from any writer. Operations on a table created in the same transaction aren't checked.
- Readers treat mirrored tables as any other table. `WvletFormal/Oltp/Mirror.lean` proves that under this rule the rows of a mirror at its version equal the OLTP snapshot at that version.

## Types

- Column types are the strings `boolean`, `int` / `integer`, `long` / `bigint`, `double` / `float` / `real`, `string` / `varchar`, `date`, `timestamp` (no time zone, UTC wall time), `timestamptz`, `decimal(p,s)`, `null`, and `any` (`LogWarehouse.ptypeOf`). Writers write the engine's names (`PType.name`). An unknown type fails the read of its table.
- Allowed widenings: `int` / `integer` to `long` / `bigint` / `double`; `long` / `bigint` to `double`; `float` / `real` to `double`. Any other type change makes a new column (a nil id).
- Data files: see Data files below.

## Data files

- A data file is Parquet with one top-level field per column of the schema version its entry records (the `AddFiles` or partition set version), every field optional. Writers set each field's `field_id` to the column id + 1 and the footer key-value `wvlet.lstore.field_id_base` to `1`, since Iceberg readers reject field id 0. Files without the key number fields from 0 (the column id); files written before column ids have no field ids.
- A reader maps each current column to a file's field: the field whose `field_id` is the column id plus the file's base when the file has field ids, otherwise the field named as the column was named at the file's schema version. A column the file has no field for reads as NULL. A field whose type is narrower than the column's (an allowed widening) is cast on read. Fields of dropped columns are ignored.
- Without `column_ids`, a schema change retires every live file of the table in the same transaction (`RetireAll` + `AddFiles` of the rows in the new shape), so every live file holds the table's current columns and builds that read by current name read them correctly.
- With `column_ids`, a schema change may commit `SetSchema` alone: files keep the columns they were written with. A type change that isn't an allowed widening (a new column id) still rewrites the files, since the new id's values come only from a rewrite. `WvletFormal/LogCatalog/Schema.lean` proves that reading every file by id at the current schema gives the rows of rewriting it at every change, and that a file without field ids, read by the names of its version, maps to the same ids.

## Statistics

Per data file and column id, `[column_id, min, max, nulls]`. A file without an entry for a column can match any range; a nil `min` or `max` is an unknown bound. `nulls` counts nulls, and a file with rows whose nulls equal its rows matches no range.

| Column type | Encoding of min / max |
| --- | --- |
| `int`, `long` | integer |
| `date` | integer, days since 1970-01-01 |
| `timestamp`, `timestamptz` | integer, microseconds since the epoch (UTC) |
| `decimal(p,s)`, p ≤ 18 | integer, the unscaled value |
| `double` | float; no statistics when the file holds NaN; `-0.0` and `0.0` compare equal |
| `string` | string; at most 64 UTF-16 units, never splitting a surrogate pair. The min is truncated; a longer max is truncated and its last unit incremented, or unknown when that unit is `￿` or a surrogate |
| `boolean` | boolean, `false` < `true` |
| `decimal(p,s)`, p > 18, nested, `null`, `any` | no statistics |

- Strings compare by UTF-16 units. An integer and a float compare as doubles; values of other mixed types never compare (unknown).
- Statistics are keyed by column id, so they stay valid across renames; a file written before a widening keeps statistics in its narrower type, which compare by the rule above.
- Merged statistics (partition set pointers, root sets) take the least min, the greatest max, and the sum of nulls; a column some file lacks gets no merged entry, and an unknown bound stays unknown.

## Partition sets and roots

A partition set is a Parquet file, one row per data file of its pointer, in order. Footer key-value metadata: `wvlet.lstore.table` (the table id) and `wvlet.lstore.schema_version`.

| Column | Type | Content |
| --- | --- | --- |
| `path`, `rows`, `bytes`, `schema_version` | string, int64, int64, int64 | the data file entry |
| `checksum` | int64, nullable | the file's CRC32; absent in sets written before checksums |
| `c<id>_min`, `c<id>_max` | int64, double, string, or boolean, by the column's statistics encoding | the bounds, null when unknown |
| `c<id>_nulls` | int64 | null when the file has no statistics for the column |

The pointer's CRC32 covers the whole set file. Readers check it, the footer table, schema version, row count, and statistics column types before using a set.

A root (`root/<seq>`) is `"WVRT" | MessagePack [seq (int), format (int), payload] | CRC32` like a batch. It holds the statistics of every file added at or before `seq` in root partition sets (`wvlet.lstore.schema_version` = `root`; the set columns plus `file_seq`, `file_tx`, `file_op`, `file_n`, live rows sorted by the lowest column id's min; removed files in separate history sets). Payload format 1 is `tables`, format 2 `[tables, state_hash or nil]`, and format 3 `[tables, state_hash or nil, state]`; `tables` is `[[table id, [[path, count, rows, crc32, merged stats, live]...], [absorbed set pointer ids...]]...]`.

A format 3 root is a full root: `state` is `[time_millis, protocol_revision, retired_bytes, relations, [[table id, files]...], [[from, to, commits]...], retired_files]`, where each of `relations`, `files`, and `commits` names a segment as `[path, crc32, keys]`. `time_millis` is the batch time at `seq`, `protocol_revision` the newest `catalog.json` revision a transaction up to `seq` recorded, `retired_bytes` the applier's count of retired bytes, and `retired_files` its count of retired data files (a 6-element `state`, written before it, counts 0; builds before it skip a 7-element one as a root they can't read, and no release before it reads full roots). A segment is `"WVSG" | MessagePack [format (int, 1), [[relation, [[key, [[added_seq, removed_seq or nil, row]...]]...]]...]] | CRC32`, every row version of each relation as of `seq` (a version removed after `seq` is open). The `relations` segment holds `names`, `tables`, `columns`, `partition_sets`, `set_tombstones`, `changes`, `snapshots`, `horizon` (key `"horizon"`, row the horizon; only in roots of logs with a `SetHorizon`), and `schemas` (key a schema id, row its name; only while a version the root keeps has a schema); a table's `files` segment its `partitions` (data file entries without statistics, which the root partition sets hold) and `tombstones`; a `commits` segment the commits of seqs `from + 1` to `to`. Keys and rows use the operation encodings (table ids, file ids, data file entries, statistics, partition set pointers); a `partitions` row is `[data file entry, schema_version]` and a `partition_sets` row `[pointer, schema_version]`, each with a third field, the seq its rows date from, when a `RewriteFiles` added it; a `names` key is the name for a table of `main` and `[schema id, name]` for one of another schema, a table row is `[name, schema_version, next_column_id, parent or nil, fork_seq or nil, depth, [[key, value]...] sorted]` with the schema id as an 8th field for a table outside `main`, a column key `[table, schema_version, column_id]` and row `[name, type]`, a change `[last_change_seq, last_file_change_seq]`, a snapshot `[table or nil, seq]`, and a commit row `[seq, author, kind, time_millis]` keyed by `tx_id`. A writer reuses the previous full root's segments a table's files didn't change in and its commit chunks, merging more than 8 chunks into one.

- A root is only an access path: every read at every version equals full replay (`WvletFormal/LogCatalog/Roots.lean`, and for full roots `FullRoots.lean`). A reader skips a root it can't read, whose format it doesn't know, or whose sets or segments are missing or fail their CRC, and falls back to an earlier root or to replay. Root formats therefore need no feature while the log is complete.
- A reader that adopts a full root starts at its seq with every relation from the segments and replays only the batches after it, which it reads by name in windows read together; a batch found after a missing one in a window is `CORRUPTED_LOG_RECORD`.
- `root/latest` is only an access path, like a root: a reader that finds it missing, unreadable, above the seq it may read, or naming a root it can't adopt lists `root/` and takes the latest root it can adopt. It adopts the hinted root only when the log follows it: the root's batch time is within half the grace period of the reader's clock, or no truncation mark's horizon is above `seq + 1` (otherwise truncation may have deleted batches after a stale hint, which concurrent writers can leave since the hint is a plain put). With `0`, a reader replays from `log/1` when it exists, and lists `root/` otherwise. Builds before the hint ignore it, and their garbage collection may delete it after the grace period; a reader then lists.
- `state_hash` is `CatalogStateHash` at `seq`: 64-bit FNV-1a, as 16 hex digits, of the MessagePack value `[tables, snapshots]`, or `[tables, snapshots, schemas]` while a schema is live (schemas sorted by id, each `[id, name]`), with tables sorted by id, each `[id, name, schema_version, next_column_id, parent or nil, fork_seq or nil, properties sorted, columns, live files]` and the schema id appended for a table outside `main`, and each file `[file id, path, rows, bytes, crc32 or nil, schema_version, stats sorted by column id]`. The hash is the same with or without a root and on every platform.
- Under a horizon `h` (see Log truncation), a full root at `seq` keeps a row version only when it is open at `seq`, removed after `h`, or visible at a pin: a snapshot's version, or the fork seq of a clone a kept table version names (to a fixpoint). It keeps commits at or above `h` or at a pin, and leaves out history-set rows of files whose versions it dropped. A table whose versions are all dropped has no `files` segment.

## Log truncation

- `SetHorizon(h)` records that no new read starts below `h` except at a snapshot's version. The horizon is the `horizon` relation, so every node reads the same one at every seq, whatever root it opened from; it never moves back. Writers commit it only during expiry, at most the branch's floors (table floors included) and, for each branch that reads this log, its fork, its floors, and the forks and snapshot versions its own commits made.
- The idempotency check of `tx_id` counts only commits at or above the horizon; a retry of a transaction committed below the horizon commits again.
- After committing `h`, a writer deletes the branch's own batches below `h` only when a full root at or above `h` covering the branch reads intact, every branch reading this log has one at or above `h - 1`, and the batch is older than the grace period (3 days, by modification time). Before deleting any, it puts the next truncation mark `truncation/<n>` (the first `n` after the marks it reads) holding `h`, so the marks' highest horizon is at least that of every deletion. `log/<h>` always stays. A reader that opens a log whose oldest batch is above 1 needs a full root at or after the gap, else fails with `CORRUPTED_LOG_RECORD`; a process catching up that finds the next batch gone fails with `UNEXPECTED_STATE` and must reopen. A missing next batch `s + 1` was deleted exactly when a truncation mark's horizon is above `s + 1`: the reader reads the marks after those it has read, and fails when one is. Since a batch is deleted only when older than the grace period, and a later batch is never older than an earlier one, the reader may skip reading the marks when the last applied batch's time is within half the grace period of its clock, or a check of its own that recent showed no next batch. An opener trusts no earlier check: the root it starts from may be an older one, when the latest can't be read. A log with no marks that lists `log_truncation` may have been truncated by a build before the marks (none was released); a reader lists `log/` after its seq once instead. An opener without a root whose `log/1` is missing fails when a mark exists (or, without marks, a listing shows a later batch), and the log is empty otherwise. A build without `log_truncation` can't open the database, but a process of such a build already open keeps running until it misses a deleted batch, so upgrade or restart long-lived processes before the first truncation.
- `check` accepts a log starting at its oldest kept batch, replays from the oldest readable root at or after it, and compares commits only at or above the horizon.

## Retention

```json
{"policy":{"days":7.0,"versions":1,"dropped_days":7.0},"branches":{"main":{"floor":13,"tables":[["4.0.0",15]]},"dev/<branch_id>":{"floor":14,"tables":[]}}}
```

- The latest `retention/<n>.json` holds the database's policy and, per branch (`main`, or `<name>/<branch_id>`), the catalog floor, the tables (by id) whose floor differs, and optionally `retired_bytes` and `retired_files`: the branch's retired data file bytes and files when the latest expiry pass recorded them, from which writers count toward their next automatic pass (absent means 0; readers that don't know it ignore it, and a merge keeps the larger value). No record means the default policy and floor 0. A writer puts record `n + 1` merged with record `n`, so no floor moves back, and retries on a lost race. Older records are removed only by garbage collection, after the grace period. A reader that has seen record `n` finds later ones by reading `n + 1`, `n + 2`, … until one is missing (listing again when record `n` itself was collected). The first time, it starts from the record `retention-latest` names, and lists `retention/` only when the hint is missing, unreadable, or names a record garbage collection removed: records from any existing one up are dense, since garbage collection deletes stale records one at a time from the oldest, so a stale hint (a plain put, which racing writers or builds before it leave behind) only costs reads. Builds before the hint delete stale records in parallel; one of their passes cut short can leave a gap above an older record, and a reader whose hint names that record (left stale by such a build's writes) takes it as the latest. The hint is outside `retention/`, so builds that take the records from a listing of the folder never see it, and their garbage collection leaves it.
- A table's policy can be overridden by its properties `retention.days` and `retention.versions` (a `SetProperties` commit).
- `dropped_days` (absent means 7) protects the latest drop of each table name of a schema, by schema id and name case-insensitively, then by drop version and table id, while the drop's batch time is within `dropped_days`: that table's floor stays at most the version before its drop. A newer drop of the name supersedes the protection. A build that doesn't know `dropped_days` ignores the key and expires such tables by the regular window, and since floors never move back, the protection is then lost.
- A version below a table's floor, and not named by a snapshot, is expired: a read of it fails with `VERSION_EXPIRED`, and its files may be gone. An expiry pass writes its floors before deleting any file, and deletes only files no retained version of any branch reads and no Iceberg export names ([engine.md](engine.md) has the kept set). `check` doesn't report a missing file that no retained version reads.
- Retention is not a feature. A build without it reads an expired version as missing files (`CORRUPTED_DATA_FILE`) and its `check` reports them; it can't make a retained version unreadable.

## Iceberg export

- `iceberg/<table>/` (the table's name in lower case) holds a read-only Iceberg v2 table of a main-branch table of schema `main` at one version, and `iceberg/<schema>.<table>/` (both names in lower case) one of a table of another schema, one folder level like `main`'s so it never nests in a `main` table's folder and the listing of `iceberg/` finds it. It is written by `call export_iceberg()`: `metadata/v<N>.metadata.json`, `metadata/version-hint.text` (`N`), one manifest list `metadata/snap-<version>-<N>.avro`, one manifest `metadata/<N>-m0.avro`, and `export.json`. A branch's exports are in `branches/<name>/<branch_id>/iceberg/<table>/`, so dropping the branch drops them. Nothing in the log names them, and replay ignores them.
- `exports/<table_id>.json` (under the branch's folder for a branch) lists the folder names of a table id's exports. An export adds its folder, taking it out of another table id's index when the folder held that table's export, and a drop removes it. A refresh after a commit reads the index of each table it wrote, so the commit path never lists. The index changes like the protocol: from revision `r` (0 when the key is absent), a writer puts claim `exports/<table_id>/<r+1>.json` with the new content if absent (losing means another writer changed it: re-read and retry on top of it), then replaces `exports/<table_id>.json` with it unless that already holds a newer revision. The index is the newer of the file and the claims after its revision, read by name until one is missing. Claims and the index are never deleted, except with a branch's folder; an index with no folder is `{"iceberg":[],"revision":r}`.
- An export claims its metadata version `N` by putting its manifest `metadata/<N>-m0.avro` if absent, where `N` is one above the larger of `version-hint.text` and `export.json`'s `metadata_version`. It claims before it writes anything else, and only the claim's writer pins files for `N` and writes its manifest list and metadata, so racing exports of one folder never mix files of two versions; it reads the `export.json` it replaces after the claim. Equal bytes are an export of the same version and files, which counts as the claim: writers derive the Avro sync marker of manifests and manifest lists from their content (two 64-bit FNV-1a hashes), so exports of one version write equal files. Builds before that write a random marker, so their racing exports of one version keep retrying above each other. Losing means another export took `N`: the writer reads the claims above `N` by name until one is missing and retries above the newest (a following export at the latest version), up to 16 tries. Claims are dense: every export claims one above a hint, an `export.json`, or a claim it lost, and a replaced export's claim stays until garbage collection. Before writing `version-hint.text`, a writer that finds a hint above `N` deletes its metadata and manifest list and retries above the hint. After its puts, a following export reads the claims above `N` the same way, and when any holds another manifest (a newer export, which may have finished between the writer's hint check and its puts), it exports again above the newest. So the last racing export to finish names the latest version. The last try skips both checks, so racing exports that use up their tries can leave an older version current until the next refresh; an export at a given version is current when it finishes last. Builds before the claim put the manifest without it; builds before claims stayed deleted a replaced export's claim, which could leave an older version current until the next refresh.
- The metadata has one snapshot, whose id and sequence number are the L-Store version, an unpartitioned spec, and every schema version of the table as an Iceberg schema (schema id = version, field id = column id + 1, every field optional), the current one as `current-schema-id`. The manifest lists every live data file of the version by absolute URI (`file:` for a local database, the database's `s3://`, `gs://`, or `az://` prefix on an object store) with its rows, bytes, value and null counts, and bounds in Iceberg's single-value encoding. A string bound with a UTF-16 unit at or above U+D800 is left out (L-Store orders strings by UTF-16 units, Iceberg by UTF-8 bytes), and a zero double bound is written as -0.0 (lower) or +0.0 (upper). `schema.name-mapping.default` maps each field id to the column's names over its versions, for files without field ids.
- A table is exported only when every column has an exact Iceberg type (boolean, int, long, double, string, date, timestamp, timestamptz, decimal) and every live file's columns are the current type, int under long, or a decimal of the same scale and lower precision; and when no live file numbers its fields from 0.
- `export.json` is `{"table","name","version","follow","metadata_version","files"}`: the table id, the export's folder name (the table's name, `<schema>.<table>` outside `main`, at its first export; a following export is refreshed there by table id after a table or schema rename), the exported version, whether the export follows the latest version, `N`, and the data file paths. It is written with the replaced export's paths too before the version is checked retained, and with only its own after the new metadata and `version-hint.text` are written, and expiry and garbage collection keep every path an `export.json` lists (`export_keeps` in `WvletFormal/LogCatalog/Expiry.lean`). A replaced export's metadata and manifest list are deleted by name, from its `metadata_version` and `version`, by the export that replaces it; its manifest (the claim) stays. `drop_iceberg_export` deletes the hint and the current export's three files by name, then `export.json`, without listing; claims of replaced exports stay, and a new export into the folder reads past them by name. Garbage collection deletes the files of an export folder older than the grace period except `export.json`, `version-hint.text`, the three files of the version `export.json` names, and the claim, manifest list, and metadata of the version the hint names: replaced exports' claims, tries that lost or crashed, and a dropped export's leftovers. A new export can reuse a version's file names, so it reads `export.json`, the hint, and each file's age again just before deleting, and deletes claims after the other files. Expiry and garbage collection find exports by listing `iceberg/` of main and of each live branch.
- Exports are not a feature: a build without them ignores `iceberg/` and `exports/`, but its expiry doesn't keep exported files. Golden database `spec/lstore/iceberg-export-1` holds a main and a branch export (`export.json` and the index; the Iceberg metadata names absolute paths, so the golden copy leaves it out), and `iceberg-export-2` the same with revisioned indexes and their claims, a dropped export included. A build before revisions reads an index's folder names and ignores `revision`; an index it replaces reads as revision 0, so a later build takes the newest claim over it.

## Branches and staging

- `branches/<name>/branch.json` is `{"id","parent","parent_id","fork_seq"}`. The branch's versions after `fork_seq` are under `branches/<name>/<id>/`, so a dropped and re-created name never sees the old log. Branch names never start with a digit. Data files, partition sets, and staging are shared by all branches. The protocol is per database.
- `staging/<tx_id>` is a batch whose `batch_id` holds the branch, `committer_id` the tx id, and `time_millis` the base version; its one transaction holds the staged operations. It is not part of any version.
