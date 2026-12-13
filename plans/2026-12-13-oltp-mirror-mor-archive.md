# OLTP mirror: merge-on-read cuts and archive catch-up

## Goals

- A mirror cut costs in proportion to the rows it changes, not the table size. Today a cut of 35K versions over a 100K-row table rewrites the whole table (#3143: cut p50 95 ms at 100 ms cuts, 624 ms at 5 s cuts).
- A subscriber whose log records are gone catches up from M4's archived segments, and reloads from a snapshot only when those are gone too.
- Engine reads of a mirrored table return the same rows as before.

## Background

- The mirror's cut is a copy-on-write keyed rewrite (`MirrorSubscriber.rewrite`): every file that holds a changed key is rewritten. Under random updates, that is most of the files.
- L-Store has no delete files or position deletes. Its only row removal is retiring whole files. So merge-on-read needs a new reader feature, under the `design/lstore-format.md` gate.
- L-Store already dates the rows of each file: `since` is the newest seq a file's rows date from, and a `RewriteFiles` keeps the `since` of its sources. That is the ordering equality deletes need.
- Only the mirror subscriber writes mirrored tables (the `oltp_mirror` commit rule). Any writer may run a `DropTable` or a data compaction (`RewriteFiles`) on them.
- The pinned records go missing when a pin is dropped (for example, by an operator who frees a lagging subscriber's log), when a store truncates before a subscriber's `resume()` re-pins, or when a new subscriber starts on a mirror whose version is older than the log.
- A replicated store's `changes()` already reads M4's archive: `ReplicatedCommitLog.readFrom` reads the archived segments, then the tail. But it loads the whole archive from `from` on before it cuts the range, and a missing archive prefix surfaces as `CORRUPTED_LOG_RECORD`, so the subscriber fails instead of reloading. Nothing deletes archive segments today, so they are gone only when an operator or a bucket lifecycle rule removes them.
- A single-node store (`SegmentCommitLog`) has no archive.
- Iceberg export already writes format version 2, which has equality delete files.
- origin/main has no duplicate work. Open PR #3187 adds `design/oltp.md`; these PRs revise it once it merges.

## Design

Lane: Standard. This adds an L-Store reader feature, a stored format, which is an always-gate area.

### Delete files (L-Store reader feature `delete_files`)

- A delete file is a Parquet file of key columns, added by a new operation `AddDeletes` (table, schema version, key column ids, file entry). It removes every row of a data file with `since` below the delete's seq whose key columns are equal. A null key matches nothing.
- In the cut's own commit, the delete file hides old rows but not the cut's upserts. To keep seq ordering exact inside a batch, a batch may not add data files to a table in an earlier transaction than its `AddDeletes`, and a transaction lists its `AddDeletes` before its `AddFiles`. The committer defers a transaction that breaks this to the next batch. These are Iceberg v2 equality-delete semantics.
- Delete files have file ids and are live like data files: `RetireFiles` and `RetireAll` cover them, clones inherit them, full roots store them in the table's `files` segment, and expiry and garbage collection keep them while a retained version reads them.
- Commit conditions:
  - Adding or retiring a delete file is a file change for `NoFileChangeSince`.
  - A delete file added after the base whose key statistics overlap the condition's ranges is a match for `NoMatchingFileSince`. Otherwise a concurrent `merge` could rewrite a deleted row back in.
- The `oltp_mirror` rule counts `AddDeletes` as a change. Any writer may still retire delete files through `RewriteFiles`, because that keeps the rows.
- Compaction:
  - Compaction applies the live deletes to each source file.
  - It dates its output at the newest of its sources' `since` and the seqs of the deletes it applied.
  - A delete committed concurrently has a newer seq, so it still applies to the output.
  - A `RewriteFiles` may retire a delete file when, at commit time, no live data file has a `since` below the delete's seq.
  - So compaction never conflicts with a cut, and fully applied deletes go away.
- Mirror compaction picks files by delete coverage, not size. It can rewrite a single large file, which `rewrite_files`' small-file grouping never does.
- Fail closed:
  - An explicit Iceberg export or a `RestoreTable` of a version with live delete files fails with `NOT_IMPLEMENTED`.
  - A following export's refresh warns and stays at its last version, so a cut never fails.
  - Exporting Iceberg v2 equality deletes is a follow-up.
- Builds without `delete_files` can't open the database, because the feature is a reader feature.
- Golden database `spec/lstore/delete-files-1`: a mirror's cuts with delete files, a compaction, and a fully applied delete file retired.

### Engine read path

- `LogWarehouse.parts`, and so every scan, applies the deletes to each data file's rows. This covers the scan path and every writer that rewrites a part from its rows: `delete`, `update`, `merge`, and the copy-on-write cut. The engine reads each delete file once per scan and keeps its keys in a hash set.
- Optimization toggle `lstore_delete_pruning`: skip a delete file for a data file when their key statistics don't overlap. With the toggle off, every delete applies to every older file, which returns the same rows.

### Merge-on-read mirror cuts

- A cut writes one delete file and one upsert file per changed table, under the same `oltp_mirror` commit rule. It reads no existing data file.
- The subscriber compacts a table when its delete files hold more than a fraction of its rows (default 20%, `MirrorConfig.withCompactAt`).
- `MirrorConfig.withCopyOnWrite()` keeps today's rewrite, for the before/after benchmark and as an escape hatch.

### Archive catch-up

- Recommended scope: only stores that already have an M4 archive (replicated logs). A single-node store gets no archive (see the question below).
- `readFrom` takes an upper bound and reads archive segments lazily, so a catch-up never loads more than it applies.
- A lagging subscriber catches up in bounded steps of at most `MirrorConfig.maxCatchUpVersions` versions (default 1M). Each step is one cut and moves the pin, so memory stays bounded and a crash resumes from the last step.
- Only an archive that starts after the needed version becomes `VERSION_EXPIRED`, which makes the subscriber reload from a snapshot. A hole in the middle of the archive stays `CORRUPTED_LOG_RECORD`.
- Pins keep their meaning and keep holding back truncation.

### Lean model first

- `Mirror.lean` gains a layered mirror: data files with `since`, and delete files with a seq. Its view equals the copy-on-write `rewrite` after every merge-on-read cut, every compaction (any subset of data files, at any time), and every retired delete file. So `mirror_at_cursor` holds unchanged, and `retry_noop` too.
- An attempt reads its changes from the log, the archive, or both spliced. They agree where they overlap, so a stepped catch-up reaches the target, and an expired feed leads only to a reload.
- The `WvletFormal/LogCatalog` models gain delete files: visibility in `Rewrite.lean` (`rows_every_version` with deletes applied), the commit conditions, and the pruning rule behind `lstore_delete_pruning`. Their conformance tests drive the Scala code.
- New trace kinds in `oltp-traces.json` drive the mirror conformance test through merge-on-read cuts, compactions, and archive fallbacks.

### PR split

- PR 1: the Lean models (Mirror and LogCatalog), their traces, and the `delete_files` spec. No Scala behaviour changes.
- PR 2: the format (codec, replay, roots, expiry, conditions), the engine read path with its toggle, compaction that applies deletes, the golden database, and the LogCatalog conformance.
- PR 3: merge-on-read cuts and mirror compaction in the subscriber, with the before/after benchmarks.
- PR 4: archive catch-up and its benchmark.
- Benchmarks run only on the DGX Sparks, under `flock ~/wvlet-bench.lock`:
  - lag and cut time at 100 ms, 1 s, and 5 s cuts, with copy-on-write and merge-on-read
  - catch-up time from the archive against a snapshot reload

## Alternatives and Why Not?

- **Position deletes or deletion vectors**: finding the positions means scanning the files that may hold each changed key. Under random updates that is most of the table again, so the cut stays proportional to the table size.
- **Key-range partitioned mirror tables**: copy-on-write of only the touched partitions. Under random updates, each cut still touches most partitions.
- **Archive reads only in the subscriber (a `LogArchive` in `MirrorConfig`)**: duplicates what `ReplicatedCommitLog.readFrom` already does, and other change-feed readers wouldn't get it.
- **Let pins stop holding back truncation once records are archived**: this would change pin semantics and the M4 truncation protocol, which the Lean `Epoch` model covers. Out of scope.
