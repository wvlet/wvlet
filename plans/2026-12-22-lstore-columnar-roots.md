# L-Store: keep the files of small commits only in root partition sets

## Goals

- After compaction, opening a table built by many small commits, and the memory each reader keeps for it, depend on the number of root partition sets and the files added since the root, not on the number of live files.
- Every read, at every version, still equals full replay.
- `compact` rewrites only the root partition sets whose files changed.

## Background

- A bulk write lists its files in a partition set, and readers hold one pointer. A small commit lists its files inline in the log, and each becomes a row that every reader keeps in memory.
- Compaction already copies those files into root partition sets, with their paths, sizes, ids, and statistics. The root's per-table `files` segment holds a second, row-based copy, which every reader loads when it opens.
- Measured on one run (catalog entries only, two statistics columns), one file per commit, after compaction:

| Files | Segments | Open | Heap after open |
| ---: | ---: | ---: | ---: |
| 10,000 | 1.5 MB | 81 ms | 8 MB |
| 100,000 | 15.6 MB | 274 ms | 79 MB |
| 1,000,000 | 164 MB | 3,681 ms | 781 MB |
| 1,000,000 in partition sets of 10,000 | under 0.1 MB | 6 ms | under 0.1 MB |

- The in-memory rows also answer what commits and replay ask: is this file live, how old are its rows, how large is it. Those answers must not come from data files or partition sets. Two checks already break that rule for tables with partition sets: retiring a delete file, and a write that conflicts with a newer delete file.
- Opening reads every root partition set in full to check its CRC, and compaction writes a table's live files as one set, so both also cost in proportion to the live files.
- The current root format (2) shipped in v2026.12.1.
- Root workspace chunks already set the pattern used here: small segments that commits and reads load only when they reach them.

## Design

Lane: Standard. It changes the storage format of roots, and builds up to v2026.12.1 can't read the new ones.

What a user notices:

- Nothing changes in queries, commands, or results. A streamed table opens faster and uses less memory once a root in the new format exists.
- The first compaction after upgrading (automatic after writes, or `call compact_catalog()`) writes that root. A database whose latest root is in an older format gets none of the savings, and may use more memory than today, until the next compaction. That happens again whenever a v2026.12.1 process compacts the same database.

Decisions:

- **One copy.** Root partition sets become the only copy of the data files a root covers. The `files` segment and the `partitions` relation keep only files added since the root, and delete files.
- **Sets by file id.** A table's live root sets cover disjoint, ascending ranges of file ids, and are cut at a fixed number of files. Rows inside a set stay sorted by the first statistics column, so row groups still prune.
- **A file id index per set.** Each root set, live or history, gets a small segment with its file ids, the seq each file's rows date from, and for history sets the seq that removed each file, all run-length encoded. A commit or replay that names a covered file, or a file a clone inherited from an older version, loads only the indexes whose id range holds it. File ids don't change.
  - One file per commit into one table is one run. Group commits and commits to other tables break runs, so in the worst case the index has an entry per file. It then grows with the live files, at a few bytes each, but is still not loaded at open. The benchmark includes two tables streamed together.
- **Removals.** Retiring a covered file adds a removal row in memory, as for partition sets today. The next root folds those rows in: the file leaves its live set and goes to a history set. Two kinds of removal rows stay in memory, as today: a clone's removals of inherited files, and removals from the table's own partition sets of 1,024 files or more.
- **Retiring everything** (`RetireAll`) records one marker for the table instead of one row per file.
- **Commit records** (added during implementation). A reader also kept a row per commit, so that a retried transaction commits once. With one file per commit, those rows were half of the memory per file. The root's commit chunks become their only copy too. A root names each chunk's least and greatest transaction id: ids ascend with time, so a new transaction is above every chunk and reads none, and a retried one reads the chunks that may hold it. The chunks still grow with the commits since the horizon, about 80 bytes each in storage, but opening doesn't read them.
- **Table changes** (added during implementation). A reader also kept, per table, every version that changed it, about 70 bytes per commit. Opening now reads only each table's last change. An older one is in the commit chunk of the version that replaced it, which reads of older versions and retention by version count read when they need it.
- **Small partition sets.** Root sets already hold the files of the table's partition sets under 1,024 files. For those files the index decides liveness, and the pointer remains only for listing and garbage collection.
- **Checks over a whole table.** Whether a delete file still hides something uses the oldest row date recorded per set, then the indexes. Conflicts with files added after a base use the sets' merged statistics, then the indexes. A conflict with a newer delete file still reads the statistics of the files being retired from their sets, at commit only, as today.
- **Compaction cost.** A live set is rewritten only when it lost files, or is small and next to a changed one. Small neighbours merge, so the number of sets stays proportional to live files divided by the set size.
- **Older versions.** Reads before the root's version use the live sets plus the history sets, by the seqs that added and removed each file. When the horizon moves, only history sets with rows below it are rewritten.
- **Checks when first read.** Opening no longer reads root sets or indexes. A missing or corrupt one fails the reads and commits that need it, never answers "not live", and no longer makes the open fall back to an older root. A process left open so long that garbage collection removed its root's files gets an error that asks to reopen the database.
- **Nothing is deleted on unverified roots.** Truncation reads and checks every set and index of the root it relies on, for the branch and every branch that reads its log. Expiry, orphan removal, and `check` list data files from the live and history sets of every branch, and a missing or corrupt set stops expiry and orphan removal before any delete.
- **Root format 3.** Writers write only format 3; readers read 1, 2, and 3. A root in an older format is loaded with all its rows in memory, so there is one code path after opening.
- **Older builds.** v2026.12.1 ignores a root format it doesn't know, and no path was found where it misreads a table or deletes a file a format 3 root needs.
  - With a complete log, it replays the log and gives the same answers, slowly. Its `wvlet catalog check` reports each format 3 root as unreadable.
  - With a truncated log, it can open only from an older root that still has every later batch. Otherwise it fails with an error that doesn't say to upgrade.
- **A reader feature for truncated logs.** A database gets the reader feature `columnar_roots` once its log is truncated and depends on a format 3 root, before any batch or older root is deleted. Older builds then refuse it with an error that names the version to upgrade to. A database that never truncates its log stays open to them.
- **Garbage collection protocol unchanged.** The indexes are segments the root names, kept and removed like today's.
- **Estimates.** The counters of retired bytes and files, which only decide when expiry runs, use a set's average file size for covered files, as they already use a fixed size for files in partition sets.
- **Tests.** Lean model first, clones of older versions included, then the conformance and model tests against full replay, a new golden database, and before and after numbers at 10,000, 100,000, and 1,000,000 files: open, heap, segments, lookup, replacing 100 files with 1, and `compact`.

Out of scope: a process that stays open and never compacts keeps the files added since it opened in memory, as today.

## Alternatives and Why Not?

- **Load today's `files` segment lazily, in chunks**: opening gets cheap, but listing the table loads every row again, and the second copy stays.
- **Let commits read the root sets**: no index needed, but validation would depend on Parquet reads of whole sets.
- **Turn small commits into partition sets in the log**: file ids would change, and older versions with them.
- **Add the feature with the first format 3 root**: simpler, but it locks out older builds that could still read a complete log correctly.
- **Add no feature**: older builds fail on truncated databases with a misleading error.
- **Keep writing format 2 as well**: brings back the segment this removes.
