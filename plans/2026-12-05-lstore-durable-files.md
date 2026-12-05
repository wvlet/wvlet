# L-Store phase 1: durable data files and file checks

Phase 1 of [2026-12-05-lstore-reliability.md](2026-12-05-lstore-reliability.md).

## Goals

- A committed version never names a torn or missing data file: every data file and partition set is durable before the commit that names it.
- A truncated, missing, or replaced data file is reported as such, not as a Parquet decoding error or silently fewer rows.
- One command checks a whole database: log, files, roots, and a state hash comparable across platforms.

## Background

- Partition sets and root sets already go through `LogStorage.put` / `putIfAbsent`, which on local storage write a synced temp file, rename it, and sync the folder (#2858). Data files don't: `LogWarehouse.writeFiles` writes Parquet straight to its path without `fsync`.
- Data file entries already record `bytes`; nothing checks it. Partition-set pointers and root sets carry a CRC32; data files carry none.
- uni 2026.4.5 has CRC32 on every platform (`java.util.zip` on JVM and Native, pure Scala on JS), but no CRC32C, so checksums are CRC32.
- Roots already carry a CRC32 in their envelope, and a root whose sets are missing or fail their checksum is skipped at open, falling back to an earlier root or replay.

## Design

Lane: Standard, pre-approved by the launch prompt (phase 1 scope of the accepted plan, merge authorized for the chain).

- **Durable writes.** `writeFiles` encodes each Parquet data file in memory and writes it with `LogStorage.put` under the database root, so data files get the same synced write, atomic rename, and folder sync as partition sets, and go through `FaultyLogStorage` in tests. The CRC32 comes from the same bytes.
- **Entries.** `AddFiles` file entries gain a fifth field, the CRC32 (written only when known, so old entries keep their bytes). Partition sets (and root sets) gain a nullable `checksum` column. Old entries and sets without them read as unknown.
- **Reads.** A `LogTable` stats each of its files once before the first footer read, and fails with a new `CORRUPTED_DATA_FILE` error naming the file, the table, and the two sizes when a file is missing or its size differs. Checksums are not read on the query path.
- **Roots.** Root format 2 adds the catalog's state hash at the root's seq. Older builds skip a format-2 root and replay, which they already do for a root they can't read.
- **State hash.** A 64-bit FNV-1a hash of a canonical encoding of what reads see at a version: tables, their schemas and properties, snapshots, and every live file with its entry and statistics. Identical on JVM, Node, and Native, and identical with or without a root (roots never change a read).
- **`wvlet catalog check <path>` and `call check()`**: per branch, the log's CRCs and dense seqs; every data file and partition set any log record names exists with its size and checksum; each root is adopted (passes its own validation) and its reads at its seq hash equal to full replay and to the hash it recorded; and the state hash at the latest version. The CLI prints a report and fails on any issue; `call check()` returns `ok` or `failed` with a JSON report.
- Tests: crash between data file and commit (torn data file, crash before the log append, crash after it), reads and `check` over truncated, missing, and replaced files, golden bytes for the new entry and root encodings.

## Alternatives and Why Not?

- Stream Parquet to a synced file and read it back for the CRC: one more read of every file; uni's CRC32 takes whole arrays, and L-Store writes already hold their batches in memory.
- Check checksums on every read: doubles read I/O (as the accepted plan says).
- Validate a root's state hash on open: needs a second replay; `check` does it instead.
