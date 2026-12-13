# Preallocate the OLTP commit log's segments

## Goals

- Cut the OLTP store's durable commit latency (~4 ms) toward PostgreSQL 16's (~1.6 ms) on the same host, by making each commit's sync flush the log data only.
- Throughput at 16/64 clients and SI retry rates follow from that latency (#3190: pgwire update at 64 clients, 8.6k vs 26.9k tps; p99 770–810 ms vs ~230 ms).

## Background

- `SegmentCommitLog.append` writes each group at the end of the last segment and calls `datasync()`. The write grows the file, so fdatasync must also commit the new size, which on ext4 is a journal commit: about two device flushes per commit.
- Postgres writes WAL into segments that were zero-filled in advance, so its fdatasync flushes data only. #3169 found fdatasync ≈ fsync for our log and concluded that gains need preallocation.
- Measured on spark1 (NVMe, ext4), 256-byte record + fdatasync, 2000 ops, twice:
  - append to a growing file: p50 3.8 ms, mean 3.9 ms.
  - overwrite in a zero-filled 64 MB file: p50 1.1–1.2 ms, mean 1.37 ms.
  - overwrite in a `posix_fallocate`d file: p50 1.1 ms, but p99 4.4–5.3 ms (unwritten extents convert on first write).
  - zero-fill 1 MB or 4 MB ahead of the end as the log grows (20k ops): p50 1.2 ms, mean 1.38 ms; the commit that writes a step takes 7–9 ms.
- uni 2026.12.3 (the version we build with) has `FileHandle.write(position, …)`, enough to zero-fill. uni main has `preallocate`, not yet released; no uni bump is needed.
- Only `SegmentCommitLog` reads segment files: `LogNode` keeps its records in one, and the archive and replicas get decoded records through `readFrom`.
- The Lean models (`formal/WvletFormal/Oltp`) don't cover the local segment layout, so no Lean change.

## Design

Lane: Standard — it changes the OLTP log's on-disk layout and recovery rule.

- **Zero-filled region ahead of the end.** The log keeps the logical end of the last segment, and the end of its zero-filled region, in memory. It writes each group at the logical end with a positional write, then calls `datasync()` once. When a group would pass the zero-filled region, the same commit first zero-fills up to `max(end + group, the next 4 MB step)`, capped at `segmentBytes` unless the group itself is larger. That commit pays for the size change; the others flush data only.
- **Steps, not whole 64 MB segments, as a change from the brief.** The brief asked for full-size segments pre-created off the commit path. With full-size segments, every store folder, `LogNode` epoch replacement, and test log writes 64 MB up front, and the in-memory simulation file system holds 64 MB arrays. Steps cost the same per commit in the bench and need no background thread. Creating a new segment at rollover keeps its file and directory syncs inside that commit, as today: one slower commit per 64 MB.
- **Recovery, last segment.** The end is the first position that doesn't decode as a record, not EOF. Zero bytes never decode, because a zero body length is invalid.
  - Writes now land inside the file, so a crash during the one unsynced group can leave any mix of its pages: a lost earlier page followed by a later page that persisted, or a zero header followed by data. Today's rule ("damage followed by more data is an error") would reject these legal states.
  - So, as in PostgreSQL, everything from the first invalid record on is the unacknowledged tail. It is cut, and a warning names its size. The catch: bit rot inside the last segment's acknowledged records can no longer be told apart from a torn group, so it cuts those records instead of failing. The user chose this over keeping the strict check on the design card.
  - On open, the cut zero-fills the bytes from the end to the last non-zero byte, then syncs. That keeps the zero-filled region, so commits after a recovery don't grow the file. Truncating would make every commit grow the file again until the next step.
- **Recovery, earlier segments.** Every byte after a rolled segment's records must be zero; anything else is still `CORRUPTED_LOG_RECORD`, as is damage before the end of the records.
- **Reads.** `readFrom` reads each segment only up to its known end, not the whole zero-filled file.
- **Compatibility.** Older builds would read a rolled segment's zero tail as damage, so they can't open a log this version wrote. `design/oltp.md` gains that note along with the new end-of-log rule.
- **Simulation file system.** Today it can't model writes inside a file: a crash keeps either all of an unsynced in-place write or a prefix of the whole file. It will track unsynced writes per page and keep a random subset of those pages, so crash tests reach the mixed-page states above.
- Tests cover reopen with a zero tail, torn groups inside the zero region (in a random page order), a damaged rolled segment, rollover, groups larger than a step, and power loss with the simulation file system. The existing torn-tail test writes its torn bytes at the logical end instead of at EOF.
- `pg-host-bench.sh` deletes Postgres's `pg.log` on exit (~1 GB per matrix).
- Before/after: `pg-host-bench.sh kv pgwire` on spark1 (CLIENTS="1 16 64", ISOS=si) against the #3190 baseline, in the PR description.

## Alternatives and Why Not?

- **Zero-fill the whole 64 MB segment at creation** (as Postgres does): same per-commit latency, but 64 MB of writes for every new store, `LogNode` replacement, and test, and a 30–60 ms commit at each rollover unless a background thread pre-creates segments.
- **`posix_fallocate` only:** worse p99 on ext4, since the first write to each block still commits metadata.
- **Recycle truncated segments:** a recycled file holds old valid records past the end, so recovery would need a segment id in each record; not worth it while zero-filling a step costs one slow commit per 4 MB.
- **O_DSYNC / direct I/O:** not exposed by uni, and the flush count, not the syscall, is the cost.
