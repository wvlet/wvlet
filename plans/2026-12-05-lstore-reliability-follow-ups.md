# L-Store reliability: closing the follow-ups

Follow-ups of the merged phases 1–6 of [2026-12-05-lstore-reliability.md](2026-12-05-lstore-reliability.md), checked against main at 45d468dc6. S3 (7a) and Iceberg export (7b) run in other sessions.

| # | Follow-up | From | State on main | Action |
| --- | --- | --- | --- | --- |
| 1 | Rewrite merge holds a group's rows several times (scan, concat, sort, encode) | #2880, #2884 | open | PR B: sort an index over the scanned batches (no concat), gather one output chunk at a time, and encode Parquet straight to storage through a new `LogStorage.putStream` that checksums as it writes |
| 2 | `check` replays the log once per root and reads data files whole | #2865 | open | PR A: one full replay per branch; each root opened against a view of the log that ends at the root's seq, so it replays nothing; only the latest full root also replays the tail; expiry's kept set reuses the replay; checksums read in chunks (`LogStorage.readChunks`, CRC32 combined per chunk) |
| 3 | `system.partitions` has no checksum | #2865 | open | PR A: nullable `checksum` column |
| 4 | Expiry waits for 256 MB retired | #2880 | done in #2884 (`expiryFiles`, 1,000 files) | drop |
| 5 | A long-running process keeps every replayed version in memory | #2881 | measured | not implemented (see Measurements) |
| 6 | Liveness index for root-covered files | #2878 | measured | not implemented (see Measurements) |
| 7 | Older builds can't open newer databases | #2865, #2881 | error names the features, not a build | PR A: `catalog.json` records the build that added each feature (optional `featureBuilds`, ignored by older builds); the error names the features and the build to upgrade to; website gets an "Upgrading wvlet" section; spec updated and a golden database added |

Measurements are recorded in the PRs, with no targets.

## Measurements (2026-12-05, M-series Mac, `MemoryLogStorage`, JVM)

- **#5, history in a long-running process.** A `save to` loop (`RetireAll` + `AddFiles` of one file per commit), with a root every 2,000 commits, then `expire` keeping the last version past the grace period:
  - The process that ran the loop holds 4 row versions per commit: 40,008 at 10,000 commits and 200,008 at 50,000. That process's heap, together with the in-memory storage, was 14.7 MB and 66.8 MB, about 1.3 KB per commit.
  - A process that opens after expiry holds 9 versions, but only once a root newer than the horizon commit exists. The first pass found a root at the horizon (written by the compaction just before the horizon commit) and kept it. That root isn't pruned, so a reopen right after it still held all 200,004 versions, until the next compaction wrote a pruned root.
  - At one commit a minute, a process that never restarts grows by roughly 1.3 KB × 525K ≈ 700 MB a year, and much less at hourly runs. Not implemented: reopening, or a restart, already drops the history. Swapping a live catalog's relations under views that readers hold is the risky part. Both points remain follow-ups.
- **#6, an opened catalog by live file count.** One table, files added 500 per commit with two-column statistics, a full root, then a fresh open:

  | live files | open (ms) | heap (MB) | bytes per file |
  | --- | --- | --- | --- |
  | 100,000 | 156 | 37.6 | 376 |
  | 500,000 | 827 | 180.5 | 361 |
  | 1,000,000 | 1,945 | 362.0 | 362 |

  - Memory and open time grow linearly. Automatic rewrite keeps a frequently appended table at about 33 live files (#2880). So a million live files means a million large files, whose data dwarfs the 362 MB.
  - No liveness index is added.
