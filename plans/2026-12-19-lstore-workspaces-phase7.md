# L-Store workspaces phase 7: scale

Phase 7 of [2026-12-14-lstore-workspaces.md](2026-12-14-lstore-workspaces.md) (sections Scale, Where workspaces fit in L-Store, Phases, Tests). The bar: workspaces with thousands of files are fast, and the design keeps going to 10^5 and more entries. Measure first, fix what is slow at 10^3–10^4 files, then build the phase's design as far as the numbers justify.

## Bench

`WorkspaceScaleBenchTest` (`wvlet-engine/.jvm/src/test`) runs only with the marker `target/lstore-workspace-bench`, so CI skips it. The marker's `key=value` lines pick the store (`local`, or `s3://bucket/prefix` with `profile` and `region`), the sizes (`sizes=1000,10000,100000`), and the history run (`commits=10000` over `history_files=1000`). The numbers go to `target/lstore-workspace-bench.txt`.

- **Size runs:** an import of `n` files of 8 lines each in 100-file folders, then a root, open from the root, full replay, ls of one folder and of everything, a read, a put and a remove of one file, and catch-up. Next a working copy: clone, status (cold, then warm), status with one edit, diff, commit, and pull after another writer's put. Then a diff of one commit and of everything, a merge of a branch with one change on each side, blame and log of one path, a second root, the state hash, and expiry.
- **History run:** 10^4 commits of one file each over 1,000 files, then replay, a root, open, log of one path and of the workspace, blame of one file, a diff of all commits, and expiry.

## Baseline (origin/main at e2fd2eb, local APFS, M-series Mac)

| Step | 10^3 files | 10^4 files | 10^5 files |
| --- | --- | --- | --- |
| import (one `putFiles`) | 8.5 s | 107 s | 980 s |
| replay of the import batch | 67 ms | 6.5 s | (quadratic) |
| root write | 90 ms | 66 ms | 400 ms (second: 2.5 s) |
| open from a root (heap) | 32 ms (0.9 MB) | 27 ms (7.9 MB) | 297 ms (81 MB) |
| ls one folder / all | 14 / 4 ms | 10 / 18 ms | 40 / 166 ms |
| read one file | 2 ms | 1 ms | 1 ms |
| put one file / remove one | 31 / 29 ms | 32 / 22 ms | 38 / 36 ms |
| clone | 0.5 s | 4.4 s | 123 s |
| status: cold / warm / one edit | 161 / 78 / 62 ms | 2.1 s / 322 / 351 ms | 73 / 9.2 / 19 s |
| working copy commit / pull | 113 / 72 ms | 375 / 349 ms | 11.5 / 13.3 s |
| diff of one commit / of all | 3 / 3 ms | 5 / 15 ms | 76 / 267 ms |
| merge, one change per side | 81 ms | 45 ms | 644 ms |
| blame / log of one path | 24 / 15 ms | 1.8 / 1.5 s | 213 / 217 s |
| state hash | 1 ms | 6 ms | 790 ms |
| expiry | 101 ms | 490 ms | 19 s |

History run (10^4 commits over 1,000 files): 37 ms per commit, replay of the whole log 1.75 s with no root (workspace writes never wrote one), log of one path 2.2 s, blame of one file 2.0 s, expiry 1.5 s.

## What was slow, and why

1. **`PutFiles` validation was quadratic.** `folderClash` built a set of the operation's paths, and scanned them, once per path. A 10^4-entry put cost 6.5 s to validate, at commit and again at every replay.
2. **A lookup of a path not visible at a version scanned on.** `CatalogView.entry` and every prefix scan filtered row versions by visibility before they stopped at the key range, so a lookup of a path that the version doesn't have walked every later key. The changes of the import batch made blame and log of one path take 213 s at 10^5.
3. **Log and blame of one path read the whole history.** They decoded every kept batch and computed every path's changes, then filtered by path.
4. **Workspace databases never wrote roots.** Only inline `AddFiles` counted toward `compactionBytes`, so open replayed the whole log, and the history run replayed 10^4 batches.
5. **Working-copy status walked files one at a time.** uni's `FileSystem.info` makes about seven system calls per file (exists, attributes, four access checks, hidden), 11 times what a plain NIO walk costs (3.7 s against 0.33 s for 10^5 files). Cold status also hashed every file one after another.
6. **Uploads are one synced PUT per file** (8.5 ms locally, about 70 ms on S3), so an import of 10^5 files took 16 minutes. Phase 5 builds pack-on-write in `LogWarehouse.uploadEntries` ([#3393](https://github.com/wvlet/wvlet/pull/3393)); clone reads packs through its `readEntries`.
7. **Expiry lists every object under `workspaces/`** to mark unnamed ones. Packs cut the object count by up to 1,000×.
8. **Roots rewrite every entry.** `workspace_files` and `path_changes`, with every retained row version, are in the shared `relations` segment, which every root writes again (2.5 s at 10^5 entries with history), and open loads all of them (81 MB at 10^5).

## Fixes in the first PR

- `folderClash` takes the operation's paths as one sorted set (1).
- `RelationView.scanWhile` stops at the end of a key range whether or not a key is visible. `CatalogReader` gains `entry`, `entriesUnder`, `pathChange`, and `pathChangesUnder`, which look up one key or scan one folder. `NoPathChangeSince`, folder checks, `DeleteFiles` of a folder, merges, and path changes use them (2).
- `CatalogView.pathChangeSeqs` gives the seqs that changed a path or folder, from the `path_changes` row versions in memory. Log and blame of a path read only those batches (`LogCatalog.batchesAt`, `LogWorkspaces.changesAt`) (3).
- `PutFiles` and `DeleteFiles` count toward `compactionBytes`. A workspace statement runs the engine's after-write maintenance (the `LogCatalogCompaction` and `LogCatalogExpiry` toggles), and the CLI and working copies call `LogWarehouse.compactAfterWrite` (4).
- The working copy stats each folder depth's files in parallel chunks, and hashes stale files in parallel (5).

## After the first PR

Same machine, which other sessions loaded more during this run, so differences under about 30% are noise.

| Step | 10^3 files | 10^4 files | 10^4 before |
| --- | --- | --- | --- |
| replay of the import batch | 20 ms | 57 ms | 6.5 s |
| root write / open | 111 / 37 ms | 79 / 43 ms | 66 / 27 ms |
| blame / log of one path | 17 / 8 ms | 20 / 18 ms | 1.8 / 1.5 s |
| status: cold / warm / one edit | 349 / 110 / 61 ms | 1.8 s / 458 / 230 ms | 2.1 s / 322 / 351 ms |
| working copy commit / pull | 142 / 81 ms | 313 / 239 ms | 375 / 349 ms |
| merge, one change per side | 128 ms | 93 ms | 45 ms |
| expiry | 188 ms | 1.1 s | 490 ms |

History run: log of one path 15 ms (was 2.2 s), blame of one file 161 ms (was 2.0 s), open from a root 45 ms. The log of the whole workspace (2.0 s) still reads every kept batch, as it must.

At 10^5 files the working copy's status, profiled on the bench's folder, fell from 4.5–5.9 s to 1.7 s; a plain NIO walk of the same folder takes 0.33–0.5 s. Import, clone, and expiry still grow with the object count until packs land (phase 5).

## 10^5 and 10^6 files with packs (phase 5 merged), and the second PR

Main with packs and the first PR, then the second PR, which makes `show diff`, merges, a glob's listing and blame, and clone follow the changes instead of the workspace size. The 10^6 runs leave out the working copy (`working_copy=false`) and use a 16 GB heap (`WVLET_ENGINE_TEST_HEAP=16g`).

| Step | 10^5, first PR | 10^6, first PR | 10^6, second PR |
| --- | --- | --- | --- |
| import / root / open (heap) | 1.2 s / 304 / 176 ms (+85 MB) | 14.3 / 4.9 / 5.0 s (+848 MB) | 12–13 / 3.3–3.5 / 2.3–2.7 s (+849 MB) |
| replay of the import | 296 ms | 4.4 s | 4.1–4.4 s |
| ls of one folder / all | 16 / 122 ms | 251 / 942 ms | 2.5–18 / 780–1,190 ms |
| put / rm of one file | 29 / 20 ms | 31 / 25 ms | 29–36 / 19–111 ms |
| diff of one commit / of the import | 33 / 175 ms | 317 ms / 1.4 s | 0.6–23 ms / 2.9–3.3 s |
| merge, one change per side | 257 ms | 3.5 s | 2.8 s (one 10.6 s outlier) |
| blame / log of one path | 141 / 115 ms | 1.9 / 1.5 s | 0.8 / 1.8–2.3 s |
| root again / state hash / expiry | 286 / 71 / 67 ms | 5.7 / 3.0 / 1.4 s | 6.1–6.7 / 1.2–1.4 s / 0.5–0.7 s |
| clone / status cold / warm / one edit | 34 s / 17.8 / 1.6 / 1.4 s | — | 10^5: 9.1 s / 3.5 / 1.2 / 1.2 s |

With packs, a 10^4-file clone takes 4.3 s and a 10^5 one 34 s; the second PR's parallel writes bring them to 0.9 and 9.1 s, and recording the index's hash time after the writes lets the first status skip hashing every file again (10^5: 17.8 to 3.5 s). A status within 2 s of a clone still hashes again, as git's racy-index rule does. History run (10^4 commits over 10^3 files): 30 ms per commit, replay 1.6 s, log of one path 12 ms, blame 21 ms, expiry 1.0 s.

What still grows with the workspace at 10^6: the root write and open (every entry is in the shared `relations` segment), the replay of the import batch, a log of one path whose history includes the import (a `show log` row counts every path of its commit, so it reads the whole batch), and a merge's root write on its target. The per-workspace segments below fix the first two.

## Design for 10^5 and more entries (later PRs)

The fixes keep every operation of a thousands-file workspace under 100 ms, except uploads (phase 5) and the working copy's walk. Past 10^5 entries, root writes and the heap of open grow with the number of entries, which the format must change for:

- **Per-workspace root segments, sorted by path and cut into chunks with min/max path bounds** (lakeFS's ranges). A root names each workspace's chunks as `[min path, max path, path, crc32, keys]`, the shape of a table's `files` segment. A writer reuses every chunk whose key range no change after the previous root touched, so a root costs the changed chunks, not the workspace. Format change: the `relations` segment loses `workspace_files` and `path_changes`, `state` gains `[[workspace id, [chunk...]]...]`, and a new golden database.
- **Lazy prefix loading:** a reader that adopts a root loads a workspace's chunks on first touch of their key range: a lookup loads one chunk, a listing or diff of a folder the chunks that overlap it. Replay after the root still applies in memory on top. Every read still equals full replay (`FullRoots.lean`); the Lean model treats a chunk as part of the root, so only the conformance test changes, to open with lazy loading too.
- **Lazy history for forever-retained workspaces:** row versions removed before the latest root stay in the chunks and leave memory, so the heap holds the live entries plus the versions after the root. Path history (log, blame) reads the versions from the chunks of the paths asked.
- **Bulk import as a partition set:** an import of 10^5 entries is one `PutFiles` today, which lands in the log batch (about 25 MB for 10^5 entries) and in every replay until a root. A later operation could point at a chunk written before the commit, as `AttachPartitionSet` does for tables. Wait for packs and roots to land first: with both, an import costs one batch plus one root.
- **uni `listInfo` for local folders (done):** uni 2026.12.8 adds `FileSystem.listInfo`, which reads a folder once and each child's attributes once. `WorkingCopy.scan` uses it per folder. Local bench, 10^5 files: warm status 1,586 → 691 ms, status after one edit 1,969 → 951 ms; at 10^4, status after one edit 240 → 103 ms.

## Tests

- `LogWorkspacesTest`: log of a path, a folder, and a name that sorts between a folder and its children (`d`, `d-y.md`, `d/`), from a root and from the log; workspace puts and deletes count toward compaction.
- The existing workspace, merge, blame, working-copy, golden-database, and model suites cover the lookups and scans (`engineJVM/testOnly wvlet.lang.engine.catalog.lstore.*`).
- The bench stays out of CI behind its marker.
