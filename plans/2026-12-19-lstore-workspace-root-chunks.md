# L-Store workspace root chunks (phase 7, PR 3)

Part of [2026-12-19-lstore-workspaces-phase7.md](2026-12-19-lstore-workspaces-phase7.md), section "Design for 10^5 and more entries".

## Goals

- A root write costs the workspace entries that changed since the previous root, not every entry: today a root at 10^6 files takes 3–6 s, at 10^5 about 0.3 s.
- Then, if the numbers still justify it, an open from a root stops loading every entry (2.3–5 s and +850 MB of heap at 10^6).
- Every read still equals full replay, and the APIs above `LogWarehouse` stay as they are.

## Background

- A root's `relations` segment holds every relation but per-table files and commits, so `workspace_files` and `path_changes`, with every retained row version, are written again by every root and read in full by every open.
- Table `files` segments and commit chunks are already reused from the previous root when nothing changed them and the horizon is the same (`Horizon.lean`, `pins_below_stable`); workspaces get the same treatment, cut finer because one workspace can hold 10^6 paths.
- Every write to a workspace path (put or delete) also writes its `path_changes` row at the same seq, so the two relations change at the same keys.
- No release contains L-Store, but the format is frozen at 1.0 and the five golden databases must keep reading; two of them are truncated, so they open only through their roots.
- Checked first: no open PR adds a golden database or changes the codecs (#3401, #3403–#3405 touch none of `spec/lstore/`); the releases are `1.0`, `1.0-truncated`, `1.0-picks`, `1.0-forever-truncated`, `1.0-git`; this PR adds no operation or condition tag.
- `FullRoots.lean` treats a root as one state and doesn't model segments, so chunking is a layout change: the root and catalog conformance tests stay as they are.

## Design

Lane: Standard (format change), with the direction and merge authorization given in the launch prompt.

- **Chunks.** A root holds each workspace's `workspace_files` and `path_changes` rows in its own segments, sorted by path and cut into chunks of about 4,096 paths. The root's state names them as `[[workspace id, [[first path, last path, segment path, crc32, keys]...]]...]`; a chunk's segment keys rows by path alone.
- **Reuse.** Chunk `i` owns the paths from its first path up to the next chunk's first path (the first chunk also owns everything before it, the last everything after it). A writer reuses each chunk none of whose paths changed since the previous root under the same horizon, and rewrites each run of changed chunks, cut again into chunks of the target size. A root after a put of one file writes one chunk.
- **Format.** The root format becomes 2: its state gains the chunk list as an eighth field, and the `relations` segment loses the two relations. A reader still reads format 1 roots (the two relations in `relations`), so the existing golden databases open unchanged. This is not a compatibility shim but what the golden gate requires: `1.0-truncated` and `1.0-forever-truncated` deleted their batches below the horizon and open only through their format 1 roots. Writers never write format 1, and the spec keeps its layout next to format 2. A build that only knows format 1 skips a format 2 root as one it can't read. No protocol feature: no released build reads L-Store.
- **Chunk size** is the writer's choice, not part of the format; the golden database writes chunks of a few paths so a small workspace has several, and a second root that reuses some.
- **New golden database** `1.0-chunks`: the `1.0-git` writes, plus a workspace over several chunks with roots before and after a change to one of them.
- **No Optimization toggle for chunks:** the layout is the format, not a plan choice. Lazy loading gets a toggle, so the bench can compare and the conformance tests run with it on and off.
- **Lazy loading (second step, decided by the numbers after the first):** a reader adopting a root keeps the chunk list and loads a chunk on the first lookup, scan, or write of its path range; replay after the root applies on top. The paths applied after the root decide which chunks a writer rewrites; a moved horizon, `check`, and the state hash load every chunk. The conformance tests then open with lazy loading too.
- **Lazy history for `retention.days = inf`** stays out unless the measurements after lazy loading show the heap still grows with history.
- **Pruned chunks** are covered by unit tests (a root after a moved horizon rewrites every chunk without the pruned versions), not by a second golden database.
- **Tests:** chunk reuse and re-cutting (a put, a delete, a folder delete, a new workspace, a moved horizon), roots that read back equal to replay, format 1 roots, and the golden database; before and after numbers at 10^5 and 10^6 from `WorkspaceScaleBenchTest`, kept out of CI.

## Alternatives and Why Not?

- **Keep root format 1 and accept a 7- or 8-field state.** An optional trailing field, which the 1.0 format removed on purpose; the format number is the place to say which layout a root has.
- **A protocol reader feature.** Features exist for builds that would misread released data; no release reads L-Store, and an older build already skips a root of an unknown format.
- **Chunk by a fixed path prefix (folders).** Folder sizes are unbounded and uneven; key-count cuts keep every chunk near the target.
- **Index the changed paths in memory instead of scanning for changes.** Worth it only if the scan shows up in the numbers; lazy loading gives the changed set for free (the paths applied after the root).

## Numbers (step 1)

`WorkspaceScaleBenchTest` with `steps=size`, `working_copy=false`, `WVLET_ENGINE_TEST_HEAP=16g`, local APFS, M-series Mac. 10^5 on origin/main was run alongside; 10^6 on main is the second PR's runs from the phase 7 plan.

| Step | 10^5 main | 10^5 chunks | 10^6 main | 10^6 chunks |
| --- | --- | --- | --- | --- |
| first root (every chunk written) | 281 ms | 468 ms | 3.3–3.5 s | 3.6 s |
| root again (after puts, a remove, a merge) | 244 ms | 136 ms | 6.1–6.7 s | 1.4 s |
| open from a root (heap) | 258 ms (+84 MB) | 296 ms (+85 MB) | 2.3–2.7 s (+849 MB) | 2.1 s (+850 MB) |
| merge, one change per side | 212 ms | 291 ms | 2.8 s | 2.5 s |

- A root after a few changes now costs the changed chunks plus a scan of the workspace's row versions in memory for changes; at 10^6 that scan is most of the remaining 1.4 s.
- Open still decodes every chunk (2.1 s, +850 MB at 10^6), so lazy prefix loading (step 2) is still justified: the next PR.
