# L-Store workspaces: load root chunks lazily (phase 7, PR 4)

## Goals

- Opening a database with 10^6 workspace files takes 2.1 s and adds 850 MB of heap, because opening decodes every workspace chunk of the root (step 1, #3406). Open should read only the shared segments, and a workspace's rows should cost memory only once a read or write touches their paths.
- Reads stay identical to full replay, with lazy loading on or off.

## Background

- Since #3406, a root names each workspace's rows as path-sorted chunks with first and last paths (`RootState.workspaces`). `CatalogSegments.load` reads and decodes all of them into the in-memory `workspace_files` and `path_changes` relations (`LogRelation`, a TreeMap of row versions).
- Replay after the root applies puts and deletes to those relations, so a chunk must be in memory before a batch changes one of its paths.
- Readers take no lock: they read an immutable TreeMap snapshot. A single applier writes.
- Root partition sets are checked at open, and a bad one makes open fall back to an older root; the files of partition sets that tables own are read on demand. Orphan removal keeps an older root's files for the 3-day grace period, and the files of roots that catalogs open in the same process have adopted.
- When the applier fails, the log state stops until the catalog is reopened (`LogState.applyNext`).
- The phase 7 plan says a chunk counts as part of the root in the Lean model (`FullRoots.lean`). Only the conformance test changes: it must also open with lazy loading on.

## Design

- Lane: Standard. This is new engine behaviour behind a toggle, with no format change.
- **Unloaded ranges in `LogRelation`:** a relation can hold key ranges it has not loaded yet, each with a loader. A lookup or write loads the range that holds its key. A scan loads each range as it reaches it, so a bounded scan loads only what it consumes. The version-level methods (`versions`, `entries`, `entriesFrom`, `lastAt`) load the same way. Loads and writes take one lock per relation pair. Readers keep their lock-free path.
- **One loader per chunk:** a chunk segment holds both relations, so its loader reads the segment, checks its checksum, decodes it, and fills both relations in one step.
- **Open:** when lazy loading is on, the root's chunk segments are not read at open, and each chunk becomes an unloaded range `[(w, first), (w, last)]` in both relations. The shared, file, and commit segments still load eagerly.
- **Batches:** before applying a batch, the applier loads the chunks that its puts (with their folders), deletes, and `NoPathChangeSince` paths reach (`LogApplier.prepare`). A read failure there leaves the state as it was, so the batch can be applied again.
- **Compaction:** a range nobody has loaded is unchanged since the adopted root, so the root writer reuses its chunk without loading it. It finds workspaces through loaded keys and unloaded ranges, and it checks changes only in loaded rows. A rewritten run loads its own ranges first. A moved horizon rewrites every chunk, so it loads every chunk. Adopting a root this catalog didn't write (a lost race) loads the chunks that root doesn't name, because orphan removal keeps only those an adopted root names.
- **Whole-catalog reads:** the state hash and `system.workspace_files` load everything. Workspace GC runs after every expiry, so it reads unloaded chunks without keeping them. Per-path reads (lookup, folder listing, path history) load only the chunks they reach.
- **Failure:** under lazy loading, a missing or corrupt chunk fails the reads and writes of its paths, which can be retried, instead of making open fall back to an older root. `lstore-format.md` and `engine.md` say so. `check` reads every chunk; with the toggle on it reports a bad chunk of the root readers adopt as failing its paths' reads, not as a root readers ignore.
- **Long-running readers:** a reader process that keeps a root past the grace period while another process writes newer roots can lose its unloaded chunks. That is the same limit that applies to any version held past the window, and it is documented rather than handled.
- **Toggle:** `Optimization.LStoreLazyWorkspaceChunks` (`lstore_lazy_workspace_chunks`), read when a catalog opens. It is on by default, and turning it off restores eager loading.
- **Tests:** the root-state property test (random operations, with reads from a reopened root compared against replay) and `LogCatalogConformanceTest` run with the toggle on and off. Unit tests cover loading on lookup, folder listing, and applied writes; compaction that reuses unloaded chunks; a missing chunk that fails only its paths, after which a batch can be applied again; and a lost root race.
- **Numbers:** run `WorkspaceScaleBenchTest` at 10^5 and 10^6 with the toggle on and off: open time, heap after open, root write, merge.

## Alternatives and Why Not?

- **Load lazily in `CatalogView` instead of `LogRelation`:** the applier writes through the relations, not the view, so every write path would need its own check. A guard in the relation covers reads and writes in one place.
- **Load chunks in the background after open:** heap still ends at +850 MB. That gives a faster open, but not the memory goal.
- **Fall back to a newer root when a chunk is missing:** the newer chunk's versions overlap the ones replay already applied. That needs merging rules for a case orphan removal's grace period already covers.

## Numbers

These come from `WorkspaceScaleBenchTest` (`steps=size`, `working_copy=false`, 16 GB heap), one run each with the toggle on and off, on a machine other sessions were also using, so expect ±50% noise on steps that lazy loading doesn't change (import, root, replay).

| Step | 10^5 off | 10^5 on | 10^6 off | 10^6 on |
| --- | --- | --- | --- | --- |
| open | 409 ms (+85 MB) | 16 ms (+0.2 MB) | 3.2 s (+851 MB) | 4 ms (+0.2 MB) |
| ls one folder, first | 18 ms | 35 ms | 4 ms | 18 ms |
| ls another folder | 1.5 ms | 14 ms | 0.5 ms | 14 ms |
| read 1 file | 2.0 ms | 1.4 ms | 1.5 ms | 1.6 ms |
| ls all (loads every chunk) | 162 ms | 299 ms | 1.6 s | 5.1 s |
| put 1 file | 35 ms | 27 ms | 31 ms | 31 ms |
| merge 1+1 | 302 ms | 73 ms | 3.2 s | 69 ms |
| expire (GC reads every chunk) | 101 ms | 226 ms | 1.1 s | 3.3 s |

- Open no longer grows with the workspace.
- The first touch of a folder costs one chunk read, about 14 ms.
- Whole-workspace reads pay the load that open used to pay.
- Expiry decodes every unread chunk on each pass instead of keeping them in the heap. That costs +2.2 s per pass at 10^6, the price of not holding 850 MB.
- Merge is faster with the toggle on in both runs. I haven't looked into why.
