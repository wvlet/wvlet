# OLTP: storage larger than memory

## Goals

- One store process serves a database several times larger than its memory, with one buffer of fixed size for all tables and indexes.
- Opening a store takes the same time whatever its size, apart from the log to replay and a one-time conversion of older stores.
- A database that fits in memory stays within 5% of today's speed.
- The choice was to keep the LSM and read its runs block by block (A), or replace it with a B-tree updated in place (B). The user chose A, and the conversion of older stores on their first open.

## Background

- The commit log is the database; the runs are a view of it. Resolvers, versions, the replicated log, and the mirror don't depend on how the view is stored, so both options leave them alone. Client replicas do: they start from the store's published runs.
- A run (`SortedRun`) keeps every key and value on the heap, and its file is only a copy. Client replicas already read published runs block by block (`BlockRun`, `RemoteRun`, `BlockCache`).
- Compaction merges **all** runs into one each time more than 8 exist, so roughly every 512 MB of flushed writes rewrites the whole database.
- Stores exist already: folders of the `oltp` connector, and the job history of `wvlet server`. When the server can't open its store, it moves the folder aside and starts an empty one. So a new build must read the old run files.

### Today's store

Linux, aarch64, 20 cores, NVMe, one run each under the host's benchmark lock. The load average was 18 at the start, probably left over from my previous run, so read the times as rough.

| Rows | Run files | Live heap | Highest live heap seen while compacting | Open |
|---|---:|---:|---:|---:|
| 250K × 1 KB | 245 MB | 274 MB | 286 MB | 0.5 s |
| 1M × 1 KB | 980 MB | 1,090 MB | 1,122 MB | 1.5 s |
| 4M × 1 KB | 3,922 MB | 4,369 MB | 4,577 MB | 5.6 s |
| 4M × 100 B | 488 MB | 946 MB | 1,138 MB | 1.1 s |

- With a 2 GB heap, 1.5M rows of 1 KB load and run. At 2M rows the load hits `OutOfMemoryError` and the store stops accepting commits.
- Compaction shares the rows of its inputs, so it needs little extra heap. Its cost is disk writes.

### A database 5 times larger than memory

10M rows of 1 KB (about 10 GB), 16 clients, and a 2 GB limit that includes the operating system's page cache.

| Reads of one row | Device reads, uniform keys | Device reads, skewed keys |
|---|---:|---:|
| A, prototype: 1 run | 6.8 KB | 2.0 KB |
| A, prototype: 8 overlapping runs with Bloom filters | 6.9 KB | 2.0 KB |
| A, prototype: 8 overlapping runs without them | 29.2 KB | 10.9 KB |
| PostgreSQL 16 (heap table and B-tree) | 7.8 KB | 2.8 KB |

| PostgreSQL 16, updates of one row | Uniform keys | Skewed keys |
|---|---:|---:|
| Updates/s | 3,051 | 2,452 |
| Written to the device per update | 19.5 KB | 10.3 KB |

- **Treat A and PostgreSQL as level on reads.** The gap between 6.8 and 7.8 KB is within what the setup can explain:
  - The prototype kept its block index and filters on the heap (279 to 286 MB, beside a 400 MB block cache). The design pages them, so it will read somewhat more.
  - It packed 3 rows per block, where today's block layout packs 4 and would touch about 2 device pages instead of 1.75.
  - Its traffic is counted for its own process, and PostgreSQL's for the whole disk.
- Compare reads/s with care: the prototype runs in the client's process without transactions. It reached 58K to 194K with filters, and 15K and 40K without. PostgreSQL reached 37K on uniform keys and 83K on skewed ones.
- The skew differs slightly: zipfian 0.99 for the prototype and 1.001 for PostgreSQL, whose tool allows nothing lower.
- PostgreSQL is only a rough stand-in for B. It writes a new row version for each update instead of changing the row in place, and its 19.5 KB includes the log and full-page images.
- **Not measured:** A's writes, B itself, and range scans on either side.
- An index and filters kept on the heap would grow with the database, at about 3% of its size here.

## Design

Lane: Standard. It changes the storage engine and the files on disk.

**Recommendation: A.** With Bloom filters it reads about as much per lookup as PostgreSQL does, and it keeps the immutable runs that replicas and crash recovery rely on. I also expect it to write less per update, but that is an estimate.

What a user sees:

- They set one buffer size on the store or the `oltp` connector, or keep the default. The database may then outgrow memory.
- Hits, misses, evictions, and bytes held show whether the buffer is large enough.
- The first open of an existing store converts its runs to the new layout, which takes time in proportion to its size. It converts one run at a time without loading it in full, and an old run is deleted only once its replacement is in the manifest, so a crash midway resumes at the next open.
- After that, an older build can't read the store. The `oltp` connector fails to open it. An older `wvlet server` starts with an empty job history and leaves the data in `unreadable-<time>/`; putting that folder back under the new build restores it. To be able to go back, copy the folder before upgrading.
- Client replicas must be upgraded before the store, because published runs take the new layout too. An older replica refuses them with an error.

Decisions for A:

- **Run files.** A local run uses the block layout that replicas already read, extended with filters. Runs are split into files of bounded size, so writing or publishing one never holds a whole run in memory.
- **One buffer.** Data blocks, index blocks, and filter blocks share it under one byte limit. Outside it, the heap holds only a small record per file.
- **Heap bound.** The buffer, the memtables, the resolver's recent keys, the recent records kept for replicas, and the replay at open each get a documented limit.
- **Commits may wait.** When flushes fall far behind, commits wait instead of filling the heap. This changes a rule in `design/oltp.md` ("commits never wait for it"), so that page and the simulator change with it.
- **Compaction.** Merge neighbouring runs of similar size instead of all runs. For 10 GB of data I estimate about 4 rewrites per row, or 5 to 6 KB written per 1 KB update. Reads stay cheap because filters skip the other runs. Range scans still merge several runs.
- **Crash safety.** Files are written once, synced, and then named in the manifest, so there are no torn pages to repair. Each block has a checksum. A file is deleted only after the last read of it ends.
- **Interrupted reads.** On the JVM, interrupting a thread during a file read closes the file for every reader. The store reopens it, so a cancelled query can't break the others.
- **Formal model.** The log's format and the conflict rules don't change. Merging only some runs is a new step for the store's view, so its model comes before the code.
- **Comparison with PostgreSQL.** The PostgreSQL wire front end was removed in #3313. The end-to-end table will compare `wvlet server` with PostgreSQL over the network, and device traffic per operation will compare the storage engines.

Order of the PRs, each leaving `develop` working:

1. Runs in the block layout, read through the buffer, with the conversion of older stores. Compaction still merges all runs, but streams them, so the model doesn't change.
2. The model of merging only some runs, then compaction of neighbouring runs.
3. Bounded replay, publishing, and waiting commits, with the design page, the simulator, and the crash tests.
4. The comparison with PostgreSQL under the same memory limit: YCSB-A, B, and C and the TPC-C variant, on uniform and skewed keys, in memory and beyond it, plus range scans. Losses are reported.

Risk: reads of a database that fits in memory now pass through a buffer. If the loss is over 5%, I'll report it and ask before going on.

## Alternatives and Why Not?

- **B, a B-tree with a buffer pool.** It gives one lookup path, better range scans, and no compaction bursts. It also needs protection against torn pages, page latches, write-back of dirty pages, and vacuum for old versions, and replicas would need a separate way to export immutable snapshots. Choose B if large range scans beyond memory matter most.
- **A first, then B if A loses.** This is what recommending A means in practice: the last PR measures reads and scans beyond memory, and a clear loss reopens the choice.
- **Map the run files into memory.** The operating system would decide what stays, so there would be no limit to set and no metrics, and Native would need its own code.
- **An embedded engine such as RocksDB.** It solves the same problem, but it adds a native dependency on every platform and its own log beside ours.
