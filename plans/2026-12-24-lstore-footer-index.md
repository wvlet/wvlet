# L-Store: read no Parquet footer on an object store

## Problem

- A partition set tells planning everything about a data file but where its row groups and column chunks are. So each process that scans a table still reads every file's footer. At SF1000 on S3, the time in which all workers were idle while the coordinator received data, which looks like waiting for footers, was 11% of TPC-H and 16 to 18% of TPC-DS (plain Parquet, warm).
- Raw footers are large (lineitem: 500 files, 180 KB each, 90 MB), and one over 64 KB takes two requests.
- Opening an L-Store table on an object store also sends a HEAD per file to check its size (`LogFiles.checkSizes`) and one to pin it (`RemoteFiles.probe`). They cost a round trip each, as a footer does, so they have to go too.

## Decision: a footer index per transaction and table

An **index file** of a new kind, `footers`, holds the footers of all data files that one transaction added to one table: `indexes/<table>/<attempt_id>.footers-1`. Like the index files that `indexes/` has already ([lstore-format.md](../design/lstore-format.md), Index files), but for many data files instead of one, so it gets rules of its own there:

- The log never names it. A reader computes its name from a data file's path (`data/<table>/<attempt_id>-<k>.parquet`), so finding it takes no LIST and no lookup.
- It is only an access path. Without one, or with one that is damaged, a reader reads the footer as today.
- It can't be stale: a data file never changes, no path is used again for other bytes, and an index is put if absent, so it is never replaced.

Why not columns of the partition set itself:

- A partition set is read whole and checked by one CRC32, so every plan would load the metadata of every column. That is what we want to avoid.
- Most tables have no partition set: a commit under 64 KiB of entries is inline in the log. Footers there would grow every replay and the state that each process keeps.
- Clones, restores, branches, staged merges, and renames copy entries, not files. With a name computed from the path they all find the index with no code of their own. Entries with a new field would need a reader feature, and would collide with the format field that MPC1 files are getting.

So the log, partition sets, and roots keep their format, and **no protocol feature is needed**: a build that doesn't know the kind reads footers. The garbage collection of builds that know index files but not this kind deletes them at once, since it finds no data file of that name. So a reader must go on with the files' own footers when a block that it needs is gone or damaged, also in the middle of a query. Those tables then read footers until they are rewritten.

## Contents

`WVFI`, then blocks, read by range. All numbers little-endian or varints.

- **Head** (first, so that one request finds it): the format version, the groups with the length and CRC32 of each of their blocks, and a CRC32 of the head. A *group* is the files with the same Parquet schema, key-value metadata, and `created_by`, kept once as the bytes of a Parquet file without rows. Blocks follow the head in order, so their lengths give their positions.
- **Files block** per group: each file's path (without what it shares with the one before), its size, and per row group its rows, total bytes, ordinal, and sorting columns.
- **Column block** per group and leaf column: for every row group of every file, what uni's `ColumnChunkMeta` holds (offsets, sizes, value count, codec, encodings, page index and bloom filter positions, and the exact min, max, and null count of the footer). Stored field by field, offsets as differences.

A query on 4 of 16 columns reads the head, the files block, and 4 column blocks. In a unit test with 64 files of 196 row groups and 16 integer columns, the index takes 4.5 MB against 18.0 MB of raw footers, and those 4 columns read 1.2 MB in 3 requests. The first request reads 64 KB, which holds all of a small index. Then the blocks it still needs are read together, neighbours in one request.

The metadata rebuilds a `FileMetaData` that equals the one uni reads from the file. A test compares both for every type, nested columns, and row groups.

## Writing

- The writer has the footer in hand: the last bytes that go through `ChecksumStream`. It keeps the footers of all statements of a transaction and puts the index once, before the commit, so a commit waits for one more put. A process that resumes a changeset staged by another one doesn't have the earlier footers, and leaves those files out.
- Written only for a database on an object store. Local footers cost a page-cache read, and a commit there would pay a sync for nothing. A local database copied to a store reads footers until its files are rewritten.
- **Small files get none.** One GET reads a file up to 1 MiB whole, footer and data together. That is one request in place of two or more, and it helps files of older databases too.
- A distributed write's tasks return their files' metadata with the file names, and the coordinator writes one index for the transaction.
- Behind `log_footer_index` (on).

## Reading

- `RemoteFile.open` takes the metadata from the index in place of the footer. `ParquetSource` and `ParquetFolder` above it stay as they are: row-group pruning, estimates, and parts work on the same `FileMetaData`. Its column list loads a column's block when it is first asked for. uni needs no change: `ParquetFile.open(source, metadata)` reads no footer, and uni takes chunks only by column index.
- A scan names its columns first, so that their blocks load in one round of requests instead of one after another.
- Opened indexes are kept per process, bounded by column chunks as the footer cache is.
- **Size checks.** A file with an index has its size in its entry and in the index. The two must agree, or the index isn't used. The HEADs aren't sent for it: a read that needs missing bytes of a file fails, and the reader turns its error into the same `CORRUPTED_DATA_FILE`. **Damage that a query doesn't touch is no longer noticed by that query**, only by `check`: a missing file when the query needs only counts, a file cut after the chunks it reads, or one replaced by a longer file. L-Store never writes a path twice.

## Cluster

Each worker reads the index itself, the columns it needs, once per query and process. It was tempting to have the coordinator send each task its row groups. But then the metadata of every scan passes through one host and grows every fragment, while an index costs a worker two requests per transaction instead of one or two per file. The fragment says which files have an index, so a worker sends no HEAD and no request for one that is missing.

## Many small commits

One index per transaction saves nothing when each transaction added one file. A root already gathers the files of many transactions, so a root's writer also puts one index per live root partition set, `indexes/<table>/root-<seq>-<ulid>-<n>.footers-1`, made from the transactions' indexes. The reader knows the root partition set that holds a file's entry, and takes that set's index first. It goes when garbage collection deletes its partition set. This comes last, after the measurement.

## Other cases

| Case | What happens |
| --- | --- |
| Delete files | They have an index like data files, in the same file of their transaction |
| `alter` | The index holds the file's own schema with its field ids, so mapping columns by id is as before |
| Clones, restores, branches | The path names the index, whichever table or branch reads it |
| Compaction | Writes new files, so a new index |
| Files attached from elsewhere (MPC1) | Their paths don't match, so no index |
| Iceberg export | Unchanged; other engines read the footers |
| Expiry | Deletes an index once none of its transaction's data files is left. They were all put before it, so none can appear later |
| `check` | Reads every index of the current versions, and compares the sizes and rows with the entries |

## Order of work

1. Keep more footers of plain Parquet on S3 across queries (separate, no format change).
2. The format, its writer, golden database, garbage collection, and `check`.
3. The reader for one process, without HEADs; whole reads of small files.
4. The cluster.
5. Root indexes.
6. Measurements with a request log and 30 ms per request.
