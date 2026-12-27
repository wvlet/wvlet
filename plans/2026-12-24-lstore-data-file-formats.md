# L-Store data files in more than one format

## Goals

- Let L-Store hold table data in formats other than Parquet, such as MPC1 or Arrow IPC, without rewriting tables or slowing Parquet reads.
- Do the part that changes nothing now: put Parquet behind one interface. Decide the rest (the format field, the reader feature, a second format) from this note.

## Background

- The format is assumed in four places: the spec ("a data file is Parquet"), the entry in the catalog (path, rows, bytes, statistics, checksum, no format), the code that reads and writes data files, and the `.parquet` suffix that index file names are derived from.
- Partition sets, roots, and segments are also Parquet or framed files, but they are catalog files, not table data. They stay as they are.
- The catalog already holds the schema versions, and per file the row count, checksum, null counts, and min/max. So a format without statistics can still skip whole files, plan joins, and be checked.
- Reads of L-Store tables get their speed from work on a list of files, not on one file: footers read in parallel, row groups selected once for all tasks of a distributed query, row filters inside the decoder, dictionary codes kept for grouping. An interface that returns plain batches per file would lose this.

### Which paths assume Parquet

| Path | What it uses | Without it |
| --- | --- | --- |
| Planning | the catalog's rows, ranges, and null counts; footers only for string distinct counts, value samples, sort order, and with `log_catalog_pruning` off | estimates from the catalog alone |
| Row-group splits | one scan part per row group, with its rows and decoded bytes | a part per file, so a table needs more, smaller files to use every core |
| Row-group skipping and row filters | footer statistics, dictionary pages, filtering while decoding | file skipping only; the filter runs after the scan |
| Late materialization, dictionary codes, string bytes | flags of `ScanSpec` that a source may ignore | same rows, more decoding |
| Delete files | read as a small table of key columns; hiding rows needs only the key columns and the row order of each part | works for any format |
| Cluster fragments | `SourceDescriptor.LStore` ships the entries, and each worker opens them | the entry must carry the format |
| Text index files | row numbers in file order, and reading chosen rows by row group | reads the file in order up to the last row |
| GPU | scans single Parquet files only; L-Store tables run on the CPU already | no change |
| Iceberg export | names the table's own files as `PARQUET` | can't export the file |
| Checks, expiry, backup | bytes and CRC32 | works for any format |

## Design

Lane: Standard. The user approved the interface; the parts marked **to decide** are not authorized.

### The interface (this work)

- One object per format, which writes a file and opens files:
  - **write**: a stream of batches with the table's column ids, into an output stream. How the ids are kept in the file is the format's business.
  - **open a list of files** as a table source, given the table's columns and which files are older than its schema.
  - **open one file** as a part of a table, with its rows in file order in one or more parts that can be read on their own.
- The unit is a list of files, because that is where Parquet's speed comes from. The Parquet implementation is today's reader as it is: `LogTable` keeps what comes from the catalog (pruning, ranges, row counts, null counts), and a Parquet subclass adds the reader. Plans and the code that runs per batch stay the same.
- A table with files of several formats becomes one list per format, whose parts are merged by file position. Tables with delete files already merge several scans this way.
- No registry and no plug-ins: the formats are the ones this repository implements.

### What a second format must provide

- Every column type the table has, read back exactly, or an error when the table is written.
- Reads of chosen columns by column id, NULL for a column the file lacks, and casts for widened columns.
- A fixed row order, since index files and copy-on-write updates number the rows.
- Writes as a stream, and reads from a file or a ranged object-store read.
- It works on the JVM and Scala Native, and links on Scala.js.
- Optional: splits, skipping, row filters. The engine keeps the filter above the scan when a source doesn't take it.

### Recording the format (to decide)

- **Per file, not per table.** A sixth field of the data file entry names the format, and is left out for Parquet. Partition sets get an optional column for it. Every existing database stays valid, a table can mix formats, and compaction can convert them.
- **One reader feature per format** (`data_file_mpc1`, `data_file_arrow`), added by the first commit with such a file. A single feature `data_file_formats` would let a build that knows the feature, but not a later format, open the database and fail in the middle of a query. With one per format, it refuses at open and names the version to upgrade to.
- The state hash covers the field. The change comes with a spec update and a golden database per format.

### The questions of the item (to decide)

- **Columns without ids (MPC1, and Arrow files written elsewhere).** Match by name, using the names of the schema version that the file's entry records, not the current names. That name gives a column id, and the id gives today's column. A rename or drop after the file was added then changes nothing, and a new column with an old name doesn't read the old values. Files that L-Store writes itself follow the same rule, so no format needs a place for ids.
- **Iceberg export.** Fail with an error that names the table's format and `rewrite_files`, which writes Parquet. Converting during an export would write data as a side effect of a read-only view. A following export warns and keeps its version, as it does today for delete files.
- **Delete files.** Always Parquet. They are small, they are read whole, and one format keeps the reader of every table simple.
- **Text index files.** Their names come from the data file's name without `.parquet`. For other suffixes, keep the suffix in the name, so that `a.parquet` and `a.mpc1` can't share an index file. Older builds would take such an index for one without a data file and delete it, but the reader feature keeps them out of the database.
- **Distributed workers.** The descriptor carries the format of each file. Coordinator and workers already run the same build, so no version check is needed.
- **Scala.js and Native.** uni's readers of all three formats are shared code. Writing gzip MPC1 doesn't work in browsers, where L-Store has no storage anyway.
- **How a user picks a format.** A table property `data_format` for new files, Parquet by default. Files in place (Plazma partitions) come from a command that adds existing files, not from the property.
- **Files in place.** A data file must be under `data/` today, and expiry deletes files that no version needs. A file that L-Store didn't write needs an entry that says so: a path outside the database, which expiry and garbage collection never delete. This is a second stored change, needed for Plazma files but not for Arrow or MPC1 files that L-Store writes.
- **Compaction.** Always writes Parquet unless the property says otherwise. So small or adopted files in another format turn into Parquet as tables are compacted.

### Which format for which role

Nothing in this table is measured in L-Store. "Known" is what the format or uni's reader does; "expected" needs a measurement first.

| Format | Role | Known | Expected |
| --- | --- | --- | --- |
| Parquet | the default: large files, object stores, exchange with other tools | row groups, statistics, dictionaries, streamed writes; the only one that Iceberg can name | stays the best for anything that lives longer than the next compaction |
| MPC1 | reading Plazma partition files where they are, without a copy | one gzip block of MessagePack values per column; no schema, row groups, statistics, decimals, or dates; the row count takes a scan of a column; the writer holds all columns in memory | worth it to avoid the copy, not as a format to write. Adopting a file must scan it once for its rows and statistics |
| Arrow IPC | small, short-lived files: upserts, flow stages | uni reads and writes files with batches that can be read on their own; typed; no statistics, no encodings beyond dictionaries | less CPU to write and read, more bytes. On an object store the request takes longer than the decoding, so the gain is in local folders at most |
| A new columnar format | only when a profile shows that Parquet's layout itself is the cost | a specification to support for good, and no other tool reads it | not now. Row group size, codecs, and delete files are cheaper levers and are still being measured |

- **Recommendation:** MPC1 first, read-only, for files in place, when there is a user for Plazma tables in L-Store. Arrow IPC only after a measurement of small upserts shows that encoding Parquet is a large part of a commit. No new format.

### Order of work

1. This note, then the interface with Parquet as its only format: same plans, same bytes on disk, golden databases untouched, and `engine-bench` on L-Store tables before and after.
2. After the review: the format field and reader feature together with the first format that needs them, not before.

## Alternatives and Why Not?

- **Format per table.** Simpler to explain, but adopting files in place or changing the format would mean rewriting the table.
- **Tell the format from the file name.** No stored change, but older builds would open the database and fail inside a query, and a name isn't covered by checks.
- **An interface per file that returns batches.** The smallest one, but it loses parallel footers, shared row-group selection, and filters inside the decoder.
- **Making the Parquet folder reader generic over files of any format.** It would let one list mix formats, but it changes the code that every Parquet folder scan runs, for no gain until a second format exists.
