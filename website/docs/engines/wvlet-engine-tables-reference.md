---
sidebar_label: Table and File Reference
description: "Reference for the Wvlet engine's tables and files: connector properties, file formats and options, partitioned folders, remote file access, and Iceberg compatibility."
---

# Table and File Reference

Look up the options and supported formats of the [Wvlet engine](wvlet-engine.md) here. For a walkthrough, start with [Tables and Files](wvlet-engine-tables.md).

## Connector properties

Set these in the `properties` of a `"type": "wvlet"` connector:

| Property | Meaning |
| --- | --- |
| `dataDir` | Folder whose data files and sub-folders (Iceberg tables or folders of Parquet files) become read-only tables, named without the extension (default: none) |
| `tables` | Object mapping table names to paths (default: none) |
| `warehouse` | Folder that keeps tables across sessions (default: none, they are in memory) |
| `lstore` | Folder of an [L-Store](wvlet-engine-lstore.md) database that keeps tables across sessions, instead of `warehouse` (default: none) |
| `lstoreSchemas` | Folder that holds one L-Store database per schema, at `<folder>/<schema>` (default: none) |
| `lstoreExpiryBytes`, `lstoreExpiryFiles` | Retired data file bytes (default 256 MB) or files (default 1,000) since the last expiry that make a write [expire old L-Store versions](wvlet-engine-lstore.md#retention-and-expiry) |
| `keepSnapshots` | Number of newest snapshots to keep per warehouse table (default: every snapshot) |
| `prepareTPCH`, `tpchScaleFactor` | Register [generated TPC-H tables](wvlet-engine-sample-data.md#unqualified-table-names) (default: `false`, at scale factor 0.01) |
| `prepareTPCDS`, `tpcdsScaleFactor` | Register [generated TPC-DS tables](wvlet-engine-sample-data.md#unqualified-table-names) (default: `false`, at scale factor 0.01) |
| `gpu` | Whether sessions start on the [GPU](wvlet-engine-gpu.md) (default: `true` when its plugin is installed, `false` in `wvlet server`) |
| `binaryAsString` | `true` reads binary columns of Parquet files as `string` (default: `false`). Set it for files of older writers that store text without marking it as text. Tables of an Iceberg REST or Unity catalog don't use it |
| `s3Region` | AWS region (default: that of the AWS environment) |
| `s3Endpoint` | URL of an S3-compatible service (default: `AWS_ENDPOINT_URL_S3`, else AWS) |
| `s3PathStyle` | Use `endpoint/bucket/key` addresses, as MinIO needs (default: `false`) |
| `s3Anonymous` | Send no credentials, for public buckets (default: `false`) |

Relative paths resolve against the working folder. The S3 properties override the AWS environment. A name that is both a warehouse table and a `dataDir` or `tables` entry is an error.

## File formats and options

| Extension | Format | Read | Write |
| --- | --- | --- | --- |
| `.parquet` | Parquet | Yes | Yes |
| `.csv` | CSV with a header row | Yes, also `.csv.gz` | Yes |
| `.tsv` | TSV with a header row | Yes, also `.tsv.gz` | Yes |
| `.json`, `.jsonl` | JSON; written as JSON lines | Yes, also `.gz` | Yes |
| `.ndjson` | JSON lines | Yes, also `.ndjson.gz` | Yes |

The type of a CSV column comes from all its values, not from a sample. A CSV or JSON Lines file of more than 4 MB is read in parts, in parallel, so it doesn't have to fit in memory. If the file changes while a query reads it, the query fails. A `.gz` file of more than 4 MB is first inflated to the folder for temporary files (`java.io.tmpdir`), which needs room for its text; the copy is deleted a minute after its last use. A JSON file that is one array or object is read whole.

A Parquet column of bytes that isn't marked as text is `binary`, as in DuckDB. To read such columns as text, set the connector property `binaryAsString`, or cast one column with `b.to_string` if its bytes are printable ASCII.

CSV and TSV files are read as follows:

- The first row is the header. Quoting follows RFC 4180.
- Each column's type is `long`, `double`, `boolean`, or `string`, from every value in the file. A value in a `string` column keeps its text.
- A code such as `007` in a column of integers is the number 7. To read it as written, cast the column to `string`: `zip::string` gives `007`, and `amt::string` gives `1.50`. See [Keep the text of codes in a CSV file](../syntax/rows-and-columns.md#keep-the-text-of-codes-in-a-csv-file). *Not released yet: newer than 2026.12.3 (in 2026.12.3, the cast gives `7`).*
- An empty value is `NULL`. A blank line is a row with `NULL` if the file has one column, as in DuckDB, and is skipped otherwise. *Not released yet: newer than 2026.12.3 (2026.12.3 always skips blank lines).*
- Malformed quoting reads as text, as in DuckDB: `1"2"3` stays `1"2"3`, and an unclosed quote ends at the line break.

Options of `save to '<path>' with`:

- `format`: `parquet` (a path that ends with `/` is a [folder](#folders-of-parquet-files)), `csv`, `tsv`, or `json`, overriding the extension; `iceberg` for an Iceberg table
- `compression` (Parquet and Iceberg): `snappy`, `zstd`, `gzip`, `lz4`, or `uncompressed`
- `header` (default `true`) and `delimiter`, both for CSV and TSV
- `partition_by` (Iceberg): comma-separated columns

`append to '<path>'` matches columns by position and creates the file when it doesn't exist. Appending to a Parquet file rewrites the file, so prefer an Iceberg table for frequent appends. `append to` writes local files only; `save to` can also [write files on S3](#write-files-on-s3).

### Lists, structs, and maps

Parquet files, folders of them, and Iceberg and L-Store tables keep columns of type `array`, struct, and `map`, nested to any depth, with the types of their values:

```wvlet
from 'orders.parquet'
select id, [id, null] as ids, {city: 'Tokyo', since: '2024-01-02'::date} as address
save to 'nested.parquet'
```

- A column of type `any`, such as the result of `zip_with`, has no Parquet type, so saving it to Parquet is an error. Save such data as JSON instead.
- An L-Store database with a nested column can't be opened by a wvlet version that predates them. That version reports that it needs an upgrade.

## Folders of Parquet files

`save to '<dir>/' with format: 'parquet'` writes a folder of Parquet files. The slash at the end makes it a folder instead of a single file. On a [cluster](wvlet-engine-cluster.md), workers that share the folder's file system write the files in parallel.

- `save to` needs a new or empty folder, and `compression` is the only other option. To replace rows, use an Iceberg table.
- `append to '<dir>/'` adds files in a sub-folder, matches columns by position, and casts them to the folder's types. It creates the folder when it doesn't exist. Folders with Hive partitions can't be appended to.
- All rows of a statement appear at once, or none if it fails. While it runs, its files are in a hidden folder next to `<dir>`, named `.<dir>.<id>`. If the process is killed, delete that folder yourself.
- Read the folder with `from '<dir>'`. A glob `<dir>/*.parquet` misses the appended sub-folders: use `<dir>/**/*.parquet` in other tools.

To read a folder:

- **Hive partitions**: `key=value/` sub-folders become columns, and a filter or join on one reads only the matching partitions. A key is a `long` or a `date` (`yyyy-MM-dd`) when all its values are, and a string otherwise. `__HIVE_DEFAULT_PARTITION__` is NULL.
- **Added columns**: a file without a column reads it as NULL. Columns of the same name must have the same type.

## Remote files

The JVM, Native, and Node.js builds read a single Parquet, CSV, or JSON file, or an Iceberg table, on https or S3, in queries and in `tables`. Of a Parquet file they fetch only the parts a query needs, so the server must support range requests.

- Credentials are never read from a Wvlet profile. S3 uses those the AWS CLI would use, or, for tables of an [Iceberg REST catalog](../connectors/iceberg-rest.md), those the catalog gives.
- Plain `http://` is read only from localhost, and URLs with a query string (such as presigned URLs) aren't supported.
- A query fails rather than mixing two versions of a file that changes while it runs, if the server sends a strong ETag, as S3 does. Otherwise, some changes can go unnoticed.
- Globs (`s3://bucket/dir/*.parquet`) are readable on S3. Their files' row groups are read in parallel, and the query fails if a file changes after it was listed. Folders of Hive partitions (`key=value/`) give string partition values.
- An Iceberg table is read by the URL of a metadata file (`…/table/metadata/v3.metadata.json`), or of its folder. On https, a folder needs `metadata/version-hint.text`, as a web server lists nothing; on S3 (`s3://bucket/table`), any table folder works. A query reads one snapshot of the table, even if it is committed to while the query runs.
- Of an Iceberg table, only files under its folder are read. Data files are read by ranges, their row groups in parallel, and a data file must be the one the manifests name. A filter on partition values or on the manifests' statistics skips files before their data is read, but every file's footer is still read for the schema, so a table of many files starts slowly. On https, a table may have 1,000 files, a metadata, manifest, or delete file 64 MB (15 MB on Node.js), and all of these 256 MB.
- An S3 folder is read as an Iceberg table only: not as a Delta table or a folder of Parquet files. Use a glob for those.
- CSV and JSON files (`.csv`, `.tsv`, `.json`, `.jsonl`, `.ndjson`, also with `.gz`) are downloaded whole, once per query, and need no range requests. A file may have 64 MB (15 MB on Node.js), and 256 MB after gunzip.
- The columns of remote Parquet files, globs, and Iceberg tables have types when you run a query, a flow, or a build. The columns of remote CSV and JSON files, and of every remote file in `wvlet compile`, in an editor, and in the flows of a project deployed to a server, have none: cast one to call its methods (`select (x::double).sqrt`).
- A [server](../usage/remote-server.md#remote-files) reads remote files only where its operator allows them.

### Write files on S3

*Not released yet: newer than 2026.12.3.*

`save to 's3://bucket/dir/orders.parquet'` writes one Parquet, CSV, TSV, or JSON file, with the same [options](#file-formats-and-options) as for a local file:

- The file appears, or replaces the old one, only when all of it is there. A save that fails leaves no new file and keeps the old one.
- If the process is killed during a save, S3 keeps the uploaded parts, which no listing shows, and bills for them. Give the bucket a lifecycle rule that aborts incomplete uploads.
- On a [cluster](wvlet-engine-cluster.md), the workers run the query, and the server writes the file.
- It isn't possible to append to a file on S3, or to save a folder of Parquet files or an Iceberg table there by path. Save a new file for each batch, and read them with a glob. For tables, use an [L-Store](wvlet-engine-lstore.md) database or an [Iceberg REST catalog](../connectors/iceberg-rest.md).
- `gs://`, `az://`, and `https://` files can't be written.
- On a [server](../usage/remote-server.md#storage-locations), it needs a `write` grant on a storage location. The DuckDB engine of a server writes no remote files.

## Iceberg compatibility

| Feature | Support |
| --- | --- |
| Format versions | 1 to 3 |
| Schema evolution | Added, dropped, renamed, and promoted columns |
| Row-level deletes | Reads position deletes, deletion vectors, and equality deletes |
| Data files | Parquet; ORC and encrypted files are not supported |
| Writing | Local tables with `metadata/vN.metadata.json`, as the Wvlet engine and Hadoop catalogs create them |
| Catalog-owned tables (such as those of pyiceberg) | Read-only, or [written through their REST catalog](../connectors/iceberg-rest.md#write-tables) |

- `save to '<dir>' with format: 'iceberg'` creates a table in a new or empty folder, or replaces the rows and columns of an existing Iceberg table. It keeps the table's partitioning unless you give `partition_by` or the result drops a partition column. Any other non-empty folder is an error.
- `append to` needs an existing table, matches columns by position, and checks the constraints of a table made by `create table`.
- Other engines don't see the defaults and constraints of a `create table` declaration, so they can write rows that break them.
- A table with Iceberg branches or tags other than `main` can't be renamed.
