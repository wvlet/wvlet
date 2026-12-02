# Read CSV, JSON, and Iceberg tables from URLs

## Goals

- `from 'https://…/tips.csv'`, `from 'https://…/cars.json'`, and `from 'https://…/table/metadata/v3.metadata.json'` return rows on the JVM, Native, and Node.js CLIs, as single Parquet files already do. The same for CSV and JSON on `s3://`.
- The CLI no longer bundles DuckDB (#2768), so the engine is the only way to read these there.

## Background

- `RemoteFiles.validate` refuses them on purpose: on https everything but a single `.parquet` file, on S3 text files. The https refusals and those of S3 text files were reproduced with the CLI of `1a7088418`.
- Iceberg on S3 is readable today by its `metadata.json`, through uni's dataset reader over `RemoteFiles.GuardedStore`. A table's folder on S3 (`s3://bucket/table`) fails with "Unsupported file format".
- The playground reads Iceberg over https by downloading the whole table (`HeldTable`, at most 64 MB). Its rules for which files a table may name, how names become URLs, and `version-hint.text` were reviewed as part of the remote access boundary.
- Remote reads are a security boundary: every open and every redirect passes `RemoteAccess.check`, messages hide query strings, and a `wvlet server` reads only what `--allow-remote` names.
- `JsonSource` and `CsvSource` read a whole file into memory, and read it when first asked. The planner pins a version per query only for Parquet.
- Many servers of text files don't answer range requests or send no `Content-Length`: `shell.duckdb.org` sends neither for its `customer.parquet`. A reader that needs both would refuse files that a browser opens.

## Design

Lane: Standard — new user-facing behavior on the remote access boundary (an always-gate area).

User flow:

- A user pastes a URL of a CSV, TSV, or JSON file into `from '…'`, in the CLI or REPL, and gets rows. Parquet and text files join in one query.
- For Iceberg, they give the URL of a metadata file, or of the table's folder when it has `metadata/version-hint.text`. On S3 the folder is listed, so any table folder works.
- When it fails, the error names the URL (without its query string) and the reason: not found, denied, too large, a file outside the table's folder, no version hint, or a server that answers no ranges (Iceberg data only).

Bounded requests (both PRs build on this):

- Today's client reads every body whole before it returns, also those of redirects and errors, so an endless body exhausts the process. New reads stream on JVM and Native (uni's `sendStreaming`): the head decides first (status, redirect, `Content-Encoding`), then bytes are counted and the request is dropped at its limit. Node.js keeps its synchronous client, whose buffer is the limit (16 MiB), reported as "too large".
- A ranged read is bounded by the length it asked for. Single Parquet files on https get this too, as they have the same gap. S3 keeps the synchronous client, whose error bodies tell the S3 error code: its endpoint is the user's own configuration.
- Where there is no synchronous HTTP (the browser), what the playground doesn't hold stays refused with today's error.

Text files:

- **Downloaded whole, once per query.** Text sources get a per-query form, as Parquet has, so a self join downloads once and sees one version, also for tables registered in a connector. Planning needs the row count, so `explain` downloads too. Nothing is kept for the next query. A cancel doesn't wait for a download.
- **No range support or `Content-Length` needed on https.** S3 reads ranges under one version (`If-Match`), with the AWS credentials of Parquet reads.
- **Limits: 64 MB as sent, 256 MB inflated; on Node.js 16 MiB as sent.** Text is parsed in memory.
- **Counted against the query's memory limit,** downloaded bytes and parsed rows, so that several files or queries can't pass a server's limits together.
- **Suffixes:** `.csv`, `.tsv`, `.json`, `.jsonl`, `.ndjson`, each also with `.gz`. One rule decides the format by the file name, not the whole URL, so a `.tsv` in a host or folder doesn't change the delimiter. `Content-Encoding` is refused.

Iceberg:

- **One snapshot per query.** A folder is resolved to one metadata file once per query, and schema, scans, and self joins share that. A metadata URL is fixed already.
- **https folders** go by `metadata/version-hint.text` (at most 1 KB, the three metadata names the playground tries). Without one, the error asks for the URL of the metadata file. **S3 folders** are listed, as Iceberg tables only: no Delta tables or plain folders. `gs://` and `az://` stay as they are.
- **Data is read lazily** over ranged reads, so a filter skips data pages. Footers of all the selected files are still read for the schema, so a table of many files starts slowly.
- **Limits per table on https:** 64 MB for a metadata, manifest, or delete file, 256 MB of them in all, and 1,000 files.
- **The playground's rules decide which files are read:** only those under the table's folder, names percent-encoded unless the metadata records URLs. They move into one place that both readers call.
- **Each request checks the policy,** redirects included. No credentials are sent.

Unchanged: the policy and `--allow-remote`, URLs with a query string (refused), plain http (localhost only), remote writes (refused), and globs and plain folders on https (a web server lists nothing).

Tests extend `RangeServer`: no ranges, no length, endless bodies (200, 302, 404, and 206), gzip bombs, redirects, a hint that moves between two opens, tables that name files elsewhere, memory limits, cancel, and each refusal under a server's policy. Shared parts run on JVM, Node.js, and Native.

Documents per PR: `design/engine.md` (remote files), `wvlet-engine-tables-reference.md`, `wvlet-engine-tables.md`, `for-ai-agents.md`, and the bundled skill.

Delivered as two PRs from this note, so that each is reviewed as a boundary change: bounded requests and text files first, then Iceberg.

## Known limit

- Columns of remote files have no types at compile time, as for remote Parquet today: `select n.sqrt` fails with "Unknown field or function" until cast (`n::double as n`). Typing would send requests at compile time, outside the query's cancel token and version, also for `.wv` files the query doesn't use. It has its own item with those rules to decide (question on the card).

## Alternatives and Why Not?

- Reuse `HeldTable` in the CLI: downloads all files before a query, limits a table to 64 MB, and keeps it in memory for the process.
- Read text in ranges like Parquet: refuses servers without ranges and gains nothing, since all of the file is parsed.
- Let uni or an HTTP client open the URLs: redirects would skip `RemoteAccess`.
- Cache downloads across queries: needs revalidation rules, and a REPL user expects to see the current file.
