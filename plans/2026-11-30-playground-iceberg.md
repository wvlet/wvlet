# Read Iceberg tables by URL in the playground

## Goals

- `from 'https://…/metadata/v3.metadata.json'` in a playground cell reads that version of an Iceberg table: several data files, partitions, renamed columns, and deletes included.
- A bundled example reads a small table that the site serves itself. Tests download nothing.
- What can't be read ends in an error that says why, and never in a JSON read of the metadata file.

## Background

- A browser has no synchronous HTTP, so a run reports `missingFiles`, the page downloads them into `HeldFiles`, and the cell runs again ([ADR](../adr/2026-11-30-playground-url-files.md)).
- A table's files are known only level by level: metadata → manifest list → manifests → data and delete files. uni (2026.4.1) already reads these levels asynchronously over an `ObjectStore` (`Parquet.datasetAsync`), and applies deletes when it reads rows.
- Metadata names files by where the table was written (`s3://…`, `/warehouse/…`). uni reads a path under the recorded `location` from where the metadata file is now. It refuses other paths, unless they are in the same "bucket", which is the same scheme, host, and port for a URL.
- `.metadata.json` is taken as a JSON file by `HeldFiles.isReadable` today, so such a query would show the metadata as rows or fail oddly.
- Not in scope: https tables in the CLI and server, which stay refused.
- In flight: `feature/sql-file-refs-*` changes the same files (SQL `FROM '<file>'`, URLs with query strings). This branch rebases on it, and doesn't redo it.

## Design

Lane: Standard — new user-facing behavior, next to the remote access boundary.

User flow:

- A reader opens **Files from URLs** and scrolls to a new **Iceberg tables** section: it reads the sample table (several files, some rows deleted), then an older version of it (time travel by naming another metadata file), and joins it with the CSV.
- With their own table, they paste the URL of its metadata file. The status says "Downloading...", then rows show.
- When something fails (a missing file, no CORS, too large, files on another site, an unsupported feature), the cell's error names the table, the file, and the reason. Running the cell again retries.

Decisions:

- **One download step per table.** The metadata URL is the only "missing file" of a run. The loader then walks the table with uni's async reader and downloads all its files before the cell runs again, so that a run stays all-or-nothing and `PlaygroundState` doesn't change.
- **A held table is one unit.** Its files are kept under its metadata URL, not as separate held files: half a table is never readable, and the engine reads it through uni's dataset reader over a read-only store of those bytes, as it does S3 tables.
- **Which files (question 1).** Only those under the table's folder, with any recorded `location` replaced by it. uni would also read another folder of the same host, but a host such as `raw.githubusercontent.com` holds many owners' files. Each file of the walk and each read calls `RemoteAccess.check`. No policy changes for the CLI or the server: their https datasets stay refused, as nothing there holds a table.
- **Redirects (question 2).** Followed, as for single files today: the browser hides the hops, and Hugging Face redirects every file. Requests carry no credentials and no referrer. A shared link could already name the redirect's target itself.
- **File names become URLs.** The part after the table's folder is percent-encoded, unless the recorded `location` is itself an https URL, whose file names are encoded already.
- **Errors** of the walk pass through `UrlRedaction`, as uni quotes the paths that metadata names.
- **Limits.** 64 MB for a whole table and 1,000 files, counted over all its downloads; sizes that manifests give refuse a too large table early.
- **A table is checked before it is held:** its files' footers open and its schema reads. A table that fails is a failed download, so the next run fetches it again.
- **The sample table** is written by a small script over uni's writer, since a `delete` of the engine rewrites data files and leaves no delete file. It is written at a neutral path, so that the served files hold no path of a developer's machine.
- **Tests** run on Node and JVM: several files, position deletes, deletion vectors, and equality deletes, relocation and encoding, files elsewhere, missing files, limits, retry, and redaction. The production build is driven in Chromium, also over a table of another writer.

Limits to document:

- The URL names a metadata file: a browser can't list a table's folder, and there is no catalog.
- A table whose data is outside its folder (`write.data.path`) isn't read.
- All of a table's files download, also those that a filter would skip.
- `s3://` tables and URLs with a query string (signed URLs sign one file only) aren't read.

## Alternatives and Why Not?

- **Report misses level by level (one run per level).** Each level would rerun the cell, and uni's sync reader stops at the first missing file, so a table of 50 files takes 50 rounds.
- **Make a table's files ordinary held files.** `from 'https://…/part-0.parquet'` of a table would then read whatever the table left, and releasing a failed table is harder.
- **Also files elsewhere on the same host.** Helps only metadata that records https names: an S3 table with `write.data.path` outside its location is refused by uni anyway, as the bucket isn't the host.
- **Download only the files a query needs.** The filter is known only after typing, which needs the schema: two rounds, and a later cell would add more. A follow-up if big tables matter.
- **Accept a table's folder through `version-hint.text`.** Only Hadoop tables have one. A follow-up.
