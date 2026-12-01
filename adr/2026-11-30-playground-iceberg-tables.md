# ADR: Download an Iceberg table as a whole for a playground query

Date: 2026-11-30 · PR #2743

## Context

The playground downloads the files of a query before it runs ([ADR](2026-11-30-playground-url-files.md)). The files of an Iceberg table are known only level by level, and its metadata may name files anywhere.

## Decision

- A table is named by its folder, whose `metadata/version-hint.text` names the version as a site can't be listed, or by a metadata file: a catalog's table has no hint, and an older file reads an older version. A URL without a dot in its last name is taken as a folder.
- A run reports only the table's URL as missing. `HeldTable.load` walks the metadata with uni's async reader and downloads every file, and the table is held as one unit. The engine reads it through uni's dataset reader over a read-only store of the bytes.
- Only files under the table's folder are read. A host such as `raw.githubusercontent.com` holds many owners' files, and the folder that metadata records (`s3://…`, `/warehouse/…`) is replaced by where the metadata file is, so a copied table works.
- Redirects are followed, as for single files: a browser hides the hops, and Hugging Face redirects every file. Requests carry no credentials and no referrer.
- File names are percent-encoded, unless the recorded location is a URL. Compressed metadata is taken as not recording one.
- 64 MB and 1,000 files, counted over all downloads. A table whose Parquet files don't open isn't held, so that the next run downloads it again.

Rejected: reporting the missing files of one level per run (uni's sync reader stops at the first one, so a table of 50 files takes 50 rounds); holding a table's files as ordinary held files (half a table would be readable); the files that a query's filter needs only (the filter isn't known before the schema).

## Consequences

- A query downloads files that its filter would skip.
- A table whose data is outside its folder (`write.data.path`) isn't read.
- The sample table's delete files are written by uni (`PlaygroundTableGenerator`): the engine's `delete` rewrites data files.
