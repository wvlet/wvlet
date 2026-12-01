# ADR: Download files before a playground query reads them

Date: 2026-11-30 · PR #2741

## Context

The playground runs the engine on the page's thread. The engine reads its sources synchronously, and a browser has only asynchronous HTTP, so `from 'https://…'` could not run. uni's file-based Parquet reader needs Node.js, so a downloaded file can't be a local file either.

## Decision

- Compiling a cell tells which remote files it names: the typer asks the catalog for each file's schema (`findFileSchema`). When one isn't downloaded, the run returns `missingFiles` and runs nothing. `PlaygroundState` downloads them, then runs the cell again.
- The bytes go to `HeldFiles` in the engine. A Parquet file becomes a `RemoteFile` whose reader copies from memory, so scans, pruning, and plans are those of a remote file. JSON and CSV become their text sources.
- A failed download is an error of the next run that reads the file, then is forgotten, so that another run retries.
- Requests carry no credentials and no referrer, because a shared link runs its queries when it opens. A file is at most 64 MB, as it is held whole.
- The bundled example reads made-up files that the site itself serves (`wvlet-ui-playground/sample-data.sql`), so it doesn't depend on another site. Tests read them from the repository.

Rejected: making the engine's sources asynchronous (every operator would change); synchronous XHR (blocks the page, and browsers deprecate it); ranged reads from a worker over `SharedArrayBuffer` (needs cross-origin isolation headers, which GitHub Pages can't send).

## Consequences

- A Parquet file downloads whole, even when a query reads one column.
- A file in an unused model of the cells above is downloaded, too.
- Switching to SQL downloads the files first: the SQL of a query depends on its column types.
- A URL with a query string is read only as a held file, under its whole URL. Elsewhere it stays rejected ([remote reads](2026-11-29-engine-remote-reads.md)).
