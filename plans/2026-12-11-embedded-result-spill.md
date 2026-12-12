# Spill large embedded and JDBC results to disk

## Goals

- Let `jdbc:wvlet:` and `WvletEmbed` return results larger than the heap, e.g. Spark reading a whole table, or a BI tool exporting a large query.
- Keep memory per result bounded by a fixed budget; rows past it go to a temporary file that is deleted when the result closes.
- Keep `WvletEmbed.query`, `WvletEmbedResult`, and the C/SDK JSON contract unchanged for callers that want rows in memory.

## Background

- Today a result is held three times over: the engine drains every batch into memory (`MemoryContext.drain`, reserved against the query memory limit), `EngineTableRows` boxes every row into a `ListMap`, and `WvletEmbedResult` copies them into `IndexedSeq` rows that `WvletResultSet` walks. Boxed rows are several times the columnar size, so the heap runs out well before the data does.
- A large result can also fail with the query memory limit today, since drained output batches are reserved like operator state.
- The engine already spills aggregation, join, sort, and window state through `SpillSpace`/`SpillFile`, which encode `Batch`es as blocks (`SpillBlocks`) and read them back as an iterator. `SpillCompat` already hides platform file I/O: files on JVM and Native, no spilling on Scala.js.
- JDBC needs only a forward-only, read-only cursor (`TYPE_FORWARD_ONLY` is all `WvletResultSet` offers).
- A parallel branch adds `Statement.cancel()` in `WvletEmbed.query`/`WvletStatement`; this design leaves `query`'s locking and threading as they are.

## Design

Lane: Standard — new user-visible behavior and a new public API on `WvletEmbed`. Always-gate: it writes query result data (plaintext) to disk, under an owner-only `wvlet-spill-*` folder in the system temp folder.

- **User flow:** a JDBC client (Spark, DBeaver, a JDBC app) runs a query as before. Rows arrive through `ResultSet.next()` whatever the size; past the budget they are read back from a temporary file. Closing the `ResultSet`, its `Statement`, or the `Connection` deletes the file. Nothing to configure.
- **Spill, not stream.** The query still runs to completion inside `WvletEmbed`'s lock; then the lock is released and the client reads the stored rows at its own pace. Other statements on the same connection can run while a result is open.
- **Reuse the engine's spill format.** The output operator's batches are kept in memory until they reach the budget; later batches are appended to a `SpillFile` (`SpillBlocks` encoding, which takes every type, lists and maps included). No new file format.
- **The cursor owns its spill space.** The query's own `SpillSpace` is deleted when the query ends, so the result gets a separate space from `SpillCompat.newSpace`, closed with the cursor. That space is also registered for the existing shutdown-hook cleanup.
- **Columnar until read.** Batches stay columnar in memory and on disk; a row becomes external values (`ValueOps.toExternal`, the same values as today) only when the cursor reaches it. Memory while reading is about one decoded block.
- **No `Optimization` toggle:** the engine gets a new output collector (memory, then spill file) next to `execute`/`executeHead`, reachable only from the embedded runner. `execute`, `executeHead`, plans, and every benchmark path are untouched. Output past the budget no longer counts against the query memory limit.
- **New API: `WvletEmbed.openQuery(text[, language])`** returns a `WvletEmbedCursor` (columns, forward-only row iteration, `close()`). `query` stays and is built on the cursor, collecting all rows. This is a JVM/Scala API only for now: the C/SDK bindings keep `query` and `toJson` unchanged, and `design/embedding.md`'s "`open`, `query`, `close` in every binding" line is updated to say so.
- **`WvletResultSet` reads a cursor** instead of an in-memory `Seq`. `setMaxRows(n)` is passed to the query as a row limit (the existing `executeHead` path, which keeps only `n` rows and never spills), so a 200-row grid on a large table writes nothing to disk. `getFetchSize` stays a hint.
- **Reads after close fail clearly:** a cursor closed directly, through its `Statement`/`Connection`, or by `WvletEmbed.close` throws a closed-result error (`SQLException` with SQLState `24000` in JDBC), not a spill-file error.
- **Only the last query goes to the cursor.** Today every query in the text is held in memory until the call returns. With the change, the runner's existing final-query hook routes only the last query to the cursor collector; earlier queries keep a small display limit, so a large earlier query no longer fills the heap either. The cursor result is a new `QueryResult` kind that reporting and logging never iterate. Queries with `test` or `debug` keep today's in-memory path, since assertions read their rows.
- **Lifetime:** files are deleted on cursor close; re-running a `Statement` closes its previous result; `WvletEmbed` tracks its open cursors and closes them on `close`; the shutdown hook deletes the rest at JVM exit. A process killed with `kill -9` leaves its `wvlet-spill-*` folder behind, as operator spills do today.
- **Defaults:** budget of 64 MB of columnar data per result, files in `SpillCompat.defaultDirectory` (the system temp folder). No new JDBC URL properties in this PR (see question on the card).
- **Platforms:** Native spills like the JVM (see question on the card). Scala.js keeps every row in memory, as today. File I/O stays behind `SpillCompat`; runnerJS and runnerNative compile with the same shared code.
- **Docs:** remove the "held in memory" warning from `website/docs/bindings/jdbc.md` (Spark section), describe the budget and properties, update `website/docs/bindings/jvm.md` for `openQuery`, update the result contract, API line, and JDBC section in `design/embedding.md`, change "the query's result doesn't spill" in `design/engine-memory.md`, and update the follow-up list in `plans/2026-12-11-embedded-jdbc-driver.md`.
- Tests follow `design/engine-memory.md`'s spill convention: a tiny budget, values (lists and maps included) equal to the in-memory path, file deletion on each close path and after a failure, reads after close, `setMaxRows`, a large earlier query in the same text, and the Scala.js in-memory fallback.

## Alternatives and Why Not?

- **Stream batches while the client reads.** Keeps the engine, its task threads, and the session lock busy for as long as the client reads (Spark tasks, a paused DBeaver grid), blocks other statements on the connection, and ties the result to the cancel and transaction handling the parallel branch is changing. Spilling gets bounded memory without that coupling; streaming can come later on the same cursor API.
- **Spill boxed rows (Java serialization, JSON lines).** Larger files and slower than columnar blocks, and a second format to maintain.
- **Arrow IPC or Parquet files.** More dependencies or writer code, for files no one else reads.
- **Make `WvletEmbedResult.rows` lazy.** Changes a public type's meaning (`rowCount`, random `get(row, col)`) under existing callers and the JSON bindings.
