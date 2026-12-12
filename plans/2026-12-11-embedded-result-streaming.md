# Opt-in streaming of embedded and JDBC results

## Goals

- Let a JDBC client or `WvletEmbed` caller read the first rows of a large result while the engine is still producing the rest, instead of waiting for the whole result to be spooled (#3051). This helps when no aggregation or sort sits above the scan, e.g. a filtered or projected full-table read for Spark or an export. An aggregation or sort still finishes before its first row, so for those queries streaming saves only the spill-file write.
- Avoid writing large results to disk when the reader consumes them as they come, e.g. Spark or an export reading a whole table once.
- Keep spilling as the default; streaming is opt-in, like DuckDB's `jdbc_stream_results`.

## Background

- Since #3051, the last query of a call runs to completion inside `WvletEmbed`'s lock, its output goes to a `SpooledResult` (64 MB in memory, the rest in a spill file), and the client reads it through `WvletEmbedCursor` at its own pace. Time to first row equals time to run the whole query, and a full-table read writes the whole table to a temporary file once.
- The engine is pull-based: the root `Operator.next()` produces one batch per call, on the caller's thread. There are no producer threads or blocking queues. A parallel pipeline (`MorselOp`) keeps up to `2 × parallelism` part tasks in flight across `next()` calls. While the reader pauses, those tasks finish and hold their batches; nothing blocks, and no thread waits on the reader.
- A query's state lives in thread-local scopes (`TaskGroup`, `QueryToken`, `MemoryContext`) that `WvletEngine.runQuery` opens around the whole run. `runQuery` also maps errors around the run:
  - interrupts become `QUERY_CANCELLED`;
  - a failure abandons the token and the memory before the operators close;
  - `OutOfMemoryError` becomes `RESOURCE_EXHAUSTED`.

  Pulls come from separate `ResultSet.next()` calls, so streaming needs the scopes and this error mapping applied to each pull.
- The #3051 plan rejected streaming because it keeps the engine and the session lock busy while the client reads, which blocks other statements. This design answers that objection: the lock is held only during each pull, and another statement first spools the open stream.
- Each JDBC connection owns one `WvletEmbed`. Its calls are serialized by the `WvletEmbed` lock, and `Statement.cancel()` and the query timeout (#3041) interrupt the call that holds it.
- DuckDB, PostgreSQL, and MySQL all stream only on opt-in. While a DuckDB streaming result is open, running another query on the same connection closes it.

## Design

Lane: Standard. This is new user-visible behavior: a JDBC URL property and an embedded API option. No always-gate area is touched: streaming writes nothing to disk, and the existing spill is unchanged.

- **User flow:** a user adds `stream_results=true` to the JDBC URL or connection properties, e.g. `jdbc:wvlet:/data?stream_results=true`.
  - `executeQuery` returns once the first batch is ready, and `ResultSet.next()` pulls further batches from the engine as the client reads.
  - Closing the `ResultSet`, its `Statement`, or the `Connection` stops the query and releases its memory.
  - Without the property, behavior is exactly #3051's.
- **Same cursor, a new source.** `WvletEmbedCursor` gets a second implementation that pulls batches from an open engine query instead of reading a `SpooledResult`. `WvletResultSet`, column metadata, value conversion, and the closed-result errors (SQLState `24000`) stay as they are.
- **Engine API:** `WvletEngine` gets an open-query handle next to `executeSpooled`.
  - The handle stores the query's task group, token, and memory context, and re-enters them for each pull.
  - Each pull applies `runQuery`'s error and interrupt mapping. A failed pull abandons the token and the memory, then closes the operators.
  - Closing the handle abandons the token, so in-flight part tasks stop, then closes as `runQuery` does.
- **No `Optimization` toggle:** `runQuery` is left as it is, and the handle is a separate path in its own file, reached only from the embedded runner, as `executeSpooled` was in #3051. Plans and every existing execution path are unchanged, so no benchmark or toggle applies.
- **Runner plumbing:** a new final-query output mode and `QueryResult` kind carry the handle out of `WvletEmbed.run`.
  - If an earlier query in the same call fails, the handle closes, as spooled results do.
  - The handle keeps the planned operators only. It must not use the compilation unit's `Context` after `run` releases the unit; tests check this by reading after the call returns.
- **Reads run like calls.** In JDBC, each pull goes through `WvletConnection.running` with its `Statement` as the owner, and through the `WvletEmbed` lock and its cancel wrapper.
  - A `Statement.cancel()` during a pull interrupts that pull, and the query ends with `QUERY_CANCELLED`.
  - A cancel that arrives while the client is paused between pulls marks the stream. The next `next()` closes it, releasing its memory, and fails with `QUERY_CANCELLED`; the connection's next statement or a close also releases it. Closing at once would wait on the connection's lock, which another statement may hold.
  - The query timeout covers `executeQuery` (up to the first batch), not later reads; JDBC leaves this to the driver, and PostgreSQL does the same.
- **Another statement on the same connection spools the open stream first** (recommended; see the question on the card).
  - Before the new call runs, the remaining batches of the open stream are drained into a `SpooledResult` (the #3051 memory budget and spill file), so the open `ResultSet` stays readable.
  - This covers other `Statement`s and the driver's own metadata queries (`DatabaseMetaData`).
  - The drain belongs to the old result. It runs before the new call's timer starts and outside its cancel. If the drain fails, the old `ResultSet`'s next `next()` raises the error, and the new statement still runs.
  - Re-executing the same `Statement` closes its open stream instead, as JDBC requires.
  - This matters for tools that run metadata queries on the same connection while a grid is open, such as DBeaver.
  - The cost is that the stream loses its streaming benefit from that point on.
- **What streams:** only the last query of a call, and only when it has no `test` or `debug` block, the same cases that spool in #3051. `setMaxRows(n)` keeps the existing head path, which is already bounded.
- **Errors arrive late.** An engine error after the first batch surfaces from `ResultSet.next()` as an `SQLException`, after some rows were already delivered, and the stream closes. The docs say so; spilling stays the default partly for this reason.
- **Resources while open:** the query's memory reservation, operator state, and any read-ahead stay held until the stream ends or closes. The memory limit and the pool's fairness apply as for any running query. `WvletEmbed.close` closes open streams, as it does open cursors.
- **Embedded API:** `WvletEmbed.openQuery` gets a `stream` option, default off. The C/SDK bindings stay unchanged, as in #3051.
- **Platforms:** all three platforms stream, since pulls run on the caller's thread and need no extra threads. On Scala.js, spooling an open stream before another call keeps the remaining rows in memory, as spilling does there.
- **Docs:**
  - `website/docs/bindings/jdbc.md`: the property, the late-error caveat, and the "another statement spools" rule.
  - `website/docs/bindings/jvm.md`: the `openQuery` option.
  - `design/embedding.md` and `design/engine-memory.md`: the streaming source and its lifetime.
  - `plans/2026-12-11-embedded-jdbc-driver.md`: move the follow-up to done.
- **Tests** cover:
  - The first row before the query ends.
  - Equal values to the spooled path.
  - Release on each close path.
  - Cancel during reads.
  - A second statement spooling an open stream, with the open stream still readable.
  - A mid-stream error.
  - The property being off by default.
  - runnerJS and runnerNative compiling the shared code (the stream tests read Parquet files, so they run on the JVM).

## Alternatives and Why Not?

- **Close the open stream when another statement runs (DuckDB).** Simpler, but it breaks tools that run metadata queries while a result is open, and the spool path already exists.
- **Produce batches on a background thread into a bounded queue.** Needs threads that Scala.js lacks, holds a pool or extra thread per paused reader, and the engine is already pull-based.
- **Let streams and other statements run concurrently without the lock.** The session's views and catalog can change under an open query; the lock-per-pull rule keeps the #3041 cancel model unchanged.
- **Opt in per statement through `setFetchSize`, as PostgreSQL does.** BI tools set fetch sizes for unrelated reasons, so the setting would turn streaming on by accident. A connection property is explicit.
