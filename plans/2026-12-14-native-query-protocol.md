# A native query protocol for wvlet-server

## Goals

- Let JDBC tools, the CLI, and SDKs run queries on a remote `wvlet server` and read large results fast: one HTTP round trip for small results, columnar Arrow batches fetched in parallel for large ones.
- Give the JDBC driver a remote mode (`jdbc:wvlet://host:port`) next to today's embedded `jdbc:wvlet:<folder>`.
- Measure it: bulk-transfer time at 1M and 10M rows against today's JSON `fetchNext` path.

## Background

- Today a client calls `submitQuery`, then polls `getQueryInfo` every 100 ms (`WvletServerClient`). The server runs the statement to its end, keeps every row as a map capped by the request's row limit (`TableRows`), and returns them as JSON in one `QueryInfo`. A large result is slow (JSON, row maps), truncated, and held in the server's heap.
- DuckDB's Quack protocol (May 2026) shows the shape worth copying: plain HTTP, a query answered in one round trip when it is small, the rest fetched by follow-up requests from several threads. Its bulk numbers on lineitem: 10M rows in 0.89 s against 2.9 s for Arrow Flight and 25.6 s for the Postgres wire. Its wire format is DuckDB-internal and unpublished; we take the design only.
- The engine already hands results out as columnar `Batch`es: `EngineQueryStream` (pulled while the query runs) and `SpooledResult` (memory up to a budget, then disk).
- uni already has a pure-Scala Arrow IPC writer and reader (`wvlet.uni.cloud.arrow`, JVM, JS, and Native), so neither the server nor a client needs the Java Arrow library. `design/distributed.md` keeps Arrow out of the engine's internal exchange: "Arrow appears only at user-facing boundaries". This is one.
- Auth: uni's `AuthFilter` runs on POST requests only (static UI assets load without a token), and bodies are capped at 64 KB before auth (`MaxRequestBodyBytes`).

## Design

Lane: Standard. It adds new user-facing behavior (a protocol and a JDBC URL form) and touches two always-gate areas: a security boundary (a new authenticated endpoint family) and a data storage path (query results spilled to disk).

### User flow

- An analyst opens DBeaver, adds the Wvlet driver with URL `jdbc:wvlet://wvlet.example.com:9090?ssl=true`, and puts an API key in the password field. They run `from lineitem` and see rows at once. Exporting all 10M rows to CSV streams at network speed.
- A script runs `wvlet run` with a profile whose engine is a remote wvlet server, as today. It gets the same results without the client's 10,000-row cap and the 100 ms JSON polling.
- A failed query shows the server's error code and message, as the RPC path does. A stuck query is cancelled with the JDBC `Statement.cancel()` or Ctrl-C in the CLI, which cancels it on the server. Closing the result set frees the server's copy at once.

### Endpoints

- All requests are POST under `/v1/statement`. The existing auth filter then covers every call, and the per-user rules of #3229 apply unchanged: a user sees, fetches, and cancels only their own queries (org admins and server admins as in `listQueries`).
- Every URL after submit carries a per-query slug, as Trino's `nextUri` does. Query ids (`yyyyMMdd_HHmmss_<seq>_<server>`) are guessable, and the owner check doesn't separate callers who share an identity: every caller is the admin on a loopback server without a token, and all holders of the static token are the admin. Without a slug, a web page open in a browser on the same machine could cancel or close a guessed query on a loopback server. The slug is 128 random bits from a secure random source. The server compares it in constant time, and a wrong slug answers the same "not found" as an unknown id. The slug appears only in the submit response: never in `listQueries`, query events, logs, or the UI. The RPC `cancelQuery` keeps working by id for the query's owner and admins.
- A handler for the `/v1/statement` prefix sits before the static fallback and answers any other method with an error. Today the auth filter passes non-POST requests through and unknown paths fall to static content, so this needs explicit code. `WvletServerHttpTest` and `WvletServerAuthTest`, the gate of the server's exposure, get cases for GET, a missing token, a wrong slug, and another user's query id.
- `POST /v1/statement` (JSON body: query text, language `auto`/`sql`/`wvlet`, session id, profile, request id, max wait): admits the query through `QueryService` (same queue, admission limits, per-session order, query events, and `listQueries` visibility as RPC queries). It answers with the first batch as soon as one is ready, or with the final state if the query ends first, or with no batch after the wait (default 1 s).
- `POST /v1/statement/<id>/<slug>/batch/<n>`: batch `n`. It waits (long-poll, bounded) while the query hasn't produced batch `n` yet, and answers "end" past the last batch. Fetches for different `n` are independent, so a client fetches several at once.
- `POST /v1/statement/<id>/<slug>/cancel` and `POST /v1/statement/<id>/<slug>/close`. Close of a finished query drops its stored batches. Close of a running query, or cancel, stops the query too, so an abandoned result frees its worker and its session.
- Query state travels in response headers (`X-Wvlet-Query-Id`, status, batch index, total batches and rows once known). Errors answer with the same status-code JSON the RPC path uses.

### Batch framing

- A batch response body is a self-contained Arrow IPC stream (media type `application/vnd.apache.arrow.stream`): the schema, one or more record batches, end of stream. Any Arrow reader (pyarrow, Arrow JS, polars) decodes one response on its own, and a client decodes batches in parallel.
- Schema field metadata carries the Wvlet type name (`decimal(15,2)`, `date`), so JDBC reports exact types. Arrays, maps, and structs travel as JSON text in this first version.
- A batch holds about 4 MB of column data (cut at engine batch boundaries), uncompressed. LAN transfer is the target, as in Quack. A `compression=zstd` request option can come later.
- A CRC32C of the body comes in a header (hardware CRC on the JVM, as `ExchangePage`), so a batch damaged in the server's spill file or by a proxy fails rather than returns wrong rows.

- The server today compiles only Wvlet text (`PlanScriptRunner.runStatement`). `QueryRequest` gains a `language` field, and the runner compiles SQL or detects the language as `WvletEmbed` does, since JDBC tools send SQL. RPC clients keep today's behavior (Wvlet).

### Server-side results

- A native query runs with streamed output: a server thread pulls the engine's batches as they come and encodes them into a per-query batch store. The worker slot is held until the query's output is fully stored, not until the client reads it, so a slow client never holds a worker.
- Stored batches count against the process `MemoryPool`, so admission (no new query while the pool is over capacity) and the low-memory killer see them. A query keeps up to a per-query budget of encoded batches in memory and writes the rest to disk. This adds spill for results only, and the Limits section of `design/server.md` changes to say so. Fetches of stored batches are random access.
- Spill files: one folder per query, `<target>/results/<query id>/`, written through uni `FileSystem`. The folder is deleted when its batches expire, and the whole `results/` folder is wiped at server start, since a restarted server has no queries to serve them for. Results are disposable, so the disposable target folder is the right home.
- Queries on the in-process engine have no row limit. Queries routed to DuckDB or Trino still read through the connector's row path, which builds rows in memory, so they keep a row cap (a server option, default 1,000,000 rows) and say so in a response header when they hit it. Streaming connector rows is a later step.
- Expiry: stored batches go on `close`, on `cancel`, when the query leaves `QueryService` retention, or after 10 minutes without a fetch, whichever comes first. Retention drops queries past `finishedQueryRetention` (1 h) or beyond `maxFinishedQueries` (1,000). A query whose batches are still stored is skipped by the count limit until it expires another way, so a busy server can't drop a result mid-read. A fetch after expiry answers "expired", not partial data.

### Clients

- One client in `wvlet-runner`, next to `WvletServerClient`, built on uni HTTP and uni's Arrow reader. It submits, fetches up to N batches ahead (default 4), and yields rows in order. Prefetch sits behind a `PrefetchCompat` trait: threads on the JVM, one fetch at a time on Node.js (no threads) and Native (its libcurl client sends one request at a time). The CRC32C check reuses the engine's `Crc32cCompat`. The CLI's server mode and the JDBC driver both use this client.
- JDBC: `jdbc:wvlet://host[:port][?ssl=true&profile=…]` selects remote mode. The driver checks for `//` before parsing a folder, and `jdbc:wvlet:<folder>` stays embedded. The port defaults to 9090, the server's default. The token comes from the `password` property, as BI tools offer one field for it, or from `token`.
- Each JDBC `Connection` holds one server session id, so `use` persists across its statements, as in `WvletServerClient`. `language` applies as in embedded mode. `init` and `stream_results` are embedded-only and rejected in remote mode, since results always stream. `registerFunction` throws `SQLFeatureNotSupportedException`, because the server runs no user functions.
- `Statement.cancel()` calls cancel, and `ResultSet.close()` calls close. `DatabaseMetaData` runs its catalog queries on the server.

### PR series

- PR 1: the endpoints, the batch store, Arrow encoding of engine batches, the client library, tests (round trip, parallel fetch, cancel, expiry, auth and per-user visibility), `design/server.md`, and the new server option in `usage/remote-server.md`, `for-ai-agents.md`, and the bundled skill's CLI reference.
- PR 2: the JDBC remote mode, with `bindings/jdbc.md`.
- PR 3: the CLI's server mode on the native client. Then the 1M and 10M-row benchmark on spark1/spark2 under `flock ~/wvlet-bench.lock`. The baseline is today's path: `submitQuery` with `maxRows` set to N, then `getQueryInfo` polling. A baseline run that runs out of memory or times out is recorded as such.
- Later and separate: move pgwire out of `wvlet-oltp` so the server can serve psql and BI tools.

## Alternatives and Why Not?

- **Arrow Flight SQL.** Needs gRPC and the Java Arrow library, neither of which builds on Scala.js or Native. It also takes at least two round trips per query (`CommandStatementQuery`, then `DoGet`).
- **The Postgres wire protocol only.** Row-oriented, and its clients don't fetch in parallel: Quack measured it about 29x slower than Quack at 10M rows. It stays the later compatibility path for psql.
- **Larger JSON pages on `fetchNext`.** Keeps JSON encoding and row maps, which cost the most. It also leaves fetches sequential.
- **`ClusterWire` pages to clients.** Engine-internal vectors and a version tied to one build; external clients need a stable, documented format.
- **One streamed response with all batches.** Simpler, but one TCP stream caps throughput, and a dropped connection loses the whole transfer. Indexed batches can be retried and fetched in parallel.
