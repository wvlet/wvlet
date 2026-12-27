# Arrow results from the embedded engine

Python users read results as `pyarrow` tables, which pandas, Polars, and DuckDB take without conversion. The Python SDK runs queries in-process since #3026, but its results are JSON text decoded into Python tuples, with decimals, dates, and timestamps as strings.

## Direction

- **Encoding:** `ResultArrow.StreamEncoder`, which the server's native protocol already uses, so types and field metadata are the same over HTTP and in-process. `WvletEmbed.queryArrow` runs a query as `query` does and passes the spooled result to the encoder.
- **C API:** `wvlet_engine_query_arrow(engine, query, callback, user_data)` calls the host once per batch, on the calling thread, with a self-contained Arrow IPC stream that is valid during the call. It returns the same JSON response as the other calls.
- **Python:** `conn.query_arrow(text)` returns a `pyarrow.Table`, and `wvlet.query(text, base_dir=None)` does the same in a session of its own. `conn.query` is unchanged and needs no `pyarrow`.

## Alternatives

- **Arrow C Data Interface** (as UDF batches use) avoids one copy, but needs a second mapping from engine types to Arrow and a release protocol across the library boundary. IPC reuses the server's mapping. Revisit if the copy shows up in a profile.
- **One buffer for the whole result:** a JVM or Native array holds at most 2 GB, and the host must free it.
- **`QueryResult.to_arrow()`:** the rows have already become JSON by then, so types and time are lost.

## Limits

- Lists, maps, and structs arrive as JSON text (field metadata `wvlet.json`), as in the native protocol. Nested Arrow types would change that protocol too.
- The whole result is read before the call returns; the callback form allows a streaming reader later.
