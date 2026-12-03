# GPU table scans through Arrow IPC streams

## Goals

- Let the GPU executor load table columns as Arrow IPC streams: Uni decodes Parquet on the host and cuDF loads the Arrow record batches, as an alternative to cuDF decoding Parquet pages on the device.
- Keep both paths and pin either one, so TPC-H runs on a DGX Spark compare them directly; if Arrow comes out slower, find where the time goes and improve it rather than drop it.

## Background

- Every GPU scan reads through the device column cache (`GpuColumnCache`). On a miss, cuDF's Parquet reader decodes one column of one file on the device (`Table.readParquet`, or `ParquetChunkedReader` for string columns read in pieces below cuDF's 2 GB limit).
- Hot benchmark runs mostly hit the cache. The scan format matters for first runs, for SF100 where the cache evicts, and for columns read in pieces.
- Uni main (uni#1282, uni#1284, not released) writes Arrow streams with 64-byte alignment, which cuDF requires, and reads them back. cuDF reads only the stream format (`Table.readArrowIPCChunked`).
- Arrow is gaining traction as the interchange format for GPU engines, and an Arrow input path is what lets non-Parquet sources and host-side pruning reach the device later.

## Design

Lane: Standard (a new data path), started on the user's direction; merge is held until Uni releases uni#1282 and uni#1284.

- `GpuConfig.scanFormat` (`WVLET_GPU_SCAN_FORMAT=parquet|arrow`) pins the format. The default stays `parquet`: Arrow conversion costs host CPU that the device-side reader does not, so Arrow is opt-in.
- With `arrow`, a cache miss streams the column to cuDF one row group per Arrow record batch, decoded lazily as cuDF pulls bytes, so the host holds about one row group at a time.
- Cached columns have the same device types in both formats: decimals are cast to the width cuDF's Parquet reader gives (DECIMAL32/64/128 by physical type), so plans and cache bounds don't change.
- Pieces for long string columns are consecutive row groups of about `pieceBytes`, as with the chunked Parquet reader.
- Columns without an Arrow mapping cuDF loads (nested, intervals) fall back to cuDF's Parquet reader.
- Measurement on spark1: per-column cache load time for both formats at SF10, then the GPU TPC-H bench pinned to each format (first and hot runs) at SF10 and SF100.
- Tests: without a device, every TPC-H column streams with the values Parquet holds; on a device, both formats cache identical columns, and spec/tpch passes against DuckDB with `arrow`.

## Alternatives and Why Not?

- **Arrow only, dropping cuDF's Parquet reader.** No way to compare, and cuDF's device decode may stay faster for some columns.
- **Arrow C data interface instead of IPC bytes.** Skips serialization, but needs native Arrow structures on the JVM; Uni's Arrow is pure Scala bytes.
- **Send engine CPU batches (not Parquet) as Arrow.** A different goal (GPU subtrees over CPU operators); not chosen for this PR.

## Results (2026-12-03, DGX Spark, TPC-H SF10)

- Column cache loads, every column of every table, fresh cache per load: cudf's Parquet reader 7.6 s, Arrow 3.0 s. Parallel row-group slices were the step that made Arrow win (serial Arrow took 13.3 s); decimal32/64 at their stored width brought lineitem to parity (1.65 s vs 1.69 s).
- GPU TPC-H bench, 4 rounds each: first runs 9.6–10.2 s with Parquet, 7.1–7.3 s with Arrow; hot medians unchanged (0.67–0.76 s both).
- Arrow loses on dictionary-encoded low-cardinality strings (q19's `l_shipinstruct`, `l_shipmode`: first run 0.20 s vs 0.10 s): Uni expands the dictionary on the host while cudf decodes it on the device.
- Host profile of the Arrow path, serial: Parquet decode 73% (mostly native Snappy), Arrow encode 18% (per-value writes and boxing in Uni's encoder; being fixed in Uni before the release), copies 9% (no measurable change after removing one).
