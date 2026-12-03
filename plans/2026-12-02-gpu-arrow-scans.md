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

- `GpuConfig.scanFormat` (`WVLET_GPU_SCAN_FORMAT=parquet|arrow`) pins the format. The default stays `parquet` until the measurements say otherwise.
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
