# GPU host↔device copies through Arrow IPC streams

## Goals

- Move `wvlet-engine-gpu`'s host↔device copies onto Arrow IPC stream bytes, written and read by Uni's new pure-Scala Arrow API, so the GPU module shares one columnar format with the engine's Parquet scans instead of per-type cudf-java builders and host buffer readers.
- Measure host→device and device→host copy time before and after on a DGX Spark with real cuDF, and confirm that a stream cuDF writes reads back through Uni.

## Background

- Two places copy between the engine and the device today ([`GpuTypes`](../wvlet-engine-gpu/src/main/scala/wvlet/lang/engine/gpu/GpuTypes.scala)):
  - `fromVec` uploads constant relations (`Values`, e.g. subquery results computed at plan time) through boxed builders (`ColumnVector.fromBoxedInts` etc.), one boxed object per value.
  - `toVec` copies every GPU subtree's result back with `copyToHost` and per-type buffer reads; DECIMAL128 and strings have a bulk path (`GpuFeature.BulkCopy`).
- Scans don't use either path: cuDF reads the Parquet files itself into the column cache.
- Uni main (uni#1282, uni#1284, not released) writes Arrow streams from an `ArrowSchema` with 64-byte alignment, which cuDF requires, and reads streams back as `ColumnBatch`es typed like Parquet columns.
- cuDF reads and writes only the stream format (`Table.readArrowIPCChunked`, `Table.writeArrowIPCChunked`). It exports decimals at a fixed precision of 18 or 38, so each column's own precision and scale must be reapplied on the way back.
- The engine already converts Uni `ColumnBatch`es to `Batch`es at its Parquet scan boundary (`ParquetSource.toBatch`).

## Design

Lane: Standard by scope (it changes a data path), started on the user's pre-approved direction; merge is held until Uni releases uni#1282 and uni#1284.

- A new `GpuFeature.ArrowCopy` (`arrow_copy`), on by default, routes both copies through Arrow streams; turning it off restores today's builders and buffer reads, and `WVLET_GPU_BENCH_AB=arrow_copy` compares them in one JVM.
- Upload: wrap the engine vectors' primitive arrays in Uni column vectors without copying, write one stream with Uni, and load it with `readArrowIPCChunked`. Types follow today's mapping: Date as date32, timestamps as timestamp(us), decimals as decimal128 cast to DECIMAL64 on the device when precision ≤ 18.
- Download: write the result table with `writeArrowIPCChunked`, read the bytes with `Arrow.openStream`, and convert each `ColumnBatch` with `ParquetSource.toVec`. Decimals come back at the engine's declared precision and scale, kept as unscaled longs when they fit, as the CPU engine keeps them.
- Several record batches from cuDF become several engine batches instead of one concatenated batch.
- Measurement on the Spark: a probe times both copy paths over TPC-H SF10 result-sized columns, plus the GPU bench A/B on `arrow_copy`; a device test round-trips every supported type through cuDF's own writer and reader.
- Without a device, tests cover the engine-side conversions (vectors → Arrow bytes → Uni reader → vectors) for every supported type, nulls, and wide decimals.

## Alternatives and Why Not?

- **Keep `copyToHost` and only replace the boxed upload builders.** Leaves two formats in the module and doesn't use the Arrow path the task targets.
- **Arrow C data interface instead of IPC bytes.** Would skip serialization, but needs native Arrow structures on the JVM; Uni's Arrow is pure Scala bytes.
