---
sidebar_label: GPU Executor (experimental)
description: "An experimental example module runs the Wvlet engine's joins and aggregations on an NVIDIA GPU through cudf, with results on TPC-H SF10 on one DGX Spark."
---

# GPU Executor (experimental)

:::warning Experimental example
The GPU executor is an example module, `wvlet-engine-gpu`, that you build and run from the repository with sbt. It is not part of the CLI, the release packages, or CI, and its tests skip themselves without a CUDA device.
:::

The [Wvlet engine](wvlet-engine.md) can hand whole plan subtrees to an accelerator before it plans them for the CPU. The GPU module implements that hook with [cudf-java](https://github.com/rapidsai/cudf), so it translates the engine's plans instead of writing CUDA kernels. See the [engine design page](https://github.com/wvlet/wvlet/blob/main/design/engine.md#accelerators-gpu-offload).

## How it works

- The engine offers each plan subtree to the GPU top-down; the largest subtree the GPU fully supports runs there as one operator, and the plan above it stays on the CPU.
- Only subtrees that join or aggregate are offloaded. A bare scan or filter returns about as many rows as it reads, and copying them back costs more than scanning on the CPU.
- Scanned columns stay in GPU memory in an LRU cache, so a second query that reads a column skips Parquet decoding.
- A column reaches the cache in one of two ways: cudf decodes the Parquet pages on the GPU (the default), or, with `WVLET_GPU_SCAN_FORMAT=arrow`, the engine decodes the row groups on the CPU in parallel and hands them to cudf as [Arrow IPC](https://arrow.apache.org/docs/format/Columnar.html#serialization-and-interprocess-communication-ipc) streams. Both give the same cached columns, so only the time to fill the cache differs.
- Expressions whose results on cudf would differ from the CPU engine's (decimal division, rounding casts, case-insensitive `LIKE`, most row functions) stay on the CPU.
- If the device fails at run time, for example out of memory, the subtree runs on the CPU instead, so a query never fails because of the GPU.

## Results

On one DGX Spark at scale factor 10, the Wvlet engine is on par with DuckDB on the CPU, and the GPU makes it 5.7–6.0x faster than DuckDB once the columns are in GPU memory.

TPC-H at scale factor 10 on one NVIDIA DGX Spark (GB10, 128 GB of memory shared by CPU and GPU, CUDA 13), JDK 25, DuckDB 2.0.1, 2026-12-03. Hot runs add up the 22 queries' median of 7 runs; first runs add up each query's first run, which for the GPU includes loading its columns into GPU memory. A range covers 3 rounds:

| Engine | Hot runs (s) | First runs (s) | Speedup over DuckDB, hot |
| --- | ---: | ---: | ---: |
| DuckDB, CPU | 3.79–3.99 | 3.76–4.06 | 1.00x |
| Wvlet engine, CPU | 3.96–4.04 | 6.90–7.34 | 0.99–1.00x |
| Wvlet engine + GPU, `parquet` scans (default) | 0.66–0.67 | 9.60–9.93 | 5.7–5.9x |
| Wvlet engine + GPU, `arrow` scans | 0.63–0.66 | 6.45–7.07 | 5.8–6.0x |
| DuckDB + [Sirius](https://github.com/sirius-db/sirius), tables pinned in GPU memory | 0.92 | — | 3.8x |

- Each Wvlet row shares a JVM with its own DuckDB run, and its speedup is over that run; the DuckDB row spans those runs. Wvlet uses the DuckDB settings and declared keys of the [performance page](wvlet-engine-performance.md#how-it-is-measured), and every run includes reading every result row.
- The Wvlet engine runs all 22 queries. With the GPU, it is faster than DuckDB on every query once the columns are in GPU memory.
- All 22 queries offload joins and aggregations to the GPU; the window parts of q2 and q17, and a cross join in q2, stay on the CPU.
- The scan format (`WVLET_GPU_SCAN_FORMAT`) only changes how columns reach the GPU, so hot runs are the same within noise. With `arrow`, the CPU decodes Parquet and hands the columns to cudf, which fills GPU memory faster for most tables but not for the largest one, lineitem: q1's first run is slower (3.4–3.7 s against 3.1–3.4 s). It also takes CPU time that cudf's reader leaves free, which is why the default stays `parquet`.
- The Sirius row is from 2026-11-30, one round from Python with DuckDB's default settings against 3.53 s for its own DuckDB run, and excludes fetching the rows, so compare it only roughly.
- See [examples/dgx-spark](https://github.com/wvlet/wvlet/tree/main/examples/dgx-spark) for per-query times, SF100 results, and how each optimization changed them.

## Limits

- JVM only. The cudf jar is 300-700 MB per CUDA version and CPU, which is why the module stays out of the CLI.
- Results come back to the host once per GPU subtree, as one batch. Plans whose GPU subtree outputs many rows, or that need CPU-only operators in the middle (window functions, outer joins with residuals, CTE reads), gain little.
- The column cache and the memory pool share device memory. Spilling and multi-GPU execution are not supported.
- Tested on TPC-H only.

## Running it

On a machine with an NVIDIA GPU and CUDA, with JDK 17+ and the repository checked out:

```sh
./sbt "engineGpu/testOnly *GpuTPCHTest"     # conformance against DuckDB, printing the GPU subtrees per query
WVLET_ENGINE_BENCH_SF=10 WVLET_ENGINE_BENCH_RUNS=3 WVLET_ENGINE_BENCH_AB=gpu_offload \
  ./sbt "engineGpu/testOnly *GpuTPCHBench"  # GPU on and off in one JVM
```

Set `WVLET_GPU_SCAN_FORMAT=arrow` (or `parquet`) on either command to pin how columns reach the GPU, and compare the `engine_first_ms` column of `target/engine-bench/tpch-gpu-sf10.tsv`, which includes filling the cache.

`CUDF_CLASSIFIER` picks the cudf build (default `cuda13-arm64`; `cuda12` for x86_64 with CUDA 12). The [example README](https://github.com/wvlet/wvlet/tree/main/examples/dgx-spark) lists the memory and scan settings.
