---
sidebar_label: GPU Executor
description: "A plugin of the JVM wvlet CLI runs the Wvlet engine's joins and aggregations on an NVIDIA GPU through cudf: install it with wvlet plugin install gpu, and switch with use gpu / use cpu. Results on TPC-H SF10 on one DGX Spark."
---

# GPU Executor

:::note Requirements
The GPU executor is a plugin of the JVM `wvlet` CLI (Homebrew and the release packages) for Linux with an NVIDIA GPU. `wvlet plugin install gpu` downloads cudf, which the packages don't bundle.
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

- Each Wvlet row shares a JVM with its own DuckDB run, and its speedup is over that run; the DuckDB row spans those runs. DuckDB has the settings of the [performance page](wvlet-engine-performance.md#how-it-is-measured), Wvlet is told the TPC primary keys, and every run includes reading every result row.
- The Wvlet engine runs all 22 queries. With the GPU, it is faster than DuckDB on every query once the columns are in GPU memory.
- All 22 queries offload joins and aggregations to the GPU; the window parts of q2 and q17, and a cross join in q2, stay on the CPU.
- The scan format (`WVLET_GPU_SCAN_FORMAT`) only changes how columns reach the GPU, so hot runs are the same within noise. With `arrow`, the CPU decodes Parquet and hands the columns to cudf, which fills GPU memory faster for most tables but not for the largest one, lineitem: q1's first run is slower (3.4–3.7 s against 3.1–3.4 s). It also takes CPU time that cudf's reader leaves free, which is why the default stays `parquet`.
- The Sirius row is from 2026-11-30, one round from Python with DuckDB's default settings against 3.53 s for its own DuckDB run, and excludes fetching the rows, so compare it only roughly.
- See [examples/dgx-spark](https://github.com/wvlet/wvlet/tree/main/examples/dgx-spark) for per-query times, SF100 results, and how each optimization changed them.

## Limits

- JVM CLI only, on Linux. The cudf jar is 300–700 MB per CUDA version and CPU, so the CLI downloads it only when you run `wvlet plugin install gpu`.
- Results come back to the host once per GPU subtree, as one batch. Plans whose GPU subtree outputs many rows, or that need CPU-only operators in the middle (window functions, outer joins with residuals, CTE reads), gain little.
- The column cache and the memory pool share device memory. Spilling and multi-GPU execution are not supported.
- Tested on TPC-H only.

## Running it

On Linux with an NVIDIA GPU and its driver, with the JVM `wvlet` (Homebrew or a release package):

```sh
wvlet plugin install gpu          # downloads cudf for this machine into ~/.wvlet/plugins/gpu
wvlet plugin list              # lists it, with the cudf build installed
```

`wvlet plugin install gpu` picks the cudf build from your CPU and the CUDA version that `nvidia-smi` reports. Choose one yourself with `--classifier cuda12`, `cuda13`, `cuda12-arm64`, or `cuda13-arm64`. It checks the download against the SHA-256 that this `wvlet` version pins, as for [JDBC drivers](../usage/install.md#adding-duckdb-or-snowflake).

From then on, `wvlet run` and `wv` offload queries on the Wvlet engine to the GPU. Switch within a script or REPL session:

```wvlet skip
use device cpu   -- the following queries run on the CPU
use device gpu   -- and on the GPU again
```

- `use gpu` and `use cpu` are the short forms. When a profile connector is also named `gpu` or `cpu`, the short form is an error: write `use device gpu` or `use connector gpu`.
- `use device gpu` fails with the reason when the GPU can't run, for example with no CUDA device. A query never fails because of the GPU: when an installed plugin can't run, queries run on the CPU, with one warning.
- Devices switch only on the Wvlet engine: on other engines `use device gpu` is an error, and `use gpu` uses a connector or schema named `gpu`. Reach a schema named `gpu` with `use schema gpu`.
- A connector setting `gpu: false` in a [profile](../usage/connectors.md) starts its sessions on the CPU, and `gpu: true` on the GPU.
- `wvlet server start` uses the GPU only for connectors with `gpu: true`, since it holds GPU memory for as long as it runs.
- `WVLET_GPU=off` keeps the plugin from loading at all for one run. Remove `~/.wvlet/plugins/gpu` to uninstall it. `WVLET_PLUGIN_DIR` moves `~/.wvlet/plugins` (`WVLET_HOME` moves all of `~/.wvlet`), and `WVLET_MAVEN_REPO` downloads cudf from a Maven Central mirror.
- After an upgrade that moves to a newer cudf, queries run on the CPU until you run `wvlet plugin install gpu` again.
- `WVLET_GPU_POOL_FRACTION`, `WVLET_GPU_CACHE_FRACTION`, and `WVLET_GPU_SCAN_FORMAT` set how it uses the GPU's memory and reads files. See [Environment variables](../usage/cli-reference.md#environment-variables) for their defaults.

### From the repository

With JDK 24+ and the repository checked out, the GPU tests run with sbt, and the benchmark is the `engine-bench` command built with cudf on its class path:

```sh
./sbt "engineGpu/testOnly *GpuTPCHTest"     # conformance against DuckDB, printing the GPU subtrees per query
./sbt engineGpu/pack
wvlet-engine-gpu/target/pack/bin/engine-bench tpch --sf 10 --runs 3 --gpu --ab gpu_offload   # GPU on and off in one JVM
```

`--gpu-ab <feature>,...` compares the GPU executor with and without some of its features instead. See [Benchmarking](../development/benchmark.md) for the other options. Set `WVLET_GPU_SCAN_FORMAT=arrow` (or `parquet`) on either command to pin how columns reach the GPU, and compare the `engine_first_ms` column of `target/engine-bench/tpch-gpu-sf10.tsv`, which includes filling the cache.

`CUDF_CLASSIFIER` picks the cudf build (default `cuda13-arm64`; `cuda12` for x86_64 with CUDA 12). The [example README](https://github.com/wvlet/wvlet/tree/main/examples/dgx-spark) lists the memory and scan settings.
