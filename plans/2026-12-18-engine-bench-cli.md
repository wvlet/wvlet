# Run the engine benchmarks as an `engine-bench` command

## Goals

- Anyone reproduces the paper's Wvlet-vs-DuckDB numbers with one documented command, e.g. `engine-bench tpch --sf 10 --preset fair --jvms 5`, with no sbt `testOnly` and no environment variables.
- Every setting is a typed option with a default and `--help` text, and the env file records the exact command line and the options it expanded to.
- Results report the spread across fresh JVMs (min, quartiles, max), not only the median, as fair-benchmarking guidance asks.

## Background

- The harness (`EngineTPCHBench`, ~1.4K lines with `BenchContents`, `ClusterBench`, `LiveHeapProbe`, the keyless Parquet sources) lives in engineJVM test sources and reads ~25 `WVLET_ENGINE_BENCH_*` variables, because sbt forks the test JVM.
- The same object doubles as a helper library: ~135 engine and engineGpu test files use its `queryOf`, `execute`, `tables`, `queryNumber`, `benchUnit`, and `EngineCellBench` (the A/B cell bench/run.py starts from exported engine test jars) uses its timing helpers.
- `BenchContents` compares rows with the value normalization of the test-only `EngineConformance` (`normalizeEngine`, `readJdbc`), which ~80 conformance tests share; the bench and the tests must normalize identically.
- The harness calls `private[engine]` members (`ParquetSource.clearCachedStatistics`, `SpooledResult.drain`).
- wvlet-bench already packs the `cdp-bench` command with Uni's launcher and depends on runner.jvm → engine.jvm, so it can host the harness. Engine tests can't depend on wvlet-bench (sbt forbids the cycle).
- `GpuTPCHBench` adds a cudf accelerator; cudf is a large per-arch native jar, so the CPU pack must not carry it. `GpuRuntime` reads `WVLET_GPU_*` for pool sizes, chunking, and feature switches.

## Design

Lane: Standard — a new user-facing command replaces the documented benchmark workflow.

- **User flow:** `./sbt bench/pack`, then from the repo root `wvlet-bench/target/pack/bin/engine-bench tpch --sf 10 --preset fair --jvms 5`. Data is generated on first use as today. The console prints per-query medians with the spread across JVMs. Outputs land in `target/engine-bench/` as today. `--help` on every subcommand lists the options.
- **Subcommands** of one `engine-bench` program: `tpch`, `tpcds`, `window` (the window suite), `scan` (Parquet scan probe), `mixed` (mixed-workload probe), and `runner` (the old runner `TPCHBench`: QueryExecutor on DuckDB). Every env var of these becomes an option: `--sf`, `--queries`, `--runs`, `--passes`, `--keys`, `--stats`, `--time-compile`, `--contents`, `--duckdb-threads`, `--duckdb-defaults`, `--cold`, `--last`, `--ab`, `--timeout`, `--explain`, `--engine-only`, `--duckdb-profile`, `--cluster*`, plus the `mixed` probe's own options.
- **`--preset fair`** expands to `--keys none --stats footer_only --passes 10 --time-compile --contents` with DuckDB's tuned settings (footer cache on, `preserve_insertion_order=false`, i.e. no `--duckdb-defaults`). Thread counts stay at both engines' defaults (all cores) and are recorded in the env file. The expansion is documented in benchmark.md and printed in the env file.
  - The options a preset sets are optional values, so an explicit option overrides the preset; a flag is turned off as `--contents=false`. `--help` shows the effective defaults.
  - Unknown or misspelled options are an error (Uni's launcher drops them silently today), so `--pases 10` never runs the defaults.
- **Fresh JVMs:** the command is a thin parent that starts each measured run in a child JVM (`--jvms N`, default 1) with the same class path and JVM flags as the pack's launcher (`--sun-misc-unsafe-memory-access=allow --enable-native-access=ALL-UNNAMED` on JDK 25, as `cdp-bench`), plus `--heap 32g` and `--jvm-opt ...` (heap defaults to the JVM's, as today). The env file records the flags. `--in-process` skips the child for debugging.
  - With one JVM, the outputs are exactly today's files: the TSV, `.env.txt`, `.runs.tsv`, `.passes.tsv`.
  - With N JVMs, each child writes its files under `target/engine-bench/jvm<i>/`; the parent writes the top-level `<suite>-sf<sf>.tsv` in today's columns, merged per query: time and memory columns are the median of the JVMs' values; row counts and the contents check must agree across JVMs, or the query is marked mismatched and the run fails. A `.spread.tsv` holds per-query and suite-total min, Q1, median, Q3, max of each engine's per-JVM median.
  - The env file adds the exact command line, the expanded options, and the child JVM flags.
- **Code moves** to wvlet-bench main, in package `wvlet.lang.engine.bench` so `private[engine]` members stay reachable without widening them: the harness, its sources, `BenchContents`, `ClusterBench`, and `EngineCellBench`. bench/run.py exports wvlet-bench's class path instead of engineJVM's test jars.
  - The value normalization moves from `EngineConformance` to the engine's JVM main sources; `EngineConformance` delegates to it, so the bench and the conformance tests stay identical.
  - The engine tests keep a small test object (renamed from `EngineTPCHBench`, e.g. `TPCHTestQueries`) with `queryOf`, `execute`, `tables`, `queryNumber`, `benchUnit`, which engineGpu tests use too.
- **sbt test entry points are removed**, not kept as wrappers: they were ignored without env vars, so CI never ran them. `./sbt "bench/runMain wvlet.lang.enginebench.EngineBenchMain tpch ..."` remains the no-pack route.
- **GPU:** engineGpu gains PackPlugin, so `./sbt engineGpu/pack` builds the same `engine-bench` with cudf on its class path (wvlet-bench joins engineGpu's runtime class path only; its compiled classes and the CLI's `packGpuPlugin` jar stay unchanged, checked in validation).
  - `--gpu` loads the accelerator through the `PlanAcceleratorProvider` SPI. The SPI gains `create(disabledFeatures)` (default: ignore and call `create()`), so `--gpu-ab <features>` replaces `WVLET_GPU_BENCH_AB` without wvlet-bench referencing GPU classes. design/engine.md records it.
  - `GpuRuntime`'s `WVLET_GPU_*` stay: they are runtime tuning that the CLI's GPU plugin reads too, not benchmark configuration. `WVLET_GPU_TEST_HEAP` stays for engineGpu tests (CI sets it); the bench uses `--heap`.
- **Validation:** run origin/main's env-driven harness and the new command on SF1 for a TPC-H and TPC-DS subset with contents comparison on; compare row counts and contents checks, and report both suites' timings in the PR. Unit tests cover option parsing, the preset expansion with overrides, the spread statistics, and one in-process `tpch` run on `spec/tpch/data` (SF 0.01) with `--contents`.
- **Docs:** benchmark.md, wvlet-engine-performance.md, wvlet-engine-gpu.md, design/engine.md, design/distributed.md, design/testing.md (bench/run.py and `EngineCellBench`), ARCHITECTURE.md (wvlet-bench), the dgx-spark README, and run_bench.sh (adds an optional wvlet step, since it runs only DuckDB/Sirius today) move to the new commands.

## Alternatives and Why Not?

- **Keep sbt tests, pass settings in a file or `Test / javaOptions`.** Still needs sbt to reproduce, and reviewers can't run a packed artifact.
- **Keep the harness in engine tests, pack wvlet-bench against engine's test classes.** Ships UniTest and every test class in the pack, and sbt-pack doesn't follow `compile->test` cleanly.
- **Multiple JVMs from bench/run.py instead of the command.** Python plus sbt export would still be needed to reproduce the paper.
- **Bundle cudf into the CPU pack.** Large, arch-specific native jar for everyone.
