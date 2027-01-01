---
sidebar_position: 6
---

# Benchmarking the Wvlet Engine

The [TPC-H](https://www.tpc.org/tpch/) queries under `spec/tpch` double as a performance workload.
CI runs them only at scale factor 0.01 as correctness specs
(`./sbt "runnerJVM/testOnly *RunnerSpecTPCH"`). The tools below time them at larger scale
factors; they are opt-in and never gate CI, because the numbers are machine-bound and only
meaningful as before/after comparisons on one machine.

For the published results and how to reproduce them, see [Performance](../engines/wvlet-engine-performance.md).

## The `engine-bench` command

The benchmarks are subcommands of `engine-bench`, a program in `wvlet-bench`. Build it once and run it from the root of the repository, where `spec/` holds the queries:

```bash
./sbt bench/pack
wvlet-bench/target/pack/bin/engine-bench --help
wvlet-bench/target/pack/bin/engine-bench tpch --help
```

| Command | What it times |
| --- | --- |
| `tpch`, `tpcds` | `spec/tpch` or `spec/tpcds` on the columnar engine and on DuckDB, over the same Parquet files |
| `window` | The window-function queries on TPC-H data, engine and DuckDB |
| `scan` | Full scans of the TPC-DS fact tables through the engine's Parquet reader |
| `mixed` | Short queries next to a long one, with fair task scheduling on and off |
| `runner` | `spec/tpch` through the runner's query executor on an in-memory DuckDB |

Below, `engine-bench` stands for `wvlet-bench/target/pack/bin/engine-bench`. Every setting is an option with a default and `--help` text. A misspelled option is an error, so a run never falls back to the defaults silently. Without `sbt pack`, `./sbt "bench/runMain wvlet.lang.engine.bench.EngineBenchMain tpch --sf 1"` runs the same command.

## Columnar engine vs DuckDB

`engine-bench tpch` runs the `spec/tpch` queries on the in-process columnar engine (`wvlet-engine`) and on DuckDB, both reading the same Parquet files, and reports the median time of each and their ratio. The data is generated once per scale factor with DuckDB's `tpch` extension into `target/tpch-sf<sf>/<table>.parquet` (never committed) and reused afterwards. `tpcds` does the same for `spec/tpcds` into `target/tpcds-sf<sf>/`.

```bash
# one warm-up plus 3 timed executions per query on each side
engine-bench tpch --sf 1

# a subset of the queries, with a single-threaded DuckDB
engine-bench tpch --sf 1 --queries q1,q6 --duckdb-threads 1
```

### The fair configuration

The published comparison uses one preset, `--preset fair`, with five fresh JVMs:

```bash
engine-bench tpch --sf 10 --preset fair --jvms 5 --heap 24g
engine-bench tpcds --sf 10 --preset fair --jvms 5 --heap 24g
```

`--preset fair` expands to these options, so that the engine knows no more than DuckDB does and both start every run from query text:

| Option | Meaning |
| --- | --- |
| `--keys none` | The engine is told no unique keys; DuckDB reads Parquet views and knows none |
| `--stats footer_only` | The engine plans from the cached Parquet footers alone, as DuckDB's footer cache keeps them |
| `--passes 10` | 10 untimed passes over the whole suite on both engines before the first timed query, so the JIT has compiled the engine's code |
| `--time-compile` | Each engine run compiles its query from the `.wv` text inside the timed region |
| `--contents` | The rows of every engine run are compared with DuckDB's; a mismatch fails the run |
| `--duckdb-defaults=false` | DuckDB caches Parquet footers and doesn't keep insertion order, as the engine doesn't |

An option given on the command line overrides the preset's value, e.g. `--preset fair --passes 3` or `--preset fair --contents=false`. Thread counts stay at both engines' defaults, all cores, and the env file records them.

### Several JVMs and the spread

Each run starts a fresh JVM with the command's class path and JVM flags, plus `--heap 32g` (`-Xmx`) and `--jvm-opt=<flag>` (repeatable). `--jvms N` runs N of them one after another. With one JVM, the reports are written to `--out-dir` (default `target/engine-bench`). With N, each JVM writes to `<out>/jvm1/` … `<out>/jvmN/` and the command merges them into `<out>/`:

- `<suite>-sf<sf>.tsv` holds, per query, the median across JVMs of each number. Row counts and the contents check must agree across JVMs, or the command fails.
- `<suite>-sf<sf>.spread.tsv` holds, per query and for the suite total, the min, first quartile, median, third quartile, and max across JVMs of each JVM's median time, for DuckDB and the engine.
- `.runs.tsv` and `.passes.tsv` hold every JVM's runs, with a `jvm` column first.

`--in-process` runs in the command's own JVM instead, for debugging.

### Reports

The log ends with a Markdown table and the same numbers are written to `<out>/<suite>-sf<sf>.tsv`. The env file `<suite>-sf<sf>.env.txt` records the command line as typed and with its preset expanded, the machine, the JVM and its flags, the engine's settings, and DuckDB's version and settings.

Engine time covers planning and execution of the query and reading every value of the result; with `--time-compile`, also compiling it. DuckDB time covers running the generated SQL over JDBC and reading every value of every row. DuckDB and engine runs alternate, each going first every other run, and the `*_first_ms` columns hold each engine's warm-up run. Every timed run goes to `.runs.tsv` (with the compile time in `compile_ms`), and every untimed pass to `.passes.tsv`, to see when the times level off.
`engine_peak_mb` is the median peak memory a run reserved in its per-query memory context (join builds, aggregation tables, sort, window, and CTE buffers, and result batches); scan and decode buffers are not counted.
The `engine plan (ms)` column is the median time before the first operator runs: model expansion, planning, and the subqueries and statistics reads done while planning, so a small query's fixed cost shows apart from its execution.
Row counts are compared too, and a different count is flagged in the table; the command fails after its reports then, as it does when a query failed or timed out. Equal counts don't mean equal values.
`--contents` compares the rows themselves with DuckDB's: as a multiset, with a relative tolerance of 1e-9 (1e-12 absolute near zero) for floating-point columns, and in order when the query has an outer `ORDER BY`. Rows are written outside the timed regions and compared after the last query. The `contents` column reports the outcome, with ties, unverifiable orders, and empty results kept apart from `match`, and a mismatch fails the benchmark.
At scale factors other than 1, q11's `HAVING` fraction is scaled to 0.0001 / SF as TPC-H defines it, so q11 returns rows at SF10 and above.

### Other options

- `--duckdb-defaults` keeps DuckDB's default settings. `--keys pk` or `--keys none` withholds the declared keys from the engine, and `--cold` drops the engine's cached footers and file statistics before every run (and turns DuckDB's footer cache off), to time queries on files neither engine has seen. `--cold` and `--stats per_run` don't go with `--ab` or `--cluster`.
- `--stats per_run` (with `--keys none`) recomputes the statistics the engine reads from the data (string distinct counts, value samples, key run lengths) in every run.
- `--last q1` runs one query after all the others. `--timeout` bounds the engine runs of one query (default 300 s); the remaining queries are skipped after a timeout.
- `--explain` writes each engine plan, `--duckdb-profile` DuckDB's JSON profile of one extra run, and `--engine-only` skips DuckDB, e.g. to measure the engine's peak RSS alone. Until 2026-12-31, `--passes` still ran DuckDB in the untimed passes, so don't compare peak RSS with runs from before.
- `--data-dir` reads an existing folder of Parquet files, e.g. `spec/tpch/data` with `--sf 0.01`.
- `--ab <optimizations>` compares the engine with all optimizations on and with these off, instead of DuckDB, alternating on and off run by run in the same JVM, and writes `<suite>-sf<sf>-ab.tsv`. Since 2026-12-31, the times of `--ab`, `--gpu-ab`, `--lstore`, `--cluster`, and `upserts` include reading every value of the result, as those of the comparison with DuckDB always did. They don't compare with earlier ones, which left out work that an optimization defers to the reader.
- `--cluster 1,2,4,8` runs each query on the plain engine and on the in-process distributed cluster (`LocalCluster`) with each listed number of workers instead of on DuckDB. Each worker gets its share of the engine's threads, so every variant uses the same threads in total. The variants take turns going first, run by run, and the per-query wall time, CPU, live heap, and exchange counters go to `<suite>-sf<sf>-cluster.tsv`. `--cluster-slots`, `--cluster-tasks`, `--cluster-buckets`, `--cluster-broadcast-rows`, and `--cluster-broadcast-bytes` override the cluster's settings, and `--cluster-only` leaves out the plain engine. The `input_bytes` column is each query's pruned input as the distributed mode selector sizes it. Until 2027-01-01, `median_ms` was the time of the run in the middle of the run order, not the median, so don't compare it with files from before.
- `--gpu` runs the engine with the GPU executor, and `--gpu-ab <features>` compares it with and without some of its features. They need the `engine-bench` that `./sbt engineGpu/pack` builds into `wvlet-engine-gpu/target/pack/bin/`, which has cudf on its class path; see [GPU executor](../engines/wvlet-engine-gpu.md).

## L-Store tables against Parquet files

`--lstore files` loads the suite's tables into an [L-Store](../usage/databases.md) database once (`--lstore-dir`, by default `target/lstore-<suite>-sf<sf>`), and compares each query on them (on) with the same query on the tables' own data files, read as a plain folder of Parquet files (off). `--lstore source` compares with the files the tables were loaded from instead. `--lstore-files <n>` loads each table in about `n` files, of at least 10,000 rows. The layout belongs to the database: another one needs another `--lstore-dir`. Neither side is told unique keys. The log gives the total of every round, and `<suite>-sf<sf>-ab.runs.tsv` has every run. A failed query or a different row count fails the benchmark.

`engine-bench upserts` measures reads of a table whose rows were upserted by key. It upserts a percentage of TPC-H `lineitem`, then runs seven queries on that table and on a copy compacted after the same upserts, and fails when their rows differ:

```bash
engine-bench tpch --sf 10 --lstore files --runs 5
engine-bench upserts --sf 10 --percents 1,10,30 --runs 5
# the last orders' rows in 10 commits, and also with an optimization off
engine-bench upserts --sf 10 --percents 10 --pattern recent --commits 10 --ab lstore_delete_pruning
# on an S3-compatible server
engine-bench upserts --sf 10 --percents 10 --db s3://bench/upserts --s3-endpoint http://localhost:7070
```

## Parquet files against MPC1 files

`engine-bench formats` writes the same rows of TPC-H `lineitem` as Parquet files and as [MPC1](https://wvlet.org/uni/cloud/plazma) files with Uni's writers, and compares their size, write time, and read time. It measures Uni's readers and writers, not queries:

```bash
engine-bench formats
# larger files only, more rounds
engine-bench formats --rows 6000000 --rows-per-file 1000000 --runs 10
# small files with nulls
engine-bench formats --data nulls-30 --rows 100000 --rows-per-file 100,1000,10000
# row group sizes, read on 1 and 8 threads
engine-bench formats --formats parquet-snappy-4mb,parquet-snappy-32mb,parquet-snappy --ops 'read all,range' --threads 1,8
```

- MPC1 compresses with gzip and Parquet with Snappy by default, so `--formats` also has Parquet with gzip and both formats without compression: compare those pairs to see the format's own effect. A Parquet format with `-<n>mb`, such as `parquet-snappy-4mb`, has row groups of `n` MB of encoded data instead of the 128 MB of the files that Wvlet writes.
- MPC1 has no decimal or date type. Both formats store decimals as doubles and dates as 64-bit days.
- `--data` names other rows, all made from `lineitem`: `unsorted` (shuffled), `nulls-<n>` (`n` percent of the values of every column but the key), `wide-<n>` (`n` columns, repeating those of `lineitem`), and `nested` (a row per order, with a list of its part keys and a list of structs of its items). Uni has typed MPC1 readers for flat columns only, so nested ones are read as MessagePack values.
- Before the timed rounds, the files of every format must return the source's values, and every timed read must return the same checksum, or the command fails.
- The range reads select `--select` of the rows (default 0.01) by a range of `l_orderkey`, which the rows are sorted by except in `unsorted` (`nested` has no range reads): reading the columns whole, skipping row groups by their statistics, and with the filter in the Parquet reader. MPC1 has no statistics, so it has only the first.
- Reads take files that are in the OS page cache, or with `--s3-path s3://<bucket>/<folder>` files on S3, which the command uploads there first and deletes at the end. `--s3-endpoint` names another S3 server, and credentials come from the AWS environment. Writes always go to a stream that only counts bytes.
- `--threads` lists the numbers of threads that reads use (default 1). The tasks are the row groups of a Parquet file and the columns of an MPC1 file, which has no smaller parts. `read all 16 columns with a task per column` splits the row groups of Parquet files by column too. The range reads an MPC1 file as one task. Writes use one thread.
- `--ops` times only the operations it names, or those whose names contain one of its words. Without `write from rows`, Parquet files with millions of rows need much less memory. MPC1 files are always written from rows.

The reports are `formats.tsv` (min, quartiles, and max per operation and number of threads, with the CPU time and allocated bytes of the threads that read or write; on S3, those of the HTTP client's own threads are missing), `formats.runs.tsv`, `formats.sizes.tsv` (bytes per column, and the number of row groups), and `formats.env.txt` in `--out-dir`.

## Distributed engine on several hosts

`engine-bench dist` runs the `spec/tpch` queries, or the `spec/tpcds` ones with `--suite tpcds`, on worker processes, on this host or on others over ssh, and on the local engine, and checks that both return the same rows. The data must be at the same path on every host:

```bash
# one local worker process
engine-bench dist --data target/tpch-sf1 --queries q1,q3
# two hosts; @<address> is how the other hosts reach each worker
engine-bench dist --data /data/tpch-sf100 --sf 100 \
  --workers local@10.0.0.1,ssh:host2@10.0.0.2 \
  --disable distributed_mode_selection,distributed_race_local
```

- By default, the command copies its own class path to each ssh host at the same paths with `rsync` and starts the workers on it. `--remote-command` runs another worker command instead.
- `--disable distributed_mode_selection,distributed_race_local` keeps the queries on the cluster. Otherwise, the mode selector can run small queries on the local engine.
- `--slots`, `--tasks`, and `--buckets` set the cluster's task slots per worker, tasks per stage, and hash buckets. `--heap` and `--jvm-opt` set the coordinator's JVM, and `--worker-jvm-opt` sets every worker's JVM, except for workers that `--remote-command` starts.
- Reports go to `target/distributed-bench/`: `tpch.tsv` or `tpcds.tsv` with each query's best local and distributed times, their ratio, row count, `matched`, bucket joins, a digest of the sorted rows, and `run_ms`, every distributed run's time with the warm-up first, plus `progress.tsv` (written as queries finish) and `env.txt`. `--stages` adds `stages.tsv` and `tasks.tsv`, and `--explain` writes each query's stages to `<query>.plan`. The command fails when a query failed or its rows differ from the local engine's; floating-point values may differ by a relative 1e-9.
- The times cover running the query and reading every value of its result. Every worker that the command starts has a 32 GB heap unless `--worker-jvm-opt=-Xmx<size>` says otherwise. Until 2026-12-31, the times also held turning the rows into text and sorting them, and ssh workers had 40 GB, so don't compare numbers from before.
- With `WVLET_CLUSTER_TLS_CERT`, `WVLET_CLUSTER_TLS_KEY`, and `WVLET_CLUSTER_TLS_CA` set, the cluster's processes talk over TLS. The files must be at the same paths on every host, and `env.txt` says `TLS true`.
- `--expected-rows <dir>` compares each query's distributed rows with DuckDB's, which `engine-bench duckdb-rows` wrote to that folder for the same `--suite` and `--sf`, as `--contents` does: floating-point values may differ by a relative 1e-9, and ties in the sort keys may come in another order. The result is in the `contents` column, and a mismatch fails the command. The distributed rows are kept in `rows/`.
- `--data s3://<bucket>/<prefix>` reads `<table>.parquet` files or `<table>/*.parquet` from S3. This process and every worker sign in on their own, from the AWS environment or an instance role; set `AWS_REGION` on each host. `--s3-endpoint` names another S3 server.
- `--skip-local` skips the local engine runs; then compare the `digest` column with another run's. `--before-query <command>` runs a shell command before each query's distributed runs, for example to drop the page caches on every host.

On data that takes DuckDB long, write its rows once and reuse them for every cluster configuration:

```bash
engine-bench duckdb-rows --suite tpcds --data /data/tpcds-sf1000 --rows-dir /data/tpcds-sf1000-rows \
  --memory-limit 90GB --max-temp-size 400GB
engine-bench dist --suite tpcds --data /data/tpcds-sf1000 --skip-local \
  --expected-rows /data/tpcds-sf1000-rows
```

- `wvlet-bench/scripts/gen_tpcds.py` generates TPC-DS as `<table>/` folders in steps, for scale factors that don't fit in DuckDB's `dsdgen`. Its header says how to build the generator it needs.
- `duckdb-rows` skips queries whose rows are already in the folder, so a stopped run continues where it was. It also skips queries that failed before, unless `--retry` is given.
- `duckdb.tsv` in the folder gets a line per query run: the query, its time in milliseconds, its row count (-1 on failure), and the error if DuckDB ran out of memory or passed `--timeout`.

## Runner timing probe

`engine-bench runner` compiles every `spec/tpch/q*.wv` with one compiler and executes it through the regular runner on an in-memory DuckDB:

```bash
# dbgen(sf=1), one warm-up plus 3 timed executions per query
engine-bench runner --sf 1 --runs 3
```

The log shows the DuckDB set-up time (native library load plus `dbgen`), then one line per query with the compile time and the min/median/max execution time, and finally the sum of the medians:

```
DuckDB setup with dbgen(sf=1.0): 1842.3 ms
q1.wv    compile    41.2 ms  exec min    88.7 ms  median    90.1 ms  max    93.4 ms
...
sum of per-query median exec time over 22 queries: 1213.5 ms
```

The `HAVING` fraction of q11 is scaled as for `engine-bench tpch`. Until 2026-12-31 it wasn't, so q11 and the sum compare with earlier runs at SF1 only.

Execution time here includes the JDBC round trip and building the `QueryResult`, so it is what a `wv` user experiences rather than the pure engine time.

## Columnar engine on Scala Native

`spec/tpch/bench/run_native_bench.sh` runs the `spec/tpch` queries (or, with `SUITE=tpcds`, the `spec/tpcds` queries) on the engine inside a Scala Native `wvc` binary, one process per query, and prints each run's wall time, peak RSS, and exit status. A crash or an OutOfMemoryError shows up as a non-zero status followed by the process's error output. The wall time covers the whole process: start-up, compilation, planning, execution, and printing the result.

```bash
# release-fast build; SCALANATIVE_GC=boehm builds the Boehm variant for comparison
SCALANATIVE_MODE=release-fast SCALANATIVE_GC=immix ./sbt wvc/nativeLink
cp target/out/native0.5/scala-*/wvc/wvc target/wvc-immix
# 5 rounds of q1-q22 on the SF1 data that engine-bench tpch or tpcds --sf 1 generates (spec/tpch/data for tiny data)
spec/tpch/bench/run_native_bench.sh target/wvc-immix target/tpch-sf1 5
SUITE=tpcds spec/tpch/bench/run_native_bench.sh target/wvc-immix target/tpcds-sf1 3
```

Results of these commands with Immix on an NVIDIA DGX Spark (Linux aarch64, 20 cores, 121 GiB), commit [`d3ae5a85`](https://github.com/wvlet/wvlet/commit/d3ae5a856), 2026-12-23. Every run succeeded:

| Suite at SF1 | Queries × rounds | Sum of median wall times | Median query | Peak RSS, median query | Peak RSS, largest query |
| --- | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 × 5 | 4.2 s | 0.18 s | 329 MB | 498 MB (q9) |
| TPC-DS | 99 × 3 | 24.7 s | 0.24 s | 316 MB | 926 MB (q23) |

The `wvc` binary of that build is 76.7 MB, or 57.3 MB after `strip` and 15.2 MB after `strip` and `gzip -9`.

Cold start of one process on the same machine, next to the DuckDB 2.0.1 CLI: the median wall time of 31 alternating runs and the peak RSS, with files in the page cache.

| Query | `wvc run` | `duckdb -c` |
| --- | ---: | ---: |
| `select 1 as x` | 68 ms, 83 MB | 40 ms, 42 MB |
| Count the rows of SF1 `lineitem` (6M) by `l_returnflag` | 101 ms, 202 MB | 52 ms, 62 MB |

To compare the garbage collectors, an earlier run used Scala Native 0.5.13 on a Mac (Apple M5 Pro, 18 cores, 48 GB, 5 alternating rounds per GC). All 22 queries completed in all 220 runs. The sum of the per-query median wall times was 6.0 s with Immix and 9.9 s with Boehm. Peak RSS was 981 MB with Immix (median over queries 421 MB) and 583 MB with Boehm (196 MB). Immix's heap grows past the live data, and `GC_MAXIMUM_HEAP_SIZE` bounds it: 768M ran every query at 806 MB peak and about 10% slower, while 512M and 256M ran out of heap on 2 and 15 of 44 runs. The engine's live data grows with the input, so `wvc` ships with no cap. Set `GC_MAXIMUM_HEAP_SIZE` to bound its memory.

## Columnar engine in the browser

The [Playground](https://wvlet.org/wvlet/playground/) runs the engine compiled to JavaScript. `wvlet-ui-playground/scripts/time-to-first-row.mjs` opens it in headless Chrome from a local server and measures the time from navigation to the frame that shows the first result row:

```bash
./sbt playground/fullLinkJS
pnpm run build-playground    # prints the bundle's sizes
node wvlet-ui-playground/scripts/time-to-first-row.mjs 9
```

The JavaScript bundle holds the compiler, the engine, the Parquet and Iceberg readers, and the UI. It is 8.16 MB, or 2.23 MB with `gzip -9`; the page's CSS and HTML add 15 KB.

Median (and range) of 9 runs, each with a new browser profile, on Chrome 159 and an Apple M5 Pro, commit [`d3ae5a85`](https://github.com/wvlet/wvlet/commit/d3ae5a856), 2026-12-23. The second visit has the bundle in the HTTP cache:

| Query | First visit | Second visit |
| --- | ---: | ---: |
| Aggregate `lineitem`, generated in the page at SF0.01 | 581 ms (571–628) | 639 ms (621–711) |
| Aggregate a 0.6 MB Parquet file by its URL | 631 ms (609–774) | 684 ms (655–725) |
| Aggregate an Iceberg table by its URL | 756 ms (690–803) | 810 ms (758–936) |

The server runs on the same machine, so the times leave out the network. The second visit is therefore no faster. On a first visit over a network, add the time to download the 2.26 MB page.

## Manual recipe: `EXPLAIN ANALYZE` on the duckdb CLI

For engine-level numbers, or to compare against hand-written SQL, run the generated SQL directly
on the [duckdb CLI](https://duckdb.org/docs/installation/) against a persisted database.

1. Build the database once (sf=10 takes a few minutes and about 3 GB):

   ```bash
   duckdb target/tpch_sf10.duckdb -c "INSTALL tpch; LOAD tpch; CALL dbgen(sf = 10);"
   ```

2. Dump the SQL that Wvlet generates for each query. Run from `spec/tpch` so that `schema.wv`
   is picked up and every column is typed:

   ```bash
   mkdir -p target/tpch-sql
   (cd spec/tpch && for q in q*.wv; do
      wvlet compile -f "$q" | grep -v '^--' > "../../target/tpch-sql/${q%.wv}.sql"
   done)
   ```

3. Time each query with `spec/tpch/bench/run_bench.sh <db> <sql_dir> [runs] [threads]`. It runs
   `EXPLAIN ANALYZE` per query and prints a TSV with the min and median engine time:

   ```bash
   spec/tpch/bench/run_bench.sh target/tpch_sf10.duckdb target/tpch-sql 3 8
   ```

Point step 3 at a directory of canonical TPC-H SQL to get the baseline for the same database.

## Compiling without a schema

`wvlet compile` from a folder without table declarations cannot type the columns, so member
calls such as `o_comment.like('%x%')` are not inlined by the analyzer. The SQL generator lowers
the keyword-named ones (`like`, `in`, `not_in`, `between`, `extract`) to their operator form, and
`TPCHSchemalessTest` executes all 22 queries compiled this way on DuckDB. Other member calls keep
the plain function-call form, because a schema-qualified call such as `main.left(...)` has the
same shape and is valid SQL.
