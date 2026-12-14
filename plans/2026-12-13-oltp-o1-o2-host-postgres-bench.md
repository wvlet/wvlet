# OLTP O1-interim and O2 benchmarks against host PostgreSQL 16

## Goals

- Give the VLDB 2027 paper (C7, O1, O2) OLTP numbers against a fair PostgreSQL baseline: PG 16 on the same DGX Spark host, not in Docker, at REPEATABLE READ and SERIALIZABLE.
- Measure O2: mirror lag at several cut intervals, and analytic queries over a mirrored L-Store table vs the OLTP snapshot at the same version (time, plus a check that results are equal).
- Land the harness changes in a PR, with the numbers, commands, host, and settings in the PR description.

## Background

- #3167 ran PostgreSQL in Docker, so its pgwire comparison was rough (point selects ~4× PG, durable updates ~1/3 of PG).
- `OltpBench` (M1) drives YCSB-A and TPC-C NewOrder/Payment through a KV API; its Postgres target is hard-wired to REPEATABLE READ and has no YCSB-B.
- `PgBench` (M7) runs pgbench-style select/update over JDBC, but its OLTP target is an in-process server, so only Postgres crosses a socket. `PgServerMain` exists but can't choose SI vs SSI.
- `MirrorBench` (M3) already measures mirror lag for one cut interval; nothing measures analytics over the mirror.
- spark1 has no PostgreSQL and the memory rules forbid sudo/system installs. Ubuntu's `postgresql-16` 16.16 debs unpack and run from a user folder (`apt-get download` + `dpkg -x`, `LD_LIBRARY_PATH` for libpq); smoke-tested.
- The Wvlet-language O1 is out of scope (session oltp-wvlet-language-integration).

## Design

- Lane: Express — benchmark harness (test sources), one bench option on `PgServerMain`, and a script; no always-gate area, no change in store behaviour. The user also authorized auto-merge for O1/O2 harness PRs.
- `OltpBench`: add `ycsb-b` (95% reads / 5% updates, same zipfian keys and 1 KB values); the Postgres target honours `--iso` (si → REPEATABLE READ, ssi → SERIALIZABLE); retries already count 40001/40P01.
- `PgBench`: add zipfian `ycsb-a`/`ycsb-b` over `pgbench_accounts` (point select vs single-row update, autocommit), an `--iso` option for Postgres, and a `remote` target that connects to an already-running OLTP server (no DDL; loads rows with INSERT).
- `PgServerMain`: `--iso=si|ssi` so the separate-process server can run SSI.
- TPC-C stays on the KV API only; the PG front end needs single-column keys, and composite-key SQL TPC-C is a larger change.
- O2: `MirrorBench` gains a sweep over `--cut-millis`; a new `MirrorAnalyticsBench` loads a `usertable(k, g, v)` mirror, runs updates, cuts, then times a few Wvlet aggregates (count/sum, group by g, top-k) through `WvletEngine` over the L-Store table and the same aggregates over `store.beginAt(V)`, and fails if any result differs. It records the mirror's code version (origin/main commit).
- `wvlet-oltp/scripts/pg-host-bench.sh`: on the Spark, under `flock ~/wvlet-bench.lock`, initdb a user-local PG 16 with every non-default setting written to the log (`shared_buffers`, `synchronous_commit=on`, `max_connections`, ...), runs the matrix (1/16/64 clients × SI/SSI) with the client and both servers as separate JVM/processes from an exported classpath, then stops PG and deletes its data dir.
- Numbers go in the PR description; `design/oltp.md` changes only if a number turns out to be a contract (not expected).

## Alternatives and Why Not?

- PG in Docker again: the request rules it out; it was the reason the old comparison was rough.
- Build PG from source in the home folder: slower and less standard than Ubuntu's own build of the same version.
- SQL TPC-C over pgwire: needs composite primary keys in `PgSchema`; leave to the language-path O1.

## O1: OLTP workloads against PostgreSQL 16, and Wvlet's compile overhead

### Design

- Lane: Express. The changes are bench harness code, one connector property, and plan-cache coverage of `transaction { … }` blocks. The user authorized auto-merge for the O1/O2 PRs.
- **Main comparison: over pgwire only** (paper team, 2026-12-13). `PgServerMain` runs in its own JVM and PostgreSQL 16 runs on the same host. Both use the same JDBC driver and the same SQL. The workloads are YCSB-A, YCSB-B (`pgbench_accounts`, zipfian keys, as in #3190/#3207), and TPC-C NewOrder and Payment, at SI/SSI on the OLTP side and REPEATABLE READ/SERIALIZABLE on PostgreSQL.
  - `PgBench --workload=tpcc` (`PgTpcc`) is new. It uses O1's TPC-C tables with composite keys (`O1Workload.ddl`). Its statements stay in the front end's subset (point selects, inserts, updates by full key; no CASE or RETURNING), so NewOrder reads the district and stock rows and then writes them.
  - Rows are reported per kind (tps, p50/p99), with the abort rate (retries / tries) and a TPC-C consistency check after the run.
- **Compile overhead: a separate, in-process measurement**, never in a table with PostgreSQL. `O1Bench` (runner tests) runs the same transactions written in Wvlet through `WvletScriptRunner`, the CLI/REPL/server path with its plan cache. It compares them with the same reads and writes through the `oltp` connector's keyed-table API, on one durable store in one JVM. `WvletEmbed` has no profile connectors, so it isn't measured.
  - A YCSB read or update is one statement. NewOrder and Payment are each one `transaction { … }` block. NewOrder's order lines are one `append` from inline rows joined with `item where i_id in (…)`.
  - Each client has its own runner, query executor, and engine session, because an engine session runs one block at a time. All clients share one OLTP connector.
  - Tries are reported by plan-cache outcome (`kind/hit`, `kind/miss`), with p50/p99 per statement call. By default the driver writes numbers zero-padded to a fixed width, so each statement kind has one shape. `--fixed-width=false` and `--plan-cache=false` measure the alternatives.
- Product changes that O1 needs:
  - The `oltp` connector takes `isolation` (`ssi` by default, or `si`).
  - The plan cache covers a `transaction { … }` block whose statements each qualify. Before this, such a block compiled on every call and emptied the cache.
- `pg-host-bench.sh` gains the phases `o1` (pgwire) and `o1-inprocess` (no Postgres; it can run on another host). Each configuration runs `REPEATS=2` times for 30 s after a 5 s warm-up, at 1, 16, and 64 clients.

### Results (2026-12-13)

#### 1. Main comparison: OLTP over pgwire against PostgreSQL 16 (same host, same driver, same SQL)

`pg-host-bench.sh build o1` on spark1 (`spark-6193`: DGX Spark, 20 aarch64 cores (Cortex-X925/A725), 121 GB, NVMe ext4, kernel 6.17), 2026-12-13 20:14–23:53 PST.
- **OLTP**: `PgServerMain` in its own JVM (JDK 25.0.5, `-Xmx24g -XX:+UseG1GC`), a durable store on the same NVMe, `--iso=si|ssi`. Commit `fd6c7d33c`; the later rebase onto main brought in only #3212's store-folder lock, which runs once at open.
- **PostgreSQL 16.16** (Ubuntu build, unpacked user-locally; no Docker). Settings that differ from the defaults: `shared_buffers=16GB`, `effective_cache_size=64GB`, `wal_buffers=64MB`, `max_wal_size=32GB`, `checkpoint_timeout=30min`, `max_connections=300`; `synchronous_commit=on`, `fsync=on`. Isolation: REPEATABLE READ for SI rows, SERIALIZABLE for SSI rows.
- **Client**: `PgBench` in a third JVM with PgJDBC 42.7.15 in extended query mode, prepared statements, one connection per client. Each point ran for 30 s after a 5 s warm-up, **twice**. The table shows the mean, with the two runs in parentheses. Each run held `~/wvlet-bench.lock`; other sessions' jobs ran between runs, never during one.
- **YCSB-A/B**: `pgbench_accounts`, 1M rows, zipfian keys (theta 0.99). Point selects and single-row updates in autocommit, as in #3207.
- **TPC-C**: NewOrder and Payment at 45:43, 4 warehouses (`O1Workload`'s tables, composite keys), the same SQL text on both servers. TPC-C rows give per-kind tps and latency. The abort rate is per run (retries / tries). Every TPC-C run passed the consistency check (warehouse YTD = sum of district YTDs).

| workload | iso | clients | PostgreSQL tps | OLTP tps | OLTP / PG | p50 PG / OLTP | p99 PG / OLTP | abort rate PG / OLTP |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| ycsb-a | SI | 1 | 1,064 (1,144, 983) | 894 (900, 888) | **0.84×** | 888 µs / 961 µs | 3056 µs / 3628 µs | 0.0% / 0.0% |
| ycsb-a | SI | 16 | 10,314 (10,285, 10,344) | 9,368 (9,324, 9,412) | **0.91×** | 753 µs / 1213 µs | 8747 µs / 9418 µs | 8.1% / 13.5% |
| ycsb-a | SI | 64 | 13,247 (13,129, 13,365) | 10,062 (10,036, 10,087) | **0.76×** | 737 µs / 1008 µs | 134.5 ms / 175.4 ms | 58.9% / 75.5% |
| ycsb-a | SSI | 1 | 1,078 (1,071, 1,086) | 883 (894, 872) | **0.82×** | 906 µs / 1000 µs | 2918 µs / 3624 µs | 0.0% / 0.0% |
| ycsb-a | SSI | 16 | 10,890 (11,484, 10,297) | 9,936 (10,453, 9,420) | **0.91×** | 962 µs / 924 µs | 8327 µs / 9264 µs | 8.2% / 13.5% |
| ycsb-a | SSI | 64 | 13,636 (13,491, 13,780) | 10,040 (9,950, 10,130) | **0.74×** | 1107 µs / 749 µs | 129.8 ms / 176.0 ms | 57.8% / 75.6% |
| ycsb-b | SI | 1 | 8,666 (8,432, 8,899) | 6,954 (7,022, 6,885) | **0.80×** | 22 µs / 24 µs | 1544 µs / 2045 µs | 0.0% / 0.0% |
| ycsb-b | SI | 16 | 96,250 (94,546, 97,955) | 92,705 (92,476, 92,934) | **0.96×** | 39 µs / 26 µs | 2431 µs / 2725 µs | 0.5% / 0.9% |
| ycsb-b | SI | 64 | 142,625 (142,239, 143,011) | 111,538 (112,476, 110,599) | **0.78×** | 40 µs / 28 µs | 2344 µs / 2988 µs | 12.8% / 23.0% |
| ycsb-b | SSI | 1 | 7,957 (7,829, 8,085) | 6,926 (6,803, 7,048) | **0.87×** | 34 µs / 23 µs | 1575 µs / 2003 µs | 0.0% / 0.0% |
| ycsb-b | SSI | 16 | 76,218 (76,378, 76,057) | 92,704 (92,482, 92,925) | **1.22×** | 50 µs / 27 µs | 2512 µs / 2722 µs | 0.4% / 0.9% |
| ycsb-b | SSI | 64 | 125,725 (124,739, 126,711) | 112,664 (113,035, 112,292) | **0.90×** | 98 µs / 28 µs | 4585 µs / 2967 µs | 3.5% / 22.9% |
| tpcc new-order | SI | 1 | 182 (179, 185) | 143 (145, 141) | **0.79×** | 3254 µs / 3412 µs | 12.0 ms / 21.6 ms | 0.0% / 0.0% |
| tpcc payment | SI | 1 | 170 (167, 174) | 135 (135, 135) | **0.79×** | 1772 µs / 2258 µs | 4014 µs / 5735 µs | 0.0% / 0.0% |
| tpcc new-order | SI | 16 | 1,208 (1,193, 1,224) | 1,354 (1,358, 1,349) | **1.12×** | 5388 µs / 4753 µs | 16.8 ms / 18.6 ms | 47.7% / 57.6% |
| tpcc payment | SI | 16 | 1,150 (1,139, 1,161) | 1,286 (1,284, 1,288) | **1.12×** | 3834 µs / 4568 µs | 39.1 ms / 27.0 ms | 47.7% / 57.6% |
| tpcc new-order | SI | 64 | 1,516 (1,488, 1,545) | 1,372 (1,368, 1,377) | **0.91×** | 4466 µs / 5079 µs | 13.4 ms / 21.2 ms | 87.0% / 92.7% |
| tpcc payment | SI | 64 | 1,442 (1,424, 1,461) | 1,308 (1,308, 1,308) | **0.91×** | 16.9 ms / 28.7 ms | 241.1 ms / 201.4 ms | 87.0% / 92.7% |
| tpcc new-order | SSI | 1 | 180 (182, 178) | 140 (142, 139) | **0.78×** | 3312 µs / 3590 µs | 12.0 ms / 22.7 ms | 0.0% / 0.0% |
| tpcc payment | SSI | 1 | 170 (168, 172) | 134 (139, 130) | **0.79×** | 1777 µs / 2342 µs | 3988 µs / 5759 µs | 0.0% / 0.0% |
| tpcc new-order | SSI | 16 | 1,249 (1,254, 1,244) | 1,130 (1,140, 1,119) | **0.90×** | 5150 µs / 7192 µs | 38.0 ms / 46.9 ms | 67.9% / 66.5% |
| tpcc payment | SSI | 16 | 1,190 (1,198, 1,182) | 1,080 (1,078, 1,081) | **0.91×** | 3193 µs / 2776 µs | 30.6 ms / 14.7 ms | 67.9% / 66.5% |
| tpcc new-order | SSI | 64 | 1,312 (1,307, 1,317) | 1,082 (1,101, 1,063) | **0.82×** | 5200 µs / 31.9 ms | 132.9 ms / 276.8 ms | 91.8% / 89.0% |
| tpcc payment | SSI | 64 | 1,248 (1,245, 1,251) | 1,034 (1,037, 1,031) | **0.83×** | 13.6 ms / 4412 µs | 243.5 ms / 40.4 ms | 91.8% / 89.0% |

Overall TPC-C tps (NewOrder + Payment), OLTP / PostgreSQL: SI 0.79× (1 client), 1.12× (16), 0.91× (64); SSI 0.79×, 0.91×, 0.83×.

#### 2. Wvlet's compile overhead (in-process; not comparable with the table above)

> **In-process.** These numbers run Wvlet statements and the keyed-table API inside one JVM, with no network or wire protocol. Never put them next to PostgreSQL's numbers.

`pg-host-bench.sh build o1-inprocess` on spark2 (`spark-71f5`, the same DGX Spark model), 2026-12-13 21:45–23:25 PST, commit `b8f3cde12`. The Wvlet TPC-C points ran again with the history-id fix (`3dd8b6631`) (see Decisions).
- One durable OLTP store (`oltp` connector, `path`, SI), JVM `-Xmx48g -XX:+UseG1GC`. Each point ran for 30 s after a 5 s warm-up, twice.
- **API**: the connector's keyed-table API (`KeyedTransaction` get/put/commit), with the same reads and writes the Wvlet statements make.
- **Wvlet**: statement text through `WvletScriptRunner` (the CLI/REPL/server path, with the plan cache and `KeyFilters`), one runner and engine session per client. `WvletEmbed` was not measured. A YCSB read is `from o1.usertable where ycsb_key = K select field0`, and an update is `… update field0 = '<1,000 chars>'`. NewOrder and Payment are each one `transaction { … }` block.
- YCSB here uses `usertable(ycsb_key bigint, field0 text)` with 1,000-character values and 1M records. TPC-C uses the same 4 warehouses as above.

| workload | clients | API commits/s | Wvlet commits/s | Wvlet / API | abort rate API / Wvlet |
|---|---:|---:|---:|---:|---:|
| ycsb-a | 1 | 1,298 (1,308, 1,287) | 862 (850, 873) | 0.66× | 0.0% / 0.0% |
| ycsb-a | 16 | 9,218 (9,205, 9,232) | 9,248 (9,229, 9,266) | 1.00× | 13.4% / 12.8% |
| ycsb-a | 64 | 10,350 (10,599, 10,102) | 8,712 (8,715, 8,709) | 0.84× | 74.7% / 72.1% |
| ycsb-b | 1 | 11,862 (11,712, 12,011) | 5,488 (5,489, 5,486) | 0.46× | 0.0% / 0.0% |
| ycsb-b | 16 | 90,974 (92,258, 89,691) | 60,215 (60,165, 60,265) | 0.66× | 1.6% / 0.5% |
| ycsb-b | 64 | 91,198 (89,737, 92,658) | 71,800 (72,540, 71,061) | 0.79× | 23.5% / 15.1% |
| tpcc | 1 | 561 (560, 562) | 214 (220, 208) | 0.38× | 0.0% / 0.0% |
| tpcc | 16 | 2,296 (2,302, 2,291) | 1,740 (1,752, 1,727) | 0.76× | 66.2% / 49.7% |
| tpcc | 64 | 1,903 (1,882, 1,924) | 1,210 (1,226, 1,194) | 0.64× | 93.0% / 88.0% |

Per-statement latency (one `runStatement` call, or one API transaction), p50 / p99, first run (second run in parentheses). Every Wvlet try in these runs was a plan-cache **hit**, except where a miss is listed:

| workload | clients | API | Wvlet (cache hit) |
|---|---:|---|---|
| YCSB read | 1 | 12 / 76 µs (13 / 77) | 264 µs / 1.0 ms (242 µs / 836 µs) |
| YCSB read (YCSB-B) | 16 | 4 / 28 µs | 80 / 395 µs (80 / 391) |
| YCSB update | 1 | 1.37 / 3.31 ms (1.40 / 3.15) | 1.90 / 4.04 ms (1.89 / 3.80) |
| YCSB update (YCSB-A) | 16 | 2.60 / 4.91 ms | 2.44 / 4.49 ms |
| TPC-C NewOrder | 1 | 1.76 / 3.83 ms | 5.81 / 13.2 ms (6.08 / 12.5) |
| TPC-C Payment | 1 | 1.48 / 3.40 ms | 2.74 / 4.99 ms (2.97 / 5.15) |
| TPC-C NewOrder | 64 | 4.0 / 7.3 ms | hit 11.2 / 67.8 ms; miss (260 of 30k tries) 164 / 373 ms |

Plan-cache hits against misses at 1 client (SI, both runs agree within 3%):

| statement | cache hit (default) | every statement compiled (`--plan-cache=false`) | natural-width literals (`--fixed-width=false`) |
|---|---:|---:|---:|
| YCSB-A commits/s | 862 | 637 | 886 (3 misses: keys are almost all 6 digits) |
| YCSB read p50 / p99 | 253 / 920 µs | 477 / 1,478 µs (miss) | 235 µs hit |
| YCSB update p50 / p99 | 1.90 / 3.92 ms | 2.43 / 4.73 ms (miss) | 1.86 ms hit |
| TPC-C commits/s | 214 | 104 | 82 |
| NewOrder p50 / p99 | 5.9 / 12.8 ms | 13.7 / 33.9 ms (miss) | hit 6.1 ms; miss 23.0 / 61.3 ms, 76–78% of tries |
| Payment p50 / p99 | 2.9 / 5.1 ms | 4.5 / 7.1 ms (miss) | 3.1 ms hit |

What the in-process numbers show:
- **Read-heavy work pays the most for the language path.** A cached point read costs ~240–260 µs against 12 µs through the API at 1 client, which makes YCSB-B 0.46× the API's throughput. Most of that is staging the OLTP table on the engine session and running an engine query, as #3206 found. Parsing and typing are already gone on a hit.
- **Write-heavy work is bound by the durable commit.** The update adds ~0.5 ms to a 1.4 ms commit at 1 client. At 16 clients, Wvlet matches the API on YCSB-A (1.00×), because group commit dominates.
- **TPC-C blocks cost 2–3× the API at 1 client** (NewOrder 5.8 ms against 1.8 ms). A NewOrder block runs 9–19 engine statements. At 16 and 64 clients the gap narrows (0.76×, 0.64×), and Wvlet aborts less because it is slower.
- **The plan cache halves TPC-C's latency** (2.1× commits/s) and adds 35% to YCSB-A at 1 client.
- **Literal width matters.** With numbers written at their natural width, NewOrder blocks rarely repeat a shape. A miss then pays the compile plus the cache's probe compile (23 ms against 13.7 ms with the cache off), so TPC-C runs below the no-cache rate.

#### Note for the paper: which comparisons are fair

- **Fair: table 1 (pgwire).** Both systems run on one host with one client JVM, one JDBC driver, and identical SQL. Both commits are durable (`fsync`/`synchronous_commit=on` against the OLTP log's fdatasync per commit group), and the isolation levels match (PostgreSQL's REPEATABLE READ is snapshot isolation, and SERIALIZABLE is SSI). Report it as "the OLTP engine behind a PostgreSQL wire front end reaches 0.76–0.96× PostgreSQL 16’s throughput on YCSB under SI (0.74–1.22× under SSI) and 0.79–1.12× on TPC-C NewOrder/Payment".
- **Caveats to state with table 1:**
  - TPC-C is a lite variant (customers by id, no rollbacks, home-warehouse supply, distinct items, 4 warehouses, no think time). Report tps, not tpmC.
  - At 64 clients on 4 warehouses, both systems abort most tries. Aborts come from different mechanisms: PostgreSQL detects a write-write conflict when an update finds a concurrently changed row (first updater wins, after blocking), and the OLTP store validates at commit. So abort rates are comparable only as "retries per committed transaction", not as a measure of the same event.
  - The OLTP server is one JVM with a thread per connection; PostgreSQL runs a process per connection.
  - The YCSB rows use `pgbench_accounts` (integer updates), not 1 KB YCSB values.
- **Not comparable with PostgreSQL: table 2.** It shows what writing the transactions in Wvlet costs over calling the same store's API in the same process. Report it as the language-path overhead: ~240 µs per cached point read; 0.46–1.00× of the API's throughput on YCSB; 0.38–0.76× on TPC-C blocks; and 2.1× from the plan cache on TPC-C.
- **Not measured:** Wvlet statements over a network, and `WvletEmbed`. A cross-process Wvlet-vs-PostgreSQL number would need the server path and is future work.
