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
- `pg-host-bench.sh` gains the phases `o1` (pgwire) and `o1-inprocess`. Each configuration runs `REPEATS=2` times for 30 s after a 5 s warm-up, at 1, 16, and 64 clients.
