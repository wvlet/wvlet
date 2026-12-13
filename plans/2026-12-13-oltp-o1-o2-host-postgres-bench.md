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
