# Record what runs and waits on the test machines and in GitHub Actions

## Goals

- Answer in Wvlet: who holds each DGX Spark, who waits and since when, how busy the machine was, and how long CI jobs queue and run.
- Give the later web page small, documented tables to read, and give the goal a baseline to measure against.

## Background

- Two Sparks run tests and benchmarks. They take turns through one lock file (`flock`): benchmarks hold it alone, `scripts/remote-test` runs share it. Nothing records who holds it or how long others waited.
- On 2026-12-23 one command held spark2 alone for 14 minutes at a load of about 2 on 20 cores, with two more waiting. Nobody could see that without logging in.
- The collector must not disturb benchmarks (under 1% of a core), needs no install or credentials on a Spark, and must show an unreachable machine as unreachable, not idle.
- GitHub's API needs a login, which exists on the Mac only.
- Only one process can open an OLTP store, so the server owns the tables and everyone else goes through it.

## Design

Lane: Standard, already approved by the goal's authorization, so this note is an FYI.

- **Flow.** Someone starts `wvlet server` with a connector named `monitor`, then `scripts/monitor/collect` with a file that lists the machines. They query `monitor.tasks` in the web UI or the CLI. Ctrl-C stops collecting; nothing is left on the machines. Rows show when each source was last seen, so stale data is recognizable.
- **No product change.** What knows about locks, Sparks, and CI is Python in `scripts/monitor` plus a table schema. Storage, updates, and queries are Wvlet's own: an OLTP connector, written by Wvlet statements over the server's HTTP API.
- **OLTP tables, not L-Store.** A row changes as its task moves from waiting to running to ended, and a write comes every 10 s. That is a keyed update of a few rows, which L-Store would turn into thousands of small versions a day.
- **One collector per place, one server.** The collector starts a sampler on each machine over ssh (the script goes in through stdin) and posts what it prints. The CI collector runs where `gh` is logged in. Both may run on different machines, since they only need to reach the server, through an ssh tunnel when it listens on loopback.
- **One sample is one transaction**: the machine's load, its tasks, its containers, and the end of tasks that are gone. Writes are keyed, so sending one twice changes nothing.
- **Tables:** `sources` (each machine and CI: reachable, last seen, error), `host_samples`, `containers`, `tasks` (holders and waiters of the lock, and test runs), then `ci_runs`, `ci_jobs`, `ci_steps`, `ci_logs` in the second PR. Times are epoch milliseconds, because OLTP tables have no timestamp type. The columns are in `design/monitoring.md`.
- **Waiting time is exact for `flock <file> <command>`**: the wait begins when `flock` starts and ends when it starts its command. For a script that locks a file it opened, times are those of the first sample that saw them.
- **A missing task has ended; an unreachable machine's tasks have not.** They keep their last state, and `sources` says the machine is unreachable.
- **Columns are settled now.** The OLTP store reads rows by position and can't change a table that has data, so later needs add tables.
- **Limits:** a request holds at most 64 KB, so a sample caps its tasks and commands. Samples and ended tasks are deleted after 90 days. Folders are never read beyond the lock, `/proc`, and the test logs.
- **Logs:** a test run's row has the path of its logs. Their text comes with the runner of the queue lane.
- **Secrets are removed on the machine**, before a command line leaves it.
- `remote-test` writes its state, step, and result to a small file beside its logs, because only its ssh client sees them today.
- Tests cover lock and process parsing on recorded files, redaction, and the real statements on a real store.

## Alternatives and Why Not?

- **Collect inside the server.** It would put ssh and `/proc` parsing in the product for two machines.
- **JSON files read by Wvlet.** Simple to append, but every page refresh would reread a growing history, and updates need deduplication in every query.
- **Prometheus and Grafana.** They chart load well but don't model tasks that wait for a lock, and the goal is to use Wvlet.
- **A push agent installed on each Spark.** Needs an install, which only the user can approve.
