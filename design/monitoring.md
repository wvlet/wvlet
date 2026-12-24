# Monitoring machines and CI

[`scripts/monitor`](../scripts/monitor) records what the test machines run and who waits for them in tables that Wvlet queries. Locks, machines, and CI are known only to these scripts and their configuration. Storage and queries are Wvlet's own, so nothing here is part of the product.

- [`sampler.py`](../scripts/monitor/sampler.py) runs on a machine for as long as its output is read. It prints one JSON line per sample.
- [`collect.py`](../scripts/monitor/collect.py) starts a sampler on each configured machine over ssh and writes the samples to a Wvlet server, each as one transaction.
- [`schema.sql`](../scripts/monitor/schema.sql) declares the tables of an [`oltp` connector](https://wvlet.org/wvlet/docs/connectors/oltp/) named `monitor`. [`queries.wv`](../scripts/monitor/queries.wv) has models over them.

## Run it

Only one process can open the store, so the server owns it and everything else goes through the server. Give the server a profile with these connectors, and start it with `wvlet server --profile monitor -w <folder>`:

```json
[
  { "name": "wvlet", "type": "wvlet", "default": true },
  { "name": "monitor", "type": "oltp", "properties": { "schema": "<repo>/scripts/monitor/schema.sql", "path": "<store folder>" } }
]
```

Then run `scripts/monitor/collect.py config.json`, with a configuration like [`config.example.json`](../scripts/monitor/config.example.json). Ctrl-C stops it and its samplers.

- Keep `schema.sql` out of the server's `-w` folder: the server compiles the `.sql` files there as queries.
- A collector on another host reaches a server that listens on loopback through an ssh tunnel (`ssh -L 9090:localhost:9090 <server>`). It sends `WVLET_TOKEN` when that is set.
- Each sample is a statement in the server's query list and job history, with the source `wvlet-monitor`. Views of people's queries should leave that source out, and `--job-retention` can be short on such a server.

## Tables

Times are epoch milliseconds: `(queued_at / 1000.0).from_unixtime` makes a timestamp. A column is null when its value isn't known.

| Table | Key | Rows |
| --- | --- | --- |
| `sources` | `name` | What is watched. `kind` is `machine`. `last_seen_at` is the last sample, `checked_at` the last attempt, `error` why it failed. `synced_at` is for CI. |
| `host_samples` | `sampled_at`, `host` | The load of a machine every 10 s |
| `tasks` | `id` | Holders and waiters of a machine's lock, and runs of `scripts/remote-test` |
| `containers` | `host`, `container_id` | Docker containers, with the CPU (100 is one core) and memory of the last sample. `ended_at` is null while one runs. |

- `tasks.kind` is `lock` or `remote-test`. A test run that holds the lock is one row, of kind `remote-test`.
- `tasks.state` goes from `waiting` to `running` to `ended`. `mode` is `exclusive` (needs the machine alone) or `shared`. `waits_for` is `the machine` or `a test slot`.
- `tasks.result` is `passed`, `failed`, `canceled`, or `lost` (killed) for a test run. It stays null for other tasks, whose exit code nobody records.
- `tasks.step` and `log_path` are a test run's current step and its log folder on the machine.

Rules for readers:

- **Not reachable is not idle.** A machine's rows describe now only if `sources.reachable` is true and `last_seen_at` is recent. The tasks of an unreachable machine keep their last state. An old `checked_at` means that the collector itself is off.
- Filter `host_samples` by `sampled_at` and `tasks` by `state = '…'`: these read a key range and an index, and other filters read the whole table.

## Rules for changes

- **Never change the columns or indexes of a table that has data.** The store reads rows by column position and doesn't check the schema file against them. Add a table, or export the rows and start a new store folder.
- `flock <file> <command>` gives exact times: it starts when the wait begins, and its child when the wait ends. A script that locks a file it opened itself gets the time of the first sample that saw the state, and so does a task's end. Tasks shorter than the interval can be missed, and so can a process that polls for the lock without blocking.
- Command lines can hold secrets, so the sampler redacts them before they leave the machine. Don't read a process's environment, and don't store text that `redact` didn't see.
- The sampler must cost less than 1% of a core, or it disturbs the benchmarks it watches. The collector prints the CPU time it used at the end.
- The server refuses a request over 64 KB, which limits the tasks per sample (`MAX_TASKS`) and the length of a command.
- `scripts/remote/host.py` writes `status.json` beside each run's logs, and the sampler reads it. Keep the two in step.
- The collector deletes samples and ended tasks older than `keep_days` (default 90).

Gate: `python3 -m unittest discover scripts/monitor/test` (CI runs it for changes in `scripts/`), and `./sbt "runnerJVM/testOnly *MonitorScriptsTest"`, which runs the collector's statements and `queries.wv` on a real store. After changing the statements, rewrite `samples.wv` with `UPDATE=1`.
