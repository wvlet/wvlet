# Monitoring machines and CI

[`scripts/monitor`](../scripts/monitor) records what the test machines and GitHub Actions run, and what waits, in tables that Wvlet queries. Locks, machines, and CI are known only to these scripts and their configuration. Storage and queries are Wvlet's own. The product knows only the tables, which the server reads for its [web UI](#read-it-from-the-server).

- [`sampler.py`](../scripts/monitor/sampler.py) runs on a machine for as long as its output is read. It prints one JSON line per sample, or keeps them in files.
- [`collect.py`](../scripts/monitor/collect.py) starts a sampler on each configured machine over ssh and writes the samples to a Wvlet server, each as one transaction.
- [`server.py`](../scripts/monitor/server.py) keeps a server and the collectors running.
- [`install.py`](../scripts/monitor/install.py) keeps the sampler running on a machine when no collector reads it.
- [`github.py`](../scripts/monitor/github.py) is the part of the collector that records GitHub Actions, with the login of the `gh` command. It only reads.
- [`schema.sql`](../scripts/monitor/schema.sql) declares the tables of an [`oltp` connector](https://wvlet.org/wvlet/docs/connectors/oltp/) named `monitor`. [`queries.wv`](../scripts/monitor/queries.wv) has models over them.

## Run it

The [README of the scripts](../scripts/monitor/README.md) sets it up step by step.

Only one process can open the store, so the server owns it and everything else goes through the server. Give the server a profile with these connectors, and start it with `wvlet server start --profile monitor -w <folder>`:

```json
[
  { "name": "wvlet", "type": "wvlet", "default": true },
  { "name": "monitor", "type": "oltp", "properties": { "schema": "<repo>/scripts/monitor/schema.sql", "path": "<store folder>" } }
]
```

Then run `scripts/monitor/collect.py config.json`, with a configuration like [`config.example.json`](../scripts/monitor/config.example.json). Ctrl-C stops it and its samplers. Machines and CI can have a collector each, on different hosts: leave out `machines` or `github`. CI needs a host where `gh` is logged in, so that no token goes to a test machine.

- A collector on another host reaches a server that listens on loopback through an ssh tunnel (`ssh -L 9090:localhost:9090 <server>`). It sends `WVLET_TOKEN`, or the key in the file that `token_file` of its configuration names.
- Each sample is a statement in the server's query list, with the source `wvlet-monitor`. Views of people's queries should leave that source out. It is in the job history too, about 0.7 GB a day, unless the collector signs in as a user of its own that the server names with `unrecordedUsers`. Otherwise use a short `jobRetention`.

### Without a server

`scripts/monitor/install.py config.json` keeps a sampler running on each machine, so that samples aren't lost while no collector runs. It needs no root: it writes to `folder` (default `wvlet-monitor`) in the home folder and adds one line to the user's crontab, which starts the sampler within a minute after a boot or a crash. `--remove` undoes it and keeps the samples.

- The samples are in `<folder>/samples`, a file per day (UTC, about 15 MB) for 60 days. `error.log` tells why the sampler last ended.
- `collect.py config.json --import` records the samples that the tables don't have. Import before a collector samples the same machine: older samples than the last recorded one are skipped.
- Run `install.py` again to update it. The running sampler ends when its file changes, and cron starts the new one.

### On a server that stays

`scripts/monitor/server.py config.json --package wvlet-cli.tar.gz` installs a package built with `./sbt cli/packArchiveTgz` on the `host` of the configuration, and the CI collector on this Mac. The settings of the server are in `home/.wvlet/server/` of its folder, which each install replaces. Run it again with a newer package to update, with `--scripts` to update only the scripts and settings, and with `--remove` to stop everything and keep the data. Install the samplers first (above). The install refuses a build that doesn't read `home/.wvlet/server/`, since its server would start without keys. It looks for the class `ServerFiles` in the jars of the package, or of the installed build with `--scripts`, before it stops or changes anything.

- **Host:** a folder in the home folder with the server, the data, and the collector of the machines, started by the user's crontab. `java_home` is a JDK 25. `ssh_from_host` is how the host reaches a machine (empty for itself).
- **Loopback only:** nothing listens beyond the host's loopback address. Without the job queue (below) no key is needed, so every program that can reach that address is an admin of the server. Use it only where no one else has an account, and see [remote servers](../website/docs/usage/remote-server.md) otherwise.
- **This Mac:** two launchd agents, `org.xerial.wvlet-monitor-tunnel` and `-ci`, with their files and logs in `~/.local/share/wvlet-monitor`. The tunnel also opens the web UI at `http://localhost:<port>`. GitHub's login never leaves this Mac, so CI isn't recorded while it sleeps, and is filled in afterwards.
- **A machine with `"import": true`** (set for all of them here) first records what its installed sampler kept, each time the collector connects to it.
- **Next to benchmarks:** the server has the lowest priority, 2 threads, and 1 GB of heap. With the job queue, successful statements of the collectors are not recorded (`unrecordedUsers`), and `job_retention` is 30 days. Without it there are no users, every statement is a job, and `job_retention` is a day.
- The schema file is replaced by an update. Tables can be added, never changed.
- **Going back:** an update with `--package` stops the server and copies its data and job history to `backups/<time>` in the folder, and keeps the last two copies. An older server may not read what a newer one wrote, and one from before `home/.wvlet/server/` is refused.
- **State:** `server.jsonc` names `work/.wvlet/projects` and `work/.wvlet/jobs`, so that the backup of `work` has the job history. The default place is in `home/`, which isn't backed up.

#### With the job queue

`"tasks": {"cpus": 20, "memory": "100GB"}` in a machine's configuration lets the server queue commands for it ([jobs](jobs.md)). That is what tasks may use together, so leave out what other programs need. `"benchCores": "5-9,15-19"` beside them sets the machine's [benchmark cores](jobs.md#benchmark-cores) apart for `<machine>-bench`. `"onlyNamed": true` keeps tasks that name no machine away from it. The server then asks for a key, and the host gets one more line in the crontab per machine, which keeps its [runner](../scripts/runner/runner.py) running. All runners run on the host. They reach other machines over ssh as the collector does, and take the first of the machine's `locks`.

| Key | May | Kept in (mode 600) |
| --- | --- | --- |
| `admin` | everything | `keys/` beside the configuration on this Mac |
| `submit` | run commands on the machines, and nothing else | the same folder |
| `collector` | read and write the monitor's tables | the same folder, and `keys/` on the host |
| `runner` | take the machines' tasks, and nothing else | `keys/` on the host only, where it is made |

- The server has only the SHA-256 of each key. To replace one, delete its file and install with `--scripts`. Replace the runner's only while no command runs: a runner that still has the old one can't report the end of its command, which is then `LOST`.
- Commands run as the host's user, so a command on the host itself can read the runner's and the collector's key there. They open only this server, and neither can run a command.
- `access.json` on the host is written again by each update: change it here, not with `grant`.
- The web UI asks for a key once per browser tab: `pbcopy < keys/admin`.
- An update restarts the server while commands go on. A runner first waits for the commands it runs, and its new version starts after that. `--remove` waits for them too.
- `--package` also unpacks the command line on this Mac, in `~/.local/share/wvlet-monitor/cli`, for `WVLET_CLI` of [`remote-test`](testing.md#tests-on-another-machine).

## Tables

Times are epoch milliseconds: `(queued_at / 1000.0).from_unixtime` makes a timestamp. A column is null when its value isn't known.

| Table | Key | Rows |
| --- | --- | --- |
| `sources` | `name` | What is watched. `kind` is `machine` or `ci`. `last_seen_at` is the last sample, `checked_at` the last attempt, `error` why it failed. `synced_at` is the time up to which the list of CI runs is complete. |
| `host_samples` | `sampled_at`, `host` | The load of a machine every 10 s |
| `tasks` | `id` | Holders and waiters of a machine's lock, and runs of `scripts/remote-test` |
| `containers` | `host`, `container_id` | Docker containers, with the CPU (100 is one core) and memory of the last sample. `ended_at` is null while one runs. |
| `ci_runs` | `run_id` | Workflow runs. `state` is as in `tasks`; `conclusion` is GitHub's (`success`, `failure`, …), empty before the end, and `deleted` for a run that GitHub no longer has. |
| `ci_jobs` | `job_id` | The jobs of a run, one row per attempt. `started_at - queued_at` is the wait for a runner. |
| `ci_steps` | `job_id`, `number` | The steps of a job |
| `ci_logs` | `job_id` | Which logs are stored: `requested`, `stored`, or `missing` (GitHub has none) |
| `ci_log_parts` | `job_id`, `part` | The text of a stored log. Join the parts in order. It keeps the color codes of the output (`ESC[31m`), so match words, not whole lines. |
| `task_logs` | `task_id` | Which outputs of tasks are stored, with the states of `ci_logs` |
| `task_log_parts` | `task_id`, `part` | The text of a stored output. It keeps color codes too, but not in a line that had a secret. Read the parts below `parts` of `task_logs`, since a log that was fetched again can have fewer. While it is fetched again, the `fetched_at` of some parts differs from that of `task_logs`: read again. |

- `tasks.kind` is `lock` or `remote-test`. A test run that holds the lock is one row, of kind `remote-test`.
- `tasks.state` goes from `waiting` to `running` to `ended`. `mode` is `exclusive` (needs the machine alone) or `shared`. `waits_for` is `the machine` or `a test slot`.
- `tasks.result` is `passed`, `failed`, `canceled`, or `lost` (killed) for a test run. It stays null for other tasks, whose exit code nobody records.
- `tasks.step` and `log_path` are a test run's current step and its log folder on the machine.

- A run's jobs are complete when `jobs_recorded_at` equals `updated_at`. Skipped runs have no jobs, and the backfill records the newest runs first.
- Insert a `task_logs` row with the state `requested` to have the output of a test run fetched within a few seconds, and set it to `requested` again to follow a run that isn't over. The collector asks for failed runs itself. It keeps the last 512 KB, split evenly among the steps of the run, and redacts secrets on the machine. A plain `flock` task has no recorded output, so its log is `missing`. While the machine can't be reached, the log stays `requested`, and `error` says why.
- Insert a `ci_logs` row with the state `requested` to have a log fetched, within about a minute. The collector asks for the logs of failed jobs itself. It keeps the last 512 KB of a log, and `truncated` says that the start is missing. A log stays `requested` while its job runs, and `error` says why a try failed.

Rules for readers:

- **Not reachable is not idle.** A machine's rows describe now only if `sources.reachable` is true and `last_seen_at` is recent. The tasks of an unreachable machine keep their last state. An old `checked_at` means that the collector itself is off.
- Filter `host_samples` by `sampled_at` and `tasks` by `state = '…'`: these read a key range and an index, and other filters read the whole table.

## Read it from the server

[`MonitorApi`](../wvlet-api/src/main/scala/wvlet/lang/api/v1/monitor/MonitorApi.scala) gives the web UI the machines, CI, and one log at a time. [`MonitorApiImpl`](../wvlet-server/src/main/scala/wvlet/lang/server/monitor/MonitorApiImpl.scala) reads the tables of the profile's `oltp` connector named `monitor` with Wvlet queries.

- **It only reads.** A client that wants a log fetched submits the statement that inserts the `requested` row, as its user, so the grants on the log tables decide.
- **Each call compiles as its caller**, so the grants on each table hold (`read` on `monitor.main.<table>`, and `run_job` as for any statement). A table that is absent or hidden is in the answer's `missing` list: show it as unknown, never as empty.
- **A part newer than its log's row** means that the log is being replaced: the call reads again. Collectors must keep writing the parts first.
- Its queries run in script-runner sessions of their own, not through `QueryService`: a page that polls must not fill the query list, the job history, or a queue. `PeriodicAudit` reports each decision to the audit log once an hour per caller.
- A call covers at most 7 days, 720 points of load per machine, 2,000 ended tasks, 2,000 runs, and 10,000 jobs (newest first, `truncated` tells), and a log at most 1 MB. Text from the tables comes unescaped, so clients must insert it as text.

Gate: `./sbt "server/testOnly *MonitorApiTest *PeriodicAuditTest"`, over HTTP on the tables of `schema.sql`.

## Rules for changes

- **Never change the columns or indexes of a table that has data.** The store reads rows by column position and doesn't check the schema file against them. Add a table, or export the rows and start a new store folder.
- `flock <file> <command>` gives exact times: it starts when the wait begins, and its child when the wait ends. A script that locks a file it opened itself gets the time of the first sample that saw the state, and so does a task's end. Tasks shorter than the interval can be missed, and so can a process that polls for the lock without blocking.
- Command lines can hold secrets, so the sampler redacts them before they leave the machine. Of a process's environment, read only whether `WVLET_TASK_LOCK` is set (`Machine.is_queued`), and store nothing of it. Don't store text that `redact` didn't see.
- The sampler must cost less than 1% of a core, or it disturbs the benchmarks it watches. The collector prints the CPU time it used at the end.
- The server refuses a request over 64 KB, which limits the tasks per sample (`MAX_TASKS`) and the length of a command.
- `scripts/remote/host.py` writes `status.json` beside each run's logs, and the sampler reads it. Keep the two in step. A run that is a task of the [job queue](jobs.md#tasks-on-machines) writes none, or the Machines page would show it twice.
- What the CI collector has done is read from the tables, never kept elsewhere, so that a restart fills the gap since the last run (up to `days`) without duplicates. Mark a run complete (`jobs_recorded_at`) only after its jobs are written.
- GitHub allows 5,000 calls an hour for a login, shared with everything else that uses it. A live run costs a call per cycle, since only the REST API tells when a job was queued. The collector leaves calls to the others:
  - The backfill stops while `reserve` (2,500) calls or fewer are left.
  - Following live runs takes at most half of what is left above `floor` (1,000) until GitHub's reset: cycles get rarer as the calls run out. At `floor` the collector makes no calls until the reset.
  - An answer that didn't change since the last cycle costs nothing (`ETag`), so ask again with `again=True`.
- When GitHub limits calls (429, or 403 for a limit), no call is made until `retry-after` or `x-ratelimit-reset`, or for a minute that doubles each time if neither is given. GitHub may block a login that goes on. This never counts as a failure of a run or a log.
- While it waits for longer than two minutes, the collector sets `reachable` to false, with the reason and the time it goes on in `error`, and keeps `checked_at` recent, or readers would take it for dead.
- The collector deletes samples and ended tasks older than `keep_days` (default 90), and CI rows too.

Gate: `python3 -m unittest discover scripts/monitor/test` (CI runs it for changes in `scripts/`), and `./sbt "runnerJVM/testOnly *MonitorScriptsTest"`, which runs the collector's statements and `queries.wv` on a real store. After changing the statements, rewrite `samples.wv`, `ci.wv`, and `task_logs.wv` with `UPDATE=1`.
