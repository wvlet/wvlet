# Running Wvlet

## Installing

- `wvlet` is the single command of every distribution, with the same options everywhere.
- `brew install wvlet/wvlet/wvlet` (recommended; Homebrew sets up the Java runtime) or a release
  package: `wvlet` and `wv`, its interactive shell, with `run`, `build` (parallel, with run
  records), `flow`, `catalog`, `store`, `server`, `plugin`, and the JDBC connectors. DuckDB
  (`-t duckdb`), Snowflake, and Hive download their JDBC driver on first use; `wvlet plugin install duckdb` (or
  `snowflake`, `hive`)
  installs it ahead of time, and `WVLET_NO_DRIVER_INSTALL=1` turns the download off.
- GPU (JVM CLI, Linux with an NVIDIA GPU): `wvlet plugin install gpu` downloads cudf for the machine
  (`--classifier cuda12|cuda13|cuda12-arm64|cuda13-arm64` to pick one); then `run` and `wv`
  offload wvlet-engine joins and aggregations. `use device cpu` / `use device gpu` (short: `use cpu` / `use gpu`) switch the following queries,
  a connector's `gpu: false|true` sets the default (`wvlet server start` needs `gpu: true`), and
  `WVLET_GPU=off` skips the plugin.
- `npm install -g @wvlet/cli` (Node.js 22+): `wvlet --version`, `compile`, `convert`, `run`, `repl`,
  `build`, `skill`, `model extract`, with no JDK and no bundled DuckDB (`-t duckdb` there needs a
  system libduckdb, e.g. `brew install duckdb`, or `WVLET_LIBDUCKDB`). Its `build` runs one model at a time, doesn't enforce `timeout`, and records no runs.
  It also has `flow run`, `list`, `show`, and `session list|show`, `store`, `workspace`, and the
  commands of `server` for a running one. `server start|worker`, `plugin`, `flow scheduler|backfill`, `flow session cancel|resume|clean`, and
  `catalog` there exit with a message naming the JVM CLI.

## Commands

| Command | Purpose |
|---------|---------|
| `wvlet compile`, `wvlet compile -w <folder>` | Check every `.wv` file of the folder and below: syntax, types, and columns. Lists all errors and exits 1 on any. Connects to no database: tables that no file defines are listed as not checked (`wvlet catalog import` declares them) |
| `wvlet compile "<query>"`, `wvlet compile -f q.wv` | Print the SQL; checks syntax and types |
| `wvlet compile -f q.wv --target trino` | SQL for another engine (`duckdb`, `trino`, `snowflake`, `hive`) |
| `wvlet compile -f q.wv --strict` | Fail on typing errors too, and on columns the input is known not to have |
| `wvlet run "<query>"`, `wvlet run -f q.wv` | Execute and print the result; a failed `test` exits 1 |
| `wvlet run --inline "from m"` | Run every model from its definition; by default `run` and the REPL read the tables of `wvlet build` |
| `wvlet run --timeout 30s "<query>"` | Stop a run that takes longer (`500ms`, `5m`, `1h`) with `OPERATION_TIMED_OUT` and exit 1. `wv --timeout 30s` applies it to each query |
| `wvlet run -f q.wv --format csv` | Print every row of the last result as CSV. The default box shows 40 rows, and `10,000+ rows` means the total was not counted |
| `wvlet convert "<sql>"`, `wvlet convert -t trino -f q.sql` | Convert SQL to Wvlet; `-t` is the engine the SQL is written for |
| `wvlet model extract <files or folders> [-o <folder>] [--verify] [-p profile]` | Propose shared models for the scans, joins, and aggregations that several `.wv`/`.sql` queries repeat, with each query rewritten to read one; `--verify` compares each query's rows with its rewrite's (DuckDB or Trino profile) |
| `wvlet init <folder>` | Create a small project in a new or empty folder: `wvlet.json`, a CSV file, two models with keys, a data test, and a README. `wvlet build` builds it with no profile |
| `wvlet build [-s sel] [--dry-run [--sql] [--rows]] [--full-refresh] [--skip-tests] [--var name=value]` | Build materialized models in dependency order and run their data tests on the built rows; `--dry-run` shows what an edit changes instead, and `--rows` with it also compares rows (runs the queries); `--full-refresh` rebuilds `incremental` models instead of skipping them or applying only changed rows |
| `wvlet catalog import` | Generate `table` declarations from a live database |
| `wvlet store compact <database path>` | Compact an L-Store database's file statistics into a root and print it (same as `call compact_catalog()`) |
| `wvlet store rewrite-files <database path> [table]` | Merge an L-Store table's small data files (every table without one) and print files and bytes before and after (same as `call rewrite_files()`) |
| `wvlet store export-iceberg <database path> <table> [--at <version>]` | Write a read-only Iceberg view of an L-Store table under `iceberg/<table>/` (`iceberg/<schema>.<table>/` outside schema `main`) for DuckDB, Trino, Spark, or Snowflake (same as `call export_iceberg()`) |
| `wvlet workspace (ls\|get\|put\|rm\|log\|diff\|repack) <database path> <workspace> ...` | Files of an L-Store workspace: `put <local file, folder, or glob> [--to path] [-m msg]`, `ls [glob] [--at v]` and `log` (JSON lines), `get <path> [-o file] [--at v]` (bytes), `rm <paths...> [-m msg]`, `diff --from <v> [--to <v>]` (net path changes), `repack` (move the live files of mostly dead pack objects into new packs, as `call repack()`) |
| `wvlet workspace merge <database path> <branch> [--into b] [-m msg]` | Merge a branch's workspace files into `main` (or `b`) as one commit; on conflicts it fails with MERGE_CONFLICT and stays staged: `merge-conflicts <database path>` (JSON lines), `merge-resolve <database path> <workspace> <path> --ours\|--theirs\|--base\|--file f` (the last one commits), `merge-abort <database path> [id]`; `--resolver <command>` (on `merge`, or `merge-resolve <database path> --resolver <command>`) settles conflicts with a command, JSON lines in and out |
| `wvlet workspace revert <database path> <version>[.<tx>] [--into b]`, `wvlet workspace cherry-pick <database path> <version>[.<tx>] --from b [--into b]` | Undo a changeset of `main` (or `b`), or apply one of branch `--from`, as one commit; conflicts stage and settle as a merge's |
| `wvlet workspace rebase <database path> <branch> [--onto b] [--as new]` | Replay a branch's changesets onto `main` (or `b`) as branch `new`, or re-create the branch; after a conflict, `merge-resolve --into new`, then run it again |
| `wvlet workspace sync <database path> <workspace> --remote <git url> [--branch main] [--allow-unrelated] [--every 5m] [--follow] [--via git\|api] [--api-url url] [--lfs-threshold 50MB] [--lfs-url url]` | One round with a git branch, through `git` (JVM and native CLIs; the default when installed) or GitHub's Git Database API (`--via api`, token from `GITHUB_TOKEN`, paced to about 80 writes a minute; `--every` repeats rounds, `--follow` also runs one as soon as the workspace changes): import new first-parent commits to branch `github_<branch>` and merge them into `main`, export `main`'s new changesets as commits (`Wvlet-Changeset` trailer), push only if the branch didn't move; bookkeeping in table `<workspace>$git`; files over `--lfs-threshold` that `.gitattributes` tracks with `filter=lfs` export as Git LFS pointers (others are skipped), and imported pointers become their files |
| `git clone 'wvlet::<database path>#<workspace>'`, `git fetch`, `git push origin <branch>` | Work on a workspace (database: an absolute path or a URI) with git through `git-remote-wvlet` (next to the JVM `wvlet`): one git branch per L-Store branch, the same commit ids as `sync`; each pushed commit becomes a changeset (`Git-Commit` trailer); a branch that moved since the fetch rejects the push (`fetch first`), and merge commits, names outside `[a-z_][a-z0-9_]*`, and pushes to a merges-only `main` are refused; LFS pointers as with `sync`, configured by git config `lfs.url` (or `remote.<name>.lfsurl`) and `wvlet.lfsThreshold` (`git clone -c lfs.url=<url> -c wvlet.lfsThreshold=50MB ...`) |
| `wvlet workspace clone <database path> <workspace> [folder] [--branch b] [--lazy]` | Copy a workspace branch into a local folder (`--lazy`: files of 256 KB or more stay out until `fetch [glob...]`); inside it, `status`, `diff`, `commit -m <msg>` (one commit on the branch; fails with COMMIT_CONFLICT when another writer changed the same files, so `pull` first), `pull` (line merges, git-style conflict markers), `resolve <path> [--theirs]`, `checkout <branch>`, `branch <name>` (start a branch at the folder's version and switch to it, keeping edits), `merge <branch>` (into the folder's branch, then pull), `log [path]` (outside a folder: `log <db path> <workspace> --path p`), `blame [glob]` (outside a folder: `blame <db path> <workspace> [glob]`); `--dir` names the folder; `.wvletignore` uses `.gitignore` syntax |
| `wvlet workspace mount <database path> <workspace> <folder> [--fork b\|--branch b\|--at v\|--snapshot s] [--read-only] [--lazy] [--checkpoint 30s\|manual] [--resolver cmd]` | Mount a working copy that commits its edits as checkpoints after a quiet time, until `unmount [--dir]`; `checkpoint [-m msg] [--dir]` commits now; a checkpoint that conflicts parks the folder's versions on branch `<branch>_conflict_<n>` instead of merging (`status` shows them; `resolve` or merge that branch); `--fork` creates and follows a new branch; `--at`/`--snapshot` mount read-only; JVM and native CLIs only |
| `wvlet store changes <database path> <table> --from <v> [--to <v>]` | Print an L-Store table's row changes after version `v` as JSON lines: the row's columns plus `_change`, `_version`, `_tx_ordinal`, `_tx_id`, `_author`, `_time` (same rows as `from changes(t, from: v)`); `--subscription s [--follow]` instead reads after subscription `s` (on this table only), then advances it, and `--follow` keeps polling the log tail; `--format debezium` writes Debezium envelopes (`before`, `after`, `op` c/d/u, `source`, `ts_ms`); `--sink https://…` POSTs each transaction as NDJSON instead (advances only after a 2xx), `--sink kafka://host:9092/topic` (JVM CLI) sends one record per line keyed by table, Debezium by default |
| `wvlet store check <database path>` | Check an L-Store database's log, data files, partition sets, and roots; fails on an issue (same as `call check()`) |
| `wvlet store expire <database path>` | Delete the files of L-Store versions past the retention window and print what was deleted (same as `call expire()`) |
| `wvlet store remove-orphans <database path>` | Delete L-Store garbage older than 3 days: files no version names, stale staged changes, dropped branches (same as `call remove_orphans()`) |
| `wvlet store <command> s3://… --aws-profile <name>` | Run an `store` command on an `s3://` database with an AWS profile, as `with profile:` does in a query |
| `wvlet flow run <flow> [--run-store file\|sqlite\|postgres\|lstore]` | Run a `flow` pipeline. The npm and Native CLIs run one stage at a time, and only on the wvlet engine, DuckDB, and Trino; activities, `sh` stages, and `--run-store` other than `file` need the JVM CLI, as do `flow scheduler`, `flow backfill`, and `flow session cancel\|resume\|clean`. `lstore` keeps run records in the object-store prefix `WVLET_FLOW_STORE_URL` names, shared by every machine |
| `wvlet server deploy [-m note] [--no-activate]` | Upload the project (`wvlet.json` with a `name`, plus `.wv`/`.sql` outside `spec/`, `target/`, hidden folders, `node_modules`, nested projects) to a wvlet server as the next revision and activate it; records `--commit` (default `GITHUB_SHA` / `git rev-parse HEAD`) and `--deployer` |
| `wvlet server project list`, `wvlet server project revisions`, `wvlet server project rollback <n>` | List deployed projects and revisions (`*` = active); make revision `n` active (the server's schedules switch to it); `--project <name>` defaults to `wvlet.json`'s |
| `wvlet server login --server <url>`, `wvlet server whoami`, `wvlet server logout` | Sign in to a server with its identity provider (device code shown; tokens saved under `~/.wvlet/credentials/` and refreshed), show who the server sees, forget the sign-in; `run -t wvlet` and the commands that talk to a server use the saved sign-in when they send no other token (see below the table) |
| `wvlet server token create <name> [--days n] [--service account]`, `wvlet server token list`, `wvlet server token revoke <id>` | API tokens of a server that expire: `create` prints the token once, on stdout. Needs a sign-in or an API key, as a token can't make tokens; `--service` is for org admins |
| `wvlet server usage [--from <day>] [--to <day>]` | What queries read on a server by day (UTC) and user, tab-separated: yours, or the org's for its admin. `?` is a number that no engine reported, `+` a sum that leaves some queries out |
| `wvlet server project run <flow>` | Start a run of a flow (name or `"F(x = 'a')"`) of the project's active revision on the server; prints the run id. The server also runs `schedule:` flows of active revisions; each run records project and revision |
| `wvlet server job list [-q queue] [--state failed] [--label key=value] [--limit n]`, `wvlet server job show <id>`, `wvlet server job cancel <id>`, `wvlet server job retry <id>` | The queries, statements, and flow runs of a server: list, show with error, cancel, or rerun a failed or canceled one as a new job of yours (a flow run resumes) |
| `wvlet server job submit [-m machine] [--cpus n] [--memory 8GB] [--time-limit 30m] [--exclusive] [-C folder] [--name text] [--label key=value]... [-f] '<command>'`, `wvlet server job logs [-f] <id>`, `wvlet server job machines` | Run a shell command on a machine of a server with a `machines.jsonc`, read its output, or list the machines. With `-f`, follow it and fail if it fails. `-m <machine>-bench` is the machine's benchmark cores, beside other commands: only for an A/B of at least 5 alternating rounds in one command that looks for 5% or more; else `--exclusive`. Always give `--name` and labels such as `--label pr=<org>/<repo>#123` (a link in the web UI): people see them instead of the command. Don't put secrets in any of them |
| `wvlet server queue list`, `wvlet server queue show <queue>`, `wvlet server queue set <queue> --max-running <n>`, `wvlet server queue reset <queue>` | The server's queues: running and waiting jobs against their limits and why they wait; server admins can change limits at run time (`/` is the whole server). `wvlet run -t wvlet -q <queue>` or `--client-tag <tag>` picks one, as the server's rules allow |
| `wvlet flow session list`, `wvlet flow session show <run_id>` | List recorded flow runs; show each stage's state, attempts, duration, and row count. A missing value was not recorded: it is unknown, not 0 |
| `wvlet server worker --coordinator http://<host>:<port> [--slots n] [--advertise host] [--spool-dir d]` | JVM CLI: join a distributed engine cluster as a worker process; token in `WVLET_CLUSTER_TOKEN`, the file `WVLET_CLUSTER_TOKEN_FILE` names, or on stdin with `--token-from-stdin` (exits when stdin closes); `WVLET_CLUSTER_TLS_CERT`, `_KEY`, and `_CA` on every host turn on TLS (`https` coordinator URL); Ctrl-C or SIGTERM lets it finish its tasks first (`--drain-seconds`, 300); the coordinator is `wvlet server start --cluster-port <port>` (settings `clusterHost`, `clusterMode`) with the same token and version (add `--cluster-workers 0-4` to have the server start and stop workers on its own machine as queries need them; settings `clusterWorkerIdle`, `clusterWorkerMemory`; or as containers on AWS ECS with a `workers.jsonc`), and queries go to that server (`use device cluster`, `local`, or `auto` overrides the mode for the session, and a queue's `target` in the queues file wins over both); workers read files and Iceberg tables at a path every host has, and L-Store tables there or on an object store, and Parquet files and Iceberg tables on S3 and https (with their own credentials); remote CSV and JSON, and flow runs outside a queue with `"target": "cluster"` stay on the server |
| `wvlet skill [file]`, `wvlet skill files` | Print this skill (or a reference) as shipped with the installed version |
| `wvlet skill install [--agent claude,codex,pi] [--global]` | Install or update this skill for coding agents; `list` and `remove --yes` manage it |
| `wv`, `wv -c "<query>"` | Interactive shell (`wvlet repl` is the same), or run one query and exit (status 1 when it fails); `! <command>` in the shell runs a shell command |
| `wvlet server start [--open] [--port n] [-w dir] [-p profile] [--max-running-queries n] [--max-query-memory 2GB] [--memory-pool-size 8GB] [--allow-remote s3://bucket/dir/] [--duckdb-external-access] [--host addr] [--allowed-host name]` | Start the server and its web UI (JVM CLI on JDK 25+; `--open` opens a browser); all other settings are in files with fixed names in `~/.wvlet/server/` (or `$WVLET_HOME/server/`; never the work folder): `server.jsonc` (each option as a camelCase key, and more, such as `allowWebhooks`, the only URLs that flows on the server may post to), `api-keys.json`, `access.json`, `queues.jsonc`, `machines.jsonc`, `workers.jsonc`; with that folder the server needs users or `WVLET_SERVER_TOKEN`, or `"authentication": "none"` in `server.jsonc`; `FrontendApi` `listQueries` / `getQueryDetail` / `getClusterInfo` report queries, plans, cluster stages and workers, memory, and load; `GET /metrics` (OpenMetrics, with the bearer token if the server needs one), `/health`, and `/ready` serve monitoring systems; behind a proxy, `--allowed-host wvlet.example.com` avoids `403 Host not allowed`; past the queue limit, submissions fail with `RESOURCE_EXHAUSTED`; `queues.jsonc` splits the slots over nested queues (`maxRunning`, `maxQueued`, `weight`, `priority`, `target` (`local`, `cluster`, or `auto`: where its jobs run), `queues`; `${user}`/`${org}` make one per user or org) and `selectors` (`user`, `group`, `org`, `kind`, `clientTag`, `source` → `queue`; first match wins, else `default`), and `QueueApi` `listQueues` / `getQueue` report them; a wvlet-engine query over `--max-query-memory` fails with `RESOURCE_EXHAUSTED`, and queued queries wait while engine queries hold more than `--memory-pool-size` (default 70% of the heap); staying over it for `lowMemoryKillerDelay` (default `5s`, or `off`) fails the largest of several running engine queries (also when queries hold over 70% of a cluster worker's heap that long); `clusterMaxQueryMemory` limits what a query holds on all cluster workers together (default none); `clusterExchange` (a private `s3://` folder) lets cluster queries expected to run 1 hour or longer go on after a worker is lost or the server restarts; queries read remote files (https, s3) only under an `--allow-remote` prefix (repeatable, default none); DuckDB connectors open no files, local or remote, unless `--duckdb-external-access`; `access.json` holds the grants that queries are checked against (hidden objects are not found, others fail with `PERMISSION_DENIED`; the token in `WVLET_SERVER_TOKEN` is an admin; `api-keys.json` (SHA-256 hashed per-user keys) and `oidcIssuer` (IdP JWTs; claims via `oidcUserClaim`/`oidcGroupsClaim`/`oidcOrgClaim`) identify users and need `access.json`; `--host` beyond loopback needs one of them; users see only their own queries and sessions, org admins (`orgAdmins` in the policy) their org's); queries and statements are recorded as jobs under `jobsDir`, and deployed projects are under `projectsDir` (default: `jobs` and `projects` in `~/.wvlet/server-state/<work folder's name>-<hash>/`, never in the work folder; the server logs both at its start), kept for `jobRetention` (default `90d`; of those in the list `unrecordedUsers`, only what failed or was canceled is kept), or in a log on an object store with `"jobLog": "s3://bucket/folder"` (one server at a time; a private bucket), or with `"stateStore": "s3://bucket/folder"` together with the projects, API tokens, granted privileges, and audit log, so that a server on another host goes on with them, read with `JobApi` `getJob` / `listJobs` / `getJobStages` (cluster stages), and mirrored into the L-Store database `<jobsDir>/wvlet_server` (tables `jobs`, `job_events`, `job_stages`); a restart marks unfinished ones `FAILED` (`SERVER_RESTARTED`) |

The Homebrew `wvlet` runs `run`, `build`, and `init` on a bundled native binary when the project allows it, with the same results; `WVLET_NATIVE=debug` prints the choice, and `WVLET_NATIVE=off` always uses the JVM.

`run`, `repl`, and `build` take `--allow-udf-dir <dir>` (repeatable) to run script functions (`def f(x: string): long = native 'udf/f.py'`) found there, `--udf-env <NAME>` to pass an environment variable to them, and `--udf-launcher "<command>"` to run them under a sandbox command.

`compile`, `run`, and `repl` share `-p, --profile <name>`, `-t <engine>`,
`-w <folder>` (working folder), `--catalog`, and `--schema`; `-l debug` gives debug logs. On a
wvlet server (`run -t wvlet --host ...`), `--catalog`, `--schema`, and `--var` are errors. `build`
and `flow` without `-w` use the nearest folder holding a `wvlet.json` (see models.md), whose
`target` sets their default catalog and schema.

`wvlet`, and a group such as `wvlet server job`, print their help without a command, as with `-h`.

Commands that talk to a server (`deploy`, `project`, `job`, `queue`, `token`, `usage`, `login`,
`logout`, `whoami`) use `--server <url>`, else the profile of `-p`, else `WVLET_SERVER_URL`, else
the server of the last `wvlet server login`, else `http://localhost:9090`, and print the one they picked to
standard error. `WVLET_SERVER_TOKEN` is sent only to a server of `--server` or `WVLET_SERVER_URL`.

## Engines

- The in-process wvlet engine is the default for `wvlet run` and the REPL: it reads Parquet, JSON,
  CSV, and Iceberg files (`from 'file.parquet'`) with no setup and no DuckDB. A `wvlet`
  connector with `"prepareTPCH": true` (and `"tpchScaleFactor"`, default 0.01) generates the
  TPC-H tables in memory, and `"prepareTPCDS": true` (`"tpcdsScaleFactor"`, up to 10) the
  TPC-DS tables; values differ from `dbgen` / `dsdgen`'s, so don't compare answers with
  official ones. `wvlet server start --tpch` does the same for TPC-H. With no setting, `from tpch.sf1.lineitem`
  or `tpcds.tiny.store_sales` reads them too (schema `tiny` is scale factor 0.01, `sf<n>` is n);
  `show schemas in tpch` lists `tiny`, `sf1`, ..., `sf1000`, and `show catalogs` lists `tpch` and `tpcds`.
- The wvlet engine also reads single Parquet, CSV, and JSON files and Iceberg tables on https and S3
  (`from 's3://bucket/x.parquet'`; a table by its `metadata.json` URL or folder, on https only with `metadata/version-hint.text`),
  with the AWS CLI's credentials; a `wvlet` connector's `s3Region`, `s3Endpoint`, `s3PathStyle`,
  and `s3Anonymous` override the AWS environment. A Parquet column of bytes without a text
  annotation is `binary`; the connector's `binaryAsString: true` reads it as `string`. CSV and JSON files (up to 64 MB) are read whole. No presigned URLs.
  `save to 's3://bucket/x.parquet'` (or `.csv`, `.tsv`, `.json`) writes one file on S3, which appears only
  when it is complete: no append, folder, or Iceberg table there, and no `gs://` or `https://`.
- Tables of an Iceberg REST catalog (AWS Glue, Polaris) are read on the wvlet engine as
  `from lake.<schema>.<table>` with a profile connector
  `{ "name": "lake", "type": "iceberg_rest", "schema": "sales", "properties": { "uri": "https://...",
  "warehouse": "...", "auth": "sigv4", "region": "us-east-1" } }` (`auth`: `none`, `token`,
  `oauth2`, `sigv4`). Explore it with `show schemas in lake` and `show tables in lake.sales`. See
  https://wvlet.org/wvlet/docs/connectors/iceberg-rest
- `save to lake.<schema>.<table>`, `append to` (without keys), and `drop table` write an Iceberg REST
  catalog, each as one commit. On a server they need `"storageCredentials": "aws"` and
  `"serverWrites": true` in the connector, and `--allow-remote` for the tables' S3 folders.
- A Unity Catalog works the same way, read-only: `{ "name": "uc", "type": "unity", "catalog": "main",
  "properties": { "uri": "https://...", "auth": "token", "token": "${DATABRICKS_TOKEN}" } }`
  (`auth`: `none`, `token`, `oauth2`; `"icebergPath": "iceberg"` for the open-source server). Only
  Iceberg tables and Delta tables with UniForm are readable. See
  https://wvlet.org/wvlet/docs/connectors/unity-catalog
- The wvlet engine writes Iceberg tables to local folders: `save to 'lake/t' with format: 'iceberg'`
  (`partition_by: 'c'` optional; replaces rows in a new snapshot if the table exists), and
  `append to 'lake/t'` adds a snapshot. A `wvlet` connector's `"warehouse": "dir"` keeps every
  named table as an Iceberg table at `<dir>/<schema>/<table>` across sessions; `"lstore": "dir"`
  keeps them in an L-Store database there instead (each write one version; `create schema s`
  groups tables as `s.<table>`).
- To give the wvlet engine the keys of Parquet files (for join order), write a sidecar
  `<name>.keys.json` next to `<name>.parquet`, or `_keys.json` in a folder, e.g.
  `{"primaryKey": ["l_orderkey", "l_linenumber"], "uniqueKeys": [["l_comment"]]}`. Keys never
  change results; there is no DDL for them.
- `-t duckdb` (also `wv -t duckdb`) runs on DuckDB: needed for `sql"..."` / `execute`,
  `.duckdb` files, extensions, and `read_csv(...)`-style table functions. `wvlet compile` emits
  DuckDB SQL by default. `wvlet build` and `wvlet flow` run on the wvlet engine, keeping tables
  in L-Store databases in the project's `target/lstore/<schema>` (`"lstoreSchemas": "dir"`;
  a connector's `warehouse` keeps Iceberg); `view` models need `-t duckdb`.
- Trino, Snowflake, Hive, and other engines are profiles in `~/.wvlet/profiles.json`
  (`WVLET_HOME` names another folder than `~/.wvlet`):

```json
{
  "profiles": [
    {
      "name": "dev",
      "connectors": [
        { "name": "td", "type": "trino", "default": true, "host": "example.com",
          "user": "${TD_API_KEY}", "catalog": "td", "schema": "sample_datasets" },
        { "name": "local", "type": "duckdb", "catalog": "memory", "schema": "main" }
      ]
    }
  ]
}
```

Use `${ENV_VAR}` for secrets; never write credentials into a profile. Select a profile with
`--profile dev`. An unknown profile name is an error. Trino connectors use HTTPS (port 443) unless they set `"useHttps": false`; pass
`--no-https` with `--host` for a plain-HTTP coordinator such as a local Trino on port 8080. A
wvlet server is reached the same way, except that one on this machine uses HTTP (port 9090). Address a connector's tables with `from td.www_access`, and switch engines in a
script with `use local`. A query may join tables of several connectors without `use` (a
federated query, JVM CLI only): tables all on one connector run there whole; otherwise the wvlet
engine sends each connector a query over its own tables, with the query's filters, columns,
limits, and same-connector joins and aggregations, and joins the results. `explain` shows the
SQL sent to each connector with its estimated rows. Connector `properties` tune it:

- `maxRemoteRows`: rows read from the connector (1,000,000 by default for Trino, Snowflake, and Hive,
  `0` turns it off); a statement over it fails, before any remote query when estimated.
- `shipMaxRows` / `shipMaxBytes`: a small join input from elsewhere (default 1,000 rows, 256 KB
  of SQL) is sent into the receiving connector's query as `VALUES`, so the join runs there.
  Otherwise its join keys are sent as `where k in (...)`.
- `acceptLocalRows` / `shipRows` (both off): rows and join keys land in the remote's query history,
  so rows of engine tables, imported databases, and files are sent only to a connector with
  `"acceptLocalRows": true`, and another connector's rows only with its `"shipRows": true`. `values`
  of the query are always sent. Without them the engine joins, with the same rows. Don't turn them
  on without asking the user. A statement or flow stage on DuckDB that copies another connector's
  table needs that connector's `shipRows` only when the DuckDB is hosted elsewhere (such as `md:`).
- `stagingSchema` / `copyMaxRows`: where Trino and Snowflake take temporary copies of a pinned
  model's larger inputs (`model m in td = ...`).

`WVLET_FEDERATION_DISABLED=federation_ship_small_side,...` turns steps off by name. Remote
`timestamp with time zone` columns can be returned but not compared or joined on, and `save to`
of another connector's tables needs `use <connector>` first. See
https://wvlet.org/wvlet/docs/usage/federated-queries and, for limits and connector properties,
https://wvlet.org/wvlet/docs/usage/federated-queries-reference.

Connectors with the same `"sharedTables": "<name>"` in `properties` read the same tables. A query
then may run on another of them: after its engine ran out of memory, or, on a server, where its past
runs were faster. `use <connector>` before a query keeps it there. See
https://wvlet.org/wvlet/docs/engines/which-engine.

## Flows

A `flow` groups `stage`s into a pipeline with retries, timeouts, triggers, and schedules. In `cron('...')`, a step needs `*` or a range (`*/15`, `5-59/15`, not `5/15`), and with a day field that starts with `*`, a day has to match both day fields:

```wvlet
flow my_pipeline = {
  stage extract = from source | select *
  stage transform = from extract | where valid = true
  stage report = from transform | group by kind | agg _.count as n
}
```

`|` may separate operators on one line. `stage s in <connector> = ...` runs a stage on another
connector of the profile. A stage body may end with `save to <table>` or `append to <table>`
(no `|` before it), and `depends on a, b` after the body orders it after other stages; inside a
`transaction { … }` block, `run flow` commits those writes with the block. Run with `wvlet flow run my_pipeline`; list with
`wvlet flow list`. See https://wvlet.org/wvlet/docs/syntax/flow for triggers and scheduling.
Stages of shell commands (`sh"..."`) and activities (`activity '<type>'`) are experimental.

## More documentation

- All docs as plain text: https://wvlet.org/wvlet/llms-full.txt (index: `llms.txt`)
- Agent guide: https://wvlet.org/wvlet/docs/for-ai-agents
- Syntax reference: https://wvlet.org/wvlet/docs/syntax/
