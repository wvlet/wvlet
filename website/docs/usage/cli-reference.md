---
id: cli-reference
title: CLI Reference
sidebar_label: CLI Reference
---

# CLI Reference

This page lists every `wvlet` command and option.

`wvlet` is the single command of every distribution (npm, Homebrew, and the release packages). `wvlet` with no arguments on a terminal opens the [REPL](repl.md); in a pipe or a script it prints the version. `wv` is an alias of `wvlet repl`. Commands marked *JVM CLI* need the [Homebrew or release-package `wvlet`](install.md#homebrew-recommended); the npm `wvlet` doesn't have them yet.

## Global Options

These options can be used with any command:

```bash
wvlet [global options] <command> [command options]
```

| Option | Description |
|--------|-------------|
| `-h, --help` | Display help message |
| `--version` | Display version |
| `--debug` | Enable debug logging |
| `-l, --loglevel <level>` | Set log level (error, warn, info, debug, trace) |
| `-L <pattern>=<level>` | Set log level for specific class patterns |

An option or argument that a command doesn't take is an error, and the command doesn't run.

`compile`, `to_wvlet`, `run`, and `repl` share these options:

| Option | Description |
|--------|-------------|
| `-w <path>` | Working folder (default: current folder) |
| `-f, --file <path>` | Read the query from a file |
| `-t, --target <type>` | Engine: `wvlet` (default for `run` and `repl`), `duckdb` (default dialect for `compile`), `trino`, `snowflake`, ... |
| `-p, --profile <name>` | Use a connection profile from `~/.wvlet/profiles.json` |
| `--catalog <name>`, `--schema <name>` | Override the default engine's catalog and schema |
| `--strict` | Fail compilation on typing errors and on columns that the input is known not to have (`compile`, `to_wvlet`, `run`) |
| `--var <name>=<value>` | Set a [variable](../syntax/model-pipelines.md#variables) of `wvlet.json` for this command. Repeat it for more |

### Faster `run`, `build`, and `init` {#native-commands}

The Homebrew `wvlet` and the release packages for a platform include a native binary, which starts at once instead of starting a Java runtime. `wvlet run`, `wvlet build`, and `wvlet init` use it by themselves when your project needs nothing that only the Java runtime has. They run on the Java runtime, as every other command does, when one of these applies:

- The profile connects to Trino, DuckDB, Snowflake, or another system, or reads a remote location such as `s3://`.
- `wvlet run` is given statements that write, such as `save to`.
- A query reads the generated `tpch` or `tpcds` tables, or has a regular expression with lookaround, back references, or other syntax that only Java supports.
- The project uses script functions, the GPU plugin, `--run-store`, or a model with an `engine` or a `timeout`.
- The tables and files of the project are larger than 256 MB. The Java runtime builds independent models in parallel.
- `JAVA_OPTS` or `JVM_OPTS` is set.
- The binary can't start: on Linux it needs glibc 2.35 or later and libcurl.

The results are the same either way. To see which one runs, set `WVLET_NATIVE=debug`; to always use the Java runtime, set `WVLET_NATIVE=off`:

```bash
WVLET_NATIVE=debug wvlet build
```

## Commands

### `wvlet compile`

Compile Wvlet queries to SQL.

```bash
wvlet compile [options] [query]
```

**Options:**

| Option | Description |
|--------|-------------|
| `-f, --file <path>` | Compile queries from a file |
| `-t, --target <type>` | Target database type (duckdb, trino) |
| `--catalog <name>` | Use specific catalog |
| `--schema <name>` | Use specific schema |
| `--strict` | Fail compilation on typing errors and on columns that the input is known not to have |
| `--var <name>=<value>` | Set a [variable](../syntax/model-pipelines.md#variables) of `wvlet.json` for this command. Repeat it for more |

**Examples:**

```bash
# Compile inline query
wvlet compile "from users select * limit 10"

# Compile from file
wvlet compile -f queries/analysis.wv

# Compile for specific target
wvlet compile -f query.wv --target trino

```

#### Syntax errors

A syntax error shows the line of the mistake and marks its place. A bracket that is never closed is marked where it opens. A `hint` says what to write. A file with mistakes in several statements shows up to five of them.

```text
[SYNTAX_ERROR] Missing ')' to close the arguments of count
  --> query.wv:1:20
   |
 1 | from t select count(a
   |                    ^ opened here
   = hint: add ')' after a
```

### `wvlet catalog import`

*JVM CLI.* Import database table schemas as Wvlet type definitions, and engine functions as Wvlet
function definitions, for offline query validation.
See [Importing Database Catalogs](./catalog-import.md).

```bash
wvlet catalog import [options]
```

**Options:**

| Option | Description |
|--------|-------------|
| `-p, --profile <name>` | Profile to connect with |
| `--catalog <name>` | Catalog to import (default: profile catalog) |
| `--schema <name>` | Import only the specified schema |
| `--path <folder>` | Output folder (default: `catalog`) |
| `--no-functions` | Skip importing engine functions |

**Examples:**

```bash
# Import all schemas of the profile's catalog
wvlet catalog import --profile production

# Import a single schema
wvlet catalog import --profile production --schema sales
```

### L-Store databases {#lstore-commands}

The `wvlet catalog` commands from `compact-catalog` on take an L-Store database folder, or its `s3://`, `gs://`, or `az://` URI. For an `s3://` database, `--aws-profile <name>` names an AWS profile: the one in `~/.aws/config` (SSO profiles too), as `with profile:` does in a query; without it, the AWS environment and default profile are used.

```bash
wvlet catalog check s3://my-bucket/warehouse/prod --aws-profile analytics
```

### `wvlet catalog compact-catalog`

Compact an L-Store database's catalog at its latest version: move the entries of the data files written since the last compaction into a root, and print the root's version, the tables it rewrote, and the rows of `system.roots`. It changes no query result and no data file, and it is the same as `call compact_catalog()` in a query. It works on every CLI (JVM, npm, and native). See [L-Store](../engines/wvlet-engine-lstore.md#compaction).

```bash
wvlet catalog compact-catalog data/prod
```

### `wvlet catalog rewrite-files`

Merge the small data files (under 32 MB) of an L-Store table, or of every table when none is given, into larger ones, sorted by the table's `rewrite.sort_by` property when it has one, and print each table's files and bytes before and after. It commits a new version, and it is the same as `call rewrite_files()` in a query. It works on every CLI (JVM, npm, and native). See [L-Store](../engines/wvlet-engine-lstore.md#rewrite-files).

```bash
wvlet catalog rewrite-files data/prod events
```

### `wvlet catalog export-iceberg`

Write a read-only Iceberg view of an L-Store table, at its latest version or at `--at <version>`, under `iceberg/<table>/` in the database, pointing at the table's data files, and print where it is. DuckDB (`iceberg_scan`), Trino, Spark, and Snowflake can then read the table. It is the same as `call export_iceberg()` in a query. It works on every CLI (JVM, npm, and native). See [L-Store](../engines/wvlet-engine-lstore.md#iceberg-export).

```bash
wvlet catalog export-iceberg data/prod orders
wvlet catalog export-iceberg data/prod orders --at 120
```

### `wvlet changes`

Print an L-Store table's row changes after version `--from`, up to `--to` (default: the latest), as JSON lines: one line per changed row, with the table's columns and `_change`, `_version`, `_tx_ordinal`, `_tx_id`, `_author`, and `_time`. It runs `from changes(<table>, from: <v>)` on the database, so the rows are the ones that query returns. A table outside schema `main` is `sales.orders`. `--aws-profile` names the AWS profile of an `s3://` database. It works on every CLI (JVM, npm, and native). See [L-Store](../engines/wvlet-engine-lstore.md#row-changes).

```bash
wvlet changes data/prod orders --from 120
wvlet changes data/prod orders --from 120 --to 130 > changes.jsonl
```

A line looks like this:

```json
{"id":3,"v":"c","_change":"insert","_version":121,"_tx_ordinal":0,"_tx_id":"01m9w16hf5w9j6fw8g73pzvj61","_author":"wvlet","_time":"2026-12-15 05:00:58.755+00"}
```

With `--subscription <name>` instead of `--from`, it reads after the [subscription](../engines/wvlet-engine-lstore.md#subscriptions)'s version up to the latest one, then advances the subscription to that version. It advances only after it has written the lines, so a consumer that stops in between gets the same changes again on its next run (at least once). `--follow` keeps running: it checks the end of the log every second, without listing the database's files, and writes and advances again whenever a new version changes the table. The subscription must follow this table alone (`create subscription etl on orders`), since advancing it would skip the changes of its other tables.

```bash
wvlet changes data/prod orders --subscription etl --follow | my-sink
```

`--format debezium` writes [Debezium](https://debezium.io/)-style envelopes instead, which Kafka Connect sinks and other CDC consumers read: one line per change, with `op` `c` (insert), `d` (delete), or `u` (an update, when `changes` pairs a deleted and an inserted row by key), the row's columns in `before` and `after` (null on the side that has none), `source` naming the database, table, version, transaction, and author, and `ts_ms`, the commit time in milliseconds. `--format jsonl`, the flat lines above, is the default.

`--sink <uri>` sends the changes somewhere other than standard output, one transaction at a time, and with `--subscription` advances it only after the sink accepted everything up to the version it read, so delivery is at least once:

- `--sink https://example.com/hook` POSTs each transaction's lines as `application/x-ndjson`. The client retries connection failures and 5xx answers; another non-2xx answer fails the command and leaves the subscription where it was. It works on the JVM and native CLIs.

- `--sink kafka://<host:port>[,<host:port>...]/<topic>` sends one record per line to a Kafka topic, keyed by the table name so that one partition keeps the table's changes in commit order. It writes Debezium envelopes unless `--format jsonl` is given. The producer is idempotent and waits for every replica's acknowledgement (`acks=all`) before the subscription moves. Query parameters set producer properties (`?client.id=etl&security.protocol=SSL`), and `config=<file>` reads more from a properties file, so credentials stay off the command line. Records are uncompressed or gzip-compressed. It needs the JVM CLI.

```bash
wvlet changes data/prod orders --subscription etl --follow --sink https://example.com/hook
wvlet changes data/prod orders --subscription etl --follow --sink kafka://broker1:9092,broker2:9092/cdc.orders
```

```json
{"before":{"id":1,"v":"a"},"after":{"id":1,"v":"z"},"op":"u","source":{"db":"data/prod","table":"orders","version":121,"tx_ordinal":0,"tx_id":"01m9w16hf5w9j6fw8g73pzvj61","author":"wvlet","ts_ms":1797310858755},"ts_ms":1797310858755}
```

### `wvlet workspace`

Read and change the files of an L-Store [workspace](../engines/wvlet-engine-lstore.md#workspaces) from a shell. Each command takes the database folder (or its `s3://`, `gs://`, or `az://` URI) and the workspace's name (`sales.docs` outside schema `main`), and `--aws-profile` names the AWS profile of an `s3://` database. They work on every CLI (JVM, npm, and native).

```bash
wvlet workspace put data/prod docs notes -m 'import notes'     # a local file, folder, or glob, as one commit
wvlet workspace put data/prod docs out/r.md --to reports/latest.md
wvlet workspace ls data/prod docs 'notes/'                     # files as JSON lines; --at <version> for an older one
wvlet workspace get data/prod docs notes/a.md                  # the bytes to standard output; -o <file> writes a file
wvlet workspace rm data/prod docs tmp/ old.md -m 'clean'       # files and folders (ending in /), as one commit
wvlet workspace log data/prod docs                             # the commits that changed it, newest first
wvlet workspace blame data/prod docs 'notes/*.md'              # each line with the commit that last changed it
wvlet workspace diff data/prod docs --from 120 [--to 130]      # the net path changes as JSON lines
wvlet workspace repack data/prod docs                          # move the live files of mostly dead packs into new ones
```

- `put` skips files whose content, mode, and metadata are unchanged and commits nothing when none changed. A folder's files and a glob's matches keep their paths below the folder (for a glob, the part before its first wildcard), under `--to` when it names a folder.
- `ls`, `log`, and `diff` print the rows of `from docs`, `show log in docs`, and `show diff in docs from version a`, as JSON lines.
- For the changes of each transaction, run `wvlet changes data/prod docs --from 120`.

[Merge](../engines/wvlet-engine-lstore.md#merge) a branch's workspaces into `main`, or into the branch `--into` names:

```bash
wvlet workspace merge data/prod dev -m 'take dev'              # one commit; fails with MERGE_CONFLICT when files conflict
wvlet workspace merge-conflicts data/prod                      # the conflicts of staged merges as JSON lines
wvlet workspace merge-resolve data/prod docs a.md --theirs     # or --ours, --base, --file <file>; the last one commits
wvlet workspace merge-abort data/prod                          # drop the staged merge
wvlet workspace merge data/prod dev --resolver 'sh resolve.sh' # settle conflicts with a command (JSON lines in and out)
wvlet workspace merge-resolve data/prod --resolver 'sh resolve.sh'  # run a resolver on a staged merge's open conflicts
```

[Revert or cherry-pick](../engines/wvlet-engine-lstore.md#revert) a changeset, a version or `<version>.<tx_ordinal>`, as a new commit on `main` or on `--into`:

```bash
wvlet workspace revert data/prod 12 -m 'undo 12'               # conflicts stage as in a merge
wvlet workspace cherry-pick data/prod 30.1 --from dev          # transaction 1 of dev's version 30
wvlet workspace rebase data/prod dev --as dev2                  # replay dev onto main (--onto) as dev2; without --as, re-create dev
```

To edit a workspace with ordinary tools, clone it into a folder and sync the folder with its branch, as with git. A commit goes straight to the branch, like a git commit followed by a push:

```bash
wvlet workspace clone data/prod docs notes-wc [--branch exp]  # the files, plus metadata in notes-wc/.wvlet/
                                          # --lazy: leave files of 256 KB or more out until fetched
wvlet workspace fetch ['models/**']       # download the files a lazy clone left out
cd notes-wc
wvlet workspace status                    # M, A, D per changed path against the cloned version; C for conflicts
wvlet workspace diff                      # a unified diff of the local changes
wvlet workspace commit -m 'Fix typos'     # one commit of every change
wvlet workspace pull                      # bring the branch's new commits in, merging text files by lines
wvlet workspace resolve a.md [--theirs]   # mark a conflict resolved (--theirs: take the branch's version)
wvlet workspace checkout exp              # switch the folder to another branch
wvlet workspace branch fix                # start branch fix at the folder's version and switch to it, keeping edits
wvlet workspace merge exp                 # merge branch exp into the folder's branch, then pull the result
wvlet workspace log [notes/]              # the branch's commits as JSON lines, or those that changed a path
                                          # (outside a folder: wvlet workspace log data/prod docs --path notes/)
wvlet workspace blame a.md                # each line of the branch's a.md with the commit that last changed it
```

A mount is a working copy that commits its edits as checkpoints until unmounted (JVM and native CLIs). See [mounts](../engines/wvlet-engine-lstore.md#mounts):

```bash
wvlet workspace mount data/prod docs /work/docs [--fork agent_1|--branch b|--at 12|--snapshot s] \
  [--read-only] [--lazy] [--checkpoint 30s|manual] [--resolver <command>]
wvlet workspace checkpoint [-m 'Draft done'] [--dir /work/docs]   # commit now (directly when no mount runs)
wvlet workspace unmount [--dir /work/docs]                         # commit the last edits and stop the mount
```

- `commit` fails if another writer changed one of your changed files after your folder's version. Run `pull`, then `commit` again. If other writers changed only other files, the commit succeeds, and their changes are written into the folder.
- `pull` takes each file that changed on one side only. If both sides changed a text file, `pull` merges it by lines. Where the changes overlap, it writes git-style conflict markers (`<<<<<<< ours`, `||||||| base`, `=======`, `>>>>>>> theirs`). If both sides changed a binary file, or one side deleted a file the other changed, `pull` keeps your version. Either way, the file is reported as a conflict. `commit` and `pull` refuse to run until you clear every conflict with `resolve`.
- A `.wvletignore` file at the folder's root keeps local files out of the workspace. It uses `.gitignore` syntax. Files the workspace already holds are never ignored. `.wvlet/` and `.git/` are always ignored, in any folder, and so is a path that could lead out of the folder, such as one that starts with a drive name (`C:`). A workspace refuses to `put` such a path.
- `merge` in a folder takes the folder's branch as the target. If files conflict, the merge stays staged on that branch, as `wvlet workspace merge` with `--into` does, and the folder is unchanged.
- `checkout` needs a folder without local changes. Each command finds its folder from the current directory, or from `--dir`. Paths given to `resolve` are relative to the folder's root, as `status` prints them.

### `wvlet catalog check`

Check an L-Store database: the log's checksums and versions, every data file and partition set its versions name (each exists, with the size and checksum the catalog records), and each root, on every branch. It prints the latest version and state hash of each branch and any issues, and fails when it finds one. It only reads, and it is the same as `call check()` in a query. It works on every CLI (JVM, npm, and native). See [L-Store](../engines/wvlet-engine-lstore.md#check).

```bash
wvlet catalog check data/prod
```

### `wvlet catalog expire`

Expire the versions of an L-Store database that its retention policy no longer keeps (7 days by default, set with `call set_retention(...)`), delete the data files and partition sets that no retained version reads and the garbage older than 3 days, and print the oldest readable version and, per table, the versions expired and the files and bytes deleted. It is the same as `call expire()` in a query, and works on every CLI (JVM, npm, and native). See [L-Store](../engines/wvlet-engine-lstore.md#retention-and-expiry).

```bash
wvlet catalog expire data/prod
```

### `wvlet catalog remove-orphans`

Remove the garbage of an L-Store database that is older than 3 days: data files and partition sets no version names (left by failed or discarded writes), stale staged changes of transaction blocks, the logs and roots of dropped branches, superseded roots, old retention records, and Iceberg export metadata that no current export names. It prints the files and bytes deleted, the staged changes discarded, and the dropped branches removed. `wvlet catalog expire` does this too; this command skips expiring versions. It is the same as `call remove_orphans()` in a query, and works on every CLI (JVM, npm, and native). See [L-Store](../engines/wvlet-engine-lstore.md#garbage-collection).

```bash
wvlet catalog remove-orphans data/prod
```

### `wvlet skill`

Print or install the AI-agent skill embedded in this wvlet version, so coding agents read syntax that matches the installed compiler. `install`, `list`, and `remove` accept `-a, --agent` (`claude`, `codex`, `pi`; default all), `-g, --global`, `--dir`, `--force`, and `--json`; `remove` also takes `--yes` and `--dry-run`. See [Wvlet for AI Agents](../for-ai-agents.md).

```bash
wvlet skill                          # SKILL.md
wvlet skill syntax                   # references/syntax.md (also models, testing, cli, dbt-migration)
wvlet skill files                    # list the files
wvlet skill install                  # install for Claude Code, Codex, and Pi in this project
wvlet skill install -a claude -g     # install for Claude Code in ~/.claude/skills
wvlet skill install --dir tools      # install into tools/wvlet/
wvlet skill list                     # show installs and whether they are current
wvlet skill remove -a codex --yes    # remove what wvlet installed (--dry-run to preview)
```

### `wvlet install`

*JVM CLI.* Install the JDBC driver of the DuckDB, Snowflake, or Hive connector, which `wvlet` otherwise downloads the first time a query uses the connector, or the GPU accelerator's cudf (Linux with an NVIDIA GPU). With no name, list them and whether they are installed. The npm `wvlet` accepts the command and says it needs the JVM CLI. See [Adding DuckDB or Snowflake](./install.md#adding-duckdb-or-snowflake) and [GPU Executor](../engines/wvlet-engine-gpu.md#running-it).

```bash
wvlet install duckdb
wvlet install snowflake
wvlet install hive
wvlet install gpu                        # the cudf build for this machine's CPU and CUDA version
wvlet install gpu --classifier cuda12    # or cuda13, cuda12-arm64, cuda13-arm64
wvlet install
```

### `wvlet run`

Run Wvlet queries and display results.

```bash
wvlet run [options] [query]
```

**Options:**

| Option | Description |
|--------|-------------|
| `-f, --file <path>` | Run queries from a file |
| `-t, --target <type>` | Engine to run on: `wvlet` (the in-process [wvlet engine](../engines/wvlet-engine.md), default without `--profile`), duckdb, trino |
| `-p, --profile <name>` | Run with a connection profile. A name that isn't in `profiles.json` is an error |
| `--catalog <name>`, `--schema <name>` | Override the default engine's catalog and schema |
| `--format <type>` | Output format: `box` (default, the first 40 rows; on the wvlet engine, results of more than 10,000 rows are not counted to the end) or `csv` (every row of the last result) |
| `--host`, `--port`, `--user`, `--https`, `--no-https` | Connect to a Trino coordinator, or with `-t wvlet` to a remote [wvlet server](remote-server.md). The connection uses HTTPS unless you pass `--no-https` or the profile sets `"useHttps": false`. A wvlet server on the same machine uses HTTP unless you pass `--https`. Passwords and tokens come from the profile only |
| `--inline` | Run every model from its definition instead of [reading the tables of `wvlet build`](../syntax/model-pipelines.md#query-built-models) |
| `--timeout <time>` | Stop the run after `500ms`, `30s`, `5m`, or `1h`, and exit with status 1 and `OPERATION_TIMED_OUT` (default: no timeout). It covers compiling and every statement of the run. On the npm `wvlet`, a DuckDB statement is not stopped midway |
| `-q, --queue <name>`, `--client-tag <tag>` | With `-t wvlet`: the server [queue](./remote-server.md#queues) to wait in, if the server's rules allow it, and a tag its rules can match |
| `--allow-udf-dir <dir>` | Run [script functions](../syntax/user-defined-functions.md#script-functions) whose files are in this folder (after symlinks). Repeatable (default: none) |
| `--udf-env <NAME>` | Pass this environment variable to script functions, which otherwise see only `PATH` and `LANG`. Repeatable |
| `--udf-launcher "<command>"` | Run script functions under this command, such as an OS sandbox (`bwrap ...`, `sandbox-exec ...`), split at spaces |

A failed `test` assertion or statement makes `wvlet run` exit with status 1 after printing all results.

**Examples:**

```bash
# Run inline query
wvlet run "from users select count(*)"

# Run from file
wvlet run -f queries/report.wv

# Print the result as CSV
wvlet run -f query.wv --format csv
```

#### Script functions

`--allow-udf-dir` lets a query call [script functions](../syntax/user-defined-functions.md#script-functions), executable files declared with `def f(...): T = native '<path>'`:

```bash
wvlet run -f reviews.wv --allow-udf-dir udf --udf-env MODEL_DIR
```

Scripts see only `PATH` and `LANG` unless `--udf-env` passes a variable, and run under `--udf-launcher` when given. See [UDF security](../syntax/udf-security.md) for the limits, the audit log, and sandboxing. `wvlet server` runs none.

### `wvlet repl`

Start the interactive [REPL](repl.md). A bare `wvlet` on a terminal does the same.

```bash
wvlet repl [-p <profile>] [-t <engine>] [-c <command>] [-f <file>]
```

`-c` runs a command and exits, `-f` runs the commands in a file and exits. Like `wvlet run`, it [reads the tables of `wvlet build`](../syntax/model-pipelines.md#query-built-models) unless you pass `--inline`.

### `wvlet init`

Create a small project that `wvlet build` builds as is: raw data as a CSV file, two models with keys, a data test, and a README with the next commands. It needs no profile and no network. See [Model Pipelines](../syntax/model-pipelines.md#start-a-project).

```bash
wvlet init shop
```

The folder must be new or empty, apart from a `.git` folder. `wvlet init .` fills the current folder.

### `wvlet build`

Build materialized models in dependency order. The npm `wvlet` and the [native binary](#native-commands) build one model at a time; see [Model Pipelines](../syntax/model-pipelines.md) for what only the JVM CLI does.

```bash
wvlet build [options]
```

**Options:**

| Option | Description |
|--------|-------------|
| `-w <folder>` | Project folder with .wv files (default `.`: the nearest folder at or above the current folder that holds a [`wvlet.json`](../syntax/model-pipelines.md#projects), else the current folder) |
| `-s, --select <selectors>` | Models to build, comma-separated: `m`, `m+` (with downstream), `+m` (with upstream) |
| `--dry-run` | Build nothing, and show [what a build would change](../syntax/model-pipelines.md#preview): models, columns, and the models and tests that break |
| `--sql` | With `--dry-run`, also print the SQL of each model |
| `--rows` | With `--dry-run`, also run the query of each model that is already built, and show the rows that differ from its table |
| `--skip-tests` | Build without running the models' [data tests](../syntax/model-pipelines.md#data-tests) |
| `--var <name>=<value>` | Set a [variable](../syntax/model-pipelines.md#variables) of `wvlet.json` for this command. Repeat it for more |
| `-p, --profile <name>` | Profile to use |
| `-t, --target <engine>` | Engine to use without a profile: `wvlet` (default), `duckdb`, ... |
| `--catalog <name>`, `--schema <name>` | Context catalog and schema; override `target` of `wvlet.json` |
| `--run-store <type>` | *JVM CLI.* Store of run records: `file` (default), `sqlite`, `postgres`, or `lstore` (an object store, at `WVLET_FLOW_STORE_URL`); see [Run stores](../syntax/flow.md#run-stores) |

**Examples:**

```bash
# Build every materialized model
wvlet build

# Build a model and everything downstream of it
wvlet build -s stg_orders+
```

When it ends, it prints the table, rows, and time of each model, and a total. Under each [failed data test](../syntax/model-pipelines.md#data-tests) is a command that shows all its failing rows.

### `wvlet flow`

Run and manage the [flows](../syntax/flow.md) defined in the working folder.

```bash
wvlet flow <subcommand> [options]
```

| Subcommand | Description |
|--------|-------------|
| `run <flow>` | Run a flow and print the state of each stage. Pass arguments as in `"my_flow(segment = 'a')"` |
| `list`, `show <flow>` | List the flows, or show the plan of one |
| `session list`, `session show <run_id>` | List past and current runs, or show the stages of one |
| `session cancel`, `resume`, `clean` | *JVM CLI.* [Stop, resume, or delete runs](../syntax/flow.md#watch-and-manage-runs) |
| `scheduler` | *JVM CLI.* Run flows on their [cron schedules](../syntax/flow.md#flow-scheduling) |
| `backfill <flow> --from <date>` | *JVM CLI.* Run a scheduled flow for [each past window](../syntax/flow.md#backfill) |

See [Run a flow](../syntax/flow.md#wvlet-flow-cli) for examples, and [Flows on the npm wvlet](../syntax/flow.md#npm-and-native) for what the npm `wvlet` does differently.

### `wvlet deploy`

Upload the project (its `wvlet.json` and `.wv` and `.sql` files) to a wvlet server as a new revision, and make it active. See [Deploy a project to a server](../syntax/model-pipelines.md#deploy).

```bash
wvlet deploy --server <url> [options]
```

| Option | Description |
|--------|-------------|
| `-w <folder>` | Project folder (default `.`: the nearest folder at or above the current folder that holds a `wvlet.json`). Its `wvlet.json` must have a `name` |
| `--server <url>` | The wvlet server, e.g. `http://localhost:9090`. Its bearer token is read from `WVLET_SERVER_TOKEN`, else from a [`wvlet login`](#wvlet-login) |
| `-p, --profile <name>` | Without `--server`: a profile whose connector is a wvlet server (`"type": "wvlet"` with `host`, `port`, and `token`) |
| `--commit <sha>` | Git commit to record (default: `GITHUB_SHA`, `CI_COMMIT_SHA`, or `git rev-parse HEAD`) |
| `--deployer <name>` | Deployer to record (default: `GITHUB_ACTOR`, `GITLAB_USER_LOGIN`, or `USER`) |
| `-m, --message <text>` | A note kept with the revision |
| `--no-activate` | Store the revision without making it active |

### `wvlet project`

List the projects deployed to a wvlet server and their revisions, roll back, and start runs of their flows. Each takes `--server <url>` or `-p <profile>` like `wvlet deploy`, and `--project <name>` (default: the `name` in `wvlet.json`).

| Command | Description |
|---------|-------------|
| `wvlet project list` | Deployed projects with their active and latest revisions |
| `wvlet project revisions` | The project's revisions, newest first: number (`*` marks the active one), time, commit, deployer, `runAs`, files, message |
| `wvlet project rollback <revision>` | Make an older (or any stored) revision active; the server's schedules switch to it |
| `wvlet project run <flow>` | Start a run of a flow of the active revision on the server and print its run id; `<flow>` is a name or a flow call like `"daily(segment = 'a')"` |

### `wvlet job`

List, cancel, and retry the [jobs](./remote-server.md#job-history) of a wvlet server: the queries, statements, and flow runs it ran or runs. You see your own jobs, your org's as an org admin, and all as a server admin. Each command takes `--server <url>` or `-p <profile>` like `wvlet deploy`.

| Command | Description |
|---------|-------------|
| `wvlet job list` | Jobs, newest first: id, state, queue, owner, time, and the start of the statement. Filter with `-q <queue>`, `--state <state>` (such as `running` or `failed`), and `--label <key>=<value>`; `--limit <n>` shows more than 20. A command shows its name and labels |
| `wvlet job show <id>` | One job with its times, its full statement, and its error |
| `wvlet job cancel <id>` | Cancel a waiting or running job |
| `wvlet job retry <id>` | Run a failed or canceled statement or command again, or resume a flow run, as a new job with your permissions, and print its id |
| `wvlet job submit '<command>'` | Run a shell command on a [machine of the server](./remote-server.md#commands-on-machines), and print its job id |
| `wvlet job logs <id>` | Print the output of a command, in color on a terminal. `NO_COLOR=1` turns colors off, and `CLICOLOR_FORCE=1` on, as for `less -R`. With `-f`, print new output until it ends |
| `wvlet job machines` | The machines you may use, whether their runner is connected, the CPUs and memory in use, and their benchmark cores |

Options of `wvlet job submit`:

| Option | Description |
|--------|-------------|
| `-m`, `--machine <name>` | The machine to run on (default: any that has room). `<name>-bench` is its [benchmark cores](./remote-server.md#benchmark-cores), beside other commands: only for an A/B of at least 5 alternating rounds that looks for 5% or more |
| `--cpus <n>`, `--memory <size>` | What the command needs (default: 1 CPU and `1GB`). It waits until the machine has this much free |
| `--exclusive` | Run with nothing else on the machine, for a benchmark |
| `--time-limit <time>` | Stop the command after this time, such as `90s`, `30m`, or `2h` (default: `1h`) |
| `-C`, `--folder <path>` | The folder on the machine to run in |
| `--name <name>` | A short [name](./remote-server.md#names-and-labels) that lists show instead of the command, such as `'TPC-H A/B'` |
| `--label <key>=<value>` | A [label](./remote-server.md#names-and-labels) that tells people more, such as `pr=myorg/myrepo#123`. Repeat it for more labels |
| `-f`, `--follow` | Print why the command waits and its output until it ends |

With `-f`, `submit` and `logs` exit with a non-zero status unless the command succeeds. Ctrl-C stops following, not the command: use `wvlet job cancel`.

`retry` refuses queries from the web UI that ran only a part of their text, and statements that held credentials. If the session of the original statement has ended, a catalog or schema it chose with `use` no longer applies.

### `wvlet queue`

Show the [queues](./remote-server.md#queues) of a wvlet server, with the same connection options.

| Command | Description |
|---------|-------------|
| `wvlet queue list` | Each queue with its running and waiting queries against its limits, weight, and priority. The first line is the whole server |
| `wvlet queue show <queue>` | One queue, such as `batch/acme` |
| `wvlet queue set <queue>` | [Change the settings](./remote-server.md#changing-limits-at-run-time) of a queue while the server runs: `--max-running <n>`, `--max-queued <n>`, `--weight <n>`, `--priority <n>`. `/` is the whole server. Server admins only |
| `wvlet queue reset <queue>` | Go back to the configured settings. Server admins only |

### `wvlet token`

Make, list, and revoke [API tokens](./remote-server.md#api-tokens) of a wvlet server, with the same connection options.

| Command | Description |
|---------|-------------|
| `wvlet token create <name>` | Print a new token, which is shown only once. `--days <n>` sets when it expires (default: 90, at most 365). `--service <name>` makes it for a service account of your org instead of you, for org admins only. Server admins can name another org with `--org <name>` |
| `wvlet token list` | Your tokens, newest first, with their id, user, end, and last use. Org admins see those of their org |
| `wvlet token revoke <id>` | Stop a token at its next use |

Only the token goes to standard output, so a script can store it: `wvlet token create ci --server <url> > token.txt`.

### `wvlet usage`

Show what queries read on a wvlet server, one tab-separated line for each day and user, with the same connection options. Org admins see their org, server admins everyone, and other users themselves. See [Usage and limits](./remote-server.md#usage-and-limits).

| Option | Description |
|--------|-------------|
| `--from <day>` | The first day in UTC, such as `2027-01-31` (default: 6 days before `--to`) |
| `--to <day>` | The last day in UTC (default: today). At most 92 days in all |

### `wvlet login`

Sign in to a wvlet server with its identity provider: the command prints a URL and a code to approve in the browser, then saves the tokens under `~/.wvlet/credentials/` and refreshes them as needed. `wvlet run -t wvlet`, `wvlet deploy`, and `wvlet project` send them when no other token is set. See [Signing in](./remote-server.md#signing-in).

```bash
wvlet login --server https://wvlet.example.com    # or -p <profile>
wvlet whoami --server https://wvlet.example.com   # the user, groups, org, and role the server sees
wvlet logout --server https://wvlet.example.com   # delete the saved tokens
```

The npm CLI can use a saved sign-in but can't run `wvlet login`.

### `wvlet model extract`

Read query files and propose shared models for the scans, joins, and aggregations that several of them repeat, with each query rewritten to read its model. See [Extract models from your queries](../syntax/model-pipelines.md#extracting-models).

```bash
wvlet model extract <.wv or .sql files and folders> [-o <output folder>] [--force] [--verify] [-p <profile>]
```

| Option | Description |
|--------|-------------|
| `-o, --output <folder>` | Write each model to `<model>.wv` and each rewritten query to `<query>.wv`. The folder must be empty or missing. Input files are never changed |
| `--force` | Write into a non-empty folder, overwriting the files the command writes |
| `--verify` | Run each original query and its rewrite and compare their rows; exits with an error when any differ |
| `-p, --profile <name>`, `-t, --target <engine>` | Where `--verify` runs the queries: a DuckDB or Trino profile. DuckDB by default |

### `wvlet server`

*JVM CLI.* Start the wvlet server: it runs queries for remote clients and serves the [web UI](./ui.md). It needs JDK 25 or later, which Homebrew and the platform packages bundle.

```bash
wvlet server [options]
```

**Options:**

| Option | Description |
|--------|-------------|
| `--port <port>` | Server port (default: 9090) |
| `-p, --profile <name>` | Profile whose connectors queries run on (default: the in-process Wvlet engine) |
| `--open` | Open the web UI in a browser (macOS) |
| `--tpch` | Load small demo TPC-H tables |
| `--auth-token <token>` | Require this bearer token on RPC requests (or set `WVLET_SERVER_TOKEN`) |
| `--host <address>` | Address to listen on (default: `127.0.0.1`); other addresses need [users](./remote-server.md#users-and-sign-in) |
| `--allowed-host <name>` | Also answer requests for this host name, such as `wvlet.example.com`, which a proxy in front of the server passes on. `*.example.com` allows every name under it. Repeatable. By default, a server on `127.0.0.1` answers only `localhost` and loopback addresses, and others get `403 Host not allowed`. With another `--host`, it answers every name unless you set this option. Needs `WVLET_SERVER_TOKEN` or [users](./remote-server.md#users-and-sign-in) |
| `--max-running-queries <n>` | Queries running at once; others wait in the queue (default: half the CPUs) |
| `--max-query-memory <size>` | Memory one wvlet-engine query may hold, e.g. `2GB`, before it fails with `RESOURCE_EXHAUSTED` (default: the size of the memory pool) |
| `--memory-pool-size <size>` | Memory wvlet-engine queries may hold together before queued queries wait (default: 70% of the heap) |
| `--allow-remote <prefix>` | Let queries read remote files under this prefix, e.g. `s3://bucket/sales/` or `https://data.example.com/`. Repeatable (default: nothing remote). See [Remote files](./remote-server.md#remote-files) |
| `--duckdb-external-access` | Let queries on DuckDB connectors open local and remote files, attach databases, and load extensions, with the server's access (default: off). See [Remote files](./remote-server.md#remote-files) |
| `--allow-driver-install` | Let queries install a missing JDBC driver (DuckDB, Snowflake, Hive) on first use (default: off). See [Adding DuckDB or Snowflake](./install.md#adding-duckdb-or-snowflake) |
| `--cluster-port <port>` | Coordinate a cluster: [workers](../engines/wvlet-engine-cluster.md) join on this port with the token in `WVLET_CLUSTER_TOKEN` or in the file `WVLET_CLUSTER_TOKEN_FILE` names (default: no cluster) |
| `--cluster-workers <min>-<max>` | [Start and stop workers](../engines/wvlet-engine-cluster.md#let-the-server-start-the-workers) as queries need them, e.g. `0-4`, on this machine or with [`workers.jsonc`](#server-files) elsewhere (default: none, workers are started by hand) |

**Examples:**

```bash
# Start the server on the default port 9090
wvlet server

# Start on a custom port and open the web UI
wvlet server --port 9000 --open
```

#### Server files {#server-files}

The server reads its other settings from the folder `~/.wvlet/server/`, or `server/` in [`WVLET_HOME`](#environment-variables). The files have fixed names, and each is optional:

| File | What it holds |
|------|---------------|
| `server.jsonc` | The settings below |
| `api-keys.json` | The users' API keys, as SHA-256 hashes. See [Users and sign-in](./remote-server.md#users-and-sign-in) |
| `access.json` | What users may do. See [Access control](./remote-server.md#access-control) |
| `queues.jsonc` | Job queues with their limits, and the rules that choose one for each query. See [Queues](./remote-server.md#queues) |
| `machines.jsonc` | The machines and pools that run commands. See [Commands on machines](./remote-server.md#commands-on-machines) |
| `locations.jsonc` | Folders of remote files that users can be granted. See [Storage locations](./remote-server.md#storage-locations) |
| `databases.json` | Databases that every user with a grant sees by name. `create database` adds to it. See [Shared databases](./remote-server.md#shared-databases) |
| `workers.jsonc` | Where on [AWS ECS](../engines/wvlet-engine-cluster-deploy.md#aws-ecs) the workers of `clusterWorkers` start (default: as processes on the server's machine) |

With the folder, the server needs users or a token, unless `server.jsonc` says otherwise. See [Server settings](./remote-server.md#server-settings) for that and for examples.

These are the settings of `server.jsonc`. An option on the command line replaces its setting:

| Setting | Description |
|---------|-------------|
| `port`, `host`, `profile`, `catalog`, `schema`, `maxRunningQueries`, `maxQueryMemory`, `memoryPoolSize`, `duckdbExternalAccess`, `allowDriverInstall`, `clusterPort`, `clusterWorkers` | As the options above. `duckdbExternalAccess` and `allowDriverInstall` are `true` or `false` |
| `allowedHosts`, `allowRemote` | Lists of what `--allowed-host` and `--allow-remote` take. With the option, the list doesn't apply |
| `allowWebhooks` | URLs that flows may post rows to with `activate('webhook', ...)` and hooks, e.g. `["https://hooks.example.com/wvlet/"]` (default: none). See [Webhooks](./remote-server.md#webhooks) |
| `authentication` | `"none"` lets everyone who reaches the server use it as an admin. See [Without users](./remote-server.md#without-users) |
| `oidcIssuer`, `oidcAudience` | Accept tokens of this OpenID Connect provider issued for this audience |
| `oidcClientId`, `oidcCliClientId` | Public clients for [signing in](./remote-server.md#signing-in) on the web UI and with `wvlet login` |
| `oidcUserClaim`, `oidcGroupsClaim`, `oidcOrgClaim`, `oidcOrg` | Map token claims to the user (default `email`), groups (default `groups`), and org |
| `maxQueuedQueries` | Queries waiting to run; submissions past it fail with `RESOURCE_EXHAUSTED` (default: 1000). See [Remote Wvlet Server](./remote-server.md#query-queue-and-logs) |
| `lowMemoryKillerDelay` | How long wvlet-engine queries may stay over the memory pool size, with more than one running, before the one holding the most memory fails with `RESOURCE_EXHAUSTED`, e.g. `10s` or `off` (default: `5s`) |
| `maxQueryInput` | What one query may read, such as `1TB` (default: no limit). See [Usage and limits](./remote-server.md#usage-and-limits), also for the engines it doesn't cover |
| `maxOrgInputPerDay` | What all queries of an org may read on a day in UTC, such as `10TB` (default: no limit) |
| `maxQueryRunTime` | How long a query may run, without its time in the queue, before it fails with `OPERATION_TIMED_OUT`, e.g. `12h` or `off` (default: `2d`). In a flow that the server starts, it limits [each statement of a stage](../syntax/flow.md#stage-configuration-keys) |
| `projectsDir` | Folder of the project revisions that [`wvlet deploy`](#wvlet-deploy) uploads, and of their run records and in-process tables (default: `projects` in the [server's state](./remote-server.md#server-state)). Back it up: it is server state, not build output |
| `jobsDir` | Folder of the job store, its job history database, and the items of activities (default: `jobs` in the [server's state](./remote-server.md#server-state)). See [Job history](./remote-server.md#job-history) |
| `stateStore` | Keep projects, tokens, granted privileges, jobs, and the audit log in this private folder of an object store, e.g. `s3://bucket/wvlet-state`, so that a server on another host goes on with them (default: none). One server at a time. See [Keep the state in a bucket](./remote-server.md#state-store) |
| `jobLog` | Record jobs in a log under this object store folder, e.g. `s3://bucket/wvlet-jobs`, instead of `jobsDir` (default: none). One server at a time. See [Job log on an object store](./remote-server.md#job-log-on-an-object-store) |
| `jobRetention` | How long finished jobs stay in the job history, e.g. `30d` or `12h` (default: `90d`) |
| `maxTokenDays` | The longest that a new [API token](./remote-server.md#api-tokens) of a user may last, from 1 to 365 days (default: 365) |
| `unrecordedUsers` | Keep the successful queries and statements of these users out of the job history and the query event log. Needs [users](./remote-server.md#users-and-sign-in) (default: none). See [Job history](./remote-server.md#job-history) |
| `clusterHost` | Address the cluster port listens on, e.g. `0.0.0.0` for workers on other hosts (default: `127.0.0.1`) |
| `clusterMode` | Where wvlet-engine queries run: `auto` (large ones on the cluster), `local`, or `cluster` (default: `auto`) |
| `clusterLearning` | With `clusterMode` `auto`, whether past runs of a repeated query change where it runs: `on`, `trials` (also try the other place to compare), or `off` (default: `on`). See [Repeated queries](../engines/wvlet-engine-cluster.md#repeated-queries) |
| `clusterWorkerIdle` | How long a worker of `clusterWorkers` may be unneeded before it stops, e.g. `30s` (default: `5m`) |
| `clusterWorkerMemory` | Heap of each worker of `clusterWorkers`, e.g. `8GB` (default: half of the machine's memory, divided by the most workers) |
| `clusterMaxQueryMemory` | Memory one query may hold on all workers together, e.g. `64GB`, before it fails with `RESOURCE_EXHAUSTED` (default: no limit over all workers; on each one, 70% of its heap) |
| `clusterExchange` | Keep what the tasks of cluster queries expected to run 1 hour or longer exchange in this private object store folder, e.g. `s3://bucket/wvlet-exchange`, so that they [go on after a worker is lost](../engines/wvlet-engine-cluster.md#keep-long-queries-going-when-a-worker-is-lost) or the server restarts (default: none) |

### `wvlet cluster worker`

*JVM CLI.* Join the cluster of a `wvlet server --cluster-port`, with the cluster token in `WVLET_CLUSTER_TOKEN` or in the file `WVLET_CLUSTER_TOKEN_FILE` names. See [Running on a Cluster](../engines/wvlet-engine-cluster.md) for the setup and the options.

```bash
wvlet cluster worker --coordinator http://<server>:9091
```

## Configuration

### Profile Configuration

Create profiles in `~/.wvlet/profiles.json` (parsed as JSONC: comments and trailing
commas are allowed, and `${ENV_VAR}` references are expanded from the environment). Set `WVLET_HOME` to keep this file, and the others of
`~/.wvlet`, in another folder.
A profile describes a working environment with one or more named connectors; the
connector marked `"default": true` (or the first one) is the engine queries run on:

```jsonc
{
  "profiles": [
    {
      "name": "local",
      "connectors": [
        { "name": "duckdb", "type": "duckdb", "catalog": "memory", "schema": "main" }
      ]
    },
    {
      "name": "production",
      "connectors": [
        {
          "name": "trino",
          "type": "trino",
          "default": true,
          "host": "trino.example.com:8080",
          "catalog": "production",
          "schema": "analytics",
          "user": "myuser",
          "password": "${TRINO_PASSWORD}"
        },
        { "name": "local", "type": "duckdb", "catalog": "memory", "schema": "main" }
      ]
    }
  ]
}
```

A connector's `properties` also tune queries that read several connectors: `maxRemoteRows`, `acceptLocalRows`, `shipRows`, `shipMaxRows`, `shipMaxBytes`, `stagingSchema`, and `copyMaxRows` (see [Federated Queries](federated-queries-reference.md#connector-properties)).

Use profiles with `--profile` option:

```bash
wvlet run -f query.wv --profile production
```

### Environment Variables

| Variable | Description |
|----------|-------------|
| `WVLET_HOME` | The folder of your `profiles.json`, sign-ins, JDBC drivers, plugins, and the settings and [state](remote-server.md#server-state) of your servers, in place of `~/.wvlet`. An absolute path |
| `WVLET_NO_DRIVER_INSTALL` | Set to `1` to stop downloading a missing JDBC driver on first use |
| `WVLET_DRIVER_DIR` | Where JDBC drivers are installed (default: `drivers` in `WVLET_HOME`) |
| `WVLET_MAVEN_REPO` | Maven Central mirror for JDBC driver downloads |
| `WVLET_FEDERATION_DISABLED` | Comma-separated steps of [federated queries](federated-queries-reference.md#turn-steps-off) to turn off, e.g. `federation_ship_small_side` |

## The `wv` alias

`wv` is an alias of `wvlet repl`, kept for existing scripts. It takes the same options:

```bash
# Start the REPL (same as a bare `wvlet` on a terminal)
wv

# Run one command and exit
wv -c "from users select count(*)"
```

## Examples

### Typical Development Workflow

```bash
# 1. Write and test queries
wvlet compile -f query.wv

# 2. Run queries against database
wvlet run -f query.wv

# 3. Start the server and its web UI for interactive development
wvlet server --open
```

### CI/CD Pipeline Example

```bash
#!/bin/bash
# ci-validate-queries.sh

# Validate query syntax
find queries -name "*.wv" | while read file; do
  echo "Validating: $file"
  wvlet compile -f "$file"
done
```

### Batch Processing Example

```bash
# Process multiple queries
for query in daily/*.wv; do
  output="${query%.wv}.sql"
  wvlet compile -f "$query" > "$output"
  echo "Generated: $output"
done

# Run all reports
for report in reports/*.wv; do
  name=$(basename "$report" .wv)
  wvlet run -f "$report" --format csv > "output/${name}.csv"
done
```

## See Also

- [Installation Guide](./install.md)
- [REPL Usage](./repl.md)
- [Web UI](./ui.md)
