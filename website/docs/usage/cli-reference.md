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

`compile`, `to_wvlet`, `run`, and `repl` share these options:

| Option | Description |
|--------|-------------|
| `-w <path>` | Working folder (default: current folder) |
| `-f, --file <path>` | Read the query from a file |
| `-t, --target <type>` | Engine: `wvlet` (default for `run` and `repl`), `duckdb` (default dialect for `compile`), `trino`, `snowflake`, ... |
| `-p, --profile <name>` | Use a connection profile from `~/.wvlet/profiles.json` |
| `--catalog <name>`, `--schema <name>` | Override the default engine's catalog and schema |
| `--strict` | Fail compilation on typing errors (`compile`, `to_wvlet`, `run`) |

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
| `--strict` | Fail compilation on typing errors |

**Examples:**

```bash
# Compile inline query
wvlet compile "from users select * limit 10"

# Compile from file
wvlet compile -f queries/analysis.wv

# Compile for specific target
wvlet compile -f query.wv --target trino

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
| `--profile <name>` | Profile to connect with |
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

The `wvlet catalog` commands from `compact-catalog` on take an L-Store database folder, or its `s3://`, `gs://`, or `az://` URI. For an `s3://` database, their `--profile <name>` names an AWS profile, not a wvlet profile as in `catalog import`: the profile in `~/.aws/config` (SSO profiles too), as `with profile:` does in a query; without it, the AWS environment and default profile are used.

```bash
wvlet catalog check s3://my-bucket/warehouse/prod --profile analytics
```

### `wvlet catalog compact-catalog`

Compact an L-Store database's catalog at its latest version: move the statistics of the data files written since the last compaction into a root, and print the root's version, the tables it rewrote, and the rows of `system.roots`. It changes no query result and no data file, and it is the same as `call compact_catalog()` in a query. `wvlet catalog compact` is a deprecated alias, removed in the next release. It works on every CLI (JVM, npm, and native). See [L-Store](../engines/wvlet-engine-lstore.md#compaction).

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
wvlet skill syntax                   # references/syntax.md (also models, testing, cli)
wvlet skill files                    # list the files
wvlet skill install                  # install for Claude Code, Codex, and Pi in this project
wvlet skill install -a claude -g     # install for Claude Code in ~/.claude/skills
wvlet skill install --dir tools      # install into tools/wvlet/
wvlet skill list                     # show installs and whether they are current
wvlet skill remove -a codex --yes    # remove what wvlet installed (--dry-run to preview)
```

### `wvlet install`

*JVM CLI.* Install the JDBC driver of the DuckDB or Snowflake connector, which `wvlet` otherwise downloads the first time a query uses the connector, or the GPU accelerator's cudf (Linux with an NVIDIA GPU). With no name, list them and whether they are installed. The npm `wvlet` accepts the command and says it needs the JVM CLI. See [Adding DuckDB or Snowflake](./install.md#adding-duckdb-or-snowflake) and [GPU Executor](../engines/wvlet-engine-gpu.md#running-it).

```bash
wvlet install duckdb
wvlet install snowflake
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
| `-p, --profile <name>` | Run with a connection profile |
| `--catalog <name>`, `--schema <name>` | Override the default engine's catalog and schema |
| `--format <type>` | Output format: `box` (default, the first 40 rows; on the wvlet engine, results of more than 10,000 rows are not counted to the end) or `csv` (every row of the last result) |
| `--host`, `--port`, `--user`, `--https` | Connect to a Trino coordinator, or with `-t wvlet` to a remote [wvlet server](remote-server.md). Passwords and tokens come from the profile only |
| `--allow-udf-dir <dir>` | Run [script functions](#script-functions) whose files are in this folder (after symlinks). Repeatable (default: none) |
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

A script function runs an executable file (with a shebang line) as a function of a query, on the wvlet engine of the JVM or native CLI:

```wvlet
def score(text: string): double = native 'udf/score.py'
def tokens(text: string): (token: string, pos: int) = native 'udf/tokens.py'

from reviews select text, score(text)
from docs apply tokens(text)
```

- The path is relative to the folder of the `.wv` file, or to the working folder (`-w`) for a query without a file. A row return type makes a table function, used with `apply`.
- The script reads one JSON object per input row on stdin, keyed by parameter name, and writes one line per input line on stdout, in order: a JSON value, or for a table function a JSON array of row objects (`[]` for none). NULL is `null`, NaN and infinities are the strings `"NaN"`, `"Infinity"`, `"-Infinity"`, and dates and timestamps are strings such as `"2026-12-12"`.
- Scripts run only from folders given with `--allow-udf-dir`; otherwise the query fails at compile time. `wvlet repl` and `wvlet build` take the same options.
- Each runs as its own process, never through a shell, in an empty temporary folder, with `PATH` and `LANG` only, and is stopped when the statement ends. A script that exits, answers wrongly, takes more than 60 seconds for a batch, or writes more than 64 MB for one fails the query with `UDF_ERROR`. Each start is logged with the script's path and SHA-256.
- A statement calling a script function runs on the wvlet engine, even when DuckDB, Trino, or Snowflake is the active connector. `wvlet server` runs none.

### `wvlet repl`

Start the interactive [REPL](repl.md). A bare `wvlet` on a terminal does the same.

```bash
wvlet repl [-p <profile>] [-t <engine>] [-c <command>] [-f <file>]
```

`-c` runs a command and exits, `-f` runs the commands in a file and exits.

### `wvlet build`

Build materialized models in dependency order. The npm and Native `wvlet` build one model at a time; see [Model Pipelines](../syntax/model-pipelines.md) for what only the JVM CLI does.

```bash
wvlet build [options]
```

**Options:**

| Option | Description |
|--------|-------------|
| `-w <folder>` | Project folder with .wv files (default `.`: the nearest folder at or above the current folder that holds a [`wvlet.json`](../syntax/model-pipelines.md#projects), else the current folder) |
| `-s, --select <selectors>` | Models to build, comma-separated: `m`, `m+` (with downstream), `+m` (with upstream) |
| `--dry-run` | Print the build order and SQL without running anything |
| `-p, --profile <name>` | Profile to use |
| `-t, --target <engine>` | Engine to use without a profile: `wvlet` (default), `duckdb`, ... |
| `--catalog <name>`, `--schema <name>` | Context catalog and schema; override `target` of `wvlet.json` |
| `--run-store <type>` | *JVM CLI.* Store of run records: `file` (default), `sqlite`, or `postgres` |

**Examples:**

```bash
# Build every materialized model
wvlet build

# Build a model and everything downstream of it
wvlet build -s stg_orders+
```

### `wvlet deploy`

Upload the project (its `wvlet.json` and `.wv` and `.sql` files) to a wvlet server as a new revision, and make it active. See [Deploy a project to a server](../syntax/model-pipelines.md#deploy).

```bash
wvlet deploy --server <url> [options]
```

| Option | Description |
|--------|-------------|
| `-w <folder>` | Project folder (default `.`: the nearest folder at or above the current folder that holds a `wvlet.json`). Its `wvlet.json` must have a `name` |
| `--server <url>` | The wvlet server, e.g. `http://localhost:9090`. Its bearer token is read from `WVLET_SERVER_TOKEN` |
| `-p, --profile <name>` | Without `--server`: a profile whose connector is a wvlet server (`"type": "wvlet"` with `host`, `port`, and `token`) |
| `--commit <sha>` | Git commit to record (default: `GITHUB_SHA`, `CI_COMMIT_SHA`, or `git rev-parse HEAD`) |
| `--deployer <name>` | Deployer to record (default: `GITHUB_ACTOR`, `GITLAB_USER_LOGIN`, or `USER`) |
| `-m, --message <text>` | A note kept with the revision |
| `--no-activate` | Store the revision without making it active |

### `wvlet project`

List the projects deployed to a wvlet server and their revisions, and roll back. Each takes `--server <url>` or `-p <profile>` like `wvlet deploy`, and `--project <name>` (default: the `name` in `wvlet.json`).

| Command | Description |
|---------|-------------|
| `wvlet project list` | Deployed projects with their active and latest revisions |
| `wvlet project revisions` | The project's revisions, newest first: number (`*` marks the active one), time, commit, deployer, `runAs`, files, message |
| `wvlet project rollback <revision>` | Make an older (or any stored) revision active |

### `wvlet import dbt`

Convert a dbt project into a folder of Wvlet models, seeds, and data tests, with a report of what needs a manual fix. See [Migrating from dbt](../syntax/model-pipelines.md#migrating-from-dbt).

```bash
wvlet import dbt <dbt project folder> -o <output folder> [--force]
```

| Option | Description |
|--------|-------------|
| `-o, --output <folder>` | Folder to write the Wvlet project to. It must be empty or missing |
| `--force` | Write into a non-empty folder, overwriting the files the import writes |

### `wvlet server`

*JVM CLI.* Start the wvlet server: it runs queries for remote clients and serves the [web UI](./ui.md). It needs JDK 25 or later, which Homebrew and the platform packages bundle.

```bash
wvlet server [options]
```

**Options:**

| Option | Description |
|--------|-------------|
| `-p, --port <port>` | Server port (default: 9090) |
| `--open` | Open the web UI in a browser (macOS) |
| `--tpch` | Load small demo TPC-H tables |
| `--auth-token <token>` | Require this bearer token on RPC requests (or set `WVLET_SERVER_TOKEN`) |
| `--max-running-queries <n>` | Queries running at once; others wait in the queue (default: half the CPUs) |
| `--max-queued-queries <n>` | Queries waiting to run; submissions past it fail with `RESOURCE_EXHAUSTED` (default: 1000). See [Remote Wvlet Server](./remote-server.md#query-queue-and-logs) |
| `--max-query-memory <size>` | Memory one wvlet-engine query may hold, e.g. `2GB`, before it fails with `RESOURCE_EXHAUSTED` (default: no limit) |
| `--memory-pool-size <size>` | Memory wvlet-engine queries may hold together before queued queries wait (default: 70% of the heap) |
| `--low-memory-killer-delay <duration>` | How long wvlet-engine queries may stay over the memory pool size, with more than one running, before the one holding the most memory fails with `RESOURCE_EXHAUSTED`, e.g. `10s` or `off` (default: `5s`) |
| `--allow-remote <prefix>` | Let queries read remote files under this prefix, e.g. `s3://bucket/sales/` or `https://data.example.com/`. Repeatable (default: nothing remote). See [Remote files](./remote-server.md#remote-files) |
| `--access-policy <file>` | Check queries against the grants in this access policy file (default: none). See [Access control](./remote-server.md#access-control) |
| `--allow-driver-install` | Let queries install a missing JDBC driver (DuckDB, Snowflake) on first use (default: off). See [Adding DuckDB or Snowflake](./install.md#adding-duckdb-or-snowflake) |
| `--projects-dir <folder>` | Folder of the project revisions that [`wvlet deploy`](#wvlet-deploy) uploads (default: `.wvlet/projects` in the server's work folder). Back it up: it is server state, not build output |

**Examples:**

```bash
# Start the server on the default port 9090
wvlet server

# Start on a custom port and open the web UI
wvlet server --port 9000 --open
```


## Configuration

### Profile Configuration

Create profiles in `~/.wvlet/profiles.json` (parsed as JSONC: comments and trailing
commas are allowed, and `${ENV_VAR}` references are expanded from the environment).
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

A connector's `properties` also tune queries that read several connectors: `maxRemoteRows`, `shipRows`, `shipMaxRows`, `shipMaxBytes`, `stagingSchema`, and `copyMaxRows` (see [Federated Queries](federated-queries-reference.md#connector-properties)).

Use profiles with `--profile` option:

```bash
wvlet run -f query.wv --profile production
```

### Environment Variables

| Variable | Description |
|----------|-------------|
| `WVLET_HOME` | Wvlet home directory (default: ~/.wvlet) |
| `WVLET_LOG_LEVEL` | Default log level |
| `WVLET_DB_TYPE` | Default database type |
| `WVLET_NO_DRIVER_INSTALL` | Set to `1` to stop downloading a missing JDBC driver on first use |
| `WVLET_DRIVER_DIR` | Where JDBC drivers are installed (default: ~/.wvlet/drivers) |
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
