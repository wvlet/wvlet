---
title: Wvlet for AI Agents
sidebar_label: For AI Agents
sidebar_position: 1.5
description: How AI coding agents should write Wvlet queries. When to choose Wvlet, a flow-style syntax cheat sheet, a SQL-to-Wvlet mapping table, how to run queries on DuckDB and Trino, and common mistakes to avoid.
keywords: [wvlet, ai agents, llm, sql, flow-style query, cheat sheet, duckdb, trino]
---

# Wvlet for AI Agents

Wvlet is a flow-style query language. It runs queries on its built-in engine and compiles them to SQL for DuckDB, Trino, Snowflake, and Hive. A query starts with `from` and lists one operator per line in the order the data is processed. That makes Wvlet **the query language agents edit well**: adding a filter, a column, or an aggregation is a one-line append, not a rewrite of nested SQL.

This page is written for AI coding agents and the people who prompt them. The whole documentation is also available as plain text at [llms.txt](https://wvlet.org/wvlet/llms.txt) (index) and [llms-full.txt](https://wvlet.org/wvlet/llms-full.txt) (all pages). Every user-facing doc page has a Markdown copy at the same URL with a `.md` suffix.

## How do I give my agent the Wvlet skill?

The Wvlet repository ships an [Agent Skill](https://github.com/wvlet/wvlet/tree/main/plugins/wvlet/skills/wvlet) with the syntax, SQL mapping, test assertions, models, and CLI usage. It is released with the compiler, and CI compiles every example in it (and runs the ones with `test` assertions on DuckDB), so the syntax it teaches matches the current compiler.

In Claude Code:

```text
/plugin marketplace add wvlet/wvlet
/plugin install wvlet@wvlet
```

Every CLI (npm, Homebrew, and the release packages) also embeds the skill of its own version, so agents without plugin support, or offline, read the guide that matches the installed compiler:

- `wvlet skill` prints `SKILL.md`; `wvlet skill syntax` (or `models`, `testing`, `cli`) prints a reference; `wvlet skill files` lists the files.
- `wvlet skill install` installs the skill for Claude Code, Codex, and Pi. Choose agents with `--agent claude,codex,pi`, and install for every project with `--global`. Re-run it after upgrading wvlet to update the skill.

| Agent | Project install | `--global` install |
|-------|-----------------|--------------------|
| Claude Code (`claude`) | `.claude/skills/wvlet` | `$CLAUDE_CONFIG_DIR/skills/wvlet`, or `~/.claude/skills/wvlet` |
| Codex (`codex`), Pi (`pi`) | `.agents/skills/wvlet` | `~/.agents/skills/wvlet` |
| Any other agent | `--dir <path>` writes `<path>/wvlet` | |

`install` records what it wrote in `.wvlet-skill.json`, so it never overwrites a folder you created or a skill you edited (`--force` replaces them). `wvlet skill list` shows each install and whether it is current, and `wvlet skill remove --yes` (or `--dry-run`) removes only what wvlet installed. Add `--json` for machine-readable results.

## When should I choose Wvlet?

Choose Wvlet when:

- You build a query step by step, or keep changing one: each step is a line you can add, remove, or reorder without touching the rest.
- You need the same logic on more than one engine. Wvlet generates engine-specific SQL for DuckDB, Trino, Snowflake, and Hive.
- You want reusable, testable query modules: `model` definitions, `val` constants, and `test` assertions live next to the query in `.wv` files.
- You explore local files (Parquet, CSV, JSON) on the built-in Wvlet engine, with no database to set up.

Plain SQL is fine when the project already standardizes on SQL files, a tool only accepts SQL, or the query is a single short `SELECT`. Wvlet can still help there: `wvlet compile` turns a `.wv` file into SQL you can hand to any tool.

## Why do flow-style queries suit agents?

- **Line-local edits.** Each line is one operator (`where`, `add`, `group by`, `agg`, `order by`, ...). A change touches the lines it is about, which keeps diffs small and reviews easy.
- **Append-only growth.** The output of each line feeds the next one, so you can extend a working query by appending a line and check the result after every step.
- **Reading order is execution order.** `from` comes first and `select` comes last (or not at all), so there is no need to jump between `SELECT`, `FROM`, `GROUP BY`, and `HAVING` to understand a query.

```wvlet
from orders
where status = 'paid'
group by customer_id
agg amount.sum as total
where total > 100        -- filter groups (SQL HAVING)
order by total desc
limit 10
```

## Syntax cheat sheet

Keywords are lower-case. Each operator takes the output of the previous line as its input.

| Operator | What it does | Example |
|----------|--------------|---------|
| `from` | Read a table, a file, or inline values | `from orders`, `from 'data.parquet'` |
| `import` / `use` | `import` names a module or a database by path; `use` switches the current connector, schema, imported database, branch, or device, with an explicit kind (`use connector c`, `use schema s`, `use database prod`, `use branch b`, `use device gpu`); bare `use x` is a shorthand; connectors, imported databases, and devices never share a name (a profile can't name a connector `system`, `tpch`, `tpcds`, `gpu`, or `cpu`, and an import alias can't be a connector name) | `import lib.models`, `import database 'data/prod'` (alias `prod`, from the path), `use database prod` |
| `where` | Filter rows; repeat it as often as needed | `where status = 'paid'` |
| `select` | Choose output columns (optional) | `select id, amount` |
| `select distinct` | Unique rows of the selected columns | `select distinct status` |
| `add` | Add a computed column on the right; `add to left` puts it first | `add amount * 1.1 as with_tax`, `add to left id * 100 as key` |
| `exclude` | Drop columns | `exclude status, amount` |
| `rename` | Rename a column | `rename amount as price` |
| `shift` | Move columns to the left | `shift amount` |
| `group by` | Group rows by keys | `group by customer_id` |
| `agg` | Add aggregations to the group keys | `agg _.count as n, amount.sum as total` |
| `where` after `agg` | Filter groups | `where total > 100` |
| `order by` | Sort rows | `order by total desc` |
| `limit` | Keep the first n rows; n may be a val, model argument, or `def` parameter | `limit 10`, `limit n` |
| `count` | Count all rows | `from orders count` |
| `dedup` | Remove duplicate rows | `select status dedup` |
| `sample` | Random sample | `sample 1000` |
| `sample rendezvous (p%) by keys` | Sample n% of the key values (all their rows), the same keys in every relation; for joins and differential privacy | `sample rendezvous (10%) by user_id` |
| `sample rendezvous (k) by keys` | At most k rows per key value, chosen by a seeded row hash (user-contribution bounding; wvlet engine only) | `sample rendezvous (3) by user_id` |
| `apply` | Apply a query fragment (`def name = where ...`), a built-in operator below, or a table function an embedding application registered or a script runs (rows per input row, with its columns) to the rows so far; the operator's output is the next line's input | `apply is_adult`, `apply reachable(manager, employee)` |
| `connected_components(src, dst)` | Group linked ids: one `(node, component)` row per node of the undirected graph of the edge rows, `component` being its component's smallest node; rows with a NULL endpoint are dropped, so list a lone id as `(id, id)`; wvlet engine and DuckDB (Trino, Snowflake, Hive fail at compile time) | `from links apply connected_components(email, device)` |
| `reachable(src, dst)`, `reachable(src, dst, max_depth = n)` | Walk the directed graph of the edge rows (`src` → `dst`): one `(origin, node, depth)` row per pair linked by one or more steps, `depth` being the shortest number of steps (long); a `where` on `origin` right after it picks the start nodes before walking; cycles end; rows with a NULL endpoint are dropped; wvlet engine and DuckDB, Trino and Snowflake only with `max_depth`, Hive fails | `from org apply reachable(manager, employee) where origin = 'ann'` |
| `interval_depth(start, end)` | Open intervals over time: one `(at, depth)` row per distinct start or end, `depth` being how many `[start, end)` intervals cover `[at, next at)`; NULL or empty intervals are dropped; all engines | `from jobs apply interval_depth(started_at, ended_at)` |
| `interval_merge(start, end)` | Merge overlapping or touching `[start, end)` intervals into `(start_at, end_at, intervals)` ranges; all engines | `from jobs apply interval_merge(started_at, ended_at)` |
| `extend X as edge[A] = { def edge_src = ...; def edge_dst = ... }`, `extend X as interval[A] = { def interval_start = ...; def interval_end = ... }` | Name the columns an operator takes; each def is an expression over the columns, of type `A` (orderable for `interval`); then `connected_components`, `reachable`, `interval_depth`, and `interval_merge` need no column arguments on rows of X: a table, model, or `val` table named X, or rows after `cast as X` | `extend job_run as interval[timestamp] = { def interval_start = created_at; def interval_end = finished_at }` |
| `cast as X` | Give the rows the mapping X; keeps every column, changes no SQL; holds through `where`/`order by`/`limit`, ends at `select`/`join`/`agg` | `from job_runs cast as job_run apply interval_depth` |
| `join` / `left join` | Join another relation | `join customers on orders.customer_id = customers.id` |
| `concat` | Union all rows of another query | `concat { from archived_orders }` |
| `with` | Name a subquery | `with paid as { from orders where status = 'paid' }` |
| `model` | Define a reusable query | `model paid_orders = { from orders where status = 'paid' }` |
| `model ... with { materialized: ... }` | Persist a model as a `table`, `incremental` table, or `view` with `wvlet build` | `model daily with { materialized: 'table' } = { from orders ... }` |
| `val` | Define a constant or an inline table | `val t(id, name) = [[1, 'a'], [2, 'b']]` |
| `save to` / `append to` | Write a table, a file, or an Iceberg folder | `save to daily`, `save to 'out.parquet'`, `save to 'lake/t' with format: 'iceberg'` |
| `test` | Assert on the result | `test _.size should be 10` |
| `show versions in` | List the versions that changed a table of an L-Store database, newest first: `version`, `time`, `change` (create, append, replace, update, alter, rename, properties, rewrite), `row_count`, `author` (wvlet engine) | `show versions in orders` |
| `at version` / `at snapshot` | Read a table of an L-Store database as of a version (wvlet engine) | `from orders at version 120`, `from orders at snapshot month_close` |
| `for … in … { … }` | Repeat statements once per value of an array, `range(a, b)`, or a `(query)`; `until (<query>)` stops after the first iteration where that query returns a row | `for i in range(1, 10) until (from passes where pass = i and changed = 0) { run flow step(pass = i) }` |
| `transaction { … }` | Commit the block's writes to one L-Store database at one version; a failed `test` or an error in it publishes nothing (SQL: `BEGIN; … COMMIT;`) | `transaction { from a save to t1; from t1 test _.size should not be 0 }` |
| `call export_iceberg` | Write an L-Store table as a read-only Iceberg table under `iceberg/<table>/` of the database (a branch's under its folder; local or object store), for DuckDB's `iceberg_scan`, Trino, Spark, or Snowflake; without `version:` it follows the table's writes and transaction blocks (wvlet engine) | `call export_iceberg('orders')`, `call export_iceberg('orders', version: 120)`, `call drop_iceberg_export('orders')` |
| `create branch` / `use branch` / `at branch` | Work on a branch of an L-Store database, whose writes stay off `main` (wvlet engine) | `create branch exp`, `use branch exp`, `from orders at branch main`, `show branches`, `drop branch exp` |

User-defined functions run the user's own code on the wvlet engine only (`wvlet compile -t duckdb` of a call fails, a statement calling one runs on the engine whatever the active connector, and `wvlet server` runs none); see [User-Defined Functions](syntax/user-defined-functions.md). A host application registers them, with no `.wv` declaration: Python `conn.create_function("score", score)` or `conn.create_table_function("tokens", Tokens)` (a class whose `eval` yields rows; `kind="arrow"` passes `pyarrow` arrays per batch), JVM `engine.registerFunction(UserFunction.scalarRows(...))`, JDBC `conn.unwrap(WvletConnection.class).registerFunction(...)`, C `wvlet_engine_create_function`. A script function runs an executable file from the JVM or native CLI: `def score(text: string): double = native 'udf/score.py'` (relative to the `.wv` file's folder), called as `score(text)`, or with a row return type `(token: string, pos: int)` applied as `apply tokens(text)`. It reads one JSON object per input row (keyed by parameter name) and writes one line per input line: a JSON value, or a JSON array of row objects for a table function. Scripts run only from folders given with `--allow-udf-dir <dir>` (`wvlet run`, `repl`, `build`), see only `PATH` and `LANG` unless `--udf-env NAME` passes a variable, and `--udf-launcher "<command>"` runs them under a sandbox (see [UDF security](syntax/udf-security.md)). A failing function is `UDF_ERROR`; a disallowed one is `PERMISSION_DENIED`.

In a call, `f(x = v)` names an argument only if `def f` declares a parameter `x`. Otherwise it is a comparison, as in SQL: `count_if(status = 'F')`. Parenthesize it to always compare: `f((x = v))`. `f(x => v)` (or `:=`) always names an argument, including those of the target database's functions and macros.

`exclude`, `rename`, and `shift` on a table with no known schema (e.g. `wvlet compile` without a catalog) compile to `* exclude (...)` / `* rename (... as ...)` on DuckDB and Snowflake (BigQuery: `* except`, no rename); other SQL targets such as Trino fail at compile time, so give the table a schema or `select` the columns.

Expressions:

- Strings use single or double quotes: `'paid'` and `"paid"` are both string literals. Quote identifiers with back quotes: `` `order id` ``.
- Comparison: `=`, `!=`, `<`, `<=`, `>`, `>=`, `is null`, `is not null`, `in (...)`, `between ... and ...`, `like`. Logic: `and`, `or`, `not`.
- Aggregations: `_.count` counts rows in a group, and `column.count` its values that are not NULL; `column.sum`, `.avg`, `.min`, `.max`, `.count_distinct` aggregate a column. SQL functions such as `count(*)` and `sum(x)` also work. A row method may come before the aggregation: `price.round(0).sum`, `name.lower.count_distinct`, `x.count_if(x.abs > 5)`.
- Units: `n.bytes.pretty` (`1.46MB`), `t.millis.pretty` (`1.50s`), `n.pretty_count` (`1.50M`); convert with `n.megabytes.to_gigabytes`; read text with `'2.5GB'.to_data_size.to_bytes`, `'2.5h'.to_duration.to_minutes`, `'1.5M'.to_count` (`try_to_*` gives NULL on other text). Calculate and aggregate before adding the unit: `x.sum.bytes.pretty`. Elapsed times are `duration` values (SQL's interval): compare them with durations (`t > 1.seconds`).
- Casts: `amount::int`, `'2026-01-01'::date`. A length of time (SQL's `interval`) is a `duration`: `ts - '7 days':duration`.
- Conditionals: `if x > 0 then 'pos' else 'neg'`, or `case when x > 0 then 'pos' else 'neg'` (no `end`).
- String interpolation: `s"order-${id}"`. `'a' + x` concatenates when either side is a string. In both, non-strings are cast and NULL counts as `''` (unlike SQL `||`).
- Window functions: `row_number() over (partition by customer_id order by amount desc)`.
- Arrays: `xs.transform(x -> x * 2)`, `xs.filter(x -> x > 0)`, `xs.reduce((a, b) -> a + b)`, `xs.reduce(init, (acc, x) -> ...)`, `xs.exists(x -> x > 0)`, `xs.forall(x -> x > 0)`, and `xs.zip_with(ys, (x, y) -> x * y)` take a lambda, and chain like Scala collections. The lambda parameter has the array's element type, so `names.filter(s -> s.length > 3)` calls the string `length`.
- Ids: `uuid`, `uuidv7` (time-ordered), and `nanoid` / `nanoid(10)` give a new string per row; `id.to_base62` shortens a `uuid` to 22 characters and `s.from_base62` restores it; `s.to_uuid` makes a `uuid` from a string. NanoId and Base62 run on the wvlet engine only.
- Comments: `-- line comment`. `---` starts a Markdown doc comment block.

See the [Query Syntax reference](./syntax/query-syntax.md) for every operator.

## SQL to Wvlet mapping

| SQL | Wvlet |
|-----|-------|
| `SELECT * FROM t` | `from t` |
| `SELECT a, b FROM t WHERE c > 0` | `from t where c > 0 select a, b` |
| `SELECT x AS y FROM t`, `SELECT x y FROM t` | `from t select x as y` or `from t select y = x` (no implicit alias; `as` is required) |
| `SELECT *, x * 2 AS y FROM t` | `from t add x * 2 as y` |
| `SELECT DISTINCT a FROM t` | `from t select distinct a` |
| `SELECT COUNT(*) FROM t` | `from t count` |
| `SELECT k, COUNT(*) AS n FROM t GROUP BY k` | `from t group by k agg _.count as n` |
| `... GROUP BY k HAVING SUM(v) > 10` | `group by k agg v.sum as s where s > 10` |
| `SELECT COUNT(DISTINCT u) FROM t` | `from t agg u.count_distinct as users` |
| `... ORDER BY n DESC LIMIT 10` | `order by n desc limit 10` |
| `FROM a JOIN b ON a.id = b.a_id` | `from a join b on a.id = b.a_id` |
| `FROM a LEFT JOIN b ON ...` | `from a left join b on ...` |
| `q1 UNION ALL q2` | `q1 concat { q2 }` |
| `WITH x AS (q) SELECT ... FROM x` | `with x as { q } from x ...` |
| `CAST(x AS INT)` | `x::int` |
| `CASE WHEN c THEN a ELSE b END` | `if c then a else b` |
| `SELECT EXISTS (SELECT 1 FROM r WHERE r.k = t.k) AS e FROM t` | `from t select exists { from r where r.k = t.k } as e` |
| `VALUES (1, 'a'), (2, 'b')` | `val t(id, name) = [[1, 'a'], [2, 'b']]` then `from t` |

To convert an existing SQL query, run `wvlet to_wvlet "<sql>"`. For example, `wvlet to_wvlet "select status, count(*) as n from orders group by status having count(*) > 1"` prints:

```wvlet
from orders
group by status
where count(*) > 1
select status, count(*) as n
```

## How do I run Wvlet?

`wvlet` is the single command of every distribution, with the same options everywhere. Install it with Homebrew (`brew install wvlet/wvlet/wvlet`), which sets up its Java runtime and adds the `wv` alias, `flow`, `catalog`, `server`, parallel builds with run records, and the JDBC connectors; without Homebrew, use a release package (the portable one runs on your JDK 17+, and its `wvlet server` needs JDK 25+). npm (`npm install -g @wvlet/cli`, Node.js 22+) also provides `wvlet version`, `compile`, `to_wvlet`, `run`, `repl`, `build`, `skill`, `import dbt`, `catalog compact-catalog`, `catalog rewrite-files`, `catalog export-iceberg`, and `catalog check`. DuckDB (`-t duckdb`) and Snowflake on the JVM CLI download their JDBC driver on first use (checked against a pinned SHA-256, into `~/.wvlet/drivers`); `wvlet install duckdb|snowflake` installs one ahead of time, `wvlet install` lists them, `WVLET_NO_DRIVER_INSTALL=1` turns the download off, and `wvlet server` downloads only with `--allow-driver-install`; see [Adding DuckDB or Snowflake](./usage/install.md#adding-duckdb-or-snowflake). The npm `wvlet` bundles no DuckDB: `-t duckdb` there needs a system libduckdb (e.g. `brew install duckdb`) or `WVLET_LIBDUCKDB`. On Linux with an NVIDIA GPU, `wvlet install gpu` (`--classifier cuda12|cuda13|cuda12-arm64|cuda13-arm64` to pick the cudf build) makes `wvlet run` and the REPL offload engine joins and aggregations to the GPU; `use device cpu` and `use device gpu` (short: `use cpu`, `use gpu`) switch the following queries of a script or session (on the wvlet engine only), a connector's `gpu: false|true` sets the default (`wvlet server` needs `gpu: true`), and `WVLET_GPU=off` skips the plugin; see [GPU Executor](./engines/wvlet-engine-gpu.md#running-it). The commands:

- `wvlet repl`: an interactive shell (REPL); a bare `wvlet` on a terminal opens it too, and `wv` is an alias on the JVM CLI. `wvlet repl -c "from 'data.csv' count"` runs one query and exits. In the REPL, a line starting with `!` (e.g. `! ls data/`) runs a shell command. Without a terminal, a bare `wvlet` prints the version, so it never waits for input.
- `wvlet`: batch commands.
  - `wvlet run "from 'data.parquet' limit 10"` runs a query; `wvlet run -f query.wv` runs a file. The default box output shows 40 rows, and a footer such as `10,000+ rows` means the total was not counted (use `agg _.count`). `--format csv` prints every row of the last result, and a failed `test` exits with status 1.
  - `wvlet compile -f query.wv` prints the generated SQL; add `--target trino` (or another engine) to choose the SQL dialect.
  - `wvlet to_wvlet "<sql>"` converts SQL to Wvlet.
  - `wvlet import dbt <dbt project> -o <folder>` converts a dbt project into a folder of Wvlet models (`models/<name>.wv` with the dbt materialization), seeds as values (`seeds/`), and data tests as `test _.size should be 0` queries (`tests/<model>.wv`); it renders `ref()`, `source()`, `var()`, `config()`, `{% if %}`/`{% for %}`/`{% set %}`, and project macros, and removes `is_incremental()` blocks. An incremental model's `unique_key` becomes its key (`type <model>_key` with `any primary key` columns that the model `extends`). What it can't convert stays as a commented-out `TODO(dbt)` listed in `dbt-import-report.md`, with the model definition to write and the relations it reads; `wvlet skill show dbt-migration` prints the guide for rewriting them. `--force` writes into a non-empty folder. See [Migrating from dbt](./syntax/model-pipelines.md#migrating-from-dbt).
  - `wvlet build` builds materialized models in dependency order (the npm and Native CLIs build one model at a time, don't enforce `timeout`, and record no runs); `wvlet build -s m+` builds `m` and its downstream models, and `--dry-run` prints the SQL. An `incremental` model is skipped (`no data`) while its definition and its source tables in the build's L-Store databases (one per schema under `target/lstore`) are unchanged; when a source changed, a model that only scans, filters, projects, `concat`s, and inner-joins applies just the changed rows (`incremental (N changes)`), and one ending in an aggregation or `distinct` updates only the changed groups (merging appended rows into count/sum/min/max, recomputing other aggregates per changed group); `model m extends k with { materialized: 'incremental' }` applies changes by the `primary key` columns of declaration `k` (a build fails on a duplicate or missing key); others are rebuilt with a reason (`full (first build)`, `full (orders changed, left join has no delta rule)`, ...); models on Iceberg, in-memory tables, or SQL engines, reading files or an imported database, or calling `random()`, `uuid()`, and the like are always rebuilt; `current_date`, `current_timestamp`, and `now()` read the build's start time and, in one filter (`where d > current_date - '7 days':duration`), form a time window whose moves delete the rows leaving it and insert those entering it (elsewhere they rebuild the model); `--full-refresh` rebuilds them all. A dependency cycle among materialized models (including a model reading itself) is an error. A `wvlet.json` (JSONC: `{"name": "finance_etl", "target": {"catalog": "prod", "schema": "finance"}, "runAs": "svc"}`, all keys optional; `name` is a letter or `_`, then letters, digits, `_`) marks a project root: without `-w`, `wvlet build` and `wvlet flow` use the nearest folder at or above the current one holding it (`target/` goes there), and its `target` (the catalog/schema to write into, not the engine of `-t, --target`) is the default that `--catalog` / `--schema` override; `runAs` is for servers; `wvlet run`, `compile`, and the REPL ignore it; no `wvlet.json` works as before. See [Model Pipelines](./syntax/model-pipelines.md).
  - `wvlet flow session list` lists recorded flow runs (JVM CLI), and `wvlet flow session show <run_id>` prints each stage's state, attempts, duration, and row count. A missing value was not recorded: it is unknown, not 0. See [flows](./syntax/flow.md).
  - `wvlet cluster worker --coordinator http://<host>:<port>` (JVM CLI) joins a distributed engine cluster as a worker process, with the cluster token in `WVLET_CLUSTER_TOKEN` (or on stdin with `--token-from-stdin`, exiting when stdin closes); `--slots`, `--advertise <host>`, `--port`, and `--spool-dir` set its task threads, the host name others reach it by, its page port, and where it spills pages. Running queries on a cluster from the CLI is not available yet.

Engines:

- **wvlet** is the default engine of `wvlet run` and the REPL (no `-t` or `-p` needed). It is the in-process columnar engine: it executes Wvlet plans directly on Parquet, JSON, CSV, and Iceberg files with no DuckDB, on every CLI including the npm and native ones. It also reads single Parquet, CSV, and JSON files and Iceberg tables on https and S3 (`from 's3://bucket/x.parquet'`; an Iceberg table by its `metadata.json` URL or folder, an https folder only with `metadata/version-hint.text`) with the AWS CLI's credentials (a `wvlet` connector's `s3Region`, `s3Endpoint`, `s3PathStyle`, and `s3Anonymous` override the AWS environment); CSV and JSON files (up to 64 MB) are read whole; presigned URLs and remote writes are not supported, and a `wvlet server` reads remote files only under its `--allow-remote <prefix>` options. Register tables by name with a `wvlet` connector's `dataDir` / `tables` properties; `prepareTPCH: true` (with `tpchScaleFactor`, default 0.01) registers generated TPC-H tables, and `prepareTPCDS: true` (with `tpcdsScaleFactor`, default 0.01, up to 10) TPC-DS tables (one of the two per connector); with no setting, `from tpch.sf1.lineitem` or `tpcds.tiny.store_sales` reads the same generated tables (schema `tiny` is scale factor 0.01, `sf<n>` is n, as in Trino; `show catalogs` lists `tpch` and `tpcds`, and `show schemas in tpch` lists `tiny` and `sf1` up to `sf1000`, `tpcds` up to `sf10`); their values differ from `dbgen` / `dsdgen`'s. `save to`, `append to`, and `delete` work on in-memory tables, and `save to` / `append to` write Parquet, CSV, and JSON files and Iceberg tables (`save to 'dir' with format: 'iceberg', partition_by: 'c'` creates one, e.g. from Parquet files, or replaces its rows with a new snapshot, `append to 'dir'` adds a snapshot; local folders only); `create table` / `drop table` / `truncate` / `create` and `drop schema` / `reshape t { add c: type; rename a as b; exclude c; cast c as type; set c not null; drop c not null; set c = value; drop c default }` / `rename table` / SQL `alter table` work too; views and `update` aren't supported yet, and flows and `wvlet build` run on it by default. Tables are in memory unless the connector sets a `warehouse` folder: then each table persists across sessions as an Iceberg table at `<warehouse>/<schema>/<table>`, with atomic commits, copy-on-write `delete` / keyed `append`, `rename table` (keeps the current snapshot only), and optional `keepSnapshots: N` to expire older snapshots and their files. With `"lstore": "<folder>"` instead, tables live in an L-Store database whose commits are numbered versions: `show versions in t` lists the versions that changed `t`, `from t at version 120`, `create snapshot s` then `from t at snapshot s`, `create table t2 clone t [at version 120]`, and `from system.tables` (each table's latest `version` and `row_count`; also `columns`, `partitions`, `partition_stats`, `partition_sets`, `partition_set_stats`, `snapshots`, `commits`, `dropped_tables`, `catalogs`, `branches`, and `roots`, the latest root that compaction wrote; the database compacts by itself after writes, and `call compact_catalog()`, `call prod.compact_catalog()`, or `wvlet catalog compact-catalog <path>` compacts now (`compact` is a deprecated alias, removed in the next release), returning one row whose `content` is `{"root":<version>,"tables":[...]}`, outside `transaction` blocks; `call rewrite_files('t'[, sort_by: 'c1,c2', small_bytes: n, target_bytes: n])` (no table: every table) or `wvlet catalog rewrite-files <path> [t]` merges a table's data files under 32 MB into files of up to 128 MB, sorted by `sort_by` (kept as table property `rewrite.sort_by`), as a new version that `show versions` calls `rewrite`, returning `{"tables":[{"table","version","files_before","files_after","bytes_before","bytes_after","files_merged"}]}`; it never conflicts with appends, and a write rewrites a table by itself once it has more than 32 small files; `call check()`, `call prod.check()`, or `wvlet catalog check <path>` checks the whole database (log checksums, every data file's size and CRC32, partition sets, and roots against replay) and returns `status` `ok` or `failed` with a JSON report of the state hash and issues, and the CLI fails on an issue; data files are synced before their commit, and a read of a truncated or missing data file fails with `CORRUPTED_DATA_FILE`; versions older than the retention window (7 days, and at least the latest version; `call set_retention(days: 30, versions: 5)`, or `table: 't'` for one table) expire after writes (once after a `transaction` block or `wvlet build` commits; connector properties `lstoreExpiryBytes` / `lstoreExpiryFiles` set how much retired data triggers it, default 256 MB / 1,000 files) or with `call expire()` / `wvlet catalog expire <path>`, which delete the files no retained version, snapshot, or branch reads, so reading an expired version fails with `VERSION_EXPIRED` and `show versions` marks it `expired`; expiry also deletes the log entries of expired versions older than 3 days (older wvlet releases then refuse the database with `UNSUPPORTED_LOG_FORMAT`) and removes garbage older than 3 days (files of failed or discarded writes, stale staged changes, dropped branches' logs, superseded roots), and `call remove_orphans()` / `wvlet catalog remove-orphans <path>` does only that; `restore table t` restores the latest dropped `t` with its versions (`as t2` under another name, `at version 120` the table named `t` then, which also rolls a live table back), as a new version, and `from system.dropped_tables` lists the dropped tables still restorable; the latest drop of each name stays restorable for 7 days whatever the window (`call set_retention(dropped_days: 30)`, `0` turns it off), and after that `restore table` fails with `VERSION_EXPIRED`; `restore` is not reserved, so tables and columns can still be named `restore`; `call q.p()` calls procedure `p` of database `q` when `q` is imported, else tool `p` of connector `q`); the catalog keeps each data file's min, max, and null count per column, so a filtered scan reads only the files that can match without opening the others, and a write whose file rows would exceed 64 KB of log lists them in one Parquet partition set; `reshape` / SQL `alter table` adds, drops, renames, or widens (`int` to `long`) columns of an L-Store table without rewriting its data files (files record column ids; once a database has such a change, older wvlet releases refuse it with `UNSUPPORTED_LOG_FORMAT`), while an added column with a default or `not null` and other type changes rewrite them; see [L-Store](./engines/wvlet-engine-lstore.md). L-Store databases work on every CLI (JVM, npm, and native), not in the browser playground, in local folders or under `s3://`, `gs://`, or `az://` prefixes (`create database 's3://bucket/prefix/prod' as prod [if not exists] with profile: 'aws-profile'`; options `profile`, `region`, `endpoint`, `path_style` are for S3, credentials never go in the query, GCS and Azure use their default credentials, `wvlet catalog <command> s3://… --profile <aws-profile>` takes the same profiles (without `--profile`, the AWS environment), and a server opens only URIs under its `--allow-remote` prefixes); a commit on S3 takes tens of milliseconds, and concurrent writers share commits. `create database 'path' as dev` makes another database (an error if the folder holds one) and `import database 'path/prod'` names one that exists (`CATALOG_NOT_FOUND` if none; short form `import 'path' as prod`); without `as`, both take the alias from the path's last part (`'data/prod'` is `prod`, `'a.duckdb'` is `a`), and a part that isn't a plain name is a syntax error asking for `as`; `create database 'path' as dev if not exists` does either, so one script works on its first and later runs (re-running it in a session is a no-op); their tables are `prod.main.t` (also `prod.t`, since a database has only schema `main`; an alias can't also name a schema of the connector), `use database prod` (short: `use prod`) makes it the current database (`t` then names `prod.main.t`; `use database wvlet` returns; an alias that isn't imported is `CATALOG_NOT_FOUND`), `show databases` (or `show catalogs`, which also lists `tpch` and `tpcds`), `show schemas`, `show tables in prod`, and `from system.catalogs` (L-Store databases only) list them (after `use prod`, `show tables` lists prod's), and a write to an alias that isn't imported is an error. `import` and `create database` of an L-Store database work under any connector: while Trino or Snowflake is active they open on the profile's wvlet engine, `prod.main.t` still resolves, and a query reading only such tables runs on the engine (joined with the active connector's tables on the wvlet engine; DuckDB attaches `import database '<file>' as x` itself). `import` and `use` take no version: read at a version with `from t at version n`. `create branch exp [at version 120]` forks the connector's database without copying, `use branch exp` reads and writes it (its commits stay off `main`), `from t at branch main` reads another branch, `show branches` lists them with each one's `last_commit_millis` and the `own_files` / `own_bytes` only it holds (what `drop branch` frees, so forgotten branches are easy to find), and `drop branch exp` drops one; branches aren't merged. `"lstoreSchemas": "<folder>"` keeps one L-Store database per schema at `<folder>/<schema>` (`save to marts.t` creates `<folder>/marts`); `wvlet build` and flows default to it in `target/lstore`. `wvlet build` on L-Store commits all its models at one version per database when the build ends, and a failed build publishes none. `transaction { … }` stages the writes of its statements to one database and commits them at one version at the block's end; statements in it read its own writes, a failed `test` or an error discards them all, a conflicting concurrent commit re-runs the block up to 3 times, and blocks don't nest; `run flow` in a block commits the `save to` / `append to` writes that end its stage bodies (`stage s = from x append to t depends on a`) (on DuckDB and Snowflake it compiles to `BEGIN TRANSACTION; … COMMIT;`). With `--host`, `-t wvlet` connects to a remote wvlet server instead; the server (`wvlet server`, which replaced `wvlet ui`; `--open` opens its web UI) lists queries with their plans and memory (`listQueries`, `getQueryDetail`, `getClusterInfo`), caps running and queued queries with `--max-running-queries` / `--max-queued-queries` and rejects submissions past the queue with `RESOURCE_EXHAUSTED`; `--max-query-memory 2GB` fails an engine query whose tables and buffered results exceed it with `RESOURCE_EXHAUSTED`, and queued queries wait while engine queries hold more than `--memory-pool-size` (default 70% of the heap); when they stay over it for `--low-memory-killer-delay` (default `5s`, `off` disables) with more than one running, the query holding the most memory fails with `RESOURCE_EXHAUSTED`. Queries compiled for the engine may call only standard library functions and the functions the engine binds: a DuckDB-only function such as `array_unique(a)` fails at compile time with `FUNCTION_NOT_FOUND`, naming the standard library function to use when the name belongs to another engine (e.g. Trino's `approx_distinct` → `count_approx_distinct`); otherwise use `-t duckdb`. To declare keys of Parquet files for join planning, write a sidecar `<name>.keys.json` next to `<name>.parquet` (or `_keys.json` in a folder) with `primaryKey`, `uniqueKeys`, and `foreignKeys`; there is no DDL for it. See [Wvlet Engine](./engines/wvlet-engine.md).
- **DuckDB** (`-t duckdb`, `wvlet repl -t duckdb`, or a `"type": "duckdb"` profile) is needed for `execute sql"..."` statements, `.duckdb` files, DuckDB extensions, and table functions such as `read_csv(...)`. `wvlet compile` emits DuckDB SQL by default. `wvlet build` and `wvlet flow` run on the wvlet engine by default (tables persist in L-Store databases in the project's `target/lstore/<schema>`, or in Iceberg when the `wvlet` connector sets a `warehouse`; the wvlet engine inlines `view` models into the models that read them; `-t duckdb` creates real views). See [DuckDB](./engines/duckdb.md).
- **Trino**, **Snowflake**, and others are configured as profiles in `~/.wvlet/profiles.json` and selected with `--profile <name>`. See [Trino](./engines/trino.md) and [Connectors](./usage/connectors.md). On the JVM CLI a query may name tables of any connector of the profile (`from td.www_access join dev.main.labels`) without `use` (a federated query): tables all on one connector run there whole, and tables on several connectors are joined by the wvlet engine, which sends each connector a query over its own tables with the query's filters, columns, limits, and same-connector joins and aggregations (comparisons of floats, `timestamp with time zone`, `/`, `avg`, `order by`, and function calls stay on the engine; remote `timestamp with time zone` columns can be returned but not compared, joined, grouped, or sorted on). `explain` shows where a statement runs, the SQL sent to each connector with its estimated rows, and `-- ships` lines for inputs that may be sent into a connector's query. It reads at most 1,000,000 rows from a Trino or Snowflake connector unless the connector's `properties` set `maxRemoteRows` (`0` turns it off), and fails before any remote query starts when a connector estimates more. A small join input from elsewhere (at most `shipMaxRows`, 1,000 rows, and `shipMaxBytes`, 256 KB of SQL, properties of the receiving connector) is sent into the remote table's query as `VALUES`, so the join and aggregation run there; rows of another connector or a source are sent only with that connector's `"shipRows": true`, since sent rows land in the remote's query history. Otherwise the small side's join keys are sent as `where k in (...)`. `from sql"..." in td` (also as a join input) sends raw SQL to connector `td` unparsed, and `model m in td = { ... }` runs the model's body on `td` as one query, compiled for its dialect (`wvlet build` materializes it there; inputs from elsewhere are sent into it as `VALUES` within those limits, else copied into a temporary table on `td` that is dropped when the statement ends: always on DuckDB, on Trino and Snowflake only when the connector's `properties` set `"stagingSchema": "<catalog>.<schema>"` (up to `copyMaxRows`, 1,000,000); otherwise it fails naming the input, its rows, the limits, and `stagingSchema`). `WVLET_FEDERATION_DISABLED=federation_ship_small_side,...` turns federation steps off by name. Not yet: federated queries on the npm and native CLIs, and `save to` / `append to` of another connector's tables (run `use <connector>` first). See [Federated Queries](./usage/federated-queries.md) and its [reference](./usage/federated-queries-reference.md). Flow stages use the same keyword: `stage s in td = ...` (`stage s on td` is a syntax error). Stored tables can't be pinned (`from duck.t in td` is an error).
- To check a query without a database, run `wvlet compile`: syntax errors are reported with the line and column.

## Common mistakes agents make

| Mistake | Fix |
|---------|-----|
| Starting with `select ... from t` | Start with `from t`; put `select` at the end, or omit it. |
| `==` or `<>` for comparison | Use `=` and `!=`. |
| `HAVING` after `GROUP BY` | Use `where` after `agg`. |
| `UNION` / `UNION ALL` | Use `concat { ... }`. Wvlet has no duplicate-eliminating `union`; add `dedup` if needed. |
| `CASE ... END` | `case` has no `end`: `case when c then a else b as col`. Or use `if c then a else b`. |
| `// comment` | `//` is integer division. Use `-- comment`. |
| Double quotes for column names, as in SQL | `"x"` is a string literal. Use back quotes: `` `x` ``. |
| `_.count_distinct(col)`, `_.max_by(a, b)` | Call the function on the column: `col.count_distinct`, `a.max_by(b)` (or SQL `count(distinct col)`, `max_by(a, b)`). |
| Upper-case keywords (`FROM`, `WHERE`) | Keywords are lower-case: `from`, `where`. |
| Rewriting the whole query to add a step | Append a line: another `where`, `add`, or `agg` after the existing ones. |

## How do I keep queries correct?

- Put `test` assertions after a query in a `.wv` file, for example `test _.size should be 10` or `test _.columns should contain 'user_id'`. `test _.rows should be {[2], [1]}` ignores the order of rows, and `should be exactly` also compares types. `test _.error should contain 'text'` expects the query to fail. See [Test Syntax](./syntax/test-syntax.md).
- Compile before running against a remote engine: `wvlet compile -f query.wv --target trino`.
- Build long queries incrementally: run the first lines, check the output, then append the next operator.
