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

**Check the installed version** with `wvlet --version`. This page and the other pages describe the newest code, and mark what the newest release doesn't have.

## How do I give my agent the Wvlet skill?

The Wvlet repository ships an [Agent Skill](https://github.com/wvlet/wvlet/tree/main/plugins/wvlet/skills/wvlet) with the syntax, SQL mapping, test assertions, models, and CLI usage. It is released with the compiler, and CI compiles every example in it (and runs the ones with `test` assertions on DuckDB), so the syntax it teaches matches the current compiler.

In Claude Code:

```text
/plugin marketplace add wvlet/wvlet
/plugin install wvlet@wvlet
```

Every CLI (npm, Homebrew, and the release packages) also embeds the skill of its own version, so agents without plugin support, or offline, read the guide that matches the installed compiler:

- `wvlet skill` prints `SKILL.md`; `wvlet skill syntax` (or `models`, `testing`, `cli`, `dbt-migration`) prints a reference, the last one a guide for rewriting a dbt project in Wvlet; `wvlet skill files` lists the files.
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
| `add` | Add a computed column on the right, or replace the column of that name; `add to left` puts it first | `add amount * 1.1 as with_tax`, `add to left id * 100 as key` |
| `exclude` | Drop columns | `exclude status, amount` |
| `rename` | Rename a column. A name that two columns share after a join is an error, also in `shift`: qualify it | `rename amount as price`, `rename b.id as item_id` |
| `shift` | Move columns to the left; separate columns with commas, also in `exclude`, `pivot on`, and `group by`. After a comma, `count` is a column too; start the next operator with `\|` after a trailing comma | `shift amount, status` |
| `group by` | Group rows by keys. Without `agg`, returns the keys and the rows of each group as the list `_` (DuckDB, the Wvlet engine, Trino 479+; a compile error elsewhere) | `group by customer_id`, `group by k select k, _ as items`, `group by k add _.count as n` |
| `agg` | Add aggregations to the group keys | `agg _.count as n, amount.sum as total` |
| `where` after `agg` | Filter groups | `where total > 100` |
| `order by` | Sort rows | `order by total desc` |
| `limit` | Keep the first n rows; n may be a val, model argument, or `def` parameter | `limit 10`, `limit n` |
| `count` | Count all rows | `from orders count` |
| `dedup` | Remove duplicate rows | `select status dedup` |
| `sample` | Random sample | `sample 1000` |
| `sample rendezvous (p%) by keys` | Sample n% of the key values (all their rows), the same keys in every relation; for joins and differential privacy | `sample rendezvous (10%) by user_id` |
| `sample rendezvous (k) by keys` | At most k rows per key value, chosen by a seeded row hash (user-contribution bounding; wvlet engine only) | `sample rendezvous (3) by user_id` |
| `apply` | Required to apply a query fragment (`def name = where ...`), a built-in operator below, or a table function an embedding application registered or a script runs (rows per input row, with its columns) to the rows so far; the operator's output is the next line's input | `apply is_adult`, `apply reachable(manager, employee)` |
| `connected_components(src, dst)` | Group linked ids: one `(node, component)` row per node of the undirected graph of the edge rows, `component` being its component's smallest node; rows with a NULL endpoint are dropped, so list a lone id as `(id, id)`; wvlet engine and DuckDB (Trino, Snowflake, Hive fail at compile time) | `from links apply connected_components(email, device)` |
| `reachable(src, dst)`, `reachable(src, dst, max_depth = n)` | Walk the directed graph of the edge rows (`src` → `dst`): one `(origin, node, depth)` row per pair linked by one or more steps, `depth` being the shortest number of steps (long); a `where` on `origin` right after it picks the start nodes before walking; cycles end; rows with a NULL endpoint are dropped; wvlet engine and DuckDB, Trino and Snowflake only with `max_depth`, Hive fails | `from org apply reachable(manager, employee) where origin = 'ann'` |
| `search('query', column, ...)`, `search('query', column, ..., tokenizer = 'words+porter')` | Full-text search: the rows whose text columns match, with all their columns plus `score` (double, BM25, higher is better); sort by `score desc` yourself. Query: `a b` (both words), `a OR b`, `a NOT b`, `"a phrase"`, `prefix*`, `column: word`, parentheses; upper-case operators only. The query must be a constant (string, `val`, model argument); columns must be strings (cast others) and the input can't have a `score` column; `where` before it changes scores, after it doesn't. Tokenizers: `words` (default), `words+porter` (English stems), `trigrams` (parts of words); Chinese, Japanese, and Korean need no setting. `body.highlight(q)` / `body.highlight(q, '[', ']')` marks the matches of the same query in a text and `body.snippet(q, 20)` cuts out the part with the most of them; a tokenizer goes last. Wvlet engine only (DuckDB, Trino, Snowflake, Hive fail at compile time) | `from articles apply search('columnar engine', title, body) order by score desc limit 10` |
| `nearest(column, [0.1, ...], k)`, `nearest(column, query, k, metric = 'euclidean')` | Vector search: the `k` rows whose vector is nearest to the query vector, nearest first, with all their columns plus `distance` (double, smaller is nearer). Metrics: `cosine` (default), `euclidean`, `inner_product` (negated). Put `where` before it to choose among fewer rows; NULL vectors are never returned; the query and `k` are constants, or the query is a subquery that returns one vector: `nearest(embedding, (from docs where id = 42 select embedding), 10)`; wvlet engine only. Exact, unless the L-Store table has a vector index (`call create_vector_index('docs', column: 'embedding')`, `metric:` as here), which makes it fast and approximate: `effort = 0.3` (above 0 to 1, default 0.1) finds more, `exact = true` compares all rows. For other engines: `add v.cosine_distance([...]) as distance`, `order by distance`, `limit k`. To combine it with `search`, sum `1.0 / (60 + rank)` over the ranks of both ([hybrid search](./syntax/hybrid-search.md)) | `from docs where tenant = 1 apply nearest(embedding, [0.1, 0.2, 0.3], 10)` |
| `interval_depth(start, end)` | Open intervals over time: one `(at, depth)` row per distinct start or end, `depth` being how many `[start, end)` intervals cover `[at, next at)`; NULL or empty intervals are dropped; all engines | `from jobs apply interval_depth(started_at, ended_at)` |
| `interval_merge(start, end)` | Merge overlapping or touching `[start, end)` intervals into `(start_at, end_at, intervals)` ranges; all engines | `from jobs apply interval_merge(started_at, ended_at)` |
| `extend X as edge[A] = { def edge_src = ...; def edge_dst = ... }`, `extend X as interval[A] = { def interval_start = ...; def interval_end = ... }` | Name the columns an operator takes; each def is an expression over the columns, of type `A` (orderable for `interval`); then `connected_components`, `reachable`, `interval_depth`, and `interval_merge` need no column arguments on rows of X: a table, model, or `val` table named X, or rows after `cast as X` | `extend job_run as interval[timestamp] = { def interval_start = created_at; def interval_end = finished_at }` |
| `cast as X` | Give the rows the mapping X; keeps every column, changes no SQL; holds through `where`/`order by`/`limit`, ends at `select`/`join`/`agg` | `from job_runs cast as job_run apply interval_depth` |
| `join` / `left join` | Join another relation | `join customers on orders.customer_id = customers.id` |
| `concat` | Union all rows of another query | `concat { from archived_orders }` |
| `with` | Name a subquery | `with paid as { from orders where status = 'paid' }` |
| `model` | Define a reusable query, with parameters of types such as `int` or `array[double]` if needed | `model paid_orders = { from orders where status = 'paid' }`, `model near(q: array[double], k: int) = { from docs apply nearest(embedding, q, k) }` (an argument can be left out only if its parameter has a default, `k: int = 10`) |
| `model ... with { materialized: ... }` | Persist a model as a `table`, `incremental` table, `snapshot` (row history), or `view` with `wvlet build` | `model daily with { materialized: 'table' } = { from orders ... }` |
| `val` | Define a value, computed once per run (`val t = current_timestamp`), or an inline table, whose values are converted to declared column types or fail to compile | `val t(id: int, name: string) = [[1, 'a'], [2, 'b']]` |
| `save to` / `append to` | Write a table, a file, or an Iceberg folder | `save to daily`, `save to 'out.parquet'`, `save to 'out/' with format: 'parquet'` (a folder), `save to 'lake/t' with format: 'iceberg'` |
| `append to t on k when ...` | Without `when`, insert or update by key; the rows may only have columns of `t` (`exclude note` first). With `when`, a merge (MERGE INTO): `when matched [and c] then update ... \| delete`, `when unmatched [and c] then insert`, `when missing [and c] then delete`; `new.<c>` is the incoming row, `t.<c>` the table row | `append to users on id when matched then update visits = users.visits + new.visits when unmatched then insert` |
| `test` | Assert on the result | `test _.size should be 10` |
| `show versions in` | List the versions that changed a table of an L-Store database, newest first: `version`, `time`, `change` (create, append, replace, update, alter, rename, properties, rewrite), `row_count`, `author` (wvlet engine) | `show versions in orders` |
| `at version` / `at snapshot` | Read a table of an L-Store database as of a version (wvlet engine) | `from orders at version 120`, `from orders at snapshot month_close` |
| `for … in … { … }` | Repeat statements once per value of an array, `range(a, b)`, or a `(query)`; `until (<query>)` stops after the first iteration where that query returns a row | `for i in range(1, 10) until (from passes where pass = i and changed = 0) { run flow step(pass = i) }` |
| `stage x = sh"cmd ${p}"` | Experimental: a shell command as the body of a [flow stage](./syntax/flow.md#shell-commands-with-sh), or `for each _.key sh"..."` for one per key; `${...}` is one word of data, and `\${x}` the shell's own. Commands run as tasks on the machines of a wvlet server with a `machines.jsonc`; anywhere else, the stage fails. The stage has one row per command; what it writes to the file `$WVLET_OUTPUT` is its `output` | `stage t = sh"run-tests ${commit}"` |
| `transaction { … }` | Commit the block's writes to one store (an L-Store database, or an OLTP connector) at one version; a failed `test` or an error in it publishes nothing; a conflict re-runs an L-Store block, and on a wvlet server a block of only OLTP statements; any other OLTP block fails with `COMMIT_CONFLICT` (SQL: `BEGIN; … COMMIT;`) | `transaction { from a save to t1; from t1 test _.size should not be 0 }` |
| `call add_files` | Let an L-Store table read existing MPC1 files where they are: `call add_files('events', files: '/data/in/*.mpc1')` (a file, folder, or glob, local or `s3://`). Columns match by name; wvlet never changes or deletes the files. `call remove_files('events', files: '...')` takes them out, and `call rewrite_files('events')` copies them to Parquet. See [L-Store](engines/wvlet-engine-lstore.md#mpc1-files) |
| `call export_iceberg` | Write an L-Store table as a read-only Iceberg table under `iceberg/<table>/` of the database (`iceberg/<schema>.<table>/` outside schema `main`; a branch's under its folder; local or object store), for DuckDB's `iceberg_scan`, Trino, Spark, or Snowflake; without `version:` it follows the table's writes and transaction blocks (wvlet engine) | `call export_iceberg('orders')`, `call export_iceberg('orders', version: 120)`, `call export_iceberg('sales.orders')`, `call drop_iceberg_export('orders')` |
| `create branch` / `use branch` / `at branch` | Work on a branch of an L-Store database, whose writes stay off `main` (wvlet engine) | `create branch exp`, `use branch exp`, `from orders at branch main`, `show branches`, `drop branch exp` |

From Python, `wvlet.query("from 'orders.parquet' ...")` runs a query in-process and returns a `pyarrow.Table` (`pip install "wvlet[arrow]"`); `wvlet.connect(database="data/mydb")` opens a session that keeps its tables in that folder (in memory without `database`), whose `query()` returns rows and `query_arrow()` a table. Pass values as parameters: `conn.query("from fruits where name = ?", [name])` (see [Python SDK](bindings/python.md)).

From Rust, the `wvlet` crate does the same: `Connection::open(Config::new().database("data/mydb"))?.query("from fruits where name = ?", params![name])?.rows_as::<Fruit>()` (see [Rust](bindings/rust.md)).

From Node.js 22+, `import { open } from '@wvlet/wvlet/engine'`, then `const db = await open({ database: 'data/mydb' })` and `const { rows } = await db.query('from fruits where name = ?', { params: [name] })`; `for await` over the query reads a large result row by row (see [TypeScript](bindings/typescript.md)). From Scala and Java, `WvletEmbed.open(WvletEmbedConfig.defaults().withDatabase("data/mydb"))` and `engine.query("from fruits where name = ?", List.of(name))`, whose rows have `getLong("id")` and `getString("name")`; the artifact is `org.wvlet.lang:wvlet-runner_3` of `https://repo.wvlet.org/maven2` (see [Java / Scala](bindings/jvm.md)). In every language, an error has a status code such as `TABLE_NOT_FOUND` and, when known, the line and column.

Queries that programs run in-process (Python, Node.js, Rust, JVM, JDBC, C) are recorded in table `queries` of the L-Store database `~/.wvlet/history`, with `started_at`, `duration_ms`, `status`, `error_code`, `error`, `row_count`, `language`, `client`, `database`, and `query`, but without parameter values. Read it with `import database '<home>/.wvlet/history' as history` (an absolute path; `~` is not expanded), then `from history.queries where status = 'failed'`. `WVLET_HISTORY=off` turns it off. See [Query History](bindings/query-history.md).

User-defined functions run the user's own code on the wvlet engine only (`wvlet compile -t duckdb` of a call fails, a statement calling one runs on the engine whatever the active connector, and `wvlet server start` runs none); see [User-Defined Functions](syntax/user-defined-functions.md). A host application registers them, with no `.wv` declaration: Python `conn.create_function("score", score)` or `conn.create_table_function("tokens", Tokens)` (a class whose `eval` yields rows; `kind="arrow"` passes `pyarrow` arrays per batch), JVM `engine.registerFunction(UserFunction.scalarRows(...))`, JDBC `conn.unwrap(WvletConnection.class).registerFunction(...)`, C `wvlet_engine_create_function`. A script function runs an executable file from the JVM or native CLI: `def score(text: string): double = native 'udf/score.py'` (relative to the `.wv` file's folder), called as `score(text)`, or with a row return type `(token: string, pos: int)` applied as `apply tokens(text)`. It reads one JSON object per input row (keyed by parameter name) and writes one line per input line: a JSON value, or a JSON array of row objects for a table function. Scripts run only from folders given with `--allow-udf-dir <dir>` (`wvlet run`, `repl`, `build`), see only `PATH` and `LANG` unless `--udf-env NAME` passes a variable, and `--udf-launcher "<command>"` runs them under a sandbox (see [UDF security](syntax/udf-security.md)). A failing function is `UDF_ERROR`; a disallowed one is `PERMISSION_DENIED`.

A declared return type casts an expression body: `def half(n: int): int = n / 2` returns an int: `/` of two ints is a double (`7 / 2` is 3.5, also on Trino, but 3 on PostgreSQL and SQL Server), which a cast rounds (`half(7)` is 4). A `sql"..."` body is not cast.

In a call, `f(x = v)` names an argument only if `def f` declares a parameter `x`. Otherwise it is a comparison, as in SQL: `count_if(status = 'F')`. Parenthesize it to always compare: `f((x = v))`. `f(x => v)` (or `:=`) always names an argument, including those of the target database's functions and macros.

In `select`, `add`, `agg`, and `group by`, `x = a > 1 and b` is a column `x` with the value `a > 1 and b`, and it is the same for arguments of models, flows, `call`, and `activate`. To compare instead, write `(x = a) as same`.

`exclude`, `rename`, and `shift` on a table with no known schema (e.g. `wvlet compile` without a catalog) compile to `* exclude (...)` / `* rename (... as ...)` on DuckDB and Snowflake (BigQuery: `* except`, no rename); other SQL targets such as Trino fail at compile time, so give the table a schema or `select` the columns.

Expressions:

- Strings use single or double quotes: `'paid'` and `"paid"` are both string literals. Quote identifiers with back quotes: `` `order id` ``. A backslash is a plain character on every database, not an escape.
- Comparison: `=`, `!=`, `<`, `<=`, `>`, `>=`, `is null`, `is not null`, `in (...)`, `between ... and ...`, `like`. Logic: `and`, `or`, `not`.
- Aggregations: `_.count` counts rows in a group, and `column.count` its values that are not NULL; `column.sum`, `.avg`, `.min`, `.max`, `.count_distinct` aggregate a column. SQL functions such as `count(*)` and `sum(x)` also work. A row method may come before the aggregation: `price.round(0).sum`, `name.lower.count_distinct`, `x.count_if(x.abs > 5)`.
- Units: `n.bytes.pretty` (`1.46MB`), `t.millis.pretty` (`1.50s`), `n.pretty_count` (`1.50M`); convert with `n.megabytes.to_gigabytes`; read text with `'2.5GB'.to_data_size.to_bytes`, `'2.5h'.to_duration.to_minutes`, `'1.5M'.to_count` (`try_to_*` gives NULL on other text). Calculate and aggregate before adding the unit: `x.sum.bytes.pretty`. Elapsed times are `duration` values (SQL's interval): compare them with durations (`t > 1.seconds`).
- Casts: `amount::int`, `'2026-01-01'::date`. A length of time (SQL's `interval`) is a `duration`: `ts - '7 days':duration`.
- Conditionals: `if x > 0 then 'pos' else 'neg'`, or `case when x > 0 then 'pos' else 'neg'` (no `end`).
- String interpolation: `s"order-${id}"`, or `s"""..."""` over several lines (`\${` for a literal `${`). `'a' + x` concatenates when either side is a string. In both, non-strings are cast and NULL counts as `''` (unlike SQL `||`).
- Window functions: `row_number() over (partition by customer_id order by amount desc)`.
- Arrays: `xs.transform(x -> x * 2)`, `xs.filter(x -> x > 0)`, `xs.reduce((a, b) -> a + b)`, `xs.reduce(init, (acc, x) -> ...)`, `xs.exists(x -> x > 0)`, `xs.forall(x -> x > 0)`, and `xs.zip_with(ys, (x, y) -> x * y)` take a lambda, and chain like Scala collections. The lambda parameter has the array's element type, so `names.filter(s -> s.length > 3)` calls the string `length`.
- Ids: `uuid`, `uuidv7` (time-ordered), and `nanoid` / `nanoid(10)` give a new string per row; `id.to_base62` shortens a `uuid` to 22 characters and `s.from_base62` restores it; `s.to_uuid` makes a `uuid` from a string. NanoId and Base62 run on the wvlet engine only.
- Binary: `s.to_utf8` (or `to_utf8(s)`) and `from_hex('48656c')` make bytes; `b.sha256`, `b.md5`, `b.substring(start, length)` (1-based) keep them binary, and `b.to_hex` (lowercase), `b.to_base64`, `b.to_base64url`, `b.to_utf8_string`, `b.length` read them; a 64-bit hash id is `k::string.to_utf8.sha256.substring(1, 8).from_big_endian_64`, and `n.to_big_endian_64` / `from_big_endian_64(b)` and `a.xor(b)` / `bitwise_xor(a, b)` work the same on DuckDB, Trino, and the Wvlet engine. Use these methods rather than `sha256(x)`: DuckDB's top-level `sha256` returns hex text, Trino's returns bytes.
- Comments: `-- line comment`. `---` starts a Markdown doc comment block.

See [Syntax](./syntax/index.md) for every operator, and [How a Wvlet query works](./syntax/how-queries-work.md) for the rules that connect them.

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
| `... QUALIFY row_number() OVER (...) = 1` | `select ..., row_number() over (...) as rn`, then `where rn = 1` |
| `SELECT COUNT(DISTINCT u) FROM t` | `from t agg u.count_distinct as users` |
| `... ORDER BY n DESC LIMIT 10` | `order by n desc limit 10` |
| `FROM a JOIN b ON a.id = b.a_id` | `from a join b on a.id = b.a_id` |
| `FROM a LEFT JOIN b ON ...` | `from a left join b on ...` |
| `q1 UNION ALL q2` | `q1 concat { q2 }` |
| `WITH x AS (q) SELECT ... FROM x` | `with x as { q } from x ...` |
| `CAST(x AS INT)` | `x::int` |
| `x::INT[]` | `x::array[int]` |
| `CASE WHEN c THEN a ELSE b END` | `if c then a else b` |
| `SELECT EXISTS (SELECT 1 FROM r WHERE r.k = t.k) AS e FROM t` | `from t select exists { from r where r.k = t.k } as e` |
| `VALUES (1, 'a'), (2, 'b')` | `val t(id, name) = [[1, 'a'], [2, 'b']]` then `from t` |

To convert an existing SQL query, run `wvlet convert "<sql>"`. For example, `wvlet convert "select status, count(*) as n from orders group by status having count(*) > 1"` prints:

```wvlet
from orders
group by status
where count(*) > 1
select status, count(*) as n
```

## How do I run Wvlet?

Install `wvlet` with Homebrew (`brew install wvlet/wvlet/wvlet`), or with npm (`npm install -g @wvlet/cli`, Node.js 22+) where Homebrew isn't available. Then check a query, and run it:

```bash
wvlet compile -f query.wv                    # print the SQL; reports errors without running
wvlet run -f query.wv                        # run a file
wvlet run "from 'data.parquet' limit 10"     # run a query
```

| Command | What it does |
|---------|--------------|
| `wvlet compile` | Check every `.wv` file in this folder and below without running it, and exit with 1 on errors. *Not released yet: newer than 2027.1.0 (without a query).* |
| `wvlet compile -f query.wv` | Print the generated SQL. `-t trino` picks another dialect than DuckDB |
| `wvlet run -f query.wv` | Run a file or a query string |
| `wvlet convert "<sql>"` | Convert SQL to Wvlet |
| `wvlet init <folder>` | Create a small project that `wvlet build` can build |
| `wvlet build` | Build the materialized models of a project and run their tests. `--dry-run` shows what an edit changes |
| `wvlet flow run <flow>` | Run a [flow](./syntax/flow.md) |
| `wv -c "<query>"` | Run one query in the interactive shell and exit. *Not released yet: newer than 2027.1.0 (`wv` in the npm package; use `wvlet repl` there).* |

When you read the output of `wvlet run`:

- The default output shows the first 40 rows. Use `--format csv` to print every row.
- A footer such as `10,000+ rows` means that the rows were not all counted. Use `agg _.count` for the total.
- An error or a failed `test` exits with status 1. `--timeout 30s` stops a query that takes too long.
- After `wvlet build`, queries read the built tables of models. Add `--inline` to run the models from their definitions instead.
- To find out why a query is slow, run it with `explain analyze` in front. It works on the Wvlet engine.

The npm `wvlet` has no server, flow scheduler, or JDBC connectors. The [CLI reference](./usage/cli-reference.md) lists every command and option, and which ones need the Homebrew version.

### Which engine should I use?

Start with the Wvlet engine. It is the default, and reads Parquet, CSV, JSON, and Iceberg data with no setup.

| Your data or query | Engine | How to select it |
|--------------------|--------|------------------|
| Local files, or files on S3 and https | [Wvlet engine](./engines/wvlet-engine.md) | Nothing to add |
| `.duckdb` files, DuckDB extensions, `execute sql"..."`, or `read_csv(...)` | [DuckDB](./engines/duckdb.md) | `-t duckdb` |
| Tables in [Trino](./engines/trino.md), [Snowflake](./engines/snowflake.md), or [Hive](./engines/hive.md) | That database | `-p <profile>`, from `~/.wvlet/profiles.json` |
| Tables on a shared [Wvlet server](./usage/remote-server.md) | The server | `-t wvlet --host <server>` |

If the Wvlet engine fails with `FUNCTION_NOT_FOUND`, use the standard library function that the message names, or run the query with `-t duckdb`.

With no data at hand, query the built-in sample tables, such as `from tpch.tiny.orders`.

### Where do I read about other tasks?

Read the page of a task before you start it:

| Task | Page |
|------|------|
| Build tables from models, incrementally or with row history | [Model Pipelines](./syntax/model-pipelines.md) |
| Read and write files, and keep tables between runs | [Tables and Files](./engines/wvlet-engine-tables.md) |
| Use table versions, branches, transactions, or versioned files | [L-Store](./engines/wvlet-engine-lstore.md) |
| Join tables of several databases in one query | [Federated Queries](./usage/federated-queries.md) |
| Connect to a database or a catalog | [Connect Data Sources](./connectors/index.md) |
| Insert, update, and look up single rows | [OLTP Tables](./connectors/oltp.md) |
| Run a server, its jobs, and its access control | [Wvlet Server](./usage/remote-server.md) |
| Send queries to a server from any language | [HTTP API](./usage/http-api.md) |
| Run large queries on several machines | [Running on a Cluster](./engines/wvlet-engine-cluster.md) |

:::caution

Ask the user before you set `acceptLocalRows` or `shipRows` in a profile. They let a federated query send rows of one source to another database, where they stay in its query history.

:::

## Common mistakes agents make

| Mistake | Fix |
|---------|-----|
| Starting with `select ... from t` | Start with `from t`; put `select` at the end, or omit it. |
| `==` or `<>` for comparison | Use `=` and `!=`. |
| `[1 2]`, or `in (1 2)` | Put a comma between the items of a list. |
| `HAVING` after `GROUP BY` | Use `where` after `agg`. |
| `UNION` / `UNION ALL` | Use `concat { ... }`. Wvlet has no duplicate-eliminating `union`; add `dedup` if needed. |
| `CASE ... END` | `case` has no `end`: `case when c then a else b as col`. Or use `if c then a else b`. |
| `// comment` | Use `-- comment`. |
| Double quotes for column names, as in SQL | `"x"` is a string literal. Use back quotes: `` `x` ``. |
| `_.count_distinct(col)`, `_.max_by(a, b)` | Call the function on the column: `col.count_distinct`, `a.max_by(b)` (or SQL `count(distinct col)`, `max_by(a, b)`). |
| Upper-case keywords (`FROM`, `WHERE`) | Keywords are lower-case: `from`, `where`. |
| Rewriting the whole query to add a step | Append a line: another `where`, `add`, or `agg` after the existing ones. |

## How do I keep queries correct?

- A syntax error starts with `[SYNTAX_ERROR]`, followed by `  --> file:line:column`, the source line with the mistake marked by `^`, and sometimes `= hint:` with the text to write. Fix that place first and compile again.
- Put `test` assertions after a query in a `.wv` file, for example `test _.size should be 10` or `test _.columns should contain 'user_id'`. `test _.rows should be {[2], [1]}` ignores the order of rows, and `should be exactly` also compares types. `test _.error should contain 'text'` expects the query's values to make it fail, such as a bad cast; an unknown table or column still fails the run. See [Test Syntax](./syntax/test-syntax.md).
- Compile before running against a remote engine: `wvlet compile -f query.wv --target trino`.
- Build long queries incrementally: run the first lines, check the output, then append the next operator.
