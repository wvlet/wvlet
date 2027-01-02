---
name: wvlet
description: Write, convert, test, and run Wvlet queries (.wv files), a flow-style query language that compiles to SQL for DuckDB, Trino, Snowflake, and Hive. Use when a project contains .wv files or a profiles.json for wvlet, when the user mentions Wvlet, wv, or flow-style queries, when converting SQL to Wvlet, when exploring Parquet/CSV/JSON files with a query, when building dbt-like model pipelines with `wvlet build`, or when migrating a dbt project.
---

# Wvlet

Wvlet is a flow-style query language. A query starts with `from` and lists one operator per
line in the order the data is processed; each line takes the output of the line above. The
compiler turns a `.wv` file into SQL for DuckDB (default dialect), Trino, Snowflake, or Hive, and
`wvlet run` executes it on the built-in wvlet engine by default.

Every `wvlet` snippet in this skill is checked by the Wvlet compiler in CI, so the syntax shown
here matches the compiler version this skill ships with.

## Workflow

1. Write the query one operator per line, starting with `from`.
2. Check it without a database: `wvlet compile -f query.wv` (or `wvlet compile "<query>"`).
   Errors name the line and column. Add `--target trino` for another SQL dialect.
   After editing a project, run `wvlet compile` without a query: it checks every `.wv` file in the
   folder and below, lists all errors, and exits 1 if there are any.
3. Run it: `wvlet run -f query.wv`, or `wvlet run "from 'data.parquet' limit 10"`.
   On the default wvlet engine, a function it does not bind fails at compile time with
   `FUNCTION_NOT_FOUND`: use the standard library function the message names, or `-t duckdb`.
4. Grow it by appending lines and re-running; never rewrite a working query to add a step.
5. Pin the result with `test` assertions after the query (see
   [references/testing.md](references/testing.md)).

To convert SQL, run `wvlet convert "<sql>"` and edit the output.

## Query shape

```wvlet run
val orders(id, customer_id, status, amount) = [
  [1, 'c1', 'paid', 120],
  [2, 'c1', 'paid', 30],
  [3, 'c2', 'cancelled', 300],
  [4, 'c2', 'paid', 90],
]

from orders
where status = 'paid'
group by customer_id
agg amount.sum as total, _.count as n
where total > 100        -- filter groups (SQL HAVING)
order by total desc
limit 10
test _.rows should be [['c1', 150, 2]]
```

The usual order is `from` → `where` → `add` → `group by` → `agg` → `where` → `exclude` /
`shift` → `select` → `order by` → `limit`. `select` is optional, and every operator may repeat.

## Rules that differ from SQL

| Do not write | Write |
|--------------|-------|
| `select a from t` | `from t select a` (`from` first; `select` last or omitted) |
| `FROM`, `WHERE` (upper case) | `from`, `where`; keywords are lower case |
| `==`, `<>` | `=`, `!=` |
| `having ...` | `where ...` after `agg` |
| `union all` / `union` | `concat { ... }` (add `dedup` to drop duplicates) |
| `case when c then a else b end` | `case when c then a else b` (no `end`), or `if c then a else b` |
| a keyword as a column name (`first`, `last`, `desc`, `order`, `type`) | `` `first` `` (back quotes), or another name |
| `"col"` for an identifier | `` `col` ``; `"..."` and `'...'` are both string literals |
| `// comment`, `/* ... */` | `-- comment` |
| `count(distinct c)` inside `_.` | `c.count_distinct` (SQL `count(distinct c)` also works) |
| `cast(x as int)` | `x::int` (SQL `cast` also works) |
| `a || b` | `a + b` or `s"${a}${b}"`; NULL counts as `''` |
| `select *, x * 2 as y` | `add x * 2 as y` |
| `select x y` (implicit alias) | `select x as y` or `select y = x` |

## Operators

| Operator | Example |
|----------|---------|
| `from` table / file / values | `from orders`, `from 'data.parquet'`, `from [[1, 'a'], [2, 'b']]` |
| `where` | `where status = 'paid'` |
| `select`, `select distinct` | `select id, amount`, `select distinct status` |
| `add`, `add to left` | `add amount * 1.1 as with_tax`, `add to left amount * 2 as doubled` |
| `exclude`, `rename`, `shift` | `exclude password`, `rename amount as price`, `shift id`, `shift to right note` |
| `group by` + `agg` | `group by k agg _.count as n, v.sum as total` |
| `count` | `from orders count` |
| `order by`, `limit` | `order by total desc, id limit 10` |
| `dedup`, `sample` | `dedup`, `sample 1000`, `sample 10%`, `sample rendezvous (10%) by user_id` |
| `apply` a fragment, operator, or registered table function (`apply` is required) | `apply is_adult`, `apply in_segment('HOUSEHOLD')`, `apply reachable(manager, employee)` |
| `connected_components` (ID unification) | `from links apply connected_components(email, device)` gives `(node, component)` |
| `reachable` (hierarchies, lineage) | `from org apply reachable(manager, employee) where origin = 'ann'` gives `(origin, node, depth)`; `max_depth = n` limits the steps |
| `search` (full-text search, wvlet engine only) | `from docs apply search('columnar engine', title, body) order by score desc limit 10` gives the matching rows plus `score`; query syntax: `a OR b`, `a NOT b`, `"a phrase"`, `prefix*`, `title: word` |
| `nearest` (vector search, wvlet engine only) | `from docs where tenant = 1 apply nearest(embedding, [0.1, 0.2, 0.3], 10)` gives the 10 nearest rows plus `distance`, nearest first; `metric = 'euclidean'` or `'inner_product'` instead of cosine; rows like row 42: `(from docs where id = 42 select embedding)` as the vector |
| `interval_depth`, `interval_merge` | `from jobs apply interval_depth(started_at, ended_at)` gives `(at, depth)`; `interval_merge` gives `(start_at, end_at, intervals)` |
| `extend X as interval[A]` / `edge[A]`, `cast as X` | Name the columns once: `extend job_run as interval[timestamp] = { def interval_start = created_at; def interval_end = finished_at }`, then `from runs cast as job_run apply interval_depth` |
| `join` (`left`, `right`, `full`, `cross`, `asof`) | `join customers on orders.customer_id = customers.id` |
| `concat`, `intersect`, `except` | `concat { from archived_orders }` |
| `pivot`, `unpivot` | `pivot on month group by k agg v.sum` |
| `with` | `with paid as { from orders where status = 'paid' } from paid` |
| `describe`, `show`, `explain` | `describe orders`, `show tables`, `explain from orders`, `explain analyze from orders` (runs it; rows and time per operator) |
| `save to`, `append to`, `delete`, `update` | `from t save to 'out.parquet'`, `append to log` |
| `test`, `debug` | `test _.size should be 3`, `test _.rows should be {[2], [1]}` (any order), `test _.rows should be exactly [[1]]` (with types), `test _.error should contain 'text'` (the query must fail on its values; an unknown table or column still fails the run) |

`exclude`, `rename`, and `shift` on a table with no known schema (e.g. `wvlet compile` without a catalog) compile to `* exclude (...)` / `* rename (... as ...)` on DuckDB and Snowflake (BigQuery: `* except`, no rename); other SQL targets such as Trino fail at compile time, so give the table a schema or `select` the columns.

Each operator, its options, and expressions are in [references/syntax.md](references/syntax.md).

## Expressions in brief

- Aggregations: `_.count` (rows), `x.count` (not NULL), `x.sum`, `x.avg`, `x.min`, `x.max`, `x.count_distinct`,
  `x.max_by(y)`, `x.to_array`; SQL calls such as `sum(x)` and `count(*)` work too.
- Units: `n.bytes.pretty` (`1.46MB`), `t.millis.pretty` (`1.50s`), `n.pretty_count` (`1.50M`); convert with `n.megabytes.to_gigabytes`; read text with `'2.5GB'.to_data_size.to_bytes`, `'2.5h'.to_duration.to_minutes`, `'1.5M'.to_count` (`try_to_*` gives NULL on other text). Calculate and aggregate before adding the unit: `x.sum.bytes.pretty`. Elapsed times are `duration` values (SQL's interval): compare them with durations (`t > 1.seconds`).
- Ids: `uuid`, `uuidv7` (time-ordered), `nanoid(10)` (new per row); `uuidv7.to_base62` (22 characters) and `s.from_base62`; `s.to_uuid` for a string column. NanoId and Base62 run on the wvlet engine only.
- Binary: `s.to_utf8` / `from_hex('..')` make bytes; `b.sha256`, `b.md5`, `b.substring(1, 8)`, `b.to_hex`, `b.to_base64url`, `b.to_utf8_string`, `b.length`; 64-bit hash id: `k::string.to_utf8.sha256.substring(1, 8).from_big_endian_64` (same on DuckDB, Trino, engine; not top-level `sha256(x)`); `n.to_big_endian_64`, `a.xor(b)` / `bitwise_xor(a, b)`.
- Conditions: `in (...)`, `not in`, `between a and b`, `like`, `is null`, `is not null`,
  `and`, `or`, `not`, `exists { ... }`.
- Values: `[1, 2]` (1-origin index `a[1]`), `{k: 1}`, `map {"a": 1}`, `'2026-01-01'::date`,
  `'7 days':duration`, `s"id-${id}"`, `x -> x + 1`.
- Window: `row_number() over (partition by k order by ts desc)`, frames `rows [,0]`.
- Raw SQL escape hatch: `sql"..."` as an expression, `from sql"select ..."` as a relation,
  `from sql"..." in td` to send it to connector `td` of the profile.

## Reusable code

```wvlet
-- A value, computed once per run (also for random() or current_timestamp), and a reusable,
-- parameterized model
val min_amount = 100

model big_orders(threshold: int) = {
  from orders
  where amount >= threshold
}

from big_orders(min_amount)
select id, amount
```

`model`, `def`, `table` declarations, `for` loops, `import`, writes, and `wvlet build`
pipelines are in [references/models.md](references/models.md). To migrate a dbt project,
follow [references/dbt-migration.md](references/dbt-migration.md).

## Running

| Command | Purpose |
|---------|---------|
| `wvlet compile` | Check every `.wv` file here and below; lists all errors, exits 1 on any |
| `wvlet compile -f q.wv [--target trino]` | Print the generated SQL of one query |
| `wvlet run -f q.wv` / `wvlet run "<query>"` | Run on the wvlet engine, or on `-t duckdb` / `-p <profile>`; `--format csv` |
| `wvlet convert "<sql>"` | Convert SQL to Wvlet |
| `wvlet init <folder>` | Create a small project that `wvlet build` builds as is |
| `wvlet build [-s m+] [--dry-run] [--full-refresh]` | Build materialized models in dependency order; `--dry-run` shows what an edit changes |
| `wvlet skill [syntax\|models\|testing\|cli]` | Print this skill as shipped with the installed CLI |
| `wv` | Interactive shell (the same as `wvlet repl`); `wv -c "<query>"` runs one query |

Engines, profiles, flows, and installation are in [references/cli.md](references/cli.md). To run
queries from a Python, Node.js, Java, Scala, Rust, or C program, and to read the history of the
queries that programs ran, see [references/programs.md](references/programs.md).
