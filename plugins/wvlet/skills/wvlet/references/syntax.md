# Wvlet syntax reference

Keywords are lower case. Each operator reads the output of the line above it. Snippets marked
`wvlet run` are executed on DuckDB in CI and their `test` lines must pass.

## Reading data

```wvlet
from orders                       -- a table in the current schema
from sales.orders                 -- schema.table
from 'data/orders.parquet'        -- a file: Parquet, CSV, TSV, or JSON
from 'stores.csv' select zip::string   -- the text in a CSV file, 007; plain `zip` is the number 7
from 'logs/*.parquet'             -- a glob of Parquet files
from sql"select * from orders"    -- raw SQL as a relation
from sql"select * from t" in td   -- raw SQL sent to connector td, unparsed
```

Inline rows, with or without a named table constant:

```wvlet run
val products(id, name, price) = [
  [1, 'Laptop', 999.99],
  [2, 'Mouse', 29.99],
  [3, 'Keyboard', 79.99],
]

from products
where price > 50
select name
order by name
test _.rows should be [['Keyboard'], ['Laptop']]
```

Column types can be declared: `val users(id: int, name: string, active: boolean) = [...]`.

Catalog discovery: `show tables`, `show tables in sales`, `show schemas`, `show catalogs`
(also `show databases`), `show models`, `describe orders`, `explain from orders`.

To find what is slow in a query, `explain analyze from orders ...` runs it on the wvlet engine and prints
each operator's rows (and the estimate), time, and row groups read instead of the result.

## Filtering and selection

```wvlet run
val t(id, status, amount) = [[1, 'paid', 10], [2, 'open', 20], [3, 'paid', null]]

from t
where status = 'paid'
where amount is not null         -- repeated where clauses are combined with and
select id, amount
test _.rows should be [[1, 10]]
```

- `select distinct a, b` keeps unique rows of the selected columns; `dedup` keeps unique rows.
- `limit n` keeps the first n rows. `n` is an integer or a constant expression: a `val`, a model argument, or a `def` parameter (`def top(k: int) = order by v desc limit k`); a column is an error.
- `f(x = v)` names an argument only if `def f` declares a parameter `x`; otherwise it compares, as in SQL (`count_if(status = 'F')`). `f((x = v))` always compares; `f(x => v)` and `f(x := v)` always name an argument.
- `sample 1000`, `sample 10%`, `sample reservoir (1000)`, `sample system (10%)`,
  `sample bernoulli (10%)`.
- `sample rendezvous (10%) by user_id` keeps the rows of the keys whose hash falls under 10%: relations sampled by the same keys, rate, and seed (`sample rendezvous (10%, seed = 42) by user_id`) keep the same key values, so sampled tables still join. Null keys are never sampled. `sample rendezvous (3) by user_id` keeps at most 3 rows per key (the smallest seeded row hashes), e.g., after `group by user_id, g` to bound the groups each user contributes to; it runs only in the wvlet engine.

## Column operations

```wvlet run
val t(id, given, family, secret) = [[1, 'Ada', 'Lovelace', 'x']]

from t
add given + ' ' + family as full_name  -- append to the right
add to left id * 100 as key            -- insert on the left
exclude secret
rename given as given_name
shift full_name                        -- move to the left
test _.columns should be ['full_name', 'key', 'id', 'given_name', 'family']
```

If two columns after a join share a name, `rename id as x` and `shift id` are errors. Qualify the name: `rename b.id as item_id`, `shift b.id`.

`add is_big = price > 100` is the same as `add price > 100 as is_big`: after `name =`, the rest of the item is the value.
To compare instead, write `(a = b) as is_same`.

`add` with the name of an existing column replaces that column in place: `add price * 2 as price`.

`shift to right c` moves columns to the right end. Separate the columns of `exclude`, `shift`, `pivot on`, and `group by` with commas: `exclude a, b`.

## Aggregation

```wvlet run
val sales(region, item, qty, price) = [
  ['us', 'a', 2, 10],
  ['us', 'b', 1, 50],
  ['eu', 'a', 5, 10],
]

from sales
add qty * price as revenue
group by region
agg
  _.count as n,
  revenue.sum as total,
  item.count_distinct as items,
  item.max_by(revenue) as top_item
order by region
test _.rows should be [['eu', 1, 50, 1, 'a'], ['us', 2, 70, 2, 'b']]
```

- `group by` keys come first in the output; `agg` appends the aggregations.
- In a `select` right after `group by`, `_1`, `_2`, ... are the grouping keys; elsewhere, and with
  an alias, use their names.
- A named key can be any expression: `group by (k + 1) as y`, `group by if k > 4 then 'a' else 'b' as z`.
- `where` after `agg` filters groups (SQL `HAVING`).
- A row method may come before the aggregation: `price.round(0).sum`, `name.lower.count_distinct`.
- Other aggregations: `x.avg`, `x.min`, `x.max`, `x.to_array`, `x.min_by(y)`; an aggregate
  function of the target engine also works by its name, such as `approx_distinct(x)` on Trino.
- `from t count` counts all rows. For the distinct keys, write `group by k select k`.
- `group by k` without `agg` returns the keys and the rows of each group as a list of structs, `_`:
  - `select k, _ as items` names the rows, and `select k, price` gives the list of the group's prices.
  - Both work inside expressions (`array_length(array_distinct(price))`), and `add _.count as c` keeps the rows.
  - After a join, each row has one struct per input: `{a: {...}, b: {...}}`.
  - Works on DuckDB, the Wvlet engine, and Trino 479 or later. Other targets fail to compile: add `agg`.
- `order by` before `group by` orders the rows of each group for `_`, column lists, `x.first`, `x.last`,
  `x.to_array`, and `x.string_agg(',')`.

## Joins

```wvlet run
val orders(order_id, customer_id, amount) = [[1, 10, 5], [2, 20, 7], [3, 30, 9]]
val customers(id, name) = [[10, 'ann'], [20, 'bob']]

from orders
left join customers on orders.customer_id = customers.id
select order_id, name
order by order_id
test _.rows should be [[1, 'ann'], [2, 'bob'], [3, null]]
```

- `join` (or `inner join`), `left join`, `right join`, `full join`, `cross join t`.
- `join t on a.k = t.k and a.d = t.d`; tables can be aliased: `from orders as o join customers as c on o.customer_id = c.id`.
- `asof join prices on t.symbol = prices.symbol and t.time >= prices.time` matches the latest
  earlier row.
- Expand an array column with `cross join unnest(scores) as t(score)`.

## Combining queries

```wvlet run
val a(id) = [[1], [2], [3]]
val b(id) = [[2], [3], [4]]

from a
concat { from b }         -- union all
dedup
order by id
test _.size should be 4
```

```wvlet run
val a(id) = [[1], [2], [3]]
val b(id) = [[2], [3], [4]]

from a
intersect { from b }      -- also: except { ... }; add `all` for bag semantics
order by id
test _.rows should be [[2], [3]]
```

## Connected components

`connected_components(src, dst)` treats each row as an undirected edge and returns one `(node, component)` row per node, where `component` is the smallest node linked to it directly or through others. Use it to unify ids that share an email or a device.

```wvlet run
val links(id, other) = [['a@x', 'dev1'], ['b@x', 'dev1'], ['c@y', 'c@y'], ['d@z', null]]

from links
apply connected_components(id, other)
order by node
test _.rows should be [['a@x', 'a@x'], ['b@x', 'a@x'], ['c@y', 'c@y'], ['dev1', 'a@x']]
```

- Both columns must have one type; cast one if needed. Join the result back to the rows to attach the component.
- Rows with a NULL endpoint are dropped (`d@z` above); list an id without links as a self edge `(id, id)`.
- Runs on the wvlet engine (one union-find pass) and DuckDB (a `WITH RECURSIVE ... USING KEY` query whose rounds grow with the longest path). Trino, Snowflake, and Hive fail at compile time.
- A partial query of your own named `connected_components` takes precedence.

## Reachable

`reachable(src, dst)` follows each row from `src` to `dst` and returns one `(origin, node, depth)` row per pair of nodes linked by one or more steps, where `depth` is the shortest number of steps. Use it for org charts, bills of materials, and lineage.

```wvlet run
val org(manager, employee) = [['ann', 'bob'], ['bob', 'cat'], ['cat', 'ann'], ['dan', null]]

from org
apply reachable(manager, employee, max_depth = 5)
where origin = 'ann'
order by depth
test _.rows should be [['ann', 'bob', 1], ['ann', 'cat', 2], ['ann', 'ann', 3]]
```

- A `where` on `origin` right after it picks the start nodes before walking; without one, every linked pair is returned, which can be huge.
- `max_depth = n` stops after n steps. Cycles end; a start lists itself only when a cycle returns to it.
- Rows with a NULL endpoint are dropped. Both columns must have one type.
- Runs on the wvlet engine, DuckDB, and Trino and Snowflake with `max_depth` (whose recursion limits are 10 and 100 rounds by default). Hive fails at compile time.

## Full-text search

`search('query', column, ...)` returns the rows whose text columns match the query, with all their columns plus `score`, a `double` that is higher for better matches (BM25). Prefer it to `like` when the user wants words or relevance.

```wvlet
val docs(id, body) = [[1, 'a columnar engine'], [2, 'an engine for small writes'], [3, null]]

from docs
apply search('engine NOT columnar', body)
select id
test _.rows should be [[2]]
```

- `a b` needs both words; also `a OR b`, `a NOT b`, `"a phrase"`, `prefix*`, `column: word`, and parentheses. Operators are upper case.
- Rows aren't sorted: add `order by score desc` and a `limit`.
- The query is a constant string, `val`, or model argument. Cast columns that aren't strings, and rename an input column named `score`.
- A `where` before `search` changes the scores, which count all rows read; one after it doesn't.
- `body.highlight(q)` puts the words that the query finds between `<b>` and `</b>` (`highlight(q, '[', ']')` for other marks), and `body.snippet(q, 20)` returns the 20 words around them.
- `tokenizer = 'words+porter'` matches English stems, and `'trigrams'` parts of words. Chinese, Japanese, and Korean text needs no setting.
- Runs on the wvlet engine only; DuckDB, Trino, Snowflake, and Hive fail at compile time.

## Vector search

`nearest(column, query_vector, k)` returns the `k` rows whose vector is nearest to the query vector, nearest first, with all their columns plus `distance`, a `double`.

```wvlet
val docs(id, tenant, embedding) = [[1, 1, [1.0, 0.0]], [2, 2, [0.9, 0.1]], [3, 1, [0.0, 1.0]], [4, 1, null]]

from docs
where tenant = 1
apply nearest(embedding, [2.0, 0.0], 2)
select id
test _.rows should be [[1], [3]]
```

- A `where` before it chooses the rows to search; one after it only drops rows from the result.
- `metric = 'cosine'` is the default; also `'euclidean'` and `'inner_product'`, whose distance is the negated inner product.
- The query vector and `k` are constants, `val`s, or model arguments. For rows like row 42, the query vector can be a query that returns one vector: `apply nearest(embedding, (from docs where id = 42 select embedding), 10)`. No row, several rows, or NULL is an error.
- The column is an array of numbers with the query's dimensions; NULL vectors are never returned. Rename an input column named `distance`.
- Wvlet doesn't compute embeddings: the user supplies the vectors.
- Runs on the wvlet engine only. On DuckDB and Trino, use `add embedding.cosine_distance([...]) as distance`, `order by distance`, and `limit k`.

### Hybrid search (RAG)

Merge `search` and `nearest` by reciprocal rank: scores and distances aren't comparable, ranks are. Put the same filters before both, and again after joining the rows back by `id` when ids are unique only within a tenant. Use `OR` between the words of a question, each in double quotes (`"error:" OR "disk"`), since punctuation is query syntax.

```wvlet
val chunks(id, tenant, body, embedding) = [[1, 1, 'a columnar engine', [0.9, 0.1]], [2, 1, 'near vectors', [0.1, 0.9]], [3, 1, 'an engine', [0.8, 0.3]]]

model by_words(words: string, t: int) = {
  from chunks
  where tenant = t
  apply search(words, body)
  order by score desc, id
  limit 50
  select id, row_number() over (order by score desc, id) as rank
}

model by_meaning(query: array[double], t: int) = {
  from chunks
  where tenant = t
  apply nearest(embedding, query, 50)
  select id, row_number() over (order by distance, id) as rank
}

from by_words('columnar OR engine', 1)
concat { from by_meaning([1.0, 0.2], 1) }
group by id
agg (1.0 / (60 + rank)).sum as relevance
order by relevance desc, id
limit 2
select id
test _.rows should be [[1], [3]]
```

## Intervals

`interval_depth(start, end)` returns how many `[start, end)` intervals are open from each distinct start or end (`at`) until the next one; `interval_merge(start, end)` returns the ranges they cover.

```wvlet run
val jobs(started_at, ended_at) = [[1, 5], [3, 7], [7, 9], [null, 2]]

from jobs
apply interval_depth(started_at, ended_at)
order by at
test _.rows should be [[1, 1], [3, 2], [5, 1], [7, 1], [9, 0]]
```

```wvlet run
val jobs(started_at, ended_at) = [[1, 5], [3, 7], [7, 9], [11, 12]]

from jobs
apply interval_merge(started_at, ended_at)
order by start_at
test _.rows should be [[1, 9, 3], [11, 12, 1]]
```

- Intervals are half-open: one ending at 7 and one starting at 7 don't overlap, but they merge into one range. Rows with a NULL bound or `end <= start` are dropped.
- Both run on every engine and over the whole input; filter to one group (e.g. one account) first for per-group results.
- A partial query of your own with the same name takes precedence.

### Name the columns once

`extend X as interval[A]` or `extend X as edge[A]` maps rows to the columns these operators take, so they need no arguments. Rows get the mapping from a table, model, or `val` table named X, or from `cast as X`, which holds until `select`, `join`, or `agg`.

```wvlet run
extend job_run as interval[long] = {
  def interval_start = created_at
  def interval_end = created_at + elapsed
}

val runs(created_at, elapsed) = [[1, 4], [3, 4], [9, 1]]

from runs
cast as job_run
apply interval_merge
order by start_at
test _.rows should be [[1, 7, 2], [9, 10, 1]]
```

- `edge[A]` has `edge_src` and `edge_dst` for `connected_components` and `reachable`; `interval[A]` has `interval_start` and `interval_end`, and `A` must be orderable.
- Each def must use the rows' columns and have type `A`; explicit arguments still work.

## Subqueries and named queries

```wvlet run
val orders(id, status) = [[1, 'paid'], [2, 'open']]

with paid as {
  from orders
  where status = 'paid'
}
from paid
test _.size should be 1
```

A `{ ... }` block is a subquery wherever a relation is expected: `from { from t where x > 0 }`.

## Sorting

`order by total desc, name asc nulls last`. `order by 1` sorts by the first column.

## Pivot and unpivot

`pivot on month` without `in (...)` finds the values itself, except on Trino, where it fails at compile time: list them there. Trino also needs a `group by` over an input of unknown columns, such as raw SQL.

```wvlet run
val sales(region, month, amount) = [
  ['us', 'jan', 1], ['us', 'feb', 2], ['eu', 'jan', 3],
]

from sales
pivot on month in ('jan', 'feb')
group by region
agg amount.sum
order by region
test _.columns should be ['region', 'jan', 'feb']
```

```wvlet run
val wide(id, jan, feb) = [[1, 10, 20]]

from wide
unpivot amount for month in (jan, feb)
test _.size should be 2
```

## Window functions

```wvlet run
val orders(customer_id, day, amount) = [['c1', 1, 10], ['c1', 2, 20], ['c2', 1, 5]]

from orders
add amount.sum() over (partition by customer_id order by day rows [,0]) as running
add row_number() over (partition by customer_id order by day desc) as rn
where rn = 1
select customer_id, running
order by customer_id
test _.rows should be [['c1', 30], ['c2', 5]]
```

Frames: `rows [,0]` (unbounded preceding to current), `rows [-1,1]`, `rows [0,]`. Without `rows`, `order by` gives a running value that includes all rows with the same `order by` value.

## Expressions

| Expression | Meaning |
|------------|---------|
| `'text'`, `"text"`, `"""multi-line"""` | String literals |
| `true`, `false`, `null` | Boolean and null literals |
| `` `order id` `` | Quoted identifier |
| `=`, `!=`, `<`, `<=`, `>`, `>=` | Comparison (`is`, `is not` also compare) |
| `and`, `or`, `not`, `!` | Logic |
| `x is null`, `x is not null` | Null checks |
| `x in (1, 2)`, `x not in (...)`, `x in (from t select id)` | Membership |
| `x between 1 and 10` | Inclusive range |
| `x like 'a%'`, `x not like ...`, `x like 'a\_%' escape '\'` | Pattern match |
| `exists { from t where ... }`, `not exists { ... }` | Subquery test; also a boolean select item (`select exists { ... } as e`) |
| `x::int`, `'2026-01-01'::date` | Cast |
| `x::array[int]` | Cast to a list (SQL's `x::INT[]`; `int[]` is a syntax error) |
| `'7 days':duration` | Duration literal (SQL's `interval`) |
| `+`, `-`, `*`, `/`, `%` | Arithmetic; `/` keeps the fraction, and `a.div(b)` drops it for integers (`(-7).div(2)` is `-3`). There is no `//` |
| `'a' + x`, `s"id-${x}"` | String concatenation; NULL counts as `''` |
| `` s`events_${d}` `` | Interpolated identifier, e.g. a table name |
| `[1, 2, 3]`, `arr[1]` | Array, 1-origin index |
| `{k: 1, s: 'v'}`, `obj.k` | Struct |
| `map {"a": 1}`, `map {1: 'x'}` | Map; a bare name as a key is a column |
| `xs.transform(x -> x + 1)`, `xs.filter(x -> x > 0)`, `xs.reduce((a, b) -> a + b)`, `xs.reduce(0, (acc, x) -> acc + x)`, `xs.exists(x -> x > 0)`, `xs.forall(x -> x > 0)`, `xs.zip_with(ys, (x, y) -> x * y)` | Lambda over array elements; the parameter has the element type |
| `_` | The input relation, e.g. `_.count`, `_.size` in tests |
| `sql"..."` | Raw SQL expression; `${...}` interpolates |
| `s"""..."""`, `sql"""..."""` | The same over several lines; `\${` is a literal `${` |
| `stage x = sh"cmd ${p}"` | Experimental: a shell command as a flow stage (also `for each _.k sh"..."`); `${...}` is one word of data. Runs as a task on a machine of a `wvlet server start` with a `machines.jsonc`; other places refuse it. One row per command (`item_key`, `state`, `exit_code`, `output`, ...), where `output` is what it wrote to the file `$WVLET_OUTPUT`; `retries` repeats only failed ones |

```wvlet run
val t(score) = [[95], [85], [70], [null]]

from t
add
  if score >= 90 then 'A' else if score >= 80 then 'B' else 'C' as by_if
add
  case
    when score >= 90 then 'A'
    when score >= 80 then 'B'
    else 'C'
  as by_case
add s"score: ${score}" as label
where score is not null
order by score desc
test _.rows should contain [95, 'A', 'A', 'score: 95']
```

## Comments

- `-- line comment`
- `---` opens and closes a Markdown doc comment block, usually placed before a `model`.

## Writes

```wvlet
from orders
where day = '2026-11-01'
save to daily_orders              -- create or replace a table

from orders
save to 'out/orders.parquet'      -- write a file

from orders
save to 'out/orders/' with format: 'parquet'  -- a new folder of Parquet files (wvlet engine)

from 'data/events.parquet'        -- Parquet to an Iceberg table (wvlet engine, local folder)
save to 'lake/events' with format: 'iceberg', partition_by: 'country'

from 'data/events_today.parquet'
append to 'lake/events'           -- add an Iceberg snapshot

from new_orders
append to orders                  -- insert; creates the table if missing

from new_orders
append to orders on order_id      -- insert or update by key (MERGE); `exclude` columns that orders lacks first

from order_changes                -- merge: the first clause whose condition holds applies
append to orders on order_id
  when matched and new.op = 'delete' then delete
  when matched then update qty = orders.qty + new.qty   -- new.<c>: incoming row
  when unmatched then insert                            -- or insert c = expr, ...
  when missing then delete        -- table rows absent from the input (not on Trino/Snowflake)

from orders
where status = 'test'
delete                            -- delete matching rows of the source table
```

More write forms (`save as view`, `update`, `create table`, `reshape`, `drop table`) are in
[models.md](models.md#tables-and-writes).

## Versions and databases (wvlet engine, L-Store)

With a connector's `"lstore": "<folder>"`, every commit is a numbered version of the database:

```wvlet
show versions in orders                    -- versions that changed orders, newest first
from orders at version 120                 -- read a table as of a version
from changes(orders, from: 120)            -- rows inserted/deleted after version 120, per transaction (to: 130, net: true, key: [id]); delete files, reshape (latest columns), and restores too
create subscription etl on orders          -- a cursor at the current version; expiry keeps its changes (with max_lag: '3 days'; default 7 days, then SUBSCRIPTION_EXPIRED)
from changes(orders, since: subscription 'etl')  -- changes after the subscription's version
advance subscription etl to version 130    -- after processing; show subscriptions, drop subscription etl
create snapshot month_close                -- name the current version
from orders at snapshot month_close
create table orders_test clone orders at version 120  -- no data copied
from system.commits                        -- also system.changesets (one row per transaction), system.tables, schemas, columns, partitions, partition_stats, partition_sets, partition_set_stats, snapshots, roots, dropped_tables
call compact_catalog()                     -- compact the catalog now (call prod.compact_catalog() for an imported one)
call rewrite_files('events', sort_by: 'time')  -- merge small data files (under 32 MB) into sorted ones; no table: every table
call add_files('events', files: '/data/in/*.mpc1')  -- read MPC1 files in place, matched by column name (file, folder, or glob; local or s3://); never deleted. ignore_extra_columns: true, add_again: true. call remove_files('events', files: '...') takes them out; rewrite_files copies them to Parquet
call create_text_index('articles', columns: 'title, body')  -- keep a text index (tokenizer: 'words+porter' to choose one); writes keep it up to date. search directly on the table (no where before it) uses it, with the same rows and scores
call build_text_index('articles')          -- build it for files that lack it (rebuild: true for all); call drop_text_index('articles') removes it
call create_vector_index('docs', column: 'embedding')  -- add a vector index (metric: 'euclidean' or 'inner_product' instead of cosine); a table can have several. nearest by that column and metric uses it, also with where before it, and becomes approximate
call build_vector_index('docs')            -- as for text, for all of them; call drop_vector_index('docs') removes all, with column: or metric: only those that match
call export_iceberg('orders')              -- write iceberg/orders/ for other engines (version: 120 to fix one; 'sales.orders' writes iceberg/sales.orders/); call drop_iceberg_export('orders') removes it
call check()                               -- check the log, data files, and roots (status ok or failed)
call set_retention(days: 30, versions: 5)  -- keep 30 days of versions (table: 'events' for one table)
call set_retention(table: 'src', days: 'inf')  -- one table or workspace keeps every version from its creation
call expire()                              -- delete files no retained version reads (also automatic after writes, blocks, builds)
call remove_orphans()                      -- delete garbage older than 3 days: failed writes, stale staging, dropped branches
restore table orders                       -- restore the latest dropped orders with its versions (as orders_old: another name)
restore table orders at version 120        -- roll orders back to version 120, as a new version
call set_retention(dropped_days: 30)       -- keep the latest drop of each name restorable for 30 days (default 7)
reshape orders { rename note as memo }     -- add/drop/rename/widen columns: no data file is rewritten

create workspace docs                      -- versioned files next to the tables, named like a table
put 'notes' to docs with message: 'import' -- upload a local folder (or a file, or a glob 'out/**/*.json') as one commit; unchanged files are skipped
put 'out/r.md' to docs/'reports/latest.md' -- one file at a path; docs/'runs/' puts files under a folder
remove docs/'tmp/', docs/'old.md'          -- a folder (ending in /) and a file, as one commit
from docs                                  -- path, bytes, sha256, content_type, mode, metadata, object_path, version (at version n too)
from read_text(docs, '**/*.md')            -- the files a glob matches, with column text; files(docs, 'g') without content, read_bytes(...) with base64
from blame(docs, 'a.md')                   -- per line: path, line, text, and the version, tx_id, author, time, message that last changed it
show log in docs                           -- commits that changed docs: message, added, modified, deleted, paths (all: system.workspace_log)
from changes(docs, from: 120)              -- path changes per transaction: _change add/modify/delete
show diff in docs from version 120 to version 130  -- net path changes = changes(docs, from: 120, to: 130, net: true)

import database 'data/prod'                -- name a database by path: alias prod
create database 'scratch' as dev           -- a new database
create database 'scratch' as dev if not exists  -- create, or open the one there
from prod.main.orders
save to dev.orders_copy                    -- dev.orders_copy = dev.main.orders_copy
show tables in prod                        -- also show databases, show schemas
use database prod                          -- prod is now current: `orders` = prod.main.orders

create schema prod.sales                   -- group tables; older wvlet builds then refuse prod
from prod.main.orders
save to prod.sales.orders                  -- same name, another schema
rename schema prod.sales to crm            -- its tables move: prod.crm.orders
drop schema prod.crm with cascade: true    -- drops its tables too, in one commit

create branch exp                          -- fork the database, no copy (at version N too)
use branch exp                             -- writes now stay off main
from orders at branch main                 -- read another branch
show branches
drop branch exp
merge branch dev with message: 'm'         -- merge dev's workspace files into the current branch (into main: another one); fails if a branch changed a table
from system.merge_conflicts                -- after MERGE_CONFLICT: the files to settle, with git-style markers in text
resolve docs/'a.md' using theirs           -- or ours, base, 'local/file.md'; the last one commits the merge
abort merge                                -- drop the staged merge (or revert, or cherry-pick)
merge branch dev with resolver: 'sh r.sh'  -- on conflicts, run r.sh: one JSON conflict per stdin line (workspace, path, reason, base, ours, theirs, text); it prints {"workspace","path","using":"ours|theirs|base"} or "text"/"base64" per settled conflict
revert changeset 12                        -- undo version 12's file changes as a new commit (12.1: its transaction 1)
cherry-pick changeset 30 from branch dev   -- apply dev's changeset here; conflicts stage as in a merge
rebase branch dev onto main as dev2        -- replay dev's changesets onto main's head (no `as`: re-create dev); after a conflict, resolve on dev2 and run it again
call set_workspace('docs', main_commits: 'merges')  -- main takes docs' changes only by merges
create workspace src with template: 'source'  -- main_commits: 'merges' and retention_days: 'inf' (history kept forever)
create workspace deps with template: 'cache'  -- a cache drive: only the latest version is kept
call repack('docs')                        -- move the live files of mostly dead pack objects into new packs (no path change)
```

`import` gives something a new name (a module, or a database by path: `import database 'data/prod'` names it `prod`, the path's last part without a database file extension (`.duckdb`, `.ddb`, `.db`, `.sqlite`); add `as x` for another name or when that part isn't a plain name; `import 'path' as x` is the short form); `use` switches the current context, with an explicit kind: `use connector c`, `use schema s`, `use database prod`, `use branch b`, `use device gpu|cpu|auto|local|cluster`. Bare `use x` is a shorthand. Devices, imported databases, and profile connectors never share a name: an import alias can't be a connector name, and connectors can't be named `system`, `tpch`, `tpcds`, `gpu`, or `cpu`. Versions go on reads (`from t at version n`), never on `import` or `use`. An L-Store `import` or `create database` works under any connector: under Trino or Snowflake it opens on the profile's wvlet engine, and a query reading only `prod.main.t` runs there, and a join with the active connector's tables runs as a federated query.

Commit writes to several tables at one version, after an audit:

```wvlet
transaction {
  from 'raw/orders.parquet'
  save to orders
  from orders
  group by order_date
  agg _.count as n
  save to daily_orders
  from daily_orders
  test _.size should not be 0   -- a failed test or an error publishes nothing
}
```

Statements in the block read its own writes. A conflicting concurrent commit re-runs the block
(up to 3 times). One database per block; blocks don't nest.

Tables of an `oltp` profile connector (`"type": "oltp"`, `"properties": {"schema": "schema.sql"}`, a
file of `create table` statements) take the same statements. A key filter (`=`, `in (…)`, a range) is a key lookup, and each statement or block is one
transaction; a conflict fails it with `COMMIT_CONFLICT`, except that `wvlet server start` re-runs a block of only OLTP
statements (up to 10 times). `COMMIT_RESULT_UNKNOWN`, from a store that several servers keep, means that the rows may be
stored or not: read them before running the statement again. A block that writes only OLTP tables runs
on any engine; on DuckDB or Snowflake, a write to another table in it fails with `NOT_IMPLEMENTED`:

```wvlet
append to app.accounts on id {          -- `on` must name the primary key
  from [[1, 'alice', 100]] as t(id, name, balance)
}
transaction {
  from app.accounts where id = 1 update balance = balance - 30
  from app.accounts where id = 2 update balance = balance + 30
  from app.accounts where id = 1
  test _.size should be 1
}
```

With `"mirror": "data/lake"` in the connector's `properties` (it needs `path`), Wvlet keeps a columnar copy of the tables in that
L-Store database, about 5 seconds behind (`mirrorInterval`). Keep querying `app.<table>`: large scans on the wvlet engine read
the copy plus the rows changed since, so they are always up to date, and reads by key stay on the store. `call app.mirror_status()` tells how far behind it is.

Plain `append to app.accounts { … }` fails on an existing key; `save to` can't replace an OLTP
table. A block writes one store: one OLTP connector or one L-Store database. SQL: `BEGIN; ... COMMIT;` or
`ROLLBACK;`. On DuckDB and Snowflake it compiles to `BEGIN TRANSACTION; ... COMMIT;`.

`at`, `version`, `snapshot`, `database`, `device`, `branch`, and `transaction` stay usable as column and
table names. SQL files read a version with `FOR VERSION AS OF 120`. `wvlet build` commits all
models at one version, and a failed build publishes none. `from system.catalogs` lists imported
databases and `from system.branches` the branches, with `last_commit_millis` and the
`own_files` / `own_bytes` only each one holds (what `drop branch` frees). A database compacts its file statistics by
itself after writes; `call compact_catalog()` (or `call prod.compact_catalog()`, or `wvlet catalog compact-catalog <path>`)
does it now, returns one row whose `content` is `{"root":<version>,"tables":[...]}`, changes no
query result, and can't run in a `transaction` block; `from system.roots` lists what the root
holds. `call check()` (or `wvlet catalog check <path>`) checks every branch's log, every data
file's size and CRC32, partition sets, and roots, and returns `status` `ok` or `failed` with a JSON
report; a read of a truncated or missing data file fails with `CORRUPTED_DATA_FILE`. Versions older than the retention window (7 days, at least the latest version) expire:
`call expire()` (or `wvlet catalog expire <path>`) deletes the files no retained version, snapshot,
or branch reads, and reading an expired version fails with `VERSION_EXPIRED`; `show versions` marks
them `expired`. Expiry also deletes the log entries of expired versions past 3 days (older wvlet
releases then refuse the database), and removes garbage older than 3 days (files of failed or discarded writes,
stale staged changes, dropped branches' logs, superseded roots); `call remove_orphans()` (or
`wvlet catalog remove-orphans <path>`) does only that. `restore table t` restores the latest
dropped `t`, a table or a workspace (or `at version n` the table named `t` then, live or dropped) as a new version that
keeps its history; `from system.dropped_tables` lists what is restorable, and the latest drop of
each name stays restorable for `dropped_days` (default 7) whatever the window. `restore` is not
reserved. `call q.p()` calls procedure `p` of database `q` when `q` is an imported database, else
tool `p` of connector `q`. L-Store runs on every CLI (JVM, npm,
native), not in the browser playground, in local folders or under `s3://`, `gs://`, `az://` prefixes:
`create database 's3://bucket/prefix/prod' as prod if not exists with profile: 'aws-profile'`
(S3 options `profile`, `region`, `endpoint`, `path_style`; never credentials in a query; GCS and
Azure use default credentials; `wvlet catalog <command> s3://… --aws-profile <name>` takes the
same profiles). Guide: https://wvlet.org/wvlet/docs/engines/wvlet-engine-lstore

## Access control (server with an access.json)

```wvlet
grant read, append on schema sales.analytics to group analysts
revoke read on table sales.analytics.daily from user 'alice@example.com'
show grants on catalog sales
show grants to group analysts
grant run_job on org acme to org acme
grant deploy on project finance_etl to user 'ci-finance'
grant read on location sales_files to group analysts
```

Privileges: `usage`, `read`, `append`, `write`, `create`, `ownership` (`all privileges`); SQL's
`select` and `insert` mean `read` and `append`. Objects: `catalog` (or `database`), `schema`,
`table`, `connection`, `org`, `project`, `machine`, `location`; unqualified names use the current catalog and schema.
`read` and `write` on a `location` (a folder such as `s3://bucket/sales/`, which the server's operator
names in `locations.jsonc`) open the remote files in it: `from 's3://…'` needs `read` and
`save to 's3://…'` needs `write`, else they fail with `PERMISSION_DENIED`.
`run_job` (on an org) is needed to run any query or statement other than `show`, `describe`, `use`,
and grants; `create` on an org creates projects; `deploy` (implies `trigger`) and `trigger` are
granted on projects; `trigger` starts, resumes, and cancels a project's runs, as do the deploying
org's admins; any grant on a project (`usage` included) shows its runs. `run_task` (run commands) and `serve` (be the runner) are granted on machines. A privilege on a kind it doesn't apply to fails with `INVALID_ARGUMENT`. Grantees: `user`,
`group`, `org`; quote names that aren't identifiers. `grant` and `revoke` need `ownership` on the
object or an admin and change the policy file, never the backend. `show grants on <object>` needs
`ownership`, `show grants to <grantee>` membership, and bare `show grants` lists your own. Without
a policy they fail with `NOT_IMPLEMENTED`, except SQL `show grants [on [table] t]`, which passes
through to Trino. SQL: `GRANT SELECT ON t TO alice` (object kind defaults to `table`, grantee to
`user`). A deployed project's flows run as its `runAs` (else the active revision's deployer): each stage, sensor,
`save`/`append`, and activation is checked against that user's grants and `run_job` when it runs,
and a denied stage fails with `PERMISSION_DENIED`.

## Reserved keywords

These words cannot be bare column or table names. Quote them with back quotes
(`` `order` ``) or pick another name. The list is generated from the parser.

<!-- BEGIN GENERATED: reserved-keywords -->
`add`, `agg`, `all`, `and`, `append`, `as`, `asc`, `asof`, `be`, `between`, `by`, `case`, `contain`, `create`, `cross`, `debug`, `dedup`, `def`, `delete`, `desc`, `describe`, `distinct`, `drop`, `else`, `escape`, `except`, `exclude`, `execute`, `exists`, `explain`, `export`, `extends`, `false`, `first`, `for`, `from`, `full`, `group`, `having`, `if`, `import`, `in`, `inline`, `inner`, `intersect`, `is`, `join`, `last`, `left`, `let`, `like`, `limit`, `map`, `model`, `native`, `not`, `null`, `nulls`, `of`, `on`, `or`, `order`, `over`, `package`, `partition`, `pivot`, `rename`, `right`, `rows`, `run`, `sample`, `save`, `select`, `shift`, `should`, `show`, `test`, `then`, `this`, `to`, `true`, `truncate`, `type`, `unpivot`, `update`, `use`, `val`, `when`, `where`, `with`
<!-- END GENERATED: reserved-keywords -->

Words such as `count`, `end`, and `stage` are names without quotes, also after a comma:
`exclude user_id, count` drops two columns. After a trailing comma, start the next operator with `|`.
