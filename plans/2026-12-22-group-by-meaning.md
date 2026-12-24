# What `group by` returns

Status: draft for review, with a local prototype for DuckDB and the Wvlet engine. Decided: a grouping returns key → rows, a plain column is the group's list, and the CLI may show `arbitrary(…)` for convenience.

## Goals

- `group by k` returns key → [rows of the group], as Scala's `groupBy` returns `Map[K, Seq[Row]]`.
- Every prefix of a query is a query: `from … | group by k` compiles and runs on each target, or fails at compile time with a way forward.
- A query that aggregates its groups keeps its SQL, its engine plan, and its cost.

## Today

A bare `group by` returns its keys and then `arbitrary(c)` for each input column `c`, the keys included. Three parts of the code disagree about what that means:

- The type already says key → rows. `GroupBy.relationType` is `AggregationType(keys, child)`, whose fields are the keys and `_: array[row]`, and it resolves a non-key column `price` to `array[price]`. An error message says so too: "after group by, a column holds the values of a group: aggregate them first".
- `SqlGenerator` and the engine print one arbitrary value per column, under names (`arbitrary(price)`) that the type doesn't list. An operator above can use them only by special cases (`groupColumns`).
- The two targets disagree on a plain column. Measured with `t(k, s, n)`:

| Query after `from t` | DuckDB | Wvlet engine |
| --- | --- | --- |
| `group by k` | `k, arbitrary(k), arbitrary(s), arbitrary(n)` | same |
| `group by k select k, n` | fails: `n` must appear in the GROUP BY clause | an arbitrary `n` |
| `group by k where n > 1` | fails, same reason | filters on an arbitrary `n` |
| `group by k order by n` | fails, same reason | fails: column not found |
| `group by k select k, _ as items` | fails: `_` not found | fails: `_` not found |
| `group by k add _.count as c` | fails: `k` must appear in GROUP BY | fails: count is not allowed here |
| `group by k group by k` | fails: `_` not found | arbitrary of arbitrary |
| `group by rollup(k, s)` | fails: no function `rollup` | works |
| `group by rollup(k, s) agg _.count` | fails, same reason | fails: unsupported function `rollup` |
| `group by a.k` over a join | fails: syntax error at `.` | works, but two columns share the name `arbitrary(k)` |

## Design

### The type

`from r | group by k1, k2` has type `(k1, k2, rows: array[R])`, with `R` the row type of `r`. This is `AggregationType` as it is, so the change is in what the targets return, not in the type. How the CLI [shows it](#showing-groups-in-the-cli) is a separate matter.

- One output row per group. Keys come first, named as `agg` names them: the alias, or the last part of `t.k`, or the text of a computed key.
- A row in the group is complete: it still has the key columns, as in Scala. Dropping them would lose values under a computed key (`group by ts.year`) and in the total rows of a rollup.
- Over a join, `R` has one nested struct per input, named as the input is: `{a: {k, s}, b: {k, w}}`. A flat struct can't hold two columns `k`. Nesting only when names clash would change the shape of the result when a table gains a column, so a join always nests.
- `rows` above is the column `_`; see [its name](#the-name-of-the-rows).

### A plain column that isn't a key

`price` after `group by k` is the list of the group's prices: `group by` brings each column of the rows into scope as a list, so that `price.sum` is a dot call on that list. The type already says this (`array[price]`), and `price` alone follows from it: `group by k | select k, price` returns lists.

- On the engine this replaces an arbitrary value; the generated SQL failed on DuckDB, so nothing there changes its result.
- A forgotten aggregation returns lists instead of an error. `price.any` picks one value.
- A name that is a key stays the key.
- Comparing the list with one value (`where price > 1`) is an error: aggregate it (`where price.max > 1`), or filter the rows before the `group by`.

### Lowering

The proposal had three cases, chosen by the operator that follows. The cases hold, but adjacency is not the right test:

- `group by k | count` counts the groups, and `group by k | order by k | limit 3 | select k` reads only keys. No aggregation follows, yet the rows must not be built, nor a target rejected for being unable to build them.
- `select` with no aggregate isn't case 1 if it reads the rows.

So the rule is by use: **rows are built only if something reads them, and the final output reads them.**

1. **Nothing reads the rows.** Plain `GROUP BY`: keys, aggregates, HAVING. This covers `agg`, `select` with aggregates, `where _.count > 1`, `count`, and keys alone, like Scala's `groupMapReduce`. SQL and plans of aggregations stay as they are.
2. **Only operators within each group read them** (sort, limit, row numbers over the rows): window functions partitioned by the key. Design only, [below](#operators-within-a-group).
3. **The rows are output.** An array of structs. A target that can't return the same groups, rows, field names, field types, and NULLs fails at compile time and suggests `agg`.

DuckDB SQL for case 3:

```sql
select k, list(struct_pack(k => k, s => s, n => n)) as _ from t group by k
select a.k as k, list(struct_pack(a => struct_pack(k => a.k, s => a.s), b => struct_pack(k => b.k, w => b.w))) as _
from t as a join u as b on a.k = b.k group by a.k
```

When the columns of an input aren't all known by name (an unresolved table, a wildcard, or an unnamed or repeated column), the generator uses DuckDB's row variable, `list(t)`. The listed form comes first because in `from g group by g` over a table `g` with a column `g`, `list(g)` collects the column. `struct_pack` is used rather than the literal `{k: k}` because Wvlet's own SQL parser reads only the former.

### Operators after a grouping

A grouping is a relation with one row per group, so an operator that follows it works on groups. To work on the rows inside a group, name them.

| Operator | Meaning | Today on DuckDB |
| --- | --- | --- |
| `agg` | Keys and one value per aggregate; the rows are dropped | works |
| `select` | One output row per group, from keys, aggregates, and the rows | works without `_` |
| `where` | Keeps whole groups, by keys or aggregates (HAVING) | works |
| `add` | The keys, the rows, and a new column per group. An aggregate reads the group, as in `agg` | aggregates fail |
| `exclude`, `rename`, `shift` | Edit the keys and the rows column | on the `arbitrary(…)` names |
| `order by` | Orders the groups, by keys or aggregates; not the rows inside | works |
| `limit` | Limits the number of groups; not the rows inside | works |
| `count` | The number of groups. `agg _.count` counts each group's rows | works |
| `join` | Joins each group once, usually on a key; its rows stay nested | works |
| `concat`, `intersect`, `except` | Both sides need the same keys and row type | works |
| `dedup`, `select distinct` | Distinct groups. No effect after a bare `group by`, except with grouping sets | works |
| another `group by` | Groups the groups: each row is a group with its own nested rows. `agg _.count` then counts groups | bare form fails |
| `test` | `_` is the result: `_.columns` is the keys and the rows column, `_.size` the number of groups | works |
| `debug` | Shows the grouping and passes it on. A `debug` that prints the grouping builds rows that the query itself doesn't need | works |
| `save to` | Writes the rows as a nested column | writes `arbitrary(…)` |

`GROUP BY DISTINCT` (`GroupBy.distinct`, from SQL only) drops repeated grouping sets. It doesn't change what a group holds, and there is no flow syntax for it.

### Rollup, cube, and grouping sets

- One output row per group of every set, and that group's rows: the total row holds all rows. Input rows are repeated once per set, so `cube` over 4 keys builds 16 copies.
- A key that a set leaves out is NULL in the output, while the rows inside keep their values. This helps, but a total still looks like the group of a real NULL key. `grouping(k)` tells them apart. The result is therefore not a `Map`: two output rows may have the same keys.
- The output keys are the keys inside `rollup(…)`, not `rollup(…)` itself. The same fix is needed in `agg` after a rollup, which fails today on both targets; that is a separate bug.

### NULL keys

All rows whose key is NULL form one group, as in GROUP BY and in Scala's `groupBy` with `None`. Window lowering agrees: PARTITION BY also puts NULLs in one partition. A join on the key drops that group, as any equi-join does.

### Order of rows inside a group

Scala's `groupBy` keeps the input order in each group. SQL doesn't, and DuckDB documents that `list` without an ORDER BY can be non-deterministic. The rows are unordered, like any relation, unless the input of the `group by` is sorted: `order by ts | group by user` keeps the order in each group, written out as `list(… order by ts)`. The same holds for a column list (`price`). A `where` or `limit` between the two keeps the order. Aggregates written in the query, such as `price.first`, don't get the sort keys.

### Memory

- Case 1 costs what it costs today. Case 3 holds every input row, with all its columns. An earlier hand-written `array_agg` over lineitem at SF1 took 0.57 s on DuckDB, against 0.01 s for a sum. The prototype's form, with all 16 columns, is dearer (best of 3, into a temporary table, on a busy laptop, so read it as orders of magnitude):

| lineitem at SF1 (6M rows), DuckDB 2.0.1 | `sum` | `arbitrary` per column (today) | rows (prototype) |
| --- | --- | --- | --- |
| `group by l_returnflag` (3 groups) | 0.01 s | 0.03 s | 2.66 s |
| `group by l_orderkey` (1.5M groups) | 0.02 s | 0.27 s | 1.36 s |

- Memory is the harder limit. Of the 24 TPC-DS prefixes that end in a grouping and fail today, 22 now return their rows at SF1 within 9 s and 3 GB. A rollup over a join, Q70, ran out of the 3 GB, and Q22's rollup was stopped at 9 s.
- DuckDB documents that some intermediate aggregate states can't be offloaded to disk; its page names `string_agg`, and says nothing about `list` ([tuning](https://duckdb.org/docs/2.0/guides/performance/how_to_tune_workloads)).
- The engine partitions the groups by key hash, so `array_agg` runs in parallel, but it doesn't split into partial aggregates, and each struct is a boxed value. A columnar list builder would be needed before this is a good way to export data.
- Exploring in the CLI stays cheap, since it shows samples instead of building the rows (next section). Saving, exporting, or testing a bare grouping pays for the rows. A later `limit` doesn't help, since it limits groups.

### Showing groups in the CLI

The rows are what a grouping means; the CLI doesn't have to print them. For a query that ends in a `group by`, `wvlet run` and the REPL show the keys and `arbitrary(c)` for each column, as today. One sample per column fits a terminal, and costs what it costs today: the rows are never built.

This is only a way to show a result. Whatever reads the result gets the rows: an operator that follows, `test`, `save to`, `--format csv` and `json`, and clients of the server. A query with a `test` prints its rows, since it runs once for both.

- Two columns of a join that share a name are shown as `arbitrary(a.k)` and `arbitrary(b.k)`.
- The samples of one line may come from different rows of the group.
- The web UI could show the same, and expand a group on demand.

### Operators within a group

Design only. Two separate questions: how to write it, and how to lower it.

Writing it: `limit 3` after `group by` already means three groups, so the rows need a name in the expression. A subquery over the rows reuses the operators as they are, for example `select k, { from _ order by n desc limit 3 } as top`. Methods on the rows (`_.sort_by(n).take(3)`) are the Scala form, but add a second spelling of `order by` and `limit`.

Lowering it to windows works, with three limits:

- **Filtering can lose groups.** `where row_number() … <= 3` drops a group whose rows are all filtered out, where Scala keeps the key with an empty list. When the result stays nested, use `list(row order by n desc) filter (where rn <= 3)`, with an empty list for NULL.
- **Grouping sets have no window form.** A row belongs to one partition, but to several groups of a rollup. Expand the sets first, or fail.
- **Only the flattened form is cheap.** `… | unnest` right after it needs only the window. Nested output is still case 3.

It isn't small: it needs syntax, typing of a subquery over `_`, and a new fold rule in the Lean model. So the prototype leaves it out.

## The name of the rows

The rows are `_`, the name the type already gives the column, and `_ as items` names them where they are used, as `as` does for any other expression: `group by k | select k, _ as items`. This needs no new syntax. It is acceptable rather than ideal, so a better name can still replace it. `where`, `order by`, and `limit` on groups keep `_`; after `select`, `_` is the new input, and the rows go by the name given there. The candidates:

| Name | For | Against |
| --- | --- | --- |
| `_` | Documented: after `group by`, `_` is the rows of each group | One operator later `_` means the current input again, so `_.count` could mean the rows or the groups |
| `rows` | Says what it holds | A keyword in window frames; clashes with a column `rows` |
| `values` | Scala's and Kotlin's word for the map side | `VALUES` is a SQL keyword |
| `group` | `group.count` reads well, as LINQ's `into g` | A keyword in both languages |
| `items` | Neutral, no keyword | Likely as a real column (order items) |
| The input's name (`orders`) | `orders.count` reads best | Changes with the source; none for a subquery or a join |
| Given by the user: `group by k into g` | Never clashes, never surprises | A new keyword, and a bare `group by` still needs a default |
| Given by the user: `group by k as g` | The keyword Wvlet already has | Taken: it names the key (`group by n % 3 as m`), and in `group by a as x, b as y` it names `b`. A line break doesn't end the item, so `as g` on the next line reads the same |

A default name has to clash visibly (a compile-time error) with a key of the same name.

## What breaks

Surveyed by parsing all 1,030 `.wv` files and `wvlet` blocks of the docs under `spec/`, `website/`, `plugins/`, `sdks/`, `design/`, and the playground, at the commit this starts from. They hold 207 groupings. 52 files and blocks don't parse alone, mostly syntax templates and negative specs, so they aren't covered. Queries inside Scala tests were searched by text, for bare groupings only.

**A plain non-key column after a grouping: no query relies on `arbitrary`.** The survey found two reads, and neither wants an arbitrary value:

- `spec/tpch/q15.wv` groups by the select's own alias (`group by supplier_no select supplier_no = l_suppkey`), so the column is the key. The list must not apply to this form.
- `spec/sql/hive-parseable/wvlet-to-hive.wv` passes the column to an array function: `group by session_id select session_id, array_distinct(user_id)`. It already reads `user_id` as the group's list.

This is expected: DuckDB rejects such a query, so only one written for the engine alone could depend on it. What can break is outside this repository, in engine-only queries.

**A bare grouping as the output: few uses, all in tests and docs.**

| Where | What it relies on | Change |
| --- | --- | --- |
| `spec/basic/nest-filter.wv`, `group-by-carried-nulls.wv` | The names `arbitrary(…)`, and the non-NULL rule | Updated in the prototype |
| `spec/trino/group-by-reserved-keywords.wv` | The names, on Trino | None until Trino returns rows |
| `spec/basic/agg_rel.wv`, `model/model1.wv` (2), `sql-block-folding.wv` (2) | That it runs, or the number of groups | None |
| `FlowQueryRowsTest`, one case | The names, in `exclude` | Updated in the prototype |
| `website/docs/syntax/aggregation.md`, `website/docs/development/design.md` | Describe the default `arbitrary` | To rewrite: it is what the CLI shows, not what the query returns |

**Migration.**

- `group by k`, saved or read by another query, for a sample of each column: name the columns, `group by k agg price.any as price`.
- `group by k where price > 1`, on the engine: write `price.any`, or the aggregate that is meant.
- `group by k select k, price` for one value, on the engine: write `price.any`. For a column that depends on the key, add it to the keys.
- A name such as `` `arbitrary(price)` `` in a later operator: use the alias given in `agg`.
- One row per key with whole rows picked together (what `arbitrary` per column doesn't promise, since each column may come from another row): a window with `row_number()`.

## Other engines

From documentation read on 2026-12-22; nothing was run. The prototype leaves these targets as they are.

| | Rows as an array | NULL | Types and names | Order | Limits | Verdict |
| --- | --- | --- | --- | --- | --- | --- |
| Trino | `array_agg(cast(row(…) as row(k varchar, …)))` | A row value isn't NULL, so it should be kept. [The page](https://trino.io/docs/current/functions/aggregate.html) says both that aggregates ignore NULLs and that a FILTER is needed to remove them from `array_agg` | Kept, since the cast names every field; needs all column types | ORDER BY inside the call | [Query memory](https://trino.io/docs/current/admin/properties-resource-management.html) | Likely faithful; confirm with a run. Fail when a type is unknown |
| Snowflake | [`array_agg`](https://docs.snowflake.com/en/sql-reference/functions/array_agg)`(object_construct_keep_null(…))` | Drops NULL elements. [`object_construct`](https://docs.snowflake.com/en/sql-reference/functions/object_construct) without `_keep_null` also drops NULL fields | Semi-structured: values become VARIANT. [Casting to a structured type](https://docs.snowflake.com/en/sql-reference/data-types-structured) is documented, but not for this combination | `WITHIN GROUP (ORDER BY …)` | 128 MB per call | Fail for now: types are lost without an unverified cast, and a large group fails at run time |
| Hive | [`collect_list`](https://hive.apache.org/docs/latest/language/languagemanual-udf/)`(named_struct(…))` | Not documented | Not documented | None in the call; not documented | Not documented | Fail for now |

- Trino's rollup, cube, and grouping sets take [only column names](https://trino.io/docs/current/sql/select.html), so a computed key has to be computed below the grouping.
- `ANY_VALUE` on Snowflake [doesn't exclude NULLs](https://docs.snowflake.com/en/sql-reference/functions/any_value). So today's carried columns already break Wvlet's rule there ("any non-NULL value", marked as unchecked in [`design/sql-semantics.md`](../design/sql-semantics.md)).
- The error names the operator and the way out: `group by returns the rows of each group, which Hive can't return: add agg (e.g. agg _.count), or select the keys`.

## Effects on other areas

| Area | Effect |
| --- | --- |
| Lean, SQL folding | None for cases 1 and 3. `SqlFold` models a bare grouping as an opaque function `group (g : List R → List R)`, and neither `SQLBlock.accepts` nor the node → `FoldOp` map changes. Case 2 would need a new operator in the model first |
| Lean, others | Coercion, operators, and name lookup are unchanged: `AggregationType.find` already returns the array for a plain column |
| Typer | The type stays. A join's row should become a struct per input, which `AggregationType` doesn't say yet (its value type is the flat `ConcatType`). `_` alone needs a type and a lowering as an expression |
| Incremental models | No change: a bare grouping has no delta rule in `KeyedDelta` and is refreshed in full. It should stay so. The Lean rule needs an aggregate that depends only on which rows a group has, and a list also depends on their order |
| Federation | No change: `FederationSplit` never sends a grouping without its aggregation to a connector, so the engine builds the rows. `Cut.lean` is unaffected |
| Distributed execution | Not tested. `array_agg` doesn't split into partial aggregates, so all input rows cross an exchange |
| Access control | None: the rows hold columns that the query already reads |
| SQL semantics | The row on carried columns in `design/sql-semantics.md` is replaced, keeping its rule for `x.arbitrary` |
| Docs | `aggregation.md` ("group by without agg"), the design page's paragraph on the default `arbitrary`, `for-ai-agents.md`, and the bundled skill |

## Alternatives

**Return only the keys.** The strongest case: it is the simplest rule that every engine runs, cheap on any data, with nothing to name, and it makes "`group by` keeps the keys, `agg` adds to them" literally true. A bare grouping becomes `select distinct`. It loses because `_.count` after it reads rows that the result says are gone, so the type and the output still disagree, and there is no way to get the rows.

**Keep `arbitrary` and fix each failing case.** The strongest case: smallest change, no migration, runs on every target, and stays flat and cheap. In exploration a sample value per column is often what you want to see, and it is right for columns that depend on the key. All four failing kinds can be fixed. The CLI keeps it for that reason. As the meaning of the query it loses because the values are ones nobody asked for, the `arbitrary(…)` names have to be special-cased by each operator above, and total rows of a rollup show an arbitrary row's values as if they belonged to the total.

**Keys and aggregates in one operator**, as GoogleSQL's `|> AGGREGATE … GROUP BY …`; its documentation says "[Pipe syntax doesn't support a standalone GROUP BY operator](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/pipe-syntax)". The strongest case: no intermediate state exists, so nothing here needs an answer, and every prefix is an ordinary flat table. It loses because it gives up a step: `where` on groups before `agg`, the `pivot | group by | agg` form, and reading a query one line at a time. It would also break every aggregation written so far.

**Reject a bare `group by` at compile time.** The strongest case: SQL's rule, and safe on all targets. It loses for exploration, where the prefix ending in `group by` is a step people run.

## The prototype

On DuckDB and the Wvlet engine, a bare `group by` returns the keys and the rows, a plain column is the group's list, and the CLI shows `arbitrary(…)`.

- `GroupedRows` (`compiler/analyzer`) decides what a row is, for both targets: the inputs of a join and their names, the keys inside a rollup, and whether each column has a name.
- `SqlGenerator.defaultGroupItems` prints the keys and `list(struct_pack(…))`. `PlannerAggregations` plans one `array_agg` of a struct in place of one `arbitrary` per column.
- A select item that is a plain column prints as `list(price)`, and the engine binds it to `array_agg` in place of `arbitrary`. The engine rejects `where price > 1`, which used to test an arbitrary value; on DuckDB the SQL already failed.
- `_` and `_ as items` as select items print and bind as the same list of structs. Over a sorted input each list gets the sort keys. The generated SQL still sorts the input in a subquery first, which the fold model asks for (`SqlFoldConformanceTest`), so the sort is paid twice there; only a sort over a join moves into the lists, since the subquery would hide the names of the inputs.
- `GroupBy.isPreview` marks a grouping that is only shown. The CLI's executors set it (`GroupedRows.preview`) on a query without tests, and both targets then return `arbitrary(…)` as before. This now also works for the four kinds that failed on DuckDB. On the engine it fixes a join whose inputs share a column name: the printed values had shifted by one column. `GroupByDisplayTest` covers it through `wvlet run`.
- `GroupedRowsTest` compares the engine and the generated SQL with SQL written by hand on DuckDB, for NULL keys, computed and qualified keys, rollup, cube, inner and left joins that share a column name, an unnamed join input, HAVING, groups of groups, and `count`. It has the four failing kinds: rollup, qualified keys, shared column names, and columns without a name.

Results:

- **TPC prefixes that DuckDB can plan: 495 of 495** (the queries of `spec/tpch` and `spec/tpcds`, cut before each top-level operator, compiled with table schemas, and checked with `EXPLAIN`), from 471 on the commit this starts from. All 66 that end in a grouping now plan, from 42.
- **Case 1 is unchanged.** The other 429 prefixes and the 121 full queries compile to the same SQL text on both builds, and the engine's golden plans pass as they are.
- **The rows are right where checked.** For 21 of the 24 prefixes that used to fail, the rows in the groups add up to the input rows (under a rollup, those of the total). One has a HAVING, which drops groups; the two others hit the limits described under Memory.
- `SqlFoldConformanceTest` passes with the fixture unchanged.

One rule in this note is not met: on the engine, `group by k | order by k | limit 3 | select k` still collects the rows and then drops them, since no pass removes an unread aggregate below a sort. DuckDB does remove it, and the engine does for `count`, `agg`, and `select` directly after the grouping. That pass is needed before shipping; under [`design/engine.md`](../design/engine.md) it is a new `Optimization` toggle.

Left out:

- Trino, Snowflake, Hive, and the others still return `arbitrary` per column, with today's failures. There is no compile-time error yet.
- `_` inside a larger expression (`array_length(_)`): only `_` and `_ as items` as a whole item are read as the rows. `add _.count` fails as before.
- A plain column inside a larger expression (`array_distinct(price)`): the engine reads the list, but the generated SQL still passes the column as it is.
- Operators within a group.
- The order of a sorted input across other operators than `where` and `limit` (`order by ts | select user, ts | group by user`).
- A struct per input when a `limit` or another operator stands between a join and its `group by`: the rows are flat there.
- The web UI and the server's clients get the rows, with no sample view.
- `agg` directly after a rollup still fails on both targets, as today.
- On the engine, a join after a grouping that names the left table (`join u on t.k = u.k`) still fails with "Column not found: t.k", as today.
- The type of a join's row, which is still flat in `AggregationType`, and a clash of `_` with a key.
- Display: DuckDB's nested type is shown garbled in the result header (`struct($k?,string,…)?`), and two keys with the same name (`group by a.k, b.k`) show wrong values in the REPL's box, though the rows are right.
- SQL printed for the Wvlet engine itself (`compile -t wvlet`) uses DuckDB's `struct_pack`, which the engine's SQL route rejects ("The engine's functions have no argument named k"), so that text no longer runs there for a bare grouping, while the `arbitrary` text did. Wvlet queries on the engine don't go through SQL text.
- Docs, the bundled skill, and `design/sql-semantics.md`, until the design is settled.
