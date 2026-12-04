# Federated Queries

One query can read tables of several connectors: join a Trino table with a local Parquet file, an imported L-Store database, or a Snowflake table, without copying data by hand. Each connector runs the part of the query that reads its own tables, and the [Wvlet engine](../engines/wvlet-engine.md) joins the results.

Use the Wvlet engine as the primary engine for local files and lakehouse tables, and treat Trino and Snowflake as remote warehouses: a statement whose data sits there is sent to them as SQL, and a statement that mixes sites reads only what it needs from each.

Federated queries work in the JVM `wvlet` CLI, the REPL, and `wvlet server` (see [Limitations](#limitations)).

## A first federated query

With a profile holding a Trino connector `td` and the Wvlet engine (see [Working with Multiple Connectors](connectors.md)), name each table through its connector:

```wvlet
import 'data/crm' as crm

from td.sample_datasets.www_access as a
join crm.main.users as u on a.user_id = u.user_id
where a.time > 1700000000
group by u.plan
agg _.count as pv
```

You don't need `use` first, and the query looks the same whichever connector is active.

## Where a query runs

| Tables the query reads | Where it runs |
| --- | --- |
| Only the active connector's | On the active connector, as always |
| Only one other connector's | Whole on that connector, as if you had run `use <connector>` first |
| Tables of several connectors | The Wvlet engine coordinates: each connector runs a query over its own tables, and the engine joins the results, also while DuckDB, Trino, or Snowflake is active |

Engine tables, [imported databases](../engines/wvlet-engine-tables.md#lstore-databases), local files, and `values` belong to the Wvlet engine. Tables of [source connectors](slack.md) like Slack, which have no SQL engine, are read by the Wvlet engine, or copied into an active DuckDB when the rest of the query runs there.

A statement that leaves the active connector is compiled again for the site that runs it, so standard library functions use that site's variants. A function that only has an `in trino` variant can't run on the Wvlet engine, so it fails in a statement that federates.

## See what runs where with `explain`

`explain` prints where a statement runs, and for a federated one the SQL sent to each connector with its estimated rows, then the Wvlet engine's plan over those parts. Here `east` and `west` are two DuckDB connectors of the profile:

```wvlet
explain
from east.orders as o
join west.customers as c on o.c_id = c.c_id
where o.price > 5
group by c.name
agg o.price.sum as total
```

```text
-- federated: the wvlet engine joins the parts below
-- part 1 on east (~1 rows):
select c_id, price
from memory.main.orders as o
where o.price > 5
-- part 2 on west (~2 rows):
select *
from memory.main.customers
-- engine plan:
...
↙ HashJoin[Inner](#0 = #0) -> [c_id:int, price:decimal(10,2), c_id:int, name:string]
↓ PartitionedAgg(keys=[#3], aggs=[agg:sum(#1)]) -> [name:string, agg:sum(#1):decimal(38,2)]
```

A statement that reads only one connector's tables shows `-- runs whole on <connector>`. Lines starting with `-- ships` list the inputs that may be sent into a connector's query (see [Send small inputs to a connector](#send-small-inputs-to-a-connector)).

To get its estimates, `explain` asks each connector about its part (Trino `SHOW STATS`, DuckDB `EXPLAIN`), but runs no part.

## What each connector runs

Each connector runs as much of the query as it can over its own tables, so less data travels to the Wvlet engine:

- Filters, including filters written above a join, which move to the input whose columns they read. Filters on the kept side of a LEFT join move, and filters on its other side stay on the engine.
- Only the columns the query reads.
- `limit` directly over one connector's tables.
- Joins and aggregations whose tables are all on one connector.
- When an aggregation sits over a join across connectors, Trino and Snowflake can sum, count, and take minimums and maximums of their own rows per join key first, so fewer rows come back. The engine combines the partial results.

Rows of a DuckDB connector reach the engine as a temporary Parquet file that DuckDB writes, which is several times faster than reading them row by row (about 10 times for a whole table). The file needs local disk space for the rows read and is deleted after the query. Columns of other types than integers, `double`, decimals, `boolean`, `date`, `timestamp`, and strings are read row by row. Rows from Trino and Snowflake are read row by row.

Some expressions stay on the Wvlet engine, because connectors disagree on their results: comparisons of `float` and `double` values (NaN), `char` columns, `timestamp with time zone`, `/` and `%`, most casts, `avg`, `order by`, and standard library function calls. A filter using them is applied by the engine after the rows arrive, so the connector returns more rows. String `<` and `>` are pushed to DuckDB and Trino, but not to Snowflake, whose collations may order strings differently.

## Send small inputs to a connector

When one side of a join is a remote table and the other side is small and comes from elsewhere (an imported L-Store table, a local file, `values`), the Wvlet engine reads the small side first and writes its rows into the remote query as `VALUES`. The join, and the aggregation above it, then run on the connector, and only their result comes back. A query whose every input ends up on one connector becomes a single remote query.

This applies to inner joins and to LEFT joins whose kept side is the remote table, when the small side has at most `shipMaxRows` rows (default 1,000) and its rows take at most `shipMaxBytes` of SQL text (default 262,144 bytes for all inputs sent into one connector's queries of a statement). Set both in the receiving connector's `properties`. TD's Trino accepts at most 1,000,000 characters of query text. A larger input, or one with a column type that has no SQL literal (`char`, `timestamp with time zone`, arrays, maps, structs, JSON), stays on the engine, which joins it.

:::warning The data boundary
Rows sent this way end up in the receiving connector's query text and query history. Engine tables, imported databases, local files, and `values` are sent by default. Rows of a [source connector](slack.md) or of another SQL connector are sent only when **that** connector's `properties` set `"shipRows": true`. Check the `-- ships <input> into <connector>` lines of `explain` before running a query over sensitive data.
:::

When the small side isn't sent (it is over the limits, or its connector doesn't allow `shipRows`), the Wvlet engine reads it first and sends its join keys to the connector holding the large side as `where <key> in (…)`, so that connector returns only rows that can match. Integer and date keys turn into a `between` range past 10,000 keys. String keys (`varchar` columns) are sent only up to 10,000 keys and 256 KB of text. Join keys are sent only when the small side is estimated at most 10,000 rows and the large side at least ten times as many.

## Choose where a part runs: `in <connector>`

By default Wvlet decides where each part of a query runs. To decide yourself, pin raw SQL, a model, or a flow stage to a connector of the profile:

```wvlet
-- Raw SQL sent to td unparsed, joined with a local table on the Wvlet engine
from sql"select user_id, count(*) as n from www_access tablesample bernoulli (1) group by 1" in td as s
join labels on s.user_id = labels.user_id

-- The model's body runs on td as one query, compiled for Trino
model daily_pv in td = {
  from www_access
  group by td_time_string(time, 'd!') as day
  agg _.count as pv
}

-- A flow stage on the local DuckDB connector
flow report = {
  stage extract = from td.www_access | where time > 1700000000
  stage summary in local = from extract | group by path | agg _.count as pv
}
```

Use it for features of one connector that Wvlet can't express, or to keep a computation where its data sits. Stored tables already run on their own connector, so `from duck.t in td` is an error. See [Run a Model on a Connector](../syntax/data-models.md#run-a-model-on-a-connector) and [flows](../syntax/flow.md).

### Temporary copies for a pinned model's inputs

A pinned model may read inputs from elsewhere, such as an imported table or a local file. The Wvlet engine reads each one and sends it into the model's query:

1. As `VALUES`, within the connector's `shipMaxRows` and `shipMaxBytes`.
2. Otherwise as a temporary table `_wv_copy_<id>`, loaded with batched `INSERT` statements and dropped when the statement ends, also when it fails or is cancelled. DuckDB connectors always take copies. Trino and Snowflake connectors take them only when their `properties` set `"stagingSchema"` to a schema Wvlet may create and drop tables in, such as `"memory.staging"` or `"analytics.tmp"`. A copy holds at most `copyMaxRows` rows (default 1,000,000).
3. Otherwise the statement fails with an error naming the input, its row count, the limits, and `stagingSchema`.

The `shipRows` rule above decides which rows may be copied. Each input table is sent whole, before the model's own filters on it apply.

## Imported databases under any connector

An L-Store database opened with `import '<path>' as x` (or made with `create database`) lives on the profile's Wvlet engine whichever connector is active. `x.main.<table>` resolves while Trino or Snowflake is active too, a query reading only such tables runs on the Wvlet engine, and a query joining them with a connector's tables federates. An import alias can't take a connector's name.

## Limit on rows read from Trino and Snowflake

A statement reads at most 1,000,000 rows from a Trino or Snowflake connector into the Wvlet engine, counting every part on that connector together, and fails past that with an error naming the connector and its SQL:

```text
The statement would read about 3200000 rows from connector 'td', more than its limit of 1000000.
Add a filter, or raise maxRemoteRows in the connector's profile entry
[sql]
-- ~3200000 rows
select ...
```

When the connector's estimate is over the limit before the query starts, it fails right away, without running any remote query. Parts without an estimate are counted as their rows arrive. Add a filter, or set `"maxRemoteRows"` in the connector's `properties` to raise the limit (`0` turns it off). The limit is off for DuckDB and other connectors.

## Connector properties

Set these in a connector's `properties` in `~/.wvlet/profiles.json`:

| Property | Default | Meaning |
| --- | --- | --- |
| `maxRemoteRows` | 1,000,000 for Trino and Snowflake, off for others | Rows a statement may read from this connector into the Wvlet engine; `0` turns the limit off |
| `shipRows` | `false` | Allow this connector's rows to be sent into other connectors' queries and copies |
| `shipMaxRows` | 1,000 | Rows of one input sent into this connector's query as `VALUES`, and of each `INSERT` batch of a copy |
| `shipMaxBytes` | 262,144 | Bytes of SQL text for all inputs sent into this connector's queries of a statement, and of each `INSERT` batch of a copy |
| `stagingSchema` | none | `<schema>` or `<catalog>.<schema>` where Trino and Snowflake take temporary copies; DuckDB uses its current schema unless set |
| `copyMaxRows` | 1,000,000 | Rows of one temporary copy |

```jsonc title='~/.wvlet/profiles.json'
{
  "name": "td",
  "type": "trino",
  "host": "api-presto.treasuredata.com",
  "user": "${TD_API_KEY}",
  "catalog": "td",
  "schema": "sample_datasets",
  "properties": { "maxRemoteRows": 5000000, "stagingSchema": "td.wvlet_tmp" }
}
```

## Turn parts of federation off

To compare results or work around a problem, turn individual steps off by name with the `WVLET_FEDERATION_DISABLED` environment variable (or the `wvlet.federation.disabled` system property), comma-separated:

| Name | Turns off |
| --- | --- |
| `federation_filter_pushdown` | Moving filters into connectors' queries |
| `federation_column_pruning` | Reading only the columns the query uses |
| `federation_limit_pushdown` | Running `limit` inside a connector's query |
| `federation_remote_stats` | Asking connectors for row estimates |
| `federation_ship_small_side` | Sending small join inputs into a connector's query |
| `federation_partial_agg` | Partial aggregations on a connector below a cross-connector join |
| `federation_parquet_transport` | Reading DuckDB parts through temporary Parquet files instead of text rows |

```bash
WVLET_FEDERATION_DISABLED=federation_ship_small_side,federation_partial_agg wvlet run -f report.wv --profile dev
```

Results don't change with any of these off; only the work each connector does does. An unknown name is an error.

## Limitations

:::warning Consistency across connectors
Each connector's part is a separate query, so there is no shared snapshot: two parts reading the same connector may see different versions of a table. A `limit` without `order by` may return other rows than a single-engine run of the same data.
:::

- The npm (`npx @wvlet/cli`) and native `wvlet` CLIs run each statement on one engine: a query mixing connectors fails there, since connectors to Trino, Snowflake, and DuckDB need the JVM.
- `timestamp with time zone` columns from another connector can be returned, but not compared, joined, grouped, or sorted on in a federated statement.
- `save to`, `append to`, and other writes run on the active connector: saving rows of another connector's tables isn't supported yet. Run `use <connector>` first when every table is on that connector.
- Semi and anti joins (`exists`, `in (subquery)`) don't send small inputs into a connector's query.
- Flow stages on the Wvlet engine push filters and columns into connectors, but don't send small inputs or run partial aggregations there. Stages on DuckDB copy other connectors' tables whole.
- `explain` doesn't say whether a pinned model's input will go as `VALUES` or as a temporary copy, since that depends on its row count.
- A process killed in the middle of a statement (not cancelled) leaves its `_wv_copy_*` tables; drop them by name.
