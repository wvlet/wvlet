# Federated Queries

One query can read tables of several connectors: join a Trino table with a local CSV file, your own [L-Store](../engines/wvlet-engine-lstore.md) tables, a Snowflake table, or Slack, without copying data by hand. Each connector runs the part of the query that reads its own tables, and the [Wvlet engine](../engines/wvlet-engine.md) joins the results.

Think of Trino and Snowflake as remote warehouses and the Wvlet engine as your local engine: a query whose data all sits in one warehouse is sent there as SQL, and a query that mixes sites reads only what it needs from each.

Federated queries work in the JVM `wvlet` CLI, the REPL, and `wvlet server start`. The npm and native CLIs run a query on one engine only (see [Limitations](federated-queries-reference.md#limitations)).

## Set up a profile

List every connector you want to query in one profile of `~/.wvlet/profiles.json`. Here `td` is a Trino warehouse, `sf` a Snowflake account, `local` an in-memory DuckDB, and the Wvlet engine is the default (see [Working with Multiple Connectors](connectors.md) for the connector options):

```jsonc title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "dev",
      "connectors": [
        { "name": "wvlet", "type": "wvlet", "default": true },
        {
          "name": "td",
          "type": "trino",
          "host": "api-presto.treasuredata.com",
          "user": "${TD_API_KEY}",
          "catalog": "td",
          "schema": "sample_datasets"
        },
        {
          "name": "sf",
          "type": "snowflake",
          "host": "myorg-myaccount",
          "user": "${SNOWFLAKE_USER}",
          "catalog": "ANALYTICS",
          "schema": "PUBLIC",
          "properties": { "private_key_file": "/path/to/rsa_key.p8", "warehouse": "COMPUTE_WH" }
        },
        { "name": "local", "type": "duckdb" }
      ]
    }
  ]
}
```

Start the shell with `wv -p dev`, or run a file with `wvlet run -f report.wv -p dev`. *Not released yet: newer than 2027.1.0 (`wv` in the npm package; use `wvlet repl` there).*

## A first federated query

Name each table through its connector: `<connector>.<table>`, or `<connector>.<schema>.<table>` for another schema. This joins a Trino table with a local CSV file:

```wvlet
from td.www_access as a
join 'data/plans.csv' as p on a.user_id = p.user_id
where a.time > 1700000000
group by p.plan
agg _.count as pv
```

You don't need `use` first, and the query reads the same whichever connector is active. Trino runs its own part, with the filter and only the columns used, and the Wvlet engine joins the rows that come back with the file. The rows of `data/plans.csv` stay on your machine, unless you [let Trino take them](#the-data-boundary), so that Trino runs the join.

## Common tasks

### Enrich warehouse data with a local file

Lookup tables, labels, and mappings often live in a spreadsheet export rather than in the warehouse. Read the file next to the warehouse table:

```wvlet
from td.www_access as a
join 'data/campaigns.csv' as c on a.path = c.landing_page
where a.time > 1700000000
group by c.campaign
agg _.count as visits
```

By default, the file's rows and join keys stay on your machine, so the warehouse returns every row that its own filters leave. If the file holds nothing private, set `"acceptLocalRows": true` in the warehouse connector's `properties` to read far fewer rows:

- A file of up to 1,000 rows is then sent into the warehouse query as `VALUES`, so the warehouse runs the join and returns only its result.
- A file of up to 10,000 rows stays on the Wvlet engine, which sends its join keys to the warehouse as `where <key> in (…)`, so the warehouse returns only rows that can match.

### Join your own tables with warehouse tables

Keep your own data in an L-Store database on the Wvlet engine, and join it with the warehouse. `import` works whichever connector is active:

```wvlet
import database 'data/crm' as crm

from td.www_access as a
join crm.main.customers as c on a.user_id = c.user_id
where a.path = '/cart'
group by c.segment
agg _.count as carts
```

After `use td`, the same query works, and `crm.main.customers` still refers to the L-Store table. See [Wvlet Engine Tables](../engines/wvlet-engine-tables.md) to create the database and its tables.

### Join two warehouses

Join a Trino table with a Snowflake table. Each warehouse filters and reads its own rows, and the Wvlet engine joins them:

```wvlet
from sf.orders as o
join td.www_access as a on o.user_id = a.user_id
where a.time > 1700000000 and o.amount > 100
group by a.path
agg o.amount.sum as revenue
```

Every row a warehouse returns travels to your machine, so filter both sides. A query that would read more than 1,000,000 rows from a Trino, Snowflake, or Hive connector fails (see [Keep remote reads small](#keep-remote-reads-small)).

### Add Slack data

With a [Slack connector](slack.md) in the profile, its tables join like any other table; the Wvlet engine reads them:

```wvlet
from slack.messages as m
join slack.users as u on m.user = u.id
join td.employees as e on u.real_name = e.name
group by e.department
agg _.count as messages
```

Slack rows aren't sent into a warehouse's queries unless the Slack connector allows it (see [The data boundary](#the-data-boundary)).

### Run part of a query in a warehouse as written

By default Wvlet decides where each part of a query runs. To decide yourself, pin raw SQL or a model to a connector with `in <connector>`. Use raw SQL for warehouse features that Wvlet can't express, such as Trino's `tablesample`:

```wvlet
from sql"select user_id, count(*) as n from www_access tablesample bernoulli (1) group by 1" in td as s
join crm.main.customers as c on s.user_id = c.user_id
select c.segment, s.n
```

A pinned model runs its whole body on the connector, compiled for its SQL dialect, so connector-specific functions such as `td_time_string` work:

```wvlet
model daily_pv in td = {
  from www_access
  group by td_time_string(time, 'd!') as day
  agg _.count as pv
}

from daily_pv as d
join 'data/holidays.csv' as h on d.day = h.day
```

The body runs there also when another model reads the pinned one. A save on a connector other than a Wvlet engine, or a flow stage, reads only models that are pinned to its own connector or to none.

`wvlet build` creates a pinned model's table on its connector. If the model reads tables from elsewhere and [the data boundary](#the-data-boundary) allows it, Wvlet sends them into the model's query; see [Temporary copies for pinned models](federated-queries-reference.md#temporary-copies-for-pinned-models) for large inputs. A stored table already runs on its own connector, so `from sf.orders in td` is an error. See [Run a Model on a Connector](../syntax/data-models.md#run-a-model-on-a-connector).

### Move data between connectors in a flow

In a [flow](../syntax/flow.md), each stage can run on a different connector with `stage <name> in <connector>`. A stage can read tables of any connector, but a stage that reads another stage must run on the same connector as that stage:

```wvlet
flow daily_report = {
  stage recent in local = from td.www_access | where time > 1700000000
  stage summary in local = from recent | group by path | agg _.count as pv
}
```

## Check a query before you run it

Prefix a query with `explain` to see where it runs before it reads anything. For a federated query, it prints the SQL each connector gets, with an estimate of its rows, and then the plan the Wvlet engine runs over the results:

```wvlet
explain
from td.www_access as a
join sf.orders as o on a.user_id = o.user_id
where o.amount > 100
group by a.path
agg o.amount.sum as revenue
```

```text
-- federated: the wvlet engine joins the parts below
-- part 1 on td (~5000000 rows):
select user_id, path
from td.sample_datasets.www_access
-- part 2 on sf:
select user_id, amount
from ANALYTICS.PUBLIC.orders as o
where o.amount > 100
-- engine plan:
...
```

What to look for:

- `-- runs whole on <connector>`: every table is on one connector, which runs the query.
- `-- part N on <connector> (~rows)`: the SQL a connector runs and about how many rows it returns. A large estimate on a warehouse part means a missing filter. Snowflake parts show no estimate.
- `-- ships <input> into <connector>`: rows that will be written into that connector's query text (see [The data boundary](#the-data-boundary)).
- `-- keeps the rows and join keys of <input> out of <connector>'s queries`: local rows that stay on your machine, and the setting that would send them.

To estimate rows, `explain` asks Trino (`SHOW STATS`) and DuckDB (`EXPLAIN`) about their parts, but runs no part.

## Keep remote reads small

Rows that travel from a warehouse to the Wvlet engine cost transfer time, and on Trino and Snowflake also warehouse resources. Wvlet keeps them few by sending each connector its share of the query: filters, the columns used, `limit`, and joins and aggregations over that connector's tables. You help it by:

- **Filtering on the warehouse table's columns.** `where a.time > 1700000000` runs in Trino. Filters comparing `float` or `double` values or calling functions run on the Wvlet engine after the rows arrive, and one such condition also keeps the other conditions on the same table there (the [reference](federated-queries-reference.md#what-each-connector-runs) lists what stays local).
- **Aggregating early.** `group by` over one warehouse's tables runs in that warehouse, and the sums, counts, minimums, and maximums below a cross-connector join are partly computed there too.
- **Letting a warehouse take small local inputs.** With `"acceptLocalRows": true` on its connector, a join input of up to 1,000 rows from your machine goes into the warehouse query, so the warehouse runs the join. See [The data boundary](#the-data-boundary) first.

A statement reads at most 1,000,000 rows from each Trino, Snowflake, or Hive connector. When a connector's estimate is over the limit, the query fails before it starts; without an estimate, it fails once that many rows have arrived:

```text
The statement would read about 3200000 rows from connector 'td', more than its limit of 1000000.
Add a filter, or raise maxRemoteRows in the connector's profile entry
```

Add a filter, or raise the limit for that connector with `"properties": { "maxRemoteRows": 5000000 }` (`0` turns it off). DuckDB and the remaining connectors have no limit unless you set one.

## The data boundary

A warehouse can run a join with data from elsewhere only when it gets that data. Wvlet can write small inputs into its query as `VALUES`, send their join keys as `where <key> in (…)`, and copy the larger inputs of pinned models into temporary tables. What it sends ends up in the warehouse's query history, and copies in its storage. So rows move to another connector only when you allow it, in the connector's `properties`:

| Rows of | Sent to a connector when |
| --- | --- |
| Engine tables, imported databases, and local files | the **receiving** connector sets `"acceptLocalRows": true` |
| Slack, or another warehouse | **their own** connector sets `"shipRows": true` |
| `values` written in the query | always, since they are part of the query |

```jsonc title='~/.wvlet/profiles.json'
{
  "name": "td",
  "type": "trino",
  // ...
  "properties": { "acceptLocalRows": true }
}
```

Without the setting, a join gives the same rows: the Wvlet engine runs it, and the warehouse returns more rows. A [pinned model](#run-part-of-a-query-in-a-warehouse-as-written) that reads such an input fails, and the error names the setting. DuckDB connectors follow the same rule, since a DuckDB database may be shared or hosted. A query that you run on DuckDB itself copies the tables it reads from Slack into that database, and a flow stage on DuckDB those of any connector. For a DuckDB database on your machine, in memory or in a file, this needs no setting. For one that is hosted elsewhere, such as MotherDuck (`md:`), a DuckLake, or an attached PostgreSQL database, the copied connector must set `"shipRows": true`, or the query fails.

`explain` shows what may be sent (`-- ships <input> into <connector>`) and which local inputs stay (`-- keeps …`).

## Results and consistency

Results don't depend on where each part runs: the same query returns the same rows as one engine holding all the tables. Two things differ from a single engine:

- Each connector's part is a separate query, so parts don't share a snapshot: two parts reading the same connector may see different versions of a table that changes while the query runs.
- `limit` without `order by` may return other rows than a single-engine run.

## Learn more

- [Federated query reference](federated-queries-reference.md): what each connector runs, the size limits for sending inputs, connector properties, turning steps off, and current limitations.
- [Working with Multiple Connectors](connectors.md): profiles, connector names, and `use`.
- [Trino](../engines/trino.md) and [Snowflake](../engines/snowflake.md): connector setup.
- [Which engine runs my query?](../engines/which-engine.md): let whole queries move between connectors that share the same tables.
