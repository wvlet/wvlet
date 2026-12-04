# Working with Multiple Connectors

A profile in `~/.wvlet/profiles.json` describes a working environment and can activate several
connectors at once — for example a production Trino cluster next to a local DuckDB database:

```jsonc title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "dev",
      "connectors": [
        {
          "name": "td",
          "type": "trino",
          "default": true,
          "host": "api-presto.treasuredata.com",
          "user": "${TD_API_KEY}",
          "catalog": "td",
          "schema": "sample_datasets"
        },
        { "name": "local", "type": "duckdb", "catalog": "memory", "schema": "main" }
      ]
    }
  ]
}
```

The connector marked `"default": true` (or the first one) is the engine your queries run on when
the session starts.

## Referencing tables through a connector name

Table references can name a connector explicitly. The first identifier is checked against the
connector names of the active profile:

```sql
-- <connector>.<table>: uses the connector's configured schema
from td.www_access

-- <connector>.<schema>.<table>
from td.sample_datasets.www_access

-- <connector>.<catalog>.<schema>.<table>: addresses a catalog other than the
-- configured one, for engines spanning multiple catalogs (e.g. Trino)
from trino.tpch.tiny.nation
```

Models, CTEs, and query aliases take precedence over connector names, and connector names take
precedence over schema names of the default catalog. Since you choose connector names yourself,
rename the connector if it collides with a schema you need to address.

Connector names share the first part of qualified names with the other catalogs of a session, so
some names are taken: a profile fails to load when a connector is named `system`, `tpch`,
`tpcds`, `gpu`, or `cpu`, or after the catalog of a [Wvlet engine](../engines/wvlet-engine.md)
connector in the same profile (`wvlet` unless the connector sets `catalog`). Likewise, an
[imported database](../engines/wvlet-engine-tables.md) can't take a connector's name as its
alias.

An L-Store database imported with `import '<path>' as x` (or made with `create database`) lives on
the profile's Wvlet engine whichever connector is active, so `x.main.<table>` resolves while
Trino or Snowflake is active too, and a query that reads only such tables runs on the engine.

A query reads tables of any connector of the profile, whichever connector is active:

- When every table is on one connector, the query runs there whole, as if you had run `use <connector>` first. `from td.www_access` sends the query to `td` from a wvlet engine session.
- When the tables are on several connectors, the [Wvlet engine](../engines/wvlet-engine.md) joins them: it reads each connector's tables with a query to that connector and runs the rest itself, also while DuckDB or Trino is active. Filters, the columns the query reads, limits, and joins and aggregations of one connector's tables run on that connector. Each connector's tables are read by one query of their own, so two tables on one connector may see different versions.
- Tables of *source* connectors (services without a SQL engine, like [Slack](slack.md)) are read by the Wvlet engine, or copied into an active DuckDB when the rest of the query runs there. Under Trino or Snowflake, a query reading them runs on the Wvlet engine.
- A small input joined with a connector's table is sent to that connector: when one side of a join is a remote table and the other is small and from elsewhere (an imported L-Store table, a local file, `values`), the Wvlet engine reads the small side first and writes its rows into the remote query as `VALUES`, so the join and the aggregation above it run on the connector, and only their result comes back. It applies to inner joins and to LEFT joins whose kept side is the remote one, and only when the small side has at most 1,000 rows and 256 KB of SQL; set `"shipMaxRows"` and `"shipMaxBytes"` in the receiving connector's `properties` to change that (TD's Trino accepts at most 1,000,000 characters of query text). Otherwise the Wvlet engine joins them as before.
- Sent rows end up in the connector's query text and history, so rows of [source connectors](slack.md) and of other SQL connectors are sent only when that connector's `properties` set `"shipRows": true`. `explain` lists each input that may be sent (`-- ships ... into ...`). Set `WVLET_FEDERATION_DISABLED=federation_ship_small_side` to turn sending off.
- A query reads at most 1,000,000 rows from a Trino or Snowflake connector into the Wvlet engine, and fails past that with an error naming the connector and its SQL. When the connector estimates more rows than the limit before the query starts, it fails right away, without running any remote query. Set `"maxRemoteRows"` in the connector's `properties` to change the limit (`0` turns it off); it is off for other connectors.
- Before running a query, Wvlet asks each connector for an estimate of the rows its part returns (Trino `SHOW STATS`, DuckDB `EXPLAIN`), waiting at most 3 seconds, so the engine builds its join tables on the smaller side. A part without an estimate still runs.
- When the small side of a join isn't sent (it is over the limits, or on a connector without `shipRows`), the Wvlet engine reads it first and sends its join keys to the connector holding the large side, as `where <key> in (…)`, so that connector returns only rows that can match. Integer and date keys become a range past 10,000 keys; string keys (`varchar` columns) are sent only up to 10,000 keys and 256 KB of text.
- `explain` shows where a query runs, the SQL sent to each connector with its estimated rows, each input that may be sent (`-- ships ... into ...`), and the Wvlet engine's plan for joining them.
- A [pinned model](../syntax/data-models.md#run-a-model-on-a-connector)'s inputs from elsewhere go to its connector as `VALUES` within the limits above, or else as a temporary table that is dropped when the statement ends (on success, failure, or cancel). DuckDB connectors always take these copies. Trino and Snowflake connectors take them only when their `properties` set `"stagingSchema"` to a schema Wvlet may create and drop tables in (`"memory.staging"`, `"analytics.tmp"`); rows go in as batched `INSERT` statements within the connector's `shipMaxRows`/`shipMaxBytes`. `"copyMaxRows"` caps a copy (1,000,000 rows by default). The same `shipRows` rule decides which rows may be copied.
- To choose where a part runs, pin raw SQL (`from sql"..." in td`) or a model (`model m in td = { ... }`) to a connector; see [Run a Model on a Connector](../syntax/data-models.md#run-a-model-on-a-connector).

Inside [flows](../syntax/flow.md), cross-connector references are staged automatically too, and each stage can pick its engine with `stage <name> in <connector>`.

## Switching connectors with `use`

The `use` statement switches the active connector for subsequent statements. Its catalog then
drives table resolution and the SQL dialect:

```sql
use td                  -- switch to the td connector
use local               -- switch to the local DuckDB connector
use connector td        -- explicit form, for when a name collides with a schema
use td.sample_datasets  -- switch connector and schema in one statement
```

Each kind of name has an explicit form: `use connector td`, `use schema analytics`, and on the
[Wvlet engine](../engines/wvlet-engine.md) `use database prod` (an [imported
database](../engines/wvlet-engine-tables.md)), `use device gpu` / `use device cpu`, and `use branch
exp`. A bare `use <name>` is a shorthand: it switches to the device, imported database, or
connector of that name, and otherwise behaves like `use schema <name>` (see [CLI
reference](cli-reference.md) for the schema forms). Devices, imported databases, and connectors
never share a name, since profiles and `import` reject the overlaps. `use schema <name>` always
switches the schema, even when a connector has that name.

The switch is scoped to your session: in the web UI each browser page is its own session, so
`use` statements of one client never change the engine, catalog, or schema of another.

`use` works the same way in the lightweight CLIs (the native `wvlet` binary and the Node.js
`npx @wvlet/cli`): it switches both the execution engine and the SQL dialect of the statements
that follow. These thin clients compile without live catalog metadata, so table names should be
written fully qualified when switching engines mid-script.

## Calling connector tools

Connectors can expose callable tools (MCP-shaped methods) beyond tables and SQL execution. The
`call` statement invokes a tool ad hoc, outside of a flow:

```sql
call slack.post_message(channel: '#reports', text: 'daily report done')
```

Arguments are named and take literal values, following the tool's input schema. The statement
returns a single-row summary (`connector`, `tool`, `status`, `content`) that composes with query
operators and `test` statements like any query:

```sql
call slack.post_message(channel: '#reports', text: 'ping')
test _.columns should contain 'status'
```

Inside flows, use `activate('<connector>', tool: ...)` instead to deliver a stage's output
through a tool (see [Flows](../syntax/flow.md)).
