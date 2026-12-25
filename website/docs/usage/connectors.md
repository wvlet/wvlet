---
sidebar_label: Multiple Connectors
description: "Put several engines in one profile of ~/.wvlet/profiles.json, name tables through their connector, switch engines with use, and call connector tools."
---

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

To see what a connector has, use `show tables in td`, `show tables in td.sample_datasets`, or
`show schemas in td`.

Models, CTEs, and query aliases take precedence over connector names, and connector names take
precedence over schema names of the default catalog. Since you choose connector names yourself,
rename the connector if it collides with a schema you need to address.

Connector names share the first part of qualified names with the other catalogs of a session, so
some names are taken: a profile fails to load when a connector is named `system`, `tpch`,
`tpcds`, `gpu`, or `cpu`, or after the catalog of a [Wvlet engine](../engines/wvlet-engine.md)
connector in the same profile (`wvlet` unless the connector sets `catalog`). Likewise, an
[imported database](../engines/wvlet-engine-tables.md) can't take a connector's name as its
alias.

An L-Store database imported with `import database '<path>' as x` (or made with `create database`) lives on
the profile's Wvlet engine whichever connector is active, so `x.main.<table>` resolves while
Trino or Snowflake is active too, and a query that reads only such tables runs on the engine.

## Querying several connectors at once

A query reads tables of any connector of the profile, whichever connector is active:

- When every table is on one connector, the query runs there whole, as if you had run `use <connector>` first. `from td.www_access` sends the query to `td` from a Wvlet engine session.
- When the tables are on several connectors, the [Wvlet engine](../engines/wvlet-engine.md) joins them: each connector runs a query over its own tables, with the query's filters, columns, limits, and same-connector joins and aggregations, and the engine joins the results.

```wvlet
from td.www_access as a
join local.main.labels as l on a.user_id = l.user_id
group by l.label
agg _.count as pv
```

`explain` shows which connector runs each part and the SQL sent to it. See [Federated Queries](federated-queries.md) for common tasks (local files next to warehouse tables, joining two warehouses, pinning a part with `in <connector>`) and how to keep remote reads small, and the [Federated Query Reference](federated-queries-reference.md) for limits, connector properties, and current limitations.

Inside [flows](../syntax/flow.md), stages read other connectors' tables too, and each stage can pick its engine with `stage <name> in <connector>`.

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
database](../engines/wvlet-engine-tables.md)), `use device gpu` / `use device cpu`, `use device cluster` on a [server with a cluster](../engines/wvlet-engine-cluster.md), and `use branch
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

Inside flows, use `activate('<connector>', tool = '...')` instead to deliver a stage's output
through a tool (see [Flows](../syntax/flow.md)).
