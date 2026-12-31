---
title: Which Engine Runs My Query?
sidebar_label: Which Engine Runs My Query?
description: "How Wvlet picks the engine for a query, how to let queries move between Trino, Hive, and the Wvlet engine when they share tables, and how to choose the engine yourself."
---

# Which Engine Runs My Query?

*Not released yet: newer than 2026.12.3 (`sharedTables`, `engineLearning`, and `clusterLearning`).*

By default, a query runs on the connector you picked: the default one of your [profile](./index.md#keep-your-engines-in-a-profile), or the one named by `use`. In two cases, Wvlet can pick a better place, and the rows stay the same:

| You have | Wvlet picks | Turned on by |
| --- | --- | --- |
| A server with [cluster workers](./wvlet-engine-cluster.md) | The server or the cluster | Default (`"clusterMode": "auto"`) |
| Trino, Hive, or the Wvlet engine over the same tables | One of these connectors | `sharedTables` in the profile |

## Let queries move between warehouses

Give the connectors that read the same tables the same `sharedTables` name:

```json title="~/.wvlet/profiles.json"
{
  "profiles": [
    {
      "name": "warehouse",
      "connectors": [
        {
          "name": "adhoc", "type": "trino", "host": "trino.example.com",
          "catalog": "lake", "schema": "sales", "default": true,
          "properties": { "sharedTables": "lake" }
        },
        {
          "name": "batch", "type": "hive", "host": "hive.example.com", "port": 10000,
          "catalog": "hive", "schema": "sales",
          "properties": { "sharedTables": "lake" }
        }
      ]
    }
  ]
}
```

Queries still start on `adhoc`, the default connector. A query runs on `batch` instead in two cases:

- **It ran out of memory on `adhoc`.** Wvlet runs it again on `batch`, so you get rows instead of an error.
- **Its past runs were clearly faster on `batch`.** This needs a [Wvlet server](../usage/remote-server.md), which remembers how your queries ran.

:::warning

Set `sharedTables` only if the connectors have the same tables under the same schema and table names. Use tables, not views, and with Hive, no dates before 1582-10-15. Wvlet can't check this, and wrong settings give wrong rows.

:::

## What stays on its engine

A query moves only if Wvlet knows that the other engine returns the same rows. These stay where they are:

- Queries with window functions, floating-point columns, averages, or divisions, and queries that call functions that aren't known to agree
- Queries with a `limit` whose order can leave ties. Order by every column, or by every key of a `group by`
- Queries that sort text, when one of the two is the Wvlet engine, which orders some characters differently
- With Hive, queries whose sum may have more than 38 digits
- Queries that read a model, and scripts with more than one statement
- Queries that write a table, tests, and flows

You also need permission to read the tables on both connectors. If the other engine fails for any reason, the query runs on its own one, and stays off the other for a day.

## How past runs are used

- Runs count as the same query if they differ only in values, such as a date. You learn only from your own runs.
- An engine that ran out of memory or time is avoided for a while.
- Wvlet uses an engine that never ran the query only after a failure on the current one. To let it try the others for a few runs, set `trials`. A trial can be slower than usual.

| Setting | Where | Values |
| --- | --- | --- |
| `engineLearning` | `properties` of the default connector | `on` (default), `off`, `trials` |
| `clusterLearning` | [Server settings](./wvlet-engine-cluster.md#repeated-queries) | `on` (default), `off`, `trials` |

`off` ignores past runs. A query that runs out of memory still runs again on another connector. To stop that too, remove `sharedTables`.

## Choose the engine yourself

Name the connector before the query. The query then never moves:

```wvlet skip
use batch

from orders
where status = 'paid'
group by region
agg amount.sum as revenue
```

On a server with a cluster, `use device cluster` and `use device local` do the same for the Wvlet engine.

## See where a query ran

Open the query in the [web UI](../usage/ui.md). Its plan has a line with the connector and the reason, such as:

```text
Runs on batch: adhoc ran out of memory
```
