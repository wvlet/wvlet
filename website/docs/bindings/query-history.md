---
sidebar_label: Query History
description: "See which Wvlet queries your programs ran, how long they took, and why they failed, and how to turn the history off."
---

# Query History

*Not released yet: newer than 2026.12.3.*

Wvlet records the queries that your programs run in-process, so that you can find a slow or failed query afterwards. It works from every language, needs no setup, and stays on your computer. List the latest queries:

```bash
wvlet run "import database '$HOME/.wvlet/history' as history
from history.queries
order by started_at desc
limit 10
select started_at, duration_ms, status, client, query"
```

The history is an [L-Store database](../engines/wvlet-engine-lstore.md), in the `history` folder of `~/.wvlet` (or of the folder that the `WVLET_HOME` environment variable names). You can also import it from a program, with the folder's absolute path.

Find the queries that failed most this week:

```wvlet
from history.queries
where status = 'failed'
where started_at > current_timestamp.add_days(-7)
group by query, error_code
agg _.count as failures
order by failures desc
```

## Columns

Each call that runs a query adds one row to the table `queries` when it ends.

| Column | Type | Meaning |
| --- | --- | --- |
| `id` | string | A unique id, in the order in which queries ended |
| `started_at` | timestamp | When the call started, in UTC |
| `duration_ms` | long | How long it took. For a streamed result, until the last row was read or the result was closed |
| `status` | string | `succeeded`, `failed`, or `cancelled` |
| `error_code`, `error` | string | The kind of error, such as `TABLE_NOT_FOUND`, and its message |
| `row_count` | long | The number of rows returned, or read from a streamed result. Null for a query that failed |
| `language` | string | `wvlet`, `sql`, or `auto` |
| `client` | string | The language or driver, such as `python` or `jdbc`, or the name that the program gave |
| `database` | string | The `database` that the program opened, or null |
| `query` | string | The text of the query, up to 16,384 characters |

## What Is Not Recorded

- **Parameters:** the text has `?` in place of each value, and the values are hidden in error messages. An error can still quote a value from your data, such as text that isn't a number.
- **Secrets:** passwords, tokens, and keys in options and URLs are replaced by `***`.
- **Results:** no rows are stored.
- **Queries of a [Wvlet server](../usage/remote-server.md) or of the `wvlet` command.** A server has its own history.

:::warning
A value that you write in the text of a query is recorded with it. Pass personal data and other sensitive values as [parameters](jvm.md#query-parameters).
:::

Only your user can read the folder on Linux and macOS.

## Turn It Off

- **For your user or computer:** set the environment variable `WVLET_HISTORY=off`.
- **For one engine:** pass `history = false` when you open it, such as `WvletEmbedConfig().withHistory(false)` in Scala and Java, `history=False` in Python, `history: false` in Node.js, `.history(false)` in Rust, `{"history":false}` in C, or `history=false` in a JDBC URL.

## Delete It

Delete the `history` folder. The next query starts a new history.

Queries older than 90 days are deleted automatically. When the history takes more than 100 MB, the older half is deleted. Both checks run at most once a day, and deleted rows leave the disk after another day or two.

## Cost and Limits

- Queries don't wait for the history. It is written in the background within about a second, and closing an engine writes the rest.
- Node.js has no background thread. The engine writes the history after a query, every 100 queries or 10 seconds, and when it closes.
- Close the engine when your program ends, or the queries that aren't written yet are lost.
- When the folder can't be written, such as with a read-only home folder or a full disk, queries run as usual and are not recorded.
- Several programs can record at the same time.
