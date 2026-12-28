# Limit how long a query may run on wvlet server

## Goals

- One query can't hold a server's CPUs, or a slot, forever with the default settings.
- Long, legitimate work isn't cut off, and the error says what to change.

## Background

- Only clients had a timeout. A query whose client went away could run until the server stopped.
- Cancelling interrupted the worker's thread. The in-process engine stops on that, but DuckDB doesn't: the statement went on and held the connection that other DuckDB queries wait for.

## Design

- Express lane: the direction was approved with the goal.
- `maxQueryRunTime` in `server.jsonc`, 2 days by default as in Snowflake, `off` for none. No CLI option, since it is an operator's setting that rarely changes.
- The time starts when a worker takes the query, so waiting in the queue doesn't count.
- At the limit the query fails with `OPERATION_TIMED_OUT`, naming the limit and the setting, and stops as by a cancel.
- Cancel and the limit both interrupt the worker, which stops the in-process engine and Trino, and cancel the JDBC statement it waits for, which stops DuckDB and Snowflake.
- A cluster query that goes on after a restart counts from its first start. Otherwise restarts could extend it without end.
- Flow runs that the server starts keep their own `timeout:`, since a sensor may rightly wait for days. A query with `run flow` holds a query's slot, so the limit applies to it.

## Alternatives and Why Not?

- Apply it to each flow stage: it would stop sensors and long loads that run today. It can follow as a setting of its own.
