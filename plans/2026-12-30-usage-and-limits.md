# Usage and limits per user and org

## Goals

- An org admin sees what the org's users ran and read each day, a server admin that of everyone, and other users their own.
- The operator can limit the bytes that one query reads, and those that an org reads per day.

## Background

- `QueryUsage` already has a query's CPU time and input bytes. Only the query event log keeps it with the user and org, one file per UTC day.
- The job rows don't have it. Adding it would change the stored format of the job store, which this goal doesn't cover.
- Flow runs don't go through `QueryService`, and nothing records what they read.

## Design

Lane: Standard, with the direction approved in advance by the goal.

- **Where the numbers come from:** the query event log. The server reads today's file when it starts, so a restart forgets nothing that ended, and an older day's file when someone asks for that day.
- **What a user sees:** `wvlet usage` and `POST /v1/usage` list one line per day and user: queries, bytes read, CPU time, and how many queries didn't report each number. A number that nothing reported is absent, not 0.
- **Settings in `server.jsonc`:** `maxQueryInput` for one query, and `maxOrgInputPerDay` for each org and UTC day. Neither is set by default. A user without an org counts alone.
- **When a query stops:** the Wvlet engine counts a scan before it reads, so a query over the limit fails first. A scan that can't tell its size, as one whose filter skips files, counts the rows that pass its filter as they come. On a cluster, a task's bytes are known when the task ends, and Trino reports while it runs, so a query there may read somewhat more.
- **When the org is over its limit:** new queries are refused, and running ones fail at their next read.
- **The error** is `RESOURCE_EXHAUSTED` and names the setting. It isn't an out-of-memory error, so the query doesn't start again on another engine.
- **A write that already committed** isn't reported as failed.
- **Not measured:** DuckDB, Snowflake, the remote parts of a federated query, and flow runs. The docs say so.

## Alternatives and Why Not?

- **Usage in the job store:** changes its stored format. Better in the long run, since the log is on the server's disk.
- **Estimating the input before the query runs:** the estimate can be missing or wrong, and a wrong refusal is worse than a late one.
- **Another limit per org:** useful, but the first need is one that protects the operator. A follow-up.
