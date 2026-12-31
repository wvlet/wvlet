---
sidebar_label: HTTP API
description: "Run Wvlet and SQL queries from any language with JSON over HTTP: submit a query, read its rows page by page, retry safely, and generate a client from the OpenAPI file."
---

# HTTP API

*Not released yet: newer than 2026.12.3.*

Any program that can send HTTP requests can run queries on a [Wvlet server](remote-server.md). It needs no SDK, driver, or database credentials, only the server's URL and a [token](remote-server.md#authentication). Queries run as the user of the token, with that user's [grants](remote-server.md#access-control) and [queues](remote-server.md#queues).

## Run a query with curl {#walkthrough}

Set the server's URL and your token. A server on your own machine that has no users needs no token.

```bash title='Setup'
export WVLET_URL=http://localhost:9090
export WVLET_API_TOKEN=your-token
```

This function sends a JSON body to a path of the server. The commands below use it, and [jq](https://jqlang.org/) to read the answers.

```bash
wvlet_post() {
  curl -sS "$WVLET_URL$1" -d "$2" \
    -H "Authorization: Bearer $WVLET_API_TOKEN" -H "Content-Type: application/json"
}
```

**Submit a query.** The answer comes at once, with the id of the query and the token of its first page:

```bash
query='from [[1, "apple"], [2, "pear"], [3, "fig"]] as t(id, name) order by id'
answer=$(wvlet_post /v1/queries "$(jq -n --arg q "$query" '{query: $q}')")
id=$(jq -r .queryId <<< "$answer")
page=$(jq -r .nextPageToken <<< "$answer")
```

**Read the rows.** The request waits up to 10 seconds for them. This one asks for two rows at most:

```bash
answer=$(wvlet_post /v1/queries/$id/results "{\"pageToken\": \"$page\", \"maxRows\": 2}")
jq -c '.columns, .rows' <<< "$answer"
```

```json title='Output'
[{"name":"id","type":"int"},{"name":"name","type":"string"}]
[[1,"apple"],[2,"pear"]]
```

**Read the next page** with the `nextPageToken` of the last answer, until an answer has none:

```bash
page=$(jq -r .nextPageToken <<< "$answer")
wvlet_post /v1/queries/$id/results "{\"pageToken\": \"$page\"}" | jq -c '.rows, .rowCount, .nextPageToken'
```

```json title='Output'
[[3,"fig"]]
3
null
```

**Ask for the status** of a query that saves its rows or that runs for long. With `waitMillis`, the answer comes when the query has ended, or after that time:

```bash
id=$(wvlet_post /v1/queries '{"query": "from [[1]] as t(a) save to my_table"}' | jq -r .queryId)
wvlet_post /v1/queries/$id/status '{"waitMillis": 30000}' | jq -c .status
```

```json title='Output'
"FINISHED"
```

**Pass values** that come from a user or another system as `params`, in the order of the `?` in the query. They are never read as part of the statement, so they need no quoting:

```bash
id=$(wvlet_post /v1/queries '{
  "query": "from [[\"O'"'"'Brien\", 3]] as t(name, items) where name = ? and items > ?",
  "params": ["O'"'"'Brien", 2]
}' | jq -r .queryId)
wvlet_post /v1/queries/$id/status '{"waitMillis": 30000}' | jq -c .rowCount
```

```json title='Output'
1
```

**Handle a failure.** The status of a query that failed has the error, with its line and column in the query if they are known:

```bash
id=$(wvlet_post /v1/queries '{"query": "from no_such_table"}' | jq -r .queryId)
wvlet_post /v1/queries/$id/status '{"waitMillis": 30000}' | jq -c '.status, .error'
```

```json title='Output'
"FAILED"
{"code":"TABLE_NOT_FOUND","message":"Table not found: no_such_table","line":1,"column":6}
```

## Calls

Every call is a `POST` with a JSON body. A field that the API doesn't know is an error, so a misspelled one never goes unnoticed.

| Path | Does | Fields |
| --- | --- | --- |
| `/v1/queries` | Starts a query | `query`, and optionally `params`, `language` (`wvlet`, `sql`, or `auto`), `requestId`, `sessionId`, `waitMillis`, `queue`, `clientTag`, `source`, `profile` |
| `/v1/queries/<id>/status` | Tells the state, the times, the row count, and the error | `waitMillis` (default 0) |
| `/v1/queries/<id>/results` | Reads a page of rows | `pageToken`, and optionally `maxRows` (default 10,000, at most 100,000), `format` (`json` or `csv`), `waitMillis` (default 10,000) |
| `/v1/queries/<id>/cancel` | Stops the query. One that has ended keeps its rows | |

[Download the OpenAPI file](pathname:///openapi.json) for all fields and answers. Tools such as [OpenAPI Generator](https://openapi-generator.tech/) make a client for your language from it.

- `params` takes strings, numbers, booleans, and `null`. Send a value of another type as an object, such as `{"type": "date", "value": "2026-01-31"}`. The types are `decimal`, `double`, `date`, `time`, `timestamp`, and `timestamptz`.
- The query list, the job history, and errors show the `?` of the query and `***` for the values. The database that runs the statement gets the values in it.
- `waitMillis` is at most 60,000.
- A request is at most 64 KB.
- Statements with the same `sessionId` run one at a time, in order, and share what `use` chose. Your requests without one share a single session. To run queries at the same time, send different ids.
- `status` also answers for past queries, as long as they are in the [job history](remote-server.md#job-history).

## Rows

- **JSON:** integers have all their digits, also beyond the 2<sup>53</sup> that JavaScript reads exactly. Decimals, dates, and times are strings, and so are `NaN`, `Infinity`, and `-Infinity`. Lists are arrays, and maps and structs are objects.
- **CSV:** the first page starts with a header line. `NULL` is an empty field, and an empty string is `""`. If the result has a single column, a `NULL` is an empty line, which some readers skip: use JSON there. The next page's token is in the `X-Wvlet-Next-Page-Token` header.
- **Arrow:** use the [native query protocol](remote-server.md#native-query-protocol) for large results.
- Only you can read your rows, and only with the page token. Keep it as secret as the rows.
- The server drops the rows 10 minutes after the last request about the query, or after its end. Then `results` answers with status 410. A query that already has rows is cancelled if nobody asks about it for 10 minutes. One that has none yet, such as a long `save to`, runs on.
- Queries on DuckDB, Trino, and other engines return at most 1,000,000 rows. A result that is cut has `"truncated": true`.

:::warning
A query can fail after its first rows. Use a result only once you have read the page without a `nextPageToken`.
:::

## Retry safely {#retry}

Send a `requestId` of your own, such as a UUID, with a statement that must not run twice. If the answer gets lost, send the same request again: it gives the query that it started, with the same page token. The same id with another request is an error.

:::warning
The server remembers the id while the query runs and for 10 minutes after it, or up to an hour if the server isn't busy, but not across a restart of the server. After that, the same request runs the statement again. If your program may retry later than that, make the statement itself safe to repeat, for example with `save to`, which replaces the table, instead of `append to`.
:::

## Tokens {#tokens}

On a server that tells users apart, a program can also manage [API tokens](remote-server.md#api-tokens):

| Path | Does | Fields |
| --- | --- | --- |
| `/v1/tokens` | Makes a token. The answer has it in `token`, only this once | `name`, and optionally `expiresInDays` (default 90), and for org admins `service` and `org` |
| `/v1/tokens/list` | Lists your tokens, or those of your org if you administer it | |
| `/v1/tokens/<id>/revoke` | Stops a token at its next use | |

```bash title='With an API key or a sign-in: a token cannot make tokens'
wvlet_post /v1/tokens '{"name": "nightly-load", "expiresInDays": 30}' | jq -r .token
```

## Usage {#usage}

`/v1/usage` returns what queries used, by day and user, with the [limits](remote-server.md#usage-and-limits) of the server. `from` and `to` are days in UTC, at most 92 in all. Without them, you get the last 7 days.

```bash title='The bytes that each user read on a day'
wvlet_post /v1/usage '{"from": "2027-01-31", "to": "2027-01-31"}' |
  jq -r '.usage[] | [.user, .inputBytes // "unknown"] | @tsv'
```

A number that no engine reported is left out, not 0. `queriesWithoutInputBytes` and `queriesWithoutCpuMillis` count the queries that a sum leaves out.

## Errors

An answer with an error status, except 413, has an `error` with a `code`, a `message`, and, when known, the `line` and `column` in the query:

```json
{"error": {"code": "QUERY_NOT_FOUND", "message": "Query not found: 20261230_101500_00042_x7k2p"}}
```

| Status | Meaning |
| --- | --- |
| 400 | The request isn't valid. For `results`, also that the query failed or was cancelled |
| 401 | The token is missing or not valid |
| 403 | You may not do this |
| 404 | You have no such query or token, or the page token isn't one of the query |
| 410 | The rows are gone |
| 413 | The request is larger than 64 KB. This answer has no `error` object |
| 429 | Too many queries wait, or the query was stopped at a limit. Try again later |
| 500 | The server failed |

`/v1/queries` and `status` answer with 200 also for a query that failed, since the call itself worked: read `status` in the answer.
