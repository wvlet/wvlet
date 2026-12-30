# A documented HTTP API to run queries

## Goals

- A program in any language runs a query on a shared Wvlet server with an HTTP client and a JSON parser, and nothing from Wvlet.
- The API is described by an OpenAPI file that a test compares with the server's real answers, so that generated clients work.

## Background

- The server has two protocols. The RPC wraps bodies as `{"request": {"request": {…}}}` and follows the UI's needs. `POST /v1/statement` is fast, but answers only in Arrow and keeps its state in headers.
- Both admit queries through `QueryService`, which owns the queues, limits, visibility, events, and redaction. Results of the native protocol are kept as Arrow batches, in memory and then on disk, and dropped after 10 minutes without a fetch. That also cancels a query that still runs.
- The bearer token and the cross-site check cover POST only.
- Query ids can be guessed. The native protocol therefore needs a random slug to read rows.
- The embedded engine gets `?` parameters in a PR of its own. Its JSON form is `"params": ["pear", 3, null, {"type": "date", "value": "2026-01-31"}]`.

## Design

Lane: Standard, approved in advance by the goal's authorization (new public API).

User flow, for a program that has the server's URL and a token:

- `POST /v1/queries` with `{"query": "from orders limit 10"}` answers at once with a `queryId`, a status, and the `nextPageToken` of the first page.
- `POST /v1/queries/<id>/results` takes that token, waits up to 10 seconds for rows, and answers with `columns`, `rows`, and a `nextPageToken`. The program asks again with that token until an answer has none.
- `POST /v1/queries/<id>/status` tells the state, times, row count, and error, for statements without rows or for progress. `POST /v1/queries/<id>/cancel` stops the query.
- A program that lost the first answer sends the same `requestId` again, and gets the same query.

Decisions:

- **POST for every call.** One rule covers the token and requests from other sites, and no proxy caches rows.
- **A second face of `QueryService`, not a second admission path.** Queries take the native protocol's way in, so results stay in the same bounded store. Only the in-process engine avoids reading a whole result first; others are cut at 1,000,000 rows, and the answer says so.
- **A failed query is never an empty result.** `status` answers 200 with `"status": "FAILED"` and the error, since the request itself worked. `results` answers with an error status, so that a program that reads only rows notices.
- **Errors have one shape:** `{"error": {"code", "message", "line", "column"}}`, also for a missing token. The code is the name that Wvlet uses everywhere, such as `TABLE_NOT_FOUND`. Line and column are left out when unknown.
- **Status and cancel follow the visibility of today's calls.** Rows need the page token, which holds the native protocol's random slug, since ids can be guessed and holders of one shared token look like one user. An unknown query and another user's answer the same 404.
- **A query without rows isn't cancelled because nobody asks about it,** unlike in the native protocol. A program may start an hour-long `save to` and come back. One that has rows is cancelled after 10 minutes without a request, as its rows fill the store. The result is dropped 10 minutes after the last request or the end of the query.
- **Exact values:** integers are JSON numbers with all digits, and decimals, dates, and times are strings, as in the SDKs. `NaN` and the infinities are strings, since JSON has no such numbers.
- **CSV** with `"format": "csv"`: the same pages, the header on the first page only, and the next token in a response header.
- **Unknown fields are refused.** A misspelled `requestId` would otherwise run a statement twice.
- **A reused `requestId` with another request is refused** instead of returning the first query's rows. The server knows an id for 10 minutes to an hour after the query, and not across a restart, which the docs say.
- **Parameters** use the embedded engine's `params` once that is merged, in a second PR if needed. Until then `params` is an unknown field, so nothing ignores it silently.
- **Docs:** a page with a curl walkthrough, whose commands a test runs, and the OpenAPI file to download.
- Tests: both checks above with a control that succeeds, paging over many batches, values at the edge of each type, the walkthrough, the OpenAPI file against real answers, and a generated client.

## Alternatives and Why Not?

- **GET for status and results:** more usual, but needs a second token check and a second cross-site check, and rows would be cacheable.
- **Rows in the answer to the submit:** saves a round trip, but then rows come from two places, and every client must handle both. Programs that need the speed use the Arrow protocol.
- **Rows by the id and the owner check alone:** a program that restarted needn't store a token, but the id would become a way around the slug.
- **Generate the OpenAPI file from the Scala types:** uni has no such generator. A hand-written file that is checked against the answers also carries descriptions.
