# Re-run a conflicting OLTP transaction block on the server

## Goals

- A client sends a whole `transaction { … }` block in one request, and gets its result or a final error in the answer: one round trip for a TPC-C NewOrder, not 9–19.
- When the block's commit conflicts, the server runs it again before it answers, so the client doesn't pay a round trip per conflict.

## Background

- `POST /v1/statement` already takes a whole script, and runs a block as one statement. No new endpoint is needed.
- An L-Store block re-runs on a conflict, up to 3 times. An OLTP block never did: its `COMMIT_CONFLICT` went to the client.
- Commits are optimistic, with no locks. Under hot keys, conflicts are frequent (about half of the TPC-C tries at 16 clients on 4 warehouses).
- The server hands the rows of a statement's last query to the client while the query runs. In a block, that is before the commit, so a re-run would send the rows twice, and a client could read rows of a run that never committed.

## Design

- Lane: Standard, approved on 2026-12-22 (work item): re-run on the server, only when every statement of the block is an OLTP statement, and only up to a limit.
- **User flow.** A client submits a block and needs no setting. A conflict within the limit is invisible except for latency. Past the limit the answer is `COMMIT_CONFLICT`, nothing was written, and the client may submit the block again.
- **What may re-run.** Every statement is a query or a write whose tables all belong to OLTP connectors, or are inline rows. A block that reads a file, an engine table, or a model, or runs a flow or a tool, returns the conflict as before: its other effects or reads may not be repeatable.
- **What triggers it.** Only the block's own commit being rejected. An error or a failed test inside the block ends it.
- **Limit.** 10 re-runs, each after a short random wait that grows with the attempt. A cancelled query stops between runs.
- **Only the server re-runs.** The CLI and embedded API keep returning the conflict, as the decision covers the server. The executor takes the limit as a setting, 0 by default.
- **Results.** Each run replaces what the previous one reported. The rows of a block's last query are held until the block commits, then sent. This also fixes L-Store blocks, whose re-runs repeated rows.
- **Model.** `Commit.lean` gets blocks with several attempts: a block commits at most once, and the history is that of the attempts submitted as separate transactions, so every existing theorem still holds.
- **Benchmark.** O1 gains Wvlet over the network: a server process and a client process on one host, against PostgreSQL 16 over JDBC on the same host.

## Alternatives and Why Not?

- Re-run every block: a flow or a tool call in it would run twice.
- Re-run in the client library: each conflict costs a round trip, and every client needs the same code.
- Send rows early and reset the result on a re-run: a client may already have read the first batch.
