# ADR: The server UI opens on jobs to be done, with run-time bands computed in the browser

Date: 2026-11-28 · PR #2610

## Context

- When agents issue most of a server's queries, a person cannot read or click through a query list. The first UI (#2596) was a refined version of Trino's coordinator console, and the user rejected that direction twice.
- The server API had no plan signatures, no query history past the 1 h retention, no client identity beyond a session id, and no per-stage timings in the flow run store.
- Treasure Work already gives users a chat interface, and the user asked for no chat box in the server UI.

## Decision

- The UI has four job views, each answering one question: Pulse (what needs me now), Flows (is my data fresh and on time), Agents (who is querying, and what), and Explore (answer a question, keep it). The workload console (Queries) and Flow runs stay as drill-downs.
- Run-time expectations use median ± MAD (median absolute deviation) of earlier runs of the same plan signature or flow, as in the query-signature SLOs of [arXiv 2205.08664](https://arxiv.org/abs/2205.08664), not mean ± SD. More than 3 MADs slower is an anomaly. A band needs at least 3 earlier runs, and the MAD has a floor of 5% of the median.
- Until the server reports them, signatures, baselines, and attention cards are computed in the browser from `listQueries`, `getClusterInfo`, and `FlowApi`. A signature is the query head with string, number, and comment literals masked, and a client is a session id.
- The only new server call is the read-only `FlowApi.getFlowGraph`, which compiles the work folder's flows and returns each stage's inputs and `depends on` stages for the horizontal lanes.
- AI appears as monitored clients and as the provenance of queries and notebook cells. The UI has no chat box.

## Consequences

- PR 1 ships without new server state, but its history is bounded by query retention (1 h, up to 1000 finished queries), and a signature from the query head can split or merge queries that a plan-based signature would not.
- Later PRs move each computation to the server without changing the views: plan signatures with history from the event logs, client provenance on `QueryRequest`, per-stage timings and row counts in the run store (edge volumes, rates, and per-stage bars), freshness, approval gates, and budgets.
