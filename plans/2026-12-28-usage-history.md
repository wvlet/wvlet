# Keep the usage of repeated queries in the job store

## Goals

- The past runs of a query are there when it runs again, also after a restart of the server.

## Background

- #4080 measures what a query used, #4102 recognizes it, and #4107 chooses an engine from its past runs. Nothing keeps the runs yet.

## Design

- Lane: Standard, pre-approved with the goal, the new table and `JobStore.FormatVersion` 8 included. Older stores and logs open in place.
- One row per run, written in the transaction that ends the job, so the two never disagree.
- The key starts with the template, so reading its history is one short scan.
- The newest ten runs per engine stay, which is what the policy uses.
- Only scripts of one query or one write count. The time of a longer script says nothing about one of its queries.
- The table has columns for the project, flow, and stage of a flow stage. Nothing writes them yet, since flow runs don't report usage.

## Alternatives and Why Not?

- Reading the history from the mirror: it is up to 5 seconds behind, and a query over it takes longer than many queries.
- Keeping all runs: the policy doesn't use them, and a query that runs each second would fill the store.
