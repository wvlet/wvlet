# Cancel running engine queries

## Goals

- Ctrl-C in the REPL and a server cancel stop the engine's work within about 100 ms, with a QUERY_CANCELLED error.

## Background

- Both interrupt the thread running the query. Since #2595 a failed query's tasks stop at their next memory check, so on the JVM most queries already stop within 60 ms (measured on generated TPC-H SF1/SF10, interrupted after 0.4 to 5 s).
- Four loops don't check: nested-loop joins (20 s or more), aggregations on the calling thread (6 s or more), sorts (2.2 s), and window spill writes (1.4 s). The error is a raw InterruptedException, and code that catches any exception can swallow it.

## Design

Lane: Standard (the user asked for it on 2026-11-28; the errors users see change).

- A per-query token is current on the calling thread and on every task submitted from it. A failed, cancelled, or interrupted query sets it, and the loops above check it per batch or block. Sorts check only between their tasks: any check in or around the merge loops slowed sorting by 10% or more (measured in one JVM against an unchanged control), so a large sort can run on for up to about 2 s.
- An interrupt sets the token first, so no catch-all can swallow it, and the query ends with QUERY_CANCELLED. The thread's interrupt flag is set again for the caller.
- The token of a nested query (a statement's inner read) follows its outer query's.
- No optimization toggle: plans and results don't change; the check cost is measured in the PR.
- A query timeout can set the same token; it is a separate change.

## Alternatives and Why Not?

- Interrupting pool threads: they are shared, and an interrupt can land on the next query's task.
- Checking the memory context instead: it is absent with memory accounting off.
