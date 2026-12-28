# Limit each query's memory by default in wvlet server

## Goals

- One query can't exhaust the heap of a server that runs with default settings.
- Ordinary queries spill and run as before.

## Background

- The per-query limit was off by default. The low-memory killer spares a query that runs alone, so nothing stopped that query before the heap ran out.
- Large queries on a 512 MB heap showed that the limit alone isn't enough: `array_agg`, `string_agg`, as-of joins, and EXCEPT over a spilled aggregation ran out of heap while counting less than half of the limit.
- The default spill threshold is at most half the heap, below the pool's 70%.

## Design

- The limit defaults to the size of the memory pool, and follows `memoryPoolSize`. `maxQueryMemory` still overrides it.
- Aggregates whose state grows with the rows, set operations, and as-of joins count what they hold.
- Groups of an aggregation that wait for the operators above count against the limit and the pool, but not the spill threshold, so that no query with room below its limit spills earlier.
- The limit over all workers of a cluster stays off by default: it is a sum over workers that join and leave, and a worker's heap isn't the server's.

## Alternatives and Why Not?

- Reserve the waiting groups as other holders do: later joins and aggregations would spill earlier, which frees none of the groups.
- Rely on the error after the heap ran out: it can hit any thread of the server, not only the query's.
