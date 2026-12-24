# Don't exchange rows again by the key they are already partitioned by

## Goals

- A chain of joins on one key exchanges its probe rows once. TPC-DS q95 at SF1000 stops writing 37 GB a second time.

## Background

- The cutter gives every partitioned join a stage of its own. A second join on the same key reads the first one's output through another exchange, by the same key into the same buckets.
- Eight TPC-DS queries at SF10 do this: q10, q14, q16, q35, q69, q78, q94 and q95.
- The first join's build may be a verified broadcast. If it switches, the rows are no longer partitioned, so the cutter can't decide this alone.

## Design

- Lane: Standard, with the direction pre-approved. No user-facing change, so no prototype.
- The coordinator merges a stage into the stage that reads it when both partition by the same key and bucket count, neither has started, and no broadcast decision on them is pending.
- Only a probe side reached through filters, projections and joins that keep its rows counts, since its rows then stay in their buckets.
- Skewed buckets split as before: each consumer of a split bucket reads the other sides whole.
- Toggle: `distributed_copartitioned_joins`.
- Tests compare results with the local engine, with and without a pending broadcast.

## Alternatives and why not

- Decide in the cutter: it would have to give up the verified broadcast of the first join.
- Keep the exchange but keep pages on the same host: the rows would still be encoded, spooled and decoded.
