# L-Store: compact the catalog by the number of log batches too

## Goals

- Opening a database of many small commits sends a bounded number of log requests. Today it reads one object per commit until the inline rows take 4 MB of log, which is about 11,000 commits of one file each.
- Writers don't notice the extra roots.

## Background

- A root is an access path, not a commit: when one is written changes no read, and the Lean models have no rule about it. The stored format doesn't change.
- A root writes again what changed since the last one: the shared relations, the commits, and for each changed table its small partition sets and their index.
- Writers in separate processes see each other's batches, so a plain count would make each of them write a root for the same batches.

## Design

- Lane: Express. An internal trigger with a clear diagnosis, pre-approved as option 1 of the work item.
- A write also compacts once more than a fixed number of log batches follow the root. The number comes from the cost of a root on large catalogs, measured with and without request latency.
- Before it writes a root for that reason, a process reads `roots/latest` and adopts a newer root of another process, if there is one.
- A branch counts only its own batches, so a short-lived branch of a few commits writes no root. Opening it reads at most its parent's tail and its own.
- A root builds its tables in parallel, since each changed table waits for a few requests.
- The same toggle as before, `log_catalog_compaction`, turns it off.

## Alternatives and Why Not?

- Read the log with more requests at once: a shorter wait, but the same number of requests.
- Merge log batches into larger objects: a new stored format.
