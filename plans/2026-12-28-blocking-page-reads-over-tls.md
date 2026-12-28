# Blocking page reads over TLS

## Goals

- Know whether `distributed_blocking_page_reads`, on by default since #4065, also helps when the cluster's processes talk over TLS.
- Use the slower client nowhere.

## Background

- The toggle was measured only without TLS: q95 at SF1000 took 12.4 s with it and 14.0 s without.
- With TLS, decryption moves to other threads too: to the task's own thread with the blocking client, and to the JDK client's executor with the old one. The result can differ either way.
- `engine-bench dist` can't start a cluster with TLS.

## Design

Lane: Express. A benchmark option and a measurement; the client changes only if the numbers say so, as the work item asks.

- `engine-bench dist` reads the variables that real clusters use (`WVLET_CLUSTER_TLS_*`), hands them to remote workers, and records TLS in `env.txt`.
- q95 at SF1000 and TPC-H SF10 on two hosts, five alternating rounds each, with both the toggle and TLS read back from the running workers.
- If the blocking client is slower over TLS, `HttpClusterWorker` uses it only without TLS. Otherwise only the numbers in `design/distributed.md` change.

## Alternatives and Why Not?

- **`--tls-*` options:** a second way to say what the variables say already.
