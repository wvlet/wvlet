# Make O1BenchTest independent of machine speed

## Goals

- `O1BenchTest` gives the same verdict on a slow machine as on a fast one. It failed a develop CI run where the TPC-C test ran no Payment.

## Background

- The test runs the O1 benchmark for one or two seconds, with transactions picked at random, and then asserts which kinds of transactions ran and which reused a plan.
- The first TPC-C run in the JVM compiles its statements cold, so a slow machine starts only a few transactions in that time. If none of them happens to be a Payment, the assertion on the kinds fails: with one transaction on each of 4 clients, that is a 7% chance.
- The timed mode is also how the benchmark is run by hand, so it must keep measuring the same thing.

## Design

Lane: Express — a test-only fix with a clear diagnosis; no product code changes.

- Add a second mode to the benchmark: each client runs a fixed number of transactions of each kind, in random order, however long that takes. Warm-up and measured seconds don't apply, and the report shows the elapsed time.
- `O1BenchTest` uses only that mode. The timed mode stays the default and measures as before. Both modes share the loop that runs and records a transaction; no test covers the timed loop's deadline any more, so it is checked by hand.
- The plan-cache test runs 12 NewOrders on one client. A NewOrder has one of 11 shapes (5 to 15 lines), so at least one shape repeats and must hit the cache.
- The test without a plan cache also names the kinds it expects. Today it would pass if nothing ran.
- Verified by reproducing the failure with a shorter time window, then running the test class repeatedly, also on a machine short of CPU. The PR's own CI doesn't run it.

## Alternatives and Why Not?

- **Assert the kinds as a subset.** The test would pass when no Payment ran, and Payment is what the consistency check is about.
- **Run for longer.** Makes the failure rarer and every CI run slower.
