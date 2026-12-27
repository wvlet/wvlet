# Remove `--cluster-durable-after` before it is released

## Goals

- `wvlet server` chooses which cluster queries are durable by itself: those expected to run 1 hour or longer, when `--cluster-exchange` is set.
- Users have one option less to learn, and none that they must tune.

## Background

- [Defaults](../design/principles.md#defaults): choose the value before adding an option. The docs asked people who lose workers often to lower the limit, which most can't judge.
- The option came with #3940 and #3958 and is in no release, so nobody depends on it.
- `DurableRestartTest` used `0s` to make short queries durable in a real server process.

## Design

Lane: Express. The user approved the direction and the merge on 2026-12-26.

- Remove the option without a replacement: no environment variable, system property, or hidden option.
- `ServerClusterConfig.withDurableAfter` stays for tests in the same process.
- The restart test starts a main class of its own in `src/test`. It parses the same options and runs the same `WvletServer.startServer`, which now lets a caller replace bindings of the design. Only the cluster's limit differs, so SIGKILL and SIGTERM still hit the real server.
- The benchmark section keeps the option in its setup, as the measured commits have it, and says that it was removed later.

## Alternatives and Why Not?

- **A hidden option or a system property.** It is still a setting that users can find and depend on.
- **Queries of an hour in the test.** The estimate comes from the input's size, so the test would need terabytes.
