# Refuse workers that others can't reach

## Goals

- A worker whose advertised address the server can't reach doesn't join, and says why. Today it joins, looks healthy, and queries wait for its pages without an error.
- No query waits without bound for a worker that the server reaches but another worker can't.

## Background

- With TLS, the server already connects back to a registering worker, but only certificate errors refuse it.
- A new Kubernetes pod's DNS name takes some seconds to resolve, so a refusal can't be final.
- A consumer that fails to fetch from an attempt avoids it until the coordinator names another. The coordinator names another only when it finds the producer lost, so one failed fetch between two live workers, even a dropped connection, makes a query wait forever.

## Design

Lane: Express — a bug fix with a clear diagnosis, pre-approved by the lane.

- The server fetches `/health` at the advertised address as a worker registers, with and without TLS, and refuses the worker with a message that names the address and `--advertise`.
- The refused worker logs the message and registers again with each heartbeat, so it joins once its name resolves. Wrong versions and certificates still end it.
- A consumer whose fetch failed asks whether the coordinator still counts that attempt as live. If so, it fetches again, which the exchange model allows, as it keeps its token. A dropped connection then costs a retry instead of the query.
- When fetches keep failing for 6 leases (60 s), the query fails with an error that names both the worker and its address. That is longer than the 30 s a paused worker keeps its lease, so a lost worker is still found first.
- Tests: an unreachable address is refused and joins later once it answers; a transient failure is retried; a worker that stays unreachable to another ends the query.

## Alternatives and Why Not?

- **Have the coordinator move the attempt elsewhere.** It can't tell which of the two workers is at fault, and needs a protocol change.
- **Run the query again without the worker.** Same: the consumer's own network may be the broken part.
