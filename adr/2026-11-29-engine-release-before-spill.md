# ADR: A refused join build releases its input before it makes its spilled state

Date: 2026-11-29 · PR #2702

## Context

- The builds of a pipeline read at the same time and share one spill threshold. A build that is refused memory constructs `JoinSpill`, then returns what its buffered rows reserve, and routes them.
- The constructor reserves and allocates the Bloom filter (64 MB at heaps from about 10 GB). Until the release, the query is over its threshold, so every other build that asks for memory is refused. Traced on TPC-H q9 at SF100 with 12 GB: 1.9 ms in the median, up to 79 ms.
- The 700 MB partsupp build was refused in that window in 18 of 19 refusals traced. It then released the 65 to 75 MB it held, took a Bloom filter of its own (64 MB), and asked for its first partition: refused, as the threshold was still held. Every one of its evictions was a refusal with 0 KB kept, so no choice of the partition to write could have avoided it. It wrote out 35 to 64 partitions where 2 ms later it would have had the memory.
- It made about 4% of q9's runs at 10 to 14 GB slow, 1.2 to 1.35x of the others.

## Decision

- The input is released before `JoinSpill` is constructed (`release_input_before_spill`, no plan change). The query's accounting falls at once, and the filter is reserved after it.

## Consequences

- The buffered rows are uncounted from before the constructor instead of after it. They already were for the whole rerouting that follows (2.5 s at 12 GB; its own item), so this adds a few milliseconds.
- A build refused just before the large one is, or between its refusal and its release, still meets the threshold (1 of 19 in the trace). This isn't arbitration between builds.

## Not chosen

- Evicting another partition of the refused build: it has none to give up.
- Reserving for the small build earlier: its size isn't known when it starts.
