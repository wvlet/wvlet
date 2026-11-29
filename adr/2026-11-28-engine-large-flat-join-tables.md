# ADR: Let one-Long flat join table entries take 2^29 slots

Date: 2026-11-28 · PR #2622

## Context

A flat `LongJoinTable` was limited to 2^28 slots, so that the index of a two-Long entry fits an Int. With 64 partitions at most half full, a balanced build above 2^27 (134M) rows got no flat table and fell back to one `GroupTable` per partition. TPC-H q9 at SF100 builds on 150M orders, so it crosses the limit there and nowhere at SF10.

## Decision

- With `large_flat_tables`, a table of one-Long entries may take 2^29 slots: 4 GB, the same largest array as the two-Long tables already had. Two-Long entries keep 2^28. No probe changes: slot indexes still fit an Int.
- A table past 2^28 slots takes at most 5 slots per build row (8 below it), so a skewed build doesn't get a table of 64 bytes per row.
- When one fewer region bit leaves the largest region at most 60% full, the table takes it: q9's 150M rows fill 56% of 2^28 slots, probe as fast as at 28%, and take 2 GB less. Loads above 60% were not measured. Its regions then exceed the half-full rule the smaller tables keep.
- The bytes such a table takes beyond the build's ahead reservation, its Bloom filter included, are reserved before it is allocated. The build doesn't fall back to `GroupTable`s when that passes the spill threshold: its input is already in memory, and `GroupTable`s would take more.

## Consequences

- Builds of 134M to about 320M rows with narrow keys keep the flat table. Builds above that, or with keys too wide for one Long, still use `GroupTable`s; per-partition arrays would lift that limit at the cost of one more load per probe.
