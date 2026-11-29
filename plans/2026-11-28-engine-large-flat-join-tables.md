# Keep the flat join table for builds past 134M rows

## Goals

- TPC-H q9 at SF100 (32 GB heap) joins 150M orders through the flat `LongJoinTable` instead of the per-partition `GroupTable`s. The gap profile bounds the win at about 2.2–2.5 s of q9's 6.1 s.
- No regression at SF10, at SF100 with an 8 GB heap, or in other queries, and the larger table is counted in `MemoryContext`.

## Background

- `LongJoinTable.build` returns no table above `MaxSlots` = 2^28 slots. With 64 partitions at most half full, that is any balanced build above 2^27 (134M) rows.
- The limit exists so that the Int index of a two-Long entry (`2 * slot + 1`) fits an array, so the largest array it allows is 2^29 Longs (4 GB). One-Long (narrow) entries reach only half of that.
- q9's orders build should be narrow: 150M rows take 28 row bits, leaving 36 bits for a key range of 600M. This is arithmetic from the code and TPC-H's key layout, checked on the running query before any claim.
- A spillable build reserves 24 B per row ahead for its tables (3.6 GB for q9's 4.3 GB table); the rest is counted only once the table is built. Builds that can't spill reserve 8 B per row ahead. `GroupTable`s take about 55 B per row against at most 40 here.

## Design

Lane: Express. An internal executor change behind a toggle, with the diagnosis in the work item. The user authorized auto-merge for this goal; it waits for the coordinator's OK.

- Limit the table by its entry Longs (2^29) instead of its slots, so narrow tables reach 2^29 slots (268M rows when balanced). Two-Long tables keep their limit. Nothing needs wide addressing.
- Toggle `large_flat_tables`, listed in `OptimizerOptionsTest`. Off restores the 2^28 slot limit.
- Past the old limit, reserve what the table and its Bloom filter take beyond the ahead bytes before allocating. Don't fall back when that passes the spill threshold: `GroupTable`s would take more.
- Past the old limit, allow at most 5 slots per row (8 below it), so skewed builds don't get a 64 B/row table.
- Measure with the toggle in one JVM on spark1, A/A first: q9 at SF100 32 GB (bar: beyond its 18% A/A spread), both suites at SF10 and q9 at SF100 8 GB for regressions, contents compared with DuckDB.
- Past the old limit, fill regions up to 60% when that halves the table: q9 (56% full) is as fast with 2 GB less. Above 60% was not measured.
- Tests cover the limit arithmetic, matches from a table past the old limit's shape with the limits lowered, and the reservation.

## Alternatives and Why Not?

- **One array per partition.** Removes the array size limit, but every probe pays another load. Only needed past 268M rows.
- **Parallel `buildHashed`.** Keeps `GroupTable.findLong`, which is the larger share of the profile (16.6% of CPU).
- **Raise `MaxSlots` for both layouts.** Two-Long entries would overflow the Int index.
