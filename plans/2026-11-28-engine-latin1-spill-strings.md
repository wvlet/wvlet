# Latin-1 string spill blocks

## Goals

- Make spilled strings cheaper to write and read: TPC-DS q67 at SF100 with `-Xmx8g` is 8.8 s behind DuckDB and spills 14.5 GB, about 46% of it string characters (3.3 GB saved is half of 6.7 GB).
- Any String still reads back exactly.

## Background

- Profile and options: the 5d work item (2026-11-28). The user chose this option (E) first; A and B (join build routing, parallel spill tail) follow item 18.
- The blocks are temporary, per-query files, so the format can change freely.

## Design

Lane: Express. An engine change behind a toggle, direction chosen by the user from the options; no user-facing surface.

- Toggle `latin1_spill_strings`: per column and block, Latin-1 bytes when they decode to the same text, else UTF-16 as before.
- The check is a bulk decode-and-compare, not a scan, with a 16-string sample to leave other text early.
- The flag is set on the query's spill space.
- Tests cover text outside Latin-1, supplementary characters, unpaired surrogates, empty and NULL strings, also after the sampled prefix, and that the toggle changes the bytes written and no rows.
- Measure: SF100 8g contents on all 121 queries, q67 toggle A/B with A/A, SF10 default-heap and forced-spill A/Bs, a forced-spill A/B on non-ASCII columns, and, reported apart, the furthest-behind queries with DuckDB at `memory_limit` 8 GB.

## Alternatives and Why Not?

- UTF-8: variable width, needs validation, and can't hold unpaired surrogates.
- Dictionary codes across blocks: larger change; blocks are already coded within themselves.
- A general compressor (LZ4): a dependency on Native, and CPU the profile is already short of.
