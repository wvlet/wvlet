# Byte-backed computed strings

## Goals

- Cut the per-row cost of string columns that expressions compute, starting with `k::string`. On 40M synthetic keys (spark-6193), `add k::string as s` then `s.count` costs the Wvlet engine +0.28 s wall / +2.7 CPU-s over a scan, against +0.06 s / +0.7 on DuckDB.
- Keep results byte-identical, behind `Optimization` toggles (default on), one per phase.
- Ship a phase only when an A/B on spark shows a gain above noise. A typed min/max path (2026-12-20) changed nothing measurable, so the gain must be measured, not assumed.

## Background

- Since #3419, #3421 and #3422, the binary-ID query matches DuckDB: with the AOT cache, 1.15 s vs 1.17 s at 4M rows and 2.52 s vs 2.64 s at 40M. The chain `k::string.to_utf8` already skips the String (`vector_utf8`).
- What remains is a computed string column that is kept: grouped, joined, compared, concatenated, hashed, or written. Each row then costs one `String` and its `byte[]` (about 67 ns of CPU per row for `Long.toString` into a `StrVec`). The JIT already makes the per-row work around that cheap.
- `StrVec` can already hold rows as UTF-8 bytes plus offsets (`StrVec.ofBytes`, `plain_string_bytes`). Only Parquet PLAIN pages produce such vectors today. Readers that never build Strings: `LikeExpr` (`LikeBytes`) and `MemoryContext`'s accounting. Every other reader calls `values` or `str(i)`, which decode all rows once per vector and then drop the bytes. Gathers share the bytes through a row index.
- So a producer that writes bytes helps only when its readers read bytes. With a String reader it adds a decode pass, at about the cost of the String it skipped.

## Design

Each phase pairs a producer with the readers it needs and is measured on its own. The work order is by expected gain on kept computed strings.

1. **Integer text as bytes** (toggle `integer_text_bytes`). `Kernels.cast` of INTEGER/BIGINT to string writes ASCII digits into one byte array with offsets (as `Utf8Kernel` does) and returns `StrVec.ofBytes`, marked all-ASCII. Byte readers that land with it:
   - `to_utf8`/`encode` and the digests (`sha256`, `md5`, `sha1`) over a string: slice the bytes instead of calling `getBytes`.
   - `length`/`strlen` over an all-ASCII vector: the byte length.
   - Equality and IN over strings: compare bytes. Byte equality is exact for UTF-8.
2. **Byte keys in group by and join** (toggle `string_key_bytes`). `GroupTable` hashes and compares a byte-held row's bytes, and stores a group's key as bytes until the result is built. The hash join build does the same. This is the main win for `group by k::string` and for joins on computed keys.
3. **Writers** (toggle `string_write_bytes`). The Parquet/Iceberg writers (`DataFileWriter`, `TableWriter`) write a byte-held column's bytes directly. The CLI result printer keeps Strings, since it prints few rows.
4. **More producers**, each only after 1–3 measure well:
   - `concat`/`||` over byte-held inputs writes bytes.
   - `substring` over all-ASCII bytes slices them.
   - `lower`/`upper` over all-ASCII bytes map them.

Ordering (`<`, min/max, sort) stays on Strings. Unsigned UTF-8 byte order differs from String.compareTo's UTF-16 order once supplementary characters meet U+E000–U+FFFF. An all-ASCII vector could compare its bytes, but min/max showed that compare cost isn't the bottleneck, so ordering is out of scope.

Representation:
- Add an `allAscii` flag to `StrVec.Bytes`. Producers that know their output is ASCII set it; Parquet pages leave it unset. ASCII-only fast paths (length, substring, case mapping) read it, and other readers ignore it.
- `values`/`str(i)` keep decoding once per vector, so every existing reader stays correct with no change.

Tests:
- For each phase, a kernel test checks that the byte path equals the String path on nulls, negatives, `Long.MinValue`, empty strings, and non-ASCII and surrogate text (for paths that accept non-ASCII).
- An engine test checks that each flag reaches its operator, with the same rows on and off.
- `EngineOptimizerToggleTest` and `OptimizerOptionsTest` entries for each new toggle.

Measurement, per phase:
- Stage queries on 4M and 40M synthetic keys, run as an A/B against main.
- Queries: `k::string` with `s.count`; `group by k::string`; a join on `k::string`; `save to` Parquet of `k::string`; and the TPC-H SF1 suite, to catch regressions where a byte vector meets a String reader.
- Each run uses 5 interleaved reps under the spark bench lock, and reports host and conditions.

## Alternatives and Why Not?

- **More chain fusions like `vector_utf8`:** they help one chain each and nothing for a kept column. Phase 1 covers the fused chain's case generally.
- **Faster `Long.toString`:** it is already near its floor in the JDK. The cost is the two allocations per row, not the digit loop.
- **An Arrow-like off-heap string vector throughout the engine:** this would mean rewriting every reader. `StrVec.Bytes` already gives a lazy byte form that readers can adopt one at a time.
- **Short strings packed into a long (DuckDB-style inline strings):** this could speed up hashing and compares of short keys. Revisit after phase 2 if key hashing still dominates.

## Open questions

- Which kept-string workloads matter most: `group by` on computed keys (phase 2), or writing computed columns to Parquet (phase 3)? That choice sets the order of phases 2 and 3.
- Phase 1 alone may not pay off if its byte readers are rare in practice. It may be better to ship phases 1 and 2 as one measured step.
