# ADR: Spill blocks hold strings as Latin-1 bytes when they read back unchanged

Date: 2026-11-28 · PR #2627

## Context

- Spill blocks held strings as UTF-16 chars, which keep any String exactly (unpaired surrogates included), copied one char at a time into a big-endian buffer.
- Profile of TPC-DS q67 at SF100 with `-Xmx8g` (main 5bdb8234, 16.1 s): the string encoding loop is the hottest code (14.7% of CPU samples; JFR attributes the inlined loop to `SpillBlocks.skip` under `putStrings`), `StringUTF16.compress` in decoding is 4.4%, and 14.5 GB is spilled, in rows with five (the 8-key level) or four (the 7-key level) string keys.

## Decision

- One toggle, `latin1_spill_strings` (on by default). Per column and block, the strings (the entries, for a column held as entries) are written as Latin-1 bytes, half the size, under their own tags, so a block may mix both.
- **Only when the text reads back unchanged.** The block's strings are appended to one `StringBuilder`, encoded as Latin-1, decoded, and compared with the original. A char above 0xFF or an unpaired surrogate becomes `?` in Latin-1, so the comparison fails and the column falls back to UTF-16. Checking a length, or scanning for `?`, would not catch a lone surrogate or would be a loop over chars.
- **Bulk operations.** On compact strings, appending, encoding, decoding, and comparing are array copies and an array comparison. The first 16 non-empty strings are scanned first, so a column of other text usually costs no more than that.
- The flag lives on the query's spill space (set by `WvletEngine` with the spill threshold), where every writer already is; a block's tags say how to read it.

## Consequences

- Text outside Latin-1 costs the sample, plus the bulk check when a block starts with Latin-1 strings and later has others.
- Scala.js doesn't spill; Native runs the same code, without compact strings.
- Measurements are in the PR.
