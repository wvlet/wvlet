# Compare Parquet and MPC1 files with an `engine-bench formats` command

## Goals

- One command writes the same rows as Parquet and as MPC1, checks that both read back equal, and measures size, write time, and read time.
- The numbers tell the effect of the codec from the effect of the format, so that later design choices about MPC1 files have a baseline.

## Background

- uni reads and writes both formats, and its typed MPC1 readers return Parquet's column vectors, so decoding compares directly. The Wvlet engine can't scan MPC1, so queries can't be compared.
- MPC1 has no schema, row groups, or statistics. Each column is one block of MessagePack values, gzip-compressed by default. Its writer takes rows only.
- Parquet files use Snappy by default in uni, so comparing the defaults alone mixes codec and format.
- MPC1 has no decimal or date type.

## Design

Lane: Standard, pre-approved: a new subcommand of a developer tool.

- **User flow:** `./sbt bench/pack`, then `engine-bench formats`. It generates TPC-H data once, prints a table per file size, and writes TSVs and an env file to `target/engine-bench/`. A wrong value in any format fails the command before anything is timed, and a wrong checksum fails it during a timed run.
- **Formats:** MPC1 and Parquet each with gzip and with no compression, Parquet with Snappy, and Parquet with Snappy and small row groups. gzip against gzip and none against none give the format's effect.
- **Same physical values on both sides:** integers are 64-bit, decimals become doubles, dates become 64-bit days, and strings stay UTF-8.
- **Measures:** total size and size per column; writing from rows (both) and from columns (Parquet only); reading all columns, one column of each kind, and four columns; and a range on the sorted key.
- **The range read has three arms:** no statistics, row groups skipped by statistics, and the filter pushed into the reader. The second against the first is what statistics alone give; MPC1 has only the first.
- **Rounds:** one thread, untimed warm-up rounds, then rounds in which the formats take turns going first. Decoded values are summed, and the sums must agree.
- **Files:** 10 thousand, 100 thousand, and 1 million rows per file, since MPC1 files are often small.
- Results aren't part of the PR or the docs.

## Alternatives and Why Not?

- **uni's `examples/parquet-bench`.** It has no MPC1 side, and `engine-bench` already has the option checks, env file, and TPC-H data.
- **JMH.** It adds a build plugin, and the rounds here take the formats in turn, which JMH's forks don't.
- **Queries on both formats.** They need an MPC1 scan in the engine, which is a separate decision.
