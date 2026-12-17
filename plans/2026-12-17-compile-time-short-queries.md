# Cut per-query compile time on short queries

## Goals
- The SF10 fairness bench (`WVLET_ENGINE_BENCH_TIME_COMPILE=1`) measured ~10 ms of compile per TPC-H/TPC-DS query on spark1, which moved TPC-DS SF10 from 0.87 to ~0.99 of DuckDB's time.
- Cut the fixed cost of compiling one query in a folder of other queries, without changing plans or what the compiler sees.

## Background
- Measured on the Mac with a probe that compiles a fresh unit of each query's text, as the bench does, with a compiler on `spec/tpcds` (99 local files plus 23 stdlib units) and `spec/tpch` (22 queries, 48 units): TPC-DS sum ~370 ms (median 3.4 ms), TPC-H ~41 ms; `select 1` alone costs ~3.0 ms in the TPC-DS compiler.
- The phases take ~0.1 ms of that 3 ms. Already-compiled units are skipped cheaply, and the symbol-index refresh costs ~3 µs. The rest is file-system I/O.
  - Every compile checks every local source file for edits (`needsRecompile`), and on the JVM that check calls uni's `IO.info`, which also resolves the owner and group names and three access flags: ~18 µs a file vs ~1 µs for a plain stat (1.8 ms for 99 files). On Linux, owner/group name lookups go through NSS, which likely explains why spark1 was ~3x slower than the Mac.
  - Every compile re-lists the source folders (0.86 ms): `isDirectory` makes three calls (two `exists` and one `isDirectory`), and sorting units recompiles two regexes in every comparison.
- Re-checking the folder on every compile is intended: the REPL, server, and editor pick up edited and new files without a restart.

## Design
- Lane: **Express**. An internal performance fix with no change in behaviour: plans and golden files stay the same, and edits and new files are still picked up on every compile.
- On the JVM, read a file's modification time with one stat (`Files.getLastModifiedTime` in the JVM `SourceIOCompat`, which is where AGENTS.md allows Java file I/O). It keeps `IO.info`'s semantics: the path goes through `IOPath.parse`, links are not followed, a missing file gives 0, and other I/O errors still throw. Native and JS keep uni's `IO.info`.
- The same function also stamps data files in `FileSchemaCache`, which gets the same speed-up and no change in behaviour.
- Check a directory with one `IO.isDirectory` call on all three platforms; it already returns false for a missing path.
- Compute each file's natural-order sort key once, with the regexes compiled once.
- Tests cover the modification time (including a missing file), natural ordering (q2 before q10), and that a compiler still recompiles a file edited after the last compile.

## Verification
- Mac probe before and after, for both suites (sums and medians in the PR).
- spark1 with `WVLET_ENGINE_BENCH_TIME_COMPILE=1` (bench commits 15e5958bb and f4e32bbd6 cherry-picked locally only) after the bench lock is released at 02:30 UTC on 2026-12-18; results go in the PR body.
- Golden plans and the compiler and runner test suites pass unchanged.

## Alternatives and Why Not?
- Cache the folder listing or the edit checks for some time (a TTL) or until the directory's modification time changes: cuts the remaining ~0.4 ms of listing, but changes when edits become visible. Left as a follow-up if the remaining cost still matters.
- Add a cheap `lastModified` to uni: the right place in the long run, but it needs a uni release. The Compat route works today.
- Skip the edit check for units that the query doesn't use: we only know which units have definitions after parsing them, so an edit that adds a model would be missed.
