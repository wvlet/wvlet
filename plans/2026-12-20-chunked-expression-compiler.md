# One chunked expression compiler instead of per-pattern kernels

## Goals

- Replace the per-pattern scalar kernels added since 2026-12-19 with one compiler that turns a scalar expression into a program of typed loops over 1024-row registers, generalizing `FusedArith` from numeric trees to comparisons, boolean logic, CASE, casts, string, and hash/binary functions.
- Use UTF-8 byte registers as the default form of strings computed inside an expression, and build `java.lang.String` only at boundaries that need one.
- Reach the per-row benchmarks' targets against DuckDB (below) without a TPC-H or TPC-DS SF10 regression, and then delete the special kernels and their toggles.
- Keep one implementation in plain Scala that runs on the JVM, Scala.js, and Scala Native.

## Background

### Where the per-row gap stands (spark, main 8e1797df5)

Conditions: host spark (aarch64, 20 cores, 121 GB), jlink+AOT packages, medians of interleaved runs under the bench lock. Wall s / CPU-s, Wvlet vs DuckDB:

| Query | Rows | Wvlet | DuckDB | Ratio (wall / CPU) |
| --- | --- | --- | --- | --- |
| q4h (sha256 hex → 16 digits via CASE `def` → `xor4_b` ×8 → concat → agg) | 4M | 3.16 / 21.6 | 1.62 / 11.0 | 1.95 / 1.96 |
| q4h | 40M | 11.88 / 85.6 | 8.16 / 59.6 | 1.46 / 1.44 |
| a4 (the arithmetic of q4h only) | 4M | 1.49 / 10.3 | 1.00 / 5.7 | 1.49 / 1.81 |
| a4 | 40M | to measure | | |
| s5, b4, Ls5, b1 | 4M | parity | | |
| s2 (`k::string.to_utf8` kept as a column) | 4M | ~1.3 CPU-s above its expected cost | | |
| s2, s5, b4, Ls5 | 40M | to measure | | |

- The rows marked "to measure", and DuckDB's numbers for s2, s5, b4, and Ls5, come from a baseline run on main at the start of phase 1, under the conditions in the success criteria. That run also states what s2's extra ~1.3 CPU-s is measured against.

- q4h was 4.45 s / 34.0 CPU-s before this run of kernels. Each kernel helped its own shape; the last ones gave less each.
- Relational baseline, SF10. Host spark-6193 (DGX Spark, aarch64, 20 cores, 121 GB), JDK 25.0.5.1, `engine-bench` on main 8e1797df (2026-12-20), `-Xmx24g`, 3 runs, DuckDB 2.0.1 in the same run, bench lock held, load 2.5–13. Wvlet/DuckDB ratios:
  - TPC-H: total 1.03×, geomean 1.07× (2026-12-01, 18ec6a57: 1.07× / 1.09×).
  - TPC-DS: total 0.85×, geomean 0.87× (was 0.88× / 0.88×).
  - Worst queries: TPC-H q1 2.55× (an expression-heavy aggregate over decimals), q3 1.63×; TPC-DS q01 2.2–2.8×, q02 1.6–2.1×.
  - Rechecks with 10 runs found no regression against 18ec6a57.
- So relational execution is at parity with DuckDB, and the remaining gap is in per-row expressions. This is the case for working on expressions rather than on operators.

### Why another kernel does not close the gap

- The remaining q4h cost is spread over many shapes. A JFR profile before `fused_arith` showed: `arithOf` 10%, `intArith` 9.5%, `IntegerTextBytes.cast` 8%, `StrVec.str` 5%, concat/`StringBuilder` ~10%, `SubstringKernel` 4.7%, `CaseWhen.Lookup` 3.9%. No single shape is worth another kernel.
- Kernels interact. `vector_utf8` feeding `sha256` cost +2 CPU-s until `Utf8Digest` (#3431) fused the pair; `to_utf8` as a kept column still costs ~1.3 CPU-s at 4M (s2). The pairs grow quadratically with the kernels.
- Each kernel needs its own toggle, `OptimizerOptionsTest` entry, cross-checks against the generic path, and AOT training lines (`.github/scripts/aot-training.wv`). Untrained paths run interpreted at first and blur measurements.
- The structure is still per operator. Most operators write a full vector and a NULL mask per batch. Computed strings are mostly `String` (UTF-16, one allocation per row), while DuckDB writes UTF-8 `string_t` values and stores strings up to 12 bytes inline.
- Common subexpression elimination (CSE) splits q4h into projection layers. Each shared `x % c` becomes a materialized column of one operator, so fusion inside a layer cannot remove it.

### What `FusedArith` (#3434) already establishes

- It runs after CSE, through the `finish` hook of `CommonSubexpressions.share`, so shared parts stay shared.
- It compiles once into `Step`s, which are loops over thread-local 1024-row long/double registers with stack-based register reuse. Anything it does not cover is a leaf that its kernel evaluates once per batch.
- Its semantics are exact by fallback. A row that would fail or take an unusual path throws `Bail`, and the batch is then evaluated by the original kernels over the leaves' values. Errors and NULLs therefore come from one implementation.
- It holds the original tree as its only child. It prints as that tree, has its id, and ships to workers as that tree (`FragmentWriter`), and workers lower it again with their own toggles ("fragments are encoded before lowering").
- Its NULLs are the union of its leaves' NULLs. That holds only for strict operators, so the generalization needs a NULL mask per register.

## Design

Lane: Standard. The change replaces the evaluation path of every scalar expression and retires nine toggles.

### Execution model

- **Program.** Lowering compiles a scalar expression into a typed, single-assignment instruction list (a program) over registers. Each instruction is a `Step` class whose `run` is a tight loop over one chunk, as in `FusedArith`. The instructions dispatch through one virtual call per instruction per chunk. The inner loops are monomorphic.
- **Chunk size.** The chunk is 1024 rows. Eight 1024-row long registers take 64 KB and stay in L2. Phase 1 also measures 512 and 2048 on q4h and a4, and keeps 1024 unless another size wins by more than noise.
- **Register kinds.** There are five register kinds:
  - bool, as `Array[Boolean]`;
  - long, which holds INTEGER, BIGINT, DATE, and TIMESTAMP values, with INTEGER range checks as `FusedArith` has them;
  - double;
  - bytes, which holds strings and binary values (see the next item);
  - ref, which holds `String` or other objects, for operations defined only on Java objects.
- **Byte registers.** A byte register holds a base byte array and `start` and `len` int arrays into it, plus an all-ASCII flag, per chunk. The base is either an input vector's bytes (`StrVec.Bytes.data`) or the register's own arena, which is reused across chunks.
  - Loading a byte-held input, `substring`, `trim`, and `to_utf8` produce views on the source's base and copy no bytes.
  - `concat`, `int::string`, and digests to hex write into the arena.
  - A blend whose sources have different bases (a CASE or `COALESCE` over two byte registers) copies the rows into the arena, so that each register has one base per chunk.
  - This is DuckDB's `string_t` idea without the inline prefix, because the JVM has no arrays of 16-byte structs.
- **Register allocation.** Register allocation is linear scan over the single-assignment list. Each kind has its own pool, and a register is freed after its last use, extending `FusedArith`'s free stacks. Frames stay thread-local per program.
- **Leaves.** Any node that the compiler does not cover becomes a leaf, evaluated by its kernel and loaded into a register. This covers opaque `RowFn`s and UDFs, which stay opaque as `design/udf.md` requires. Coverage can grow node by node without ever being all-or-nothing.
  - An unguarded leaf is evaluated once per batch, over all rows.
  - A leaf under a guard (a CASE branch, the right side of `AND`/`OR`, a later `COALESCE` argument) is evaluated only on the batch's rows that reach it, as `Guarded` evaluates it today. A program with guarded leaves therefore runs in stages: the stage that computes a guard runs over every chunk, the guarded leaf is evaluated on its active rows, and the next stage continues.
  - An exception from a leaf goes to the same fallback as a bail, so the kernels decide the error.

### NULLs

- Every register has a NULL mask, or a static never-NULL mark. Strict instructions OR their inputs' masks, and skip the OR when no input has NULLs, as Velox does with default NULL propagation. `AND`, `OR`, `COALESCE`, `IS NULL`, and CASE implement three-valued logic explicitly.
- A value computed in a NULL row is never read, so loops compute every row densely and need no branches. Checks that can fail (division, cast range, overflow) skip NULL rows, as the kernels do today.
- A NULL row holds a zero-length view in a byte register, so `substring`, digests, and parsing never index outside the base and never parse leftover bytes.

### Errors and lazy branches

- **Bail to the kernels.** The program keeps `FusedArith`'s rule. An instruction bails on any row it would not compute as the kernel does, such as overflow, division by zero, a cast out of range, or a regex or decoding error. The batch is then evaluated by the original tree's kernels over the leaves' values. Error messages and error classes come from the kernels only.
- **Active rows.** CASE branches, the right side of `AND`/`OR`, and `COALESCE`'s later arguments run under a chunk-local selection of active rows. An instruction that can fail runs only on its active rows, so a row that the kernels would never evaluate (today's `Guarded`) cannot bail. A cheap instruction that cannot fail (arithmetic, comparison, a view) runs densely, and the program blends the results by mask, because dense loops are faster than gathers at most selectivities. Costly instructions (digests, string building, `int::string`) run on the active rows only, even when they cannot fail, so a branch that 1% of rows take costs 1% of the rows, as it does today.
- **Adaptive disable.** A program that bails on more than 1 batch in 16 switches itself to the kernel path for the rest of the query. The compiled node holds the counters as atomics. Lowering creates the node per query and operator, and the operator's parallel morsels share it. A fallback batch costs the leaves plus the kernels, the same as today, so the worst case stays close to today's cost.

### Strings and the String boundary

- Inside a program, strings are byte registers. Input columns that already hold bytes (`StrVec.bytesView`, from Parquet PLAIN pages or a byte producer) load as views with no copy. String-backed inputs are encoded once per batch, and only when a byte instruction reads them.
- Byte instructions:
  - equality, IN, and hashing over bytes, which is exact for UTF-8;
  - `substring` and `length`, which slice and count bytes when a chunk is all-ASCII and walk code points over the bytes otherwise;
  - `lower` and `upper`, which map ASCII bytes and decode the row otherwise;
  - `concat`, `int::string`, and `string::int`;
  - `LIKE` (from `LikeBytes`), `starts_with`, and the digests (`sha256`, `md5`, `sha1`, hex and binary forms);
  - `to_utf8`/`from_utf8`, which only relabel the type, and `from_big_endian_64`.
- Ordering comparisons (`<`, min/max) compare bytes only when both sides are all-ASCII. Otherwise they compare Strings, because unsigned UTF-8 byte order differs from `String.compareTo` (see `2026-12-20-byte-backed-computed-strings.md`).
- **Output.** A string result leaves the program as `StrVec.ofBytes`, compacted to contiguous offsets, with the ASCII flag set when every chunk was ASCII. Readers that need Strings decode once per vector, as today. `string_key_bytes`, `string_write_bytes`, and the ASCII readers already consume such vectors.
- **Known boundary costs.** q4h's final `out.max`/`out.min` reads Strings, which is one decode per row. Phase 3 adds ASCII byte comparison to min/max so that this cost does not mask the compiler's gain. s2 shows that a byte vector read by a String reader can cost more than a String vector, so every phase gate includes s2.

### CSE, projections, and filters

- **After CSE.** The compiler runs in `CommonSubexpressions.share`'s `finish` hook, as `FusedArith` does. Phase 1 compiles each expression of each layer separately.
- **Scope by phase.** The `finish` hook runs today only for filters and projections. Phase 1 covers these sites. Phase 2 adds aggregate keys, arguments, and FILTERs, and window arguments and keys. Phase 3 adds join and sort keys.
- **Existing kernel rewrites.** Lowering creates the special kernels (`SubstringKernel`, `Utf8Kernel`, `Utf8Digest`, CASE `lookup`, casts with `textBytes`) before the `finish` hook runs. With `compiled_exprs` on, lowering skips those rewrites for the expressions that the compiler covers, so the compiler sees the plain calls. With it off, lowering behaves as today. Each A/B in the retirement table therefore compares the compiler with the kernels on the same build.
- **Projection programs (phase 2).** Phase 2 compiles all expressions of one projection layer into one program with several outputs, so leaves load once. A CSE column that only the next layer's expressions read becomes a register (a program temporary), not a vector. This removes q4h's single-operator `x % c` columns. CSE columns that an aggregate, a join, or a later operator reads stay materialized. To do this, `share` passes the layer structure to the hook instead of one expression at a time.
- **Filters.** In phase 1, `Selection` keeps its conjunct ordering, short-circuiting, and dictionary leaves (`PerDictEntry`, `DictionaryPredicates`), and the compiler compiles each conjunct. In phase 2, a compiled predicate returns the batch's selected positions directly, without a boolean vector.
- **Deferred rows.** `DenseSelectedRows` evaluates only expressions that cannot fail on a dropped row. The compiler reports this property (no instruction can bail and every leaf is total), which replaces `total(f.tree)`. A program then loads gathered positions when its input is deferred.
- **Dictionaries.** Dictionary handling stays outside the compiler. A program over a dictionary-coded string runs once over the entries (`PerDictEntry`), not once per row.

### Decimals

- Decision: cover decimals, but in phase 3, not phase 1. TPC-H q1 is the worst relational ratio (2.55×), and its arithmetic is decimal, but q4h and a4 do not need decimals, and the phase 1 gate should measure the core alone.
- Decimal vectors whose unscaled values fit in a Long are already Long-backed. A decimal register is therefore a long register with a static precision and scale. Add, subtract, and multiply use the exact long operations and rescale by constant powers of ten. Overflow of a Long, or a division, bails to the kernels, which compute with `BigDecimal` as today.
- An input that is not Long-backed (precision above 18, or a value that did not fit) is a leaf and makes its subtree bail, as `FusedDecimalMul` falls back today.
- This generalizes `FusedDecimalMul`, which fuses only `x * (c ± y)`. q1 also computes `sum(... * (1 - l_discount) * (1 + l_tax))` and the averages, so a whole-tree program can cover more of it.
- Before building it, a JFR profile of q1 on the Wvlet engine must show that expression evaluation, not the aggregation, is the larger share of its gap. Otherwise decimals stay out, and q1 goes to the aggregation work.

### Workers, the optimizer toggle, and AOT

- **Workers.** The compiled node keeps `FusedArith`'s identity contract. It prints as its tree, has the tree's `ExprId`, ships as the tree, and is lowered again on each worker with that worker's toggles. The wire format does not change, and the program is a lazy per-process cache. `Selection.isSafe`, `Selection.cost`, `ColumnPruner`, and `DenseSelectedRows` treat the node as its tree, as they treat `FusedArith` today.
- **Toggle.** One `Optimization`, `compiled_exprs`, goes at the end of the physical expressions group. With it on, the compiler takes the trees that `fused_arith` would take, and `fused_arith` applies only with the compiler off. Turning `compiled_exprs` off restores today's kernels, special kernels included. This on/off pair is the A/B for every retirement below. Coverage grows inside the one toggle, and each phase PR states what is covered.
- **Repo gates per PR.** The toggle's position in `OptimizerOptionsTest`'s name list. A `noPlanChange` entry with its reason in `EngineOptimizerToggleTest`, because the plan text does not change. A `WVLET_ENGINE_VERIFY=all` run. A revision of `design/engine.md`'s "Physical: expressions" bullets in the same PR (the `fused_arith`, `case_lookup`, and `vector_utf8` text, and later the deleted kernels).
- **AOT.** The compiler adds a fixed set of `Step` classes. One training query per instruction family trains them all, so new shapes no longer need new training lines.

### Retiring the special kernels

Each kernel is deleted in its own PR after `compiled_exprs` covers its shapes and an A/B of `compiled_exprs` on (kernel unused) against off (kernel used) shows parity or better on its benchmark. After a kernel is deleted, the fallback path uses the generic kernel. That is correct and only slower, and the fallback runs only on batches that bail.

| Kernel (toggle) | Replaced by | Benchmark for the A/B |
| --- | --- | --- |
| `FusedArith` (`fused_arith`) | long and double arithmetic and cast instructions | a4, q4h |
| `CaseWhen.Lookup` (`case_lookup`) | a switch instruction: a 256-entry table for single-byte ASCII keys, otherwise a hash of bytes or longs | q4h, hex CASE micro-query |
| `SubstringKernel` (`vector_substring`, `substring_bytes`) | a substring view over a byte register | q4h, s5 |
| `Utf8Kernel` and `Utf8Digest` (`vector_utf8`) | `to_utf8` as a relabel; a digest over a byte register | s2, s5, b4 |
| `IntegerTextBytes` (`integer_text_bytes`) | an `int::string` instruction that writes into the arena | s2, Ls5, q4h |
| `AsciiByteReaders` (`ascii_byte_readers`) | `length`, digest, and IN instructions over bytes | b1, b4 |
| `AsciiBytesKernel` (`concat_bytes`, `case_map_bytes`) | concat and ASCII case-map instructions | q4h |
| `FusedDecimalMul` (`fused_decimal_arith`), conditional on phase 3 | scaled-long decimal instructions | TPC-H q1, q3, q5, q10 |

These parts stay:

- `FusedDecimalMul` (`fused_decimal_arith`), until phase 3's decimal registers measure at least as fast on TPC-H q1 (see Decimals).
- `LikeBytes`, which becomes the `LIKE` instruction's body.
- `PerDictEntry` and `DictionaryPredicates`.
- `StrVec.Bytes`, and the `string_key_bytes` (group and join keys) and `string_write_bytes` (Parquet and Iceberg writers) readers. These consume byte vectors and sit outside expressions, so the compiler's byte output feeds them rather than replacing them.
- `DeferredNullChecks` and `RegexFolding`.

### Tests

- **Differential tests against the kernels.** `FusedArithTest`'s random-tree generator grows to cover every compiled instruction. Its inputs include edge values (NULLs, `Long.MinValue`, zero divisors, empty strings, non-ASCII text, surrogate pairs, values out of the cast range), batch sizes 0, 1, 1023, 1024, 1025, and 3000, and inputs held as Strings, as bytes, and as dictionary codes. Each tree runs compiled and through its kernels. The tests compare values, NULLs, and error classes and messages, and check that no row outside a branch's active rows raises an error.
- **DuckDB as an oracle.** The same generated trees, rendered as SQL, run on DuckDB where the semantics agree. Disagreements follow `design/sql-semantics.md` and the known-differences list.
- **Corpora.** The `spec/` corpora and the sqllogictest corpora run with `compiled_exprs` off as a toggle-off suite.
- **Platforms.** The tests are shared code that also run on Scala.js and Native. On Scala.js the tests check correctness only, because `Long` is emulated there.
- **Coverage counter.** A debug counter reports the share of expression nodes that are compiled and the share that are leaves. The per-row benchmarks report it, so a slow query can be explained by low coverage.

### Phases (one PR each, behind `compiled_exprs`)

1. **Core**, in two PRs, with the gate after the second.
   - 1a: per-register NULLs; bool, long, and double registers; `FusedArith`'s arithmetic and casts; comparisons, `AND`/`OR`/`NOT`, `IS NULL`, `COALESCE`, and CASE with the switch instruction; active rows, staged guarded leaves, bail-to-kernel, and adaptive disable; and the differential test generator.
   - 1b: byte registers, string casts, and the byte instructions that q4h, s2, s5, and b4 need (`substring`, `concat`, `int::string`, the digests, `to_utf8`, `from_big_endian_64`). After 1b, the compiler covers q4h end to end.
2. **Projection programs.** Several outputs per program, CSE temporaries in registers, and predicates that return selected positions.
3. **Coverage and boundaries.** The remaining string functions (`lower`/`upper`, `trim`, `length`, `starts_with`, `LIKE`, `replace`), date/time extraction, ASCII byte comparison in min/max, and Long-backed decimals (see Decimals).
4. **Retirement.** One PR per kernel in the table above. The `compiled_exprs` toggle stays as the kill switch until all of them are deleted.

### Success criteria and the phase 1 gate

All measurements run on spark against DuckDB. They use jlink+AOT packages, `JAVA_HOME=/nonexistent`, a private `user.home`, `/usr/bin/time`, five interleaved runs per arm under `flock ~/wvlet-bench.lock`, and report medians. Each report states the host and conditions.

Every query below is measured in wall time and CPU-s, at 4M and 40M rows.

- **Final targets (after phase 3):**
  - q4h within 1.3× DuckDB.
  - a4 within 1.2×.
  - s5, b4, and Ls5 within 1.05×, so they stay at parity.
  - s2 within 1.05×, which removes its extra ~1.3 CPU-s.
  - No TPC-H or TPC-DS SF10 total or geomean that is more than noise (2%) slower than the baseline above (TPC-H 1.03× / 1.07×, TPC-DS 0.85× / 0.87×).
  - With decimals covered, TPC-H q1 within 1.5× DuckDB (from 2.55×), if the q1 profile justifies the decimal work.
- **Go gate for phase 1** (after 1b, to turn `compiled_exprs` on by default). The gate measures what per-expression compilation alone can remove, and leaves the CSE columns to phase 2:
  - q4h at least 20% less CPU-s than main and within 1.6× DuckDB at 4M (from 1.96×). At 40M, at least 10% less CPU-s than main. Wall time must not be slower than main.
  - a4 no slower than with `fused_arith`.
  - s2, s5, b4, and Ls5 no more than 3% slower than main.
  - TPC-H and TPC-DS SF10 totals and geomeans within noise.
- **Phase 2 gate.** q4h within 1.5× DuckDB at 4M and within 1.3× at 40M.
- **No-go.** If phase 1 misses its gate after one tuning round, it merges with the toggle off, or closes if it slows the toggle-off path.

### When to stop

- Phase 1 misses its gate after one tuning round, and a JFR profile shows the time goes to the instruction loops themselves, not to leaves or the String boundary. In that case, chunked interpretation on the JVM is the wrong tool, and the next question is a codegen tier (below).
- A JFR profile shows the remaining gap goes to work outside expressions, such as Parquet decoding, aggregation on Strings, or the scan. The effort then moves there, and the compiler stops at the shapes it already covers.
- By the end of phase 3, the compiler still cannot delete at least six of the nine toggles in the retirement table, so there is no net reduction in code or in kernel interactions.

### Risks

- **Two implementations.** Each instruction duplicates a kernel's semantics until the kernel is deleted, and the generic kernels stay as the fallback after that. The differential tests are the gate. Each new instruction lands together with its generator cases.
- **Bail storms.** Data that often divides by zero or overflows evaluates twice. Adaptive disable bounds this cost.
- **Arena growth.** A row of several megabytes grows a register's arena. Rows above a size cap (1 MB) bail to the kernels.
- **The String boundary.** It can move cost instead of removing it (the s2 lesson). Every gate therefore measures s2.
- **Batch size.** Short batches, such as those after selective filters, pay the per-instruction dispatch with fewer rows. The phase 1 gate's TPC runs cover this case.

### Optional JVM codegen tier

- Generating JVM classes per program, as Spark's whole-stage codegen and Janino do, would fuse instructions into one loop with values in local variables, and would remove the register stores and loads.
- It would run on the JVM only. The program interpreter would stay the only path on Scala.js and Native, so there would be two implementations to test differentially. The generated classes would also miss the AOT cache, which would bring back the slow warm-up that #3422 removed.
- Photon chose vectorized interpretation over codegen. Velox started with codegen and later removed it.
- Recommendation: do not build it now. Revisit only if phase 3 ends with a4 still above 1.2× and a profile attributes the gap to register traffic.

## Alternatives and Why Not?

- **Keep adding per-pattern kernels.** Gains are diminishing (see Background), the pairs between kernels grow quadratically, and each kernel adds a toggle and AOT training.
- **DuckDB's model.** DuckDB's `ExpressionExecutor` interprets the expression tree over 2048-row chunks with selection vectors. Each node writes into an intermediate vector held in its `ExpressionState`, which is allocated once and reused for every chunk, and strings are 16-byte `string_t` values with 12 bytes inline. This is close to chunk registers already. The differences from our engine today are DuckDB's per-chunk reuse against our full-batch allocation per operator, its fixed buffers against our GC pressure, and its UTF-8 strings against our Strings. The design adopts all three: reused chunk registers, selection of active rows, and UTF-8 byte registers.
- **DataFusion's model.** DataFusion's `PhysicalExpr::evaluate` maps Arrow arrays to Arrow arrays (or scalars) through arrow-rs kernels, with `StringViewArray` for inline short strings. It is the same per-operator materialization, and arrow-java's off-heap buffers do not fit Scala.js or Native.
- **Velox's model.** Velox's `ExprSet` adds CSE, dictionary peeling, constant folding, default NULL propagation, and `SelectivityVector`s over flat, dictionary, and constant encodings, with `StringView` strings. It is the closest prior art. We adopt its NULL and selectivity rules and its peeling (as `PerDictEntry`), but evaluate into chunked registers instead of a vector per node, because per-node vectors are what JVM allocation makes expensive.
- **Photon's model.** Photon uses vectorized interpreted C++ with position lists, plus per-batch specialization (no NULLs, all ASCII). We adopt the per-chunk ASCII and no-NULL specialization.
- **Per-row closures or a row interpreter.** These cost a virtual call per operator per row. #3432 (closed) found that per-operator kernel tweaks gave nothing, and `FusedArith`'s chunked loops removed the per-operator vectors instead.
- **JVM codegen as the only path.** This does not run on Scala.js or Native (see the codegen section above).

## Open questions

- Should phase 1 include phase 2's CSE temporaries? Recommendation: no. Keeping them apart keeps the PRs small, and the phase 1 gate is set on what per-expression compilation alone can remove. Phase 2 carries the 1.5× / 1.3× bar.
- Should the final q4h bar be 1.3× DuckDB in wall time and CPU-s, or CPU parity at 40M? Recommendation: 1.3×. Without inline strings and C++ loops, parity is not a realistic bar for a JVM interpreter, and the stop rules decide whether a codegen tier is worth pursuing for the rest.
- Should `compiled_exprs` be on by default after phase 1? Recommendation: on, if the phase 1 gate passes. Otherwise it merges with the toggle off.
