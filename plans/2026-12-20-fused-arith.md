# Fused numeric expression trees (`fused_arith`)

## Goals
- Evaluate a tree of INTEGER/BIGINT/DOUBLE arithmetic and casts in one pass per batch, without a vector per operator, for the per-row hex-digit benchmark (q4h) and its arithmetic-only variant (a4).
- Keep results and errors identical to the per-operator kernels.

## Background
- #3432 (closed) found per-operator kernel tweaks give nothing: a4 runs ~400 vector ops per row at ~7 ns per value; each operator allocates and fills a vector plus a null mask.
- `/` of integers is DOUBLE, so today q4h's `xor4_b` is a DOUBLE tree ending in `::int`. The coming `def` return-type cast makes most of it INTEGER with a `/` and a double→int cast inside. Both shapes must fuse.
- Common subexpression elimination splits the tree into projection layers; fusion must run after it so shared parts stay shared.

## Design
- Lane: Express (engine-internal, behind a toggle, no plan or result change).
- Lowering wraps each maximal tree of `+ - * / // %`, negation and numeric casts over INTEGER/BIGINT/DOUBLE in a `FusedArith` node, after CSE, in projections and filters (CSE layers included). Other expressions are leaves evaluated as before.
- `FusedArith` keeps the original tree as its only child: it prints, has the id of, and ships to workers as that tree.
- Evaluation: the tree compiles once into a short instruction list over chunk-sized long/double registers (1024 rows); each instruction is a tight loop, and the null mask is the union of the leaves' masks, computed once.
- Exact semantics by fallback: any row that would fail or take an unusual path (overflow, division by zero, integer `/` by zero giving NULL, a cast out of range or NaN) aborts the fused pass, and the batch is evaluated by the original kernels over the already-evaluated leaves, so errors and NULLs come from the same code as today.
- Only trees with at least 2 operators fuse; the threshold rises if shallow trees measure slower.
- Toggle `fused_arith`, disable with `-Dwvlet.engine.optimizer.disabled=fused_arith`.

## Alternatives and Why Not?
- Per-row closures or a stack interpreter: a virtual call or switch per operator per row; chunked register loops keep the JIT's tight loops.
- Fusing before CSE: would hide repeated subtrees from CSE and change plans.
- Comparisons: left out; their boolean result ends a tree and saves at most one vector.
