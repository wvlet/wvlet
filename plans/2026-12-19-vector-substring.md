# Vector substring kernel

## Goals

- Cut the per-row cost of `substring(s, start, len)` with constant arguments: a synthetic per-row benchmark (16 × `(h::string).substring(i, 1)` over a hex sha256 digest, 4M rows) spent about 10% of CPU in `String.<init>`, `StringLatin1.newString`, and `regionEnd`, plus GC.
- Keep the exact results and errors of `ScalarFunctions.utf8Substring`.

## Background

- `substring` is a boxed `RowFn` that counts code points for every row and builds a new String for every result, even one char.
- `cse_function_ids` (#3410) gives every call of the same `FnRef` the first call's closure, so a function that holds per-call state must opt out.

## Design

- Lane: Express. An internal engine optimization behind a toggle, no user-visible behaviour change; merge authorized in the launch prompt.
- A new `vector_substring` optimization marks `substring(s, k, n)` with constant `k` and `n >= 0` over a string: its `RowFn` gets a `SubstringKernel(k, n)` function, and `RowFn.eval` hands the whole string vector to it.
- With `k >= 1`, a string without surrogate chars up to the region's end is cut by char index; one-char results below U+0100 come from a 256-entry table. Other rows, and `k <= 0`, call `utf8Substring`.
- Negative constant lengths and non-constant arguments keep the row function, so errors stay as they are.
- `RowFn.withFunctionOf` keeps a kernel: it holds the call's constants, and equal kernels are already `==` for CSE.
- Tests: equivalence with `utf8Substring` over multi-byte, surrogate, and lone-surrogate strings for starts −20..20; the flag reaching the plan; CSE keeping each kernel; the toggle lists.

## Alternatives and Why Not?

- A new `VExpr` node: every expression walker (`VExprs.mapChildren`, samplers, CSE) would need a case; the RowFn keeps `SubstringInList` and CSE working unchanged.
- Always on in `utf8Substring`: engine changes must sit behind a toggle for A/B runs.
