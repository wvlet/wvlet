# Build the text index of the files that rewrite_files merges

## Goals

- After `call rewrite_files(...)` or `wvlet catalog rewrite-files`, searches keep using the text index. Today the merged files have no segment until the next write or `call build_text_index(...)`, so searches scan them: right rows, but slower.

## Background

- Automatic rewrites are fine: the maintenance after a write builds segments right after it merges files.
- A segment is only an access path, built after the commit. A failed build must not fail a committed rewrite, and `log_text_index_build` turns these builds off.
- The OLTP mirror compacts its tables with the same method, so it has the same gap when a mirrored table declares an index. Its cuts never build segments either, which stays as it is here.
- `alter table` that rewrites files is fine: it ends in the same maintenance as a write, after the commit of a block or build too.

## Design

Lane: Express, a fix with a clear diagnosis, approved by the user on 2026-12-24. No stored-format change.

- `LogWarehouse.rewriteFiles` builds the missing segments itself once its commit lands, so the call, the CLI command, the all-tables form, and the compactions of the OLTP mirror get it from one place.
- The toggle is that of the session's engine for the call, and the system property for the CLI and the mirror. The toggle check and the warning on failure are shared with the maintenance after a write.
- The automatic rewrite after a write keeps leaving the build to the maintenance step, so that nothing is looked up twice.
- When a table has nothing to merge, nothing is built: `build_text_index` stays the way to fill older gaps.
- Tests cover the call and the command, one table and all, the toggle, a failed build, and a rewrite that makes more files than one lookup batch.

## Alternatives and Why Not?

- **Build in each caller.** Three places to keep right, and the next caller would forget it.
- **Run the whole maintenance after the call.** It would also refresh exports, compact the catalog, and expire versions, which the call doesn't promise.
