# Build the text index of the files that OLTP mirror cuts write

## Goals

- When a mirrored OLTP table in L-Store has a text index, searches keep using it as the mirror moves on. Today the files of a cut have no segment until the mirror's next compaction or `call build_text_index(...)`, so searches scan them: right rows, but slower.

## Background

- SQL writes build segments in the maintenance after their commit. The mirror commits its cuts directly through `LogWarehouse`, so it never gets there. Its compactions build the segments of the files they merge, but a mirror may never compact (`noCompactAt()`).
- A segment is only an access path. The log never names it, so building one is outside the mirror protocol and its Lean model.
- The mirror already has a thread for compactions, with its own warehouse, at most one run at a time and one waiting.
- Found while reproducing: `create_text_index` on a table that is already mirrored is refused, because only the subscriber may change a mirrored table's properties (`oltp_mirror`). An index has to be declared before the first cut, on a table that exists by then. The rule is part of the stored format, so it stays as it is here.

## Design

Lane: Express, a fix with a clear diagnosis, whose direction and merge were authorized on 2026-12-24. No stored-format change.

- After a cut lands, the mirror's background thread compacts what is due, then builds the segments that the mirrored tables still lack. The cut and the next one never wait for a build.
- One queue for both: cuts that land during a run share the one run that follows it. Compaction goes first, so that no segment is built for files it is about to merge.
- A stop between a cut and its build loses nothing: the first `cut()` of the next subscriber builds what is missing, even with nothing new to commit. A catch-up that fails partway still builds for the commits that landed.
- The lookup of missing segments goes from the newest file back and stops at files that have one. So builds now go from the oldest missing file on, and past a file that fails, for SQL writes too. An interrupted build then leaves no gap that a later one can't see.
- A mirror without a text index and with `noCompactAt()` schedules nothing and starts no thread. The check reads the tables' properties in memory.
- With `withBackgroundCompaction(false)`, the build runs in line after the cut, as compactions do.
- The toggle `log_text_index_build`, the warning on a failed build, `awaitCompaction()`, and `close()` work as they do for compactions.
- `design/oltp.md`, `design/full-text-search.md`, and the L-Store page of the website say when a mirror's files get their segments, and that the index has to be declared before the first cut.
- Tests cover both kinds of cuts, a first copy, a catch-up in several commits, a re-seed, cuts during a build, the toggle, a failed build, and searches against the scan while all of it overlaps.

## Alternatives and Why Not?

- **Build in the cut.** The first copy of a large table would hold the mirror back for the time of the build.
- **A second thread for builds.** Builds and compactions would race for the same files, and segments of files about to be merged would be wasted.
- **Run the whole maintenance after a write.** It also rewrites small files, refreshes exports, and expires versions, which the mirror's owner decides.
