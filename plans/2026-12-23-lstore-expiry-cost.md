# L-Store: an expiry pass that costs what expires

## Goals

- A pass sends requests and holds memory in proportion to what expires, not to the size of the database.
- The files a pass deletes stay exactly those it deletes today.

## Background

- A partition set is a Parquet file that lists up to thousands of data files. Only the set has the files' paths; the catalog in memory has their ids, removals, and the ranges of ids each set holds.
- A pass lists every set of every live table to learn which paths are still named, then deletes the rest. The first PR reads each set once and in parallel; it still reads all of them.
- One path can have two file ids. `restore table` to a version with other files retires all files and adds the old ones again with their paths. No other writer adds a path the log names already.
- The orphan step at the end of a pass lists all of `data/` and compares it with every path the catalog names. That is a third full sweep, for files that failed writes left behind.
- After a pass, the files it deleted stay in the root's history sets until the log is truncated past them (3 days at the earliest).

## Design

Lane: Standard. It decides what is deleted, so it needs approval.

**Expiry reads only sets that can hold an expired file**

- The catalog tells which sets those are without reading them: a file is expired when no version at or above its table's floor, no snapshot, and no clone or branch reads its id. Set ranges, removals, and the file index give this per set.
- A set is skipped when every file in it is still read by id. Its files are kept, so it adds nothing to delete.
- What could go wrong is a path of an expired id that a skipped set names under another id. Only a restore makes one. So the pass also reads the sets that a `RetireAll` transaction added, in the tables of the same clone family as an expired file.
- The spec gets the rule this relies on: only a restore may add a path that the log names already.
- Exports pin files by path. They are read as today, when there is something to delete.
- The rule for what may be deleted doesn't change. The Lean model gets a theorem that skipping by this rule gives the same deletions, before the code.
- The history test of the first PR compares the result with today's algorithm.

**The orphan step checks only new files**

- A pass records when it last finished an orphan check. The next one checks only files written after that, minus a margin for clock differences.
- It checks everything again when a branch or an export was dropped, and at least every 30 days.
- Before it deletes a file it reads every set that isn't ruled out, so a wrong record can only delay a deletion.

**The truncation check reads each set once**

- Before a pass deletes old log batches, it reads every partition set of the root to check that the root is intact ([lstore-format.md](../design/lstore-format.md), log truncation). The first PR let it reuse the sets expiry had just read. When expiry skips sets, truncation reads them itself.
- A set never changes after it is written, and its checksum is in the root. A set checked by an earlier pass only has to exist still, which the listing of `partition_sets/` shows with its size.
- The same small record (`retention/checked.json`) names the sets already checked. A pass reads only the others, and compares the rest with the listing. A full check runs every 30 days.
- The record also names the files that only an export holds. Once a root leaves such a file out, few other places name it, so a pass knows to look for it when the export lets go.

## Alternatives and Why Not?

- Keep the orphan step as it is: no new record, but each pass still lists and reads the whole database.
- Run the orphan step only in `remove_orphans`: simplest, but files of failed writes stay until someone calls it.
- Skip sets by comparing floors with the previous pass alone: an interrupted pass would leave its files behind.
