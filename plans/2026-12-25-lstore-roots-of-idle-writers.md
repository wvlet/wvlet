# L-Store: an idle or suspended writer writes no root that names removed files

## Goals

- A process that was idle or suspended for days never writes a root that names a file garbage collection removed.

## Background

- A new root names files of the root its writer adopted by path, without reading them. Another process's later root may have replaced that one, and its files go after the grace period (3 days).
- The engine looks for later roots every 10 minutes, so an idle writer needs that turned off, or a program that uses `LogCatalog` directly. A writer suspended inside a compaction, such as on a laptop that sleeps, needs neither.

## Design

- Lane: Express. A bug fix with no change in the stored format.
- When the adopted root's batch is 1.5 days old or older, the writer first adopts the latest root, then looks up every file its new root names, and writes no root when it can't adopt or a file is gone.
- A compaction that took 1.5 days or longer writes no root, whether its files are still there or not, since a garbage collection pass may be about to delete them. If that shows only after the put, the root is deleted.
- Compactions within 1.5 days of the last root send no more requests than before, and none lists a folder.

## Alternatives and Why Not?

- Write the missing files again: their rows may not be in memory, since chunks and statistics are read on demand.
- List `segments/` and `partition_sets/`: L-Store avoids listings after commits, and looking up the few files a root names is enough.
