# Keep the Scala Native CI job within the runner's memory

## Goals

- Stop the required Scala Native job from hanging, losing its runner, and blocking merges without logs.
- Change CI only: no effect on local builds or shipped binaries, and no meaningful cost in job time.

## Background

- The job runs `./sbt projectNative/test` on a 4-core, 16 GB `ubuntu-latest` runner. It normally takes 7-10 min. It died on #2539 (twice) and on #2616 (once lost, once cancelled after about 35 min), with no logs.
- Two things use the memory:
  - sbt's JVM stays at about 5 GB (its default 4 GB heap plus native memory).
  - Scala Native test programs. Each program's Immix heap may grow to the machine's memory, and finished programs stay alive: `wvlet-runner-test` still held 1.65 GB (run 46198647194) to 2.2 GB while idle.
- Measured on `ubuntu-latest`, sampling `free` every 5 s (Actions runs 46200500758 and 46201471116, 14 jobs in total):

| Variant | Runs | Peak used (of 15983 MB) | Lowest available | Peak swap | sbt time | Outcome |
| --- | --- | --- | --- | --- | --- | --- |
| Today | 3 | 15262, 15487, unknown | 720, 495 MB | 928, 1496 MB | 401, 495 s | 2 pass, **1 hung** |
| `GC_MAXIMUM_HEAP_SIZE=2g` | 4 | 12936-13973 | 2008-3045 MB | 0 | 339-572 s | all pass |
| `GC_MAXIMUM_HEAP_SIZE=1536m` | 2 | 11983, 12189 | 3717, 3793 MB | 0 | 309, 327 s | all pass |
| `GC_MAXIMUM_HEAP_SIZE=1g` | 1 | 10679 | 5303 MB | 0 | 317 s | 1 engine test out of heap |
| 1g cap + sbt `-Xmx3g` | 1 | 9699 | 6282 MB | 0 | 368 s | same test out of heap |
| sbt `-Xmx3g` | 1 | 15019 | 963 MB | 454 MB | 554 s | pass |
| `Tags.limit(Tags.Test, 1)` | 1 | 15503 | 479 MB | 604 MB | 404 s | pass |
| Link in one sbt, test in a second with `-Xmx1536m` | 1 | not comparable | - | - | 428 + 138 s | second sbt out of heap; most tests did not run |

- The hang happened in an unchanged run (`baseline-a`). The test step did not end at its 25 min `timeout`, the 30 min job timeout ended it at 35 min, and the logs and artifact were gone, as on #2616.
- What the numbers support: an uncapped run hung 1 time in 5 here, a capped run 0 times in 8. Memory is the likely cause, and the counts are too small to prove it.
- Job time varies too much between runners to claim a speedup (2g: 339-572 s; uncapped: 401-554 s).

## Design

Lane: Standard — it changes a required check, the approach is a choice between several, and no design was approved beforehand. It touches no always-gate area.

- Set `GC_MAXIMUM_HEAP_SIZE: 2g` in the environment of the job's test step. Scala Native's Immix GC reads it in every test program; nothing else in the job does.
- 2g over 1536m: both avoid swap, and 2g leaves tests more room. At 1g, `RowKeyFilterTest` runs out of heap, and an out-of-heap test blocks merges. The cost is 1-2 GB less free memory (2-3 GB available instead of 3.7 GB). This is the one decision to settle.
- A test that outgrows the cap fails by name with "Scala Native heap space", with logs. Raising the cap is a one-line change.
- Add `timeout-minutes: 20` to the job. It bounds a hang to about 25 min (a 5 min grace applies) instead of 50. It will **not** produce logs when the runner itself is stuck.
- Document the cap, the numbers, and the symptom in `design/testing.md` (CI runner budget), and revise the "no heap cap" line in `design/platforms.md`, which names the test binaries.
- The probe runs above are the before/after measurement. Confirm the PR's own Scala Native job passes, and watch the job on main afterwards for recurrence.

## Alternatives and Why Not?

- **Limit test concurrency.** Peak did not fall (15503 MB): the programs stay alive after their tests finish.
- **sbt `-Xmx3g`.** Saves about 1 GB, but the peak stayed at 15 GB and the one run was slower (554 s).
- **Split link and test into two sbt runs.** Linking alone took 428 s before a second sbt start. A second heap above 1536m was not tried.
- **Split the job.** Costs another runner from a budget of 20 (`design/testing.md`).
- **Find why `wvlet-lang-test` reaches 4.4 GB.** Not needed: it passes under a 1g cap, so most of that is uncollected garbage.
