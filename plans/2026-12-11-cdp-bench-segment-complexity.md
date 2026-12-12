# cdp-bench: segment rule complexity and the cost of insert statistics

## Goals

- Measure how segmentation and insert statistics scale as segment definitions grow, not only as their number grows. In production, each segment's statistics query is the segment's full query, so a rule set with wide And/Or groups and chains of references makes every statistics run heavier.
- Report the cost per segment for the baseline `B` (one compiled query per segment) next to the `L*` strategies (every rule interpreted in one set-at-a-time pass), split into compile and execute time, over a grid of segment count × rule complexity.
- Keep the current runs unchanged: the default complexity reproduces today's curated rules, so the CI dataset, its rules, and the expected files stay the same.

## Background

- `--audiences N` is the only segmentation knob. `CdpAudienceRules.curated` adds `N - 7` generated audiences in five shapes of at most two conditions: one event count; an attribute And an event count; an Or of two event counts; one attribute; a reference And a negated event count. References are one level deep: `validate` refuses a reference to an audience that has references itself.
- `B` evaluates segments with one generated Wvlet query each (`CdpSegmentQueries`), copying referenced audiences in, and counts them for insert statistics with the same queries (`CdpInsertStatistics.countQuery`), appended as one `concat` statement inside the journey block. Its statement text grows with the number of segments times their size, and each query scans the behavior tables again. An events condition with no source unions all four behavior tables and takes a `distinct` each time it appears.
- The `L*` strategies interpret `audience_rules` in `cdp_audiences_evaluate`: one pass per condition kind joins the profiles or events with the rule rows, then And/Or by counting conditions per group, at two fixed levels (audiences without references, then those with). `cdp_insert_statistics` counts the evaluated members in one group-by, so its cost doesn't depend on rule shape. Rule shape shows up in evaluation instead.
- Timing today: `metrics.tsv` has one row per step, so `B`'s statistics are inside the journey step's time; `flows.tsv` times flow stages, and `B`'s segment and count statements aren't flows. Compile and execute time aren't separated.

## Design

Lane: Standard. Three PRs, in order.

### PR 1: complexity knobs for curated rules

- Three run parameters, recorded in `run.tsv`, with `cdp-bench sweep` options:
  - `segment_conditions`: the most conditions in one And group (today 2);
  - `segment_groups`: the most Or groups in one audience (today 2);
  - `segment_any_source`: the share of events conditions with no event source, which union every behavior (today 0 for generated audiences).
- A `--segment-complexity` option names presets of the three, and explicit options override them:

  | Preset | Conditions per group | Groups | Any-source share |
  | --- | --- | --- | --- |
  | `simple` (default) | 2 | 2 | 0 |
  | `medium` | 4 | 3 | 0.25 |
  | `complex` | 8 | 4 | 0.5 |

- Curation keeps the share targets (about 0.1%–30%, log-spaced). Under a non-default preset, every generated audience draws its group and condition counts from its own seeded stream, up to the limits, and fills them greedily. Each And group adds the condition that brings the group's estimated share closest to a per-group target. Groups then combine by Or toward the audience's target, assuming independence as today. Broad conditions (shares near 0.9) and negated event counts keep wide groups from shrinking to empty. Sizes stay approximate; the actual sizes are already in `segment_statistics`.
- `simple` keeps the current five-shape cycle as it is, so the default rules don't change.
- Each run writes `segment_shapes.tsv`: per audience, its groups, conditions, references, any-source conditions, and the length of `B`'s query text.

### PR 2: reference depth

- `segment_ref_depth`, the longest chain of references (today 1; `medium` 2, `complex` 3). `validate` accepts chains without cycles up to the run's depth, and refuses deeper ones or cycles.
- `cdp_audiences_evaluate` replaces its two fixed levels with one level Flow repeated by `for … until`. It runs the same way the unification passes do, until a level adds no audience or the depth is reached. Each level evaluates the audiences whose references are all resolved. The oracle evaluates the same levels.
- `B`'s queries copy referenced audiences in, as today, so depth multiplies `B`'s query size. The `L*` strategies pay one extra level per step of depth. That asymmetry is what this PR measures.

### PR 3: per-segment cost and the scaling report

- `segment_cost.tsv` per epoch, strategy, and segment: query text length, plan node count, and compile time, from compiling `B`'s segment and count queries without running them. The compile runs outside the measured steps, so it adds nothing to the step times.
- `B`'s statistics get their own timed step, `statistics`, in a separate transaction after the journey block, the way production runs insert statistics as their own job. The `L*` strategies time `cdp_insert_statistics` the same way. The audit that a build writes each segment once moves with it.
- An opt-in `--segment-probe` runs each segment's count query alone on the committed version after the epoch and records its execute time. It is off by default because it about doubles `B`'s statistics work.
- `cdp-bench sweep` takes `--audiences` and `--segment-complexity` as lists, crossed with the strategies at one interval and scale. `cdp-bench report` writes `segment_scaling.tsv`: per strategy, audiences, and complexity, the segmentation and statistics time per epoch, total compile time, total query length, and the growth exponent of each against the segment count (the slope of log time over log count).
- First run: sf0.1 on a Spark, 7, 24, 100, and 300 audiences × `simple`, `medium`, `complex`, strategies `B` and `L1`, interval 24h. The README gets a section on reading the report.

## Gates

- `./sbt "bench/testOnly *CdpBenchTest *CdpGenTest"`. The default preset leaves the curated rules, the CI dataset's rules, and every expected file unchanged; a test pins the default rule set.
- New tests on the CI dataset, at `medium` in PR 1 and `complex` in PR 2: every strategy equals `L0` after every epoch, `L0` equals the oracle, and `CdpSegmentCheck` checks every generated audience on L-Store and DuckDB, not only the base ones.
- Curation is deterministic: the same candidates and parameters give the same rules.

## Alternatives and Why Not?

- **Only raise `--audiences`.** It is already a knob. Many small segments grow `B`'s cost linearly and never test wide groups, any-source unions, or deep references, which are what make one statistics query expensive.
- **Hand-write complex segments.** They would not follow the dataset's candidate counts, so sizes would be empty or near-universal at other scales and seeds.
- **Time each segment inside the journey block.** The block runs as one transaction statement, so per-statement times are not available. A separate statistics step matches production and keeps the step times comparable.
- **A strategy that shares conditions across `B`'s compiled queries** (each distinct condition's members computed once per epoch, segments combined by condition key). This sits between `B` and the `L*` interpreter. Decide after PR 3's numbers show how much repeated conditions cost.

## Assumptions

- The presets bracket production rule sets: `simple` is today's generated rules, `complex` is wider than most production segments, and `medium` sits between. Revisit them when production rule statistics are available; the report records each segment's actual shape, so runs stay comparable.
- Curated audiences still don't use computed-attribute conditions, at any preset. That needs the attribute functions over the snapshot when the driver curates, a separate change listed in `2026-12-04-cdp-bench.md`.

## Status

- PR 1 (complexity knobs) done: `CdpSegmentComplexity` presets and overrides, recorded in `run.tsv` and set by the sweep's `--segment-complexity`, `--segment-conditions`, `--segment-groups`, and `--segment-any-source`; any-source candidates in `cdp_audience_candidates`; `segment_shapes.tsv`; `CdpSegmentCheck` checks every audience. Tests pin the default rules (synthetic candidates and the CI dataset's) and run the CI dataset at `medium` through every strategy, `B`, the oracle, and DuckDB. Every fifth wide audience starts with a reference, one level deep until PR 2.
- PR 2 (reference depth) done: `segment_ref_depth` (`simple` 1, `medium` 2, `complex` 3, `--segment-ref-depth`); `validate` refuses cycles and chains beyond the run's depth; `cdp_audiences_evaluate` writes the condition matches and `cdp_audiences_level` runs per level in a `for … until` loop, recording each level in `audience_levels`. Curation references the deepest audience the limit allows, so chains reach it. Deviation: the oracle implements only the base audiences (the deepest chain there is one level), so deep generated chains are checked by `B`'s compiled queries, which inline references, against `L0`'s levels, and on DuckDB.
- PR 3 (per-segment cost and the scaling report) done: insert statistics as their own `statistics` step after the journey block (audit included); `segment_cost.tsv` from compiling `B`'s segment and count queries outside the measured steps; `--segment-probe`; sweep lists for `--audiences` and `--segment-complexity`; `segment_cells.tsv` and `segment_scaling.tsv` from the sweep and `cdp-bench report`. The sweep's `audiences` application now counts the audience flows (it matched none before). The first measurement run (sf0.1, 7/24/100/300 × 3 presets, `B` and `L1`) is deferred: cdp-bench is still in the scenario phase, so measurement on the shared Sparks waits until the scenarios are settled. Small local sweeps (the CI dataset, a few audiences) exercise the report meanwhile.
