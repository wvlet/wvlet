# cdp-bench: agent-style segment workloads (rule churn and exploration probes)

## Goals

- Model segment rule sets that churn, as they will when AI agents define segments from data characteristics and campaign goals: segments are added, edited, and retired often, and many live for hours, not months.
- Measure where short-lived segments make the `L*` strategies' setup lose to `B`'s per-run rebuild: an `L*` strategy pays a backfill for every new or edited segment, while `B` pays the full query of every segment in every run and nothing extra for a change.
- Measure the exploratory query load that comes before a segment is defined (candidate sizes, overlaps with live segments, what-if counts of drafts), against the live database or an L-Store branch, timed apart from prep.
- Keep every run without churn unchanged: the default stream is empty, so the tiny and CI runs, their rules, and their expected files stay the same.

## Background

- The rule set is fixed per run: `CdpRun.audienceRules`, or the base audiences plus `audiences - 10` curated ones (`CdpAudienceRules.curated`, shaped by the segment-complexity presets of `2026-12-11-cdp-bench-segment-complexity.md`). The only change is `CdpBenchArm.changeRules`, which one insert-statistics test calls once: it saves the new rules and runs the segment job for each changed audience for the last build's run (`B` appends a count, `L*` replace the row).
- `L0` evaluates every profile against every rule, so a rule change takes effect at its next prep, and its diff with the prior members records entries and exits for the changed audience.
- `L1` evaluates only `audience_scope`, the profiles whose data changed in the epoch (`cdp_audience_scope_incremental`), and keeps every other member as it was. The scope is per profile and doesn't depend on the rules. So after a rule change, `L1` keeps a changed audience's old members outside the scope, and a new audience gets members only as profiles enter the scope. No test catches this today: the one rule-change test runs `B` and `L0` only.
- `B` rebuilds every segment from the current rules in every run (`CdpSegmentQueries`), so it handles any rule change in its next run at no extra cost.
- The oracle implements only the base audiences. Generated audiences are checked by `B`'s compiled queries against `L0`, on L-Store and on DuckDB (`CdpSegmentCheck`).
- The reference-data plan (`2026-12-12-cdp-bench-reference-data.md`) adds the `product`, `order_lines`, and `campaign` kinds for the base audiences; curated audiences still draw only attribute and event candidates.
- The existing `--segment-probe` option times each segment's count query alone after an epoch. It is unrelated to the exploration probes here, which are new queries an agent asks before it defines a segment.

## Design

Lane: Standard (new benchmark semantics and an `L1` change). Three PRs after this note, in order. Each keeps every `L*` strategy equal to `L0` after every epoch, and `L0` equal to the oracle on the base audiences.

### The rule-change stream

A run input that the driver generates at init and saves as `rule_stream.tsv` in the run folder: one row per change, `(time_sec, audience, change, rules)`, where `change` is `add`, `edit`, or `retire`, and `rules` is the audience's new rule rows (empty for `retire`). `--rule-stream <file>` replays a saved stream instead of generating one.

- Times are times on the run's clock, not epoch numbers, so the interval sweep replays the same changes at every interval. Rows at or before the first epoch's cutoff (which depends on the interval) fold into the run's initial rules at init: they run no rule-change job and record no change, so a stream replays at any interval.
- The stream is seeded by the run's seed and its own stream name, and generated from the snapshot's candidate counts, the same input as curation. It doesn't read any arm's state, so every strategy applies the same stream. Agents are modelled open-loop: probe answers don't feed back into the stream (see Assumptions).
- Generated audiences are named `a0001`, `a0002`, …, never reused. A re-added segment is a new name. The base audiences and the curated `g…` audiences of the run's rule set are never edited or retired: the journeys and the oracle depend on the base ones, and the curated ones are the run's steady load.
- Adds: a Poisson process at `rule_adds_per_day`. Each new audience is curated like a `g…` audience, at the run's segment-complexity preset: a share target drawn log-uniform over about 0.1%–30%, then groups and conditions filled greedily toward it from the attribute and event candidates. Under a preset with references, a new audience may reference live audiences, within `segment_ref_depth` and without cycles.
- Lifetimes: drawn per audience from a mixture, a short share `rule_short_share` log-normal around `rule_short_median` (hours), the rest log-normal around `rule_long_median` (days). A lifetime past the horizon means the audience is never retired.
- Edits: a Poisson process per live audience at `rule_edits_per_day`. An edit redraws the share target near the current one (times a factor log-uniform in [0.5, 2], an agent tuning the size) and changes one thing toward it: a `min_count`, a window, an attribute value, or one condition added or removed. Group and condition limits of the preset still hold.
- Retirement: at the end of an audience's lifetime. An audience that a live audience references is retired only after its last referrer, so a stream never breaks a reference. Edits that add a reference keep the same rule.
- Every row of the stream passes `CdpAudienceRules.validate` against the rules live at its time.
- A `--rule-churn` preset names the parameters, and explicit options override them:

  | Preset | Adds per day | Short share | Short median | Long median | Edits per live audience per day | Most live generated audiences |
  | --- | --- | --- | --- | --- | --- | --- |
  | `none` (default) | 0 | – | – | – | 0 | 0 |
  | `steady` | 2 | 0.2 | 12h | 30d | 0.1 | 100 |
  | `agent` | 24 | 0.6 | 4h | 7d | 1 | 300 |

  `rule_max_live` caps the live generated audiences: an add over the cap is dropped from the stream when it is generated, so the stream stays a fixed input.
- The tiny fixture gets a hand-written stream, `spec/cdp-bench/tiny/rule_stream.tsv`: an add in epoch 2, an edit of it in epoch 3 that moves members out with no event of theirs, an add and a retire inside epoch 4 (never built), and the retire of the first one in epoch 5. The default tiny runs don't read it; a separate test does.

### Applying the stream

At the start of epoch `b`, before its prep, a `rules` step applies the stream rows with `prev_cutoff < time_sec <= cutoff`, in time order, in one transaction:

- It saves the resulting rules to `audience_rules`, runs the existing rule-change statistics job for each edited audience (not for added or retired ones, see Statistics below), and appends the epoch's net changes to `audience_rule_changes(epoch, audience, change)`. Changes inside one epoch collapse: an add and a retire of the same audience leave nothing (the audience is counted as `unbuilt` in the report), several edits leave one `edit`, and an add followed by edits leaves one `add`.
- The step is recorded under epoch `b` as step `rules`, with its own row in `metrics.tsv`, and counts toward epoch `b` on the replay clock, like the `statistics` step. It shares the save and the statistics job with `changeRules`, which records its step under the last build's epoch as `rule_change` and stays as it is for the existing test.
- Every strategy runs the same step, so `audience_rules` and `audience_rule_changes` are equal across arms and compared with `L0` like the other outputs.

What each strategy does in the next prep:

- `L0`: nothing new. It evaluates every profile against the current rules and diffs with the prior members, so a new audience's members all enter, an edit records who entered and exited, and a retired audience's members all exit. That diff is the membership-change policy for rule changes (see Assumptions).
- `B`: nothing new. It compiles the current rules every run.
- `L1` (and every strategy that uses its audience flows):
  - The rebuilt audiences are the epoch's added and edited audiences, closed over references: an audience that references a rebuilt one, directly or through a chain, is rebuilt too.
  - The scoped evaluation runs first, as today, but over the rules without the rebuilt audiences (a rebuilt audience is never evaluated twice).
  - Then a new flow, `cdp_audiences_backfill`, evaluates the rebuilt audiences over every profile at the epoch's cutoff with the same match and level stages, into its own tables (`audience_backfill_matches`, `audience_backfilled`), so it never overwrites the scoped `audience_evaluated` or `audience_resolved`. A rebuilt audience that references an audience that isn't rebuilt reads that audience's membership of this epoch: its prior members outside the scope merged with the scope's evaluated ones, which seed the backfill's first level as resolved. This is `L1`'s setup cost for a segment, recorded as its own flow in `flows.tsv`.
  - `cdp_audiences_incremental` then partitions by audience. Rebuilt audiences: members from the backfill, diffed against all their prior members. Retired audiences: no members kept, every prior member exited. Every other audience: as today (the scope's evaluated members, the rest kept, the diff over the scope). The scoped `evaluated`, `prior_scoped`, and `kept` stages exclude the rebuilt and retired audiences, so no member gets two change rows and the audit of at most one change per audience and profile holds.
  - Its scope's window edges already read the current rules, so an edited window is covered from the next epoch on.
  - Statistics: `cdp_audience_names` reads the current rules, so a retired audience gets no statistics row from its retirement on, and a new one gets one from its first build. The rule-change job runs only for edits: for an add it would write a row for the last build's run, before the audience existed. `auditStatistics` checks each audience over the runs it was live (from `audience_rule_changes`) instead of every run with the current names, so an added audience isn't reported missing for earlier runs and a retired one is still audited for the runs it was live.
- An epoch with no rule changes runs exactly the flows it runs today, so runs without churn keep their plans and times.

Correctness:

- Every `L*` strategy equals `L0` after every epoch on `audience_members`, `audience_changes`, `segment_statistics`, `audience_rules`, and `audience_rule_changes`.
- `L0` equals the oracle on the base audiences, which the stream never changes.
- For the stream's audiences, the oracle is `B`'s compiled query of each live audience, checked against `L0`'s members after every epoch on L-Store and on DuckDB (`CdpSegmentCheck`), as for curated audiences today.
- Tiny: hand-derived expected members and changes of the stream's audiences per epoch, in `tiny/expected/rule_stream_*.csv`.

### The probe stream

A second run input, generated with the rule stream and saved as `probe_stream.tsv`: `(time_sec, session, kind, query)`. A session is the burst of probes an agent runs before one stream change, so probes follow the rule stream:

- Before each `add`, in the epoch before the add's time, one session: a `size` probe for each candidate condition of the new audience (how many profiles match it alone), an `overlap` probe of the draft with up to `probe_overlaps` live audiences (the profiles in both), and a `whatif` probe of the draft (its count, the same query as its first statistics count).
- Before each `edit`: a `whatif` probe of the edited draft against the live audience: the profiles it would add and remove.
- Background `profile` probes at `probe_background_per_day`: distributions an agent reads for data characteristics (profiles per attribute value, event counts per source and type in a window, as a histogram).
- Every probe is Wvlet query text generated by `CdpSegmentQueries` over the current tables, so probes don't depend on the strategy and run unchanged on every arm. A `--probes off|on` option (default `off`) enables them; `--rule-churn none` has only background probes.

Where probes run, by `probe_target`:

- `main` (default): on the arm's database at the version the epoch's prep committed, after the epoch's journey and statistics steps.
- `branch`: each session creates a branch at that version (`use cdp` first, see the harness's branch helpers), saves its draft audiences' members there as scratch tables so its overlap probes reuse them, the way an agent keeps working tables, and drops the branch at the end. The branch's create and drop are timed in the session's row.
- Concurrent (PR 3): the epoch's sessions run on a second session thread while the next epoch's prep runs, reading the last committed version, so `metrics.tsv` shows prep with and without probe load.

Measured in `probes.tsv`: per epoch, strategy, session, and probe, the kind, target, rows returned, compile time, and execute time. Probes don't count toward the replay clock (an agent's queries aren't the pipeline), and prep step times exclude them except in the concurrent mode, where the interference is the point.

Correctness: within an epoch every arm's state is equal, so every probe's result must be equal across arms; a mismatch fails the run. A sample of probes per epoch also runs on DuckDB over the oracle's inputs.

### Interaction with the other plans

- Segment complexity: the stream's new and edited audiences follow the run's preset (`segment_conditions`, `segment_groups`, `segment_any_source`, `segment_ref_depth`), so churn and complexity are separate sweep axes. `segment_shapes.tsv` and `segment_cost.tsv` gain the stream's audiences for the epochs they are live. `L1`'s backfill evaluates every level its rebuilt audiences need, so its cost grows with reference depth as the levels do.
- Reference data: the stream draws only attribute and event candidates, as curation does. When curation gains `product`, `order_lines`, and `campaign` candidates (a follow-up of the reference-data plan), the stream inherits them. `L1`'s backfill is kind-independent (it runs the full evaluation for the rebuilt audiences), so those kinds need no backfill change. Reference changes and rule changes enlarge `L1`'s work independently: one by profiles, the other by audiences.
- The interval sweep: at long intervals, short-lived audiences are added and retired inside one epoch and never built, which is part of what the sweep shows.

### Report

- `rule_churn.tsv` per epoch and strategy: adds, edits, retires, and unbuilt audiences, live generated audiences, the `rules` step's time, `L1`'s backfill time and rebuilt audiences, and the prep and statistics times.
- `rule_lifetimes.tsv` per stream audience: its lifetime in time and in built epochs, and per strategy the cost charged to it: for `B`, its segment queries' time over its built epochs (from `segment_cost.tsv` with `--segment-probe`); for `L1`, its backfills' time plus its share of each incremental evaluation (by its share of rule rows, an approximation the report labels as such). From these, the break-even lifetime per complexity preset: the shortest lifetime at which `L1`'s cost per audience falls below `B`'s.
- `cdp-bench sweep` takes `--rule-churn` and `--probes` lists, crossed with `--audiences` and `--segment-complexity`. `cdp-bench report` writes `churn_cells.tsv` with each cell's totals and the break-even lifetime.

### PRs

1. **Rule stream and its application.** The stream generator (`CdpRuleStream`), `--rule-churn` presets and overrides in `run.tsv`, `--rule-stream` replay, the `rules` step and `audience_rule_changes`, `L1`'s rebuilt set, `cdp_audiences_backfill`, and retirement in `cdp_audiences_incremental`, `rule_churn.tsv`. Tests: the tiny stream through every strategy with its expected files; the CI dataset under `agent` at `simple` and `medium` through every strategy against `L0`, with `CdpSegmentCheck` on every live audience each epoch; stream determinism (same seed and parameters, same stream) and that every row validates; a run with `none` leaves every existing output unchanged.
2. **Probe stream.** `probe_stream.tsv`, the `main` and `branch` targets, `probes.tsv`, the cross-arm equality check, and the DuckDB sample. Tests: the tiny stream's probes with hand-checked counts, the CI dataset under `agent` with probes on both targets.
3. **Concurrent probes and the churn report.** Probe sessions on a second session during the next prep, `rule_lifetimes.tsv`, the sweep axes, `churn_cells.tsv`, and a README section on reading them. If the runner can't run a second session over the same L-Store database during a transaction, this PR lands the report only and records the gap. A small local sweep (the CI dataset, `none`/`steady`/`agent`, `B` and `L1`) exercises the report; measurement at scale waits for the scenario phase to end.

Each PR updates `spec/cdp-bench/README.md` (run parameters, audience rules, policies, `L1`'s audience handling, metrics, sweep) and the done and not-done lists of `plans/2026-12-04-cdp-bench.md`.

## Gates

- Compile, `./sbt bench/scalafmtCheckAll`, and the tests each PR touches, with `WVLET_CDP_BENCH_FULL=1` only for those, run locally as `flock ~/cdp-bench-mac.lock ./sbt ...`. No runs on the Sparks and no multi-hour sweeps in the scenario phase.
- With `--rule-churn none` and `--probes off`, every existing expected file and pinned rule set is unchanged.

## Alternatives and Why Not?

- **Rule changes as epochs of a fixed list** (change k at epoch k). The interval sweep would then change rules at different times per interval and couldn't show short-lived segments vanishing at long intervals.
- **`L1` backfills eagerly in the `rules` step.** It would time the backfill apart from prep, but the backfill would read the previous epoch's state, and the next prep would evaluate the new audience again for its scope. Backfilling in the prep at the epoch's cutoff does the work once; `flows.tsv` times it on its own.
- **A rule-aware `L1` scope that rebuilds only the conditions an edit touched.** Smaller for edits of a single condition, but it ties the scope to rule diffs and needs condition-level state. A later strategy point, measured against this one.
- **Retirement without exits** (members of a retired audience disappear with no `exited` rows). Nothing downstream reads a retired audience's exits, but it would make the diff policy depend on why a member left, and `L0`'s plain diff would need a special case. Recorded as an open question.
- **Closed-loop agents** whose next change depends on probe answers. Each arm could then diverge in its rule set, which breaks the per-epoch comparison with `L0`. The open-loop stream keeps every strategy on one input; the agent evaluation track is where closed loops belong.

## Out of scope

- The agent evaluation track: scoring agent-written segments against campaign goals. It is a separate backlog item; this plan only supplies the replayable load such agents create.

## Assumptions

Open questions, recorded instead of blocking:

- Membership changes for rule changes follow `L0`'s plain diff: a new audience's members all enter in its first build, an edit records who moved, and a retired audience's members all exit. A downstream consumer that must not react to a new segment's initial population would need a `cause` column; not added.
- Adding a segment between builds runs no statistics job; its first statistic comes from its first build. Production may count a new segment at once; that count would belong to no build of this benchmark.
- Agents are open-loop: probes are timed and checked but never change the stream.
- Only generated stream audiences change; base and curated audiences are fixed for the run.
- The preset rates and lifetimes are guesses until production or agent traces are available; `rule_stream.tsv` records the realized stream, so runs stay comparable when the presets change.
- The `whatif` probe uses `B`'s compiled query on every arm. An `L*`-native what-if (evaluate the draft with `cdp_audiences_backfill` on a branch) is a later option for the `branch` target.
- Probe text uses `B`'s query generator at the run's `segment_window`, so probes see the same time-window semantics as `B`'s segments.
- Coordination: the reference-data session also edits `CdpAudienceRules` (validate, base rules). Rebase only on conflict.

## Status

- Plan merged (#3074).
- PR 1 (rule stream and its application): `CdpRuleStream` (generation, net changes per epoch, the rebuilt closure, TSV), `CdpRuleChurn` presets and overrides in `run.tsv` and the sweep, the `rules` step with `audience_rule_changes` and `audience_rebuilt`, `L1`'s backfill flows (`audiences_backfill.wv`) and retirement in `cdp_audiences_incremental`, the statistics audit over each audience's live runs, `rule_stream.tsv` and `rule_churn.tsv`. Deviations:
  - An edit makes one random change (a `min_count`, an attribute value, a condition added or removed), not a change toward a redrawn share target; sizes still drift as an agent's tuning would, and the generated shares are approximate anyway.
  - `L1`'s scoped pass still evaluates the rebuilt audiences over the scope, and the backfill replaces those members. Filtering them out of the scoped pass would change `cdp_audiences_evaluate` for every epoch; the wasted work is the scope's share of a few audiences.
  - Tiny: the tiny scope covers every profile in every epoch, so it can't show a stale member. Its stream test checks the stream's members against the reference's own profiles (country and opt-in), the unbuilt audience, the rebuilt closure, retirement exits, and the statistics audit, with `L1` and `B` equal to `L0`; no `tiny/expected/rule_stream_*.csv`. The backfill's correctness is checked on the CI dataset (`agent` with 6 adds per day and at most 12 live, at `medium`, every strategy, `B`, the oracle, and DuckDB), where `L1`'s scope is partial.
  - `audience_rule_changes` is compared across arms in the tiny test, not in `CdpChecks.outputs`, because the oracle has no such table.
- PR 2 (probe stream): `CdpProbeStream` (generation from the rule stream, query text, TSV), `--probes` and `--probe-target main|branch`, `probes.tsv`, the cross-arm check (`CdpProbeCheck.assertAgree`, also in the sweep), and the DuckDB sample (`CdpProbeCheck.agree`, the first probe of each kind per epoch). Deviations:
  - `probe_stream.tsv` lists each probe's session, kind, audience, and detail, not its query text: the text depends on the epoch's cutoff and the target (a branch session reads its scratch table), and the drafts are already in `rule_stream.tsv`. Probes are derived from the rule stream and seed, so there is no `--probe-stream` replay.
  - `--probes` is a flag rather than `off|on`, and `probe_overlaps` (3) and `probe_bg_per_day` (4) are run parameters without CLI options.
  - An edit's what-if returns the counts of profiles added and removed, grouped by change, not the profiles themselves.
  - Probes run after the journey; the tests and the sweep call `probe(e)` after `journey(e)`, not after a separate statistics step.
  - The tiny test runs `L1` on branches and `L0` and `B` on `main`, so one run covers both targets. Its counts are derived from the reference's profiles and audience members, not written by hand.
- PR 3 (concurrent probes and the churn report): `--probe-target concurrent`, `rule_lifetimes.tsv`, `CdpChurnReport` (lifetimes, break-even, `churn_cells.tsv`), the sweep's `--rule-churn` and `--probes` lists, the report merge, and the README section "Reading the churn report". Deviations:
  - Concurrent probes read a snapshot branch of the committed version, created by the main session before the next prep, instead of `main` itself: a probe that outlasts the next prep's commit would otherwise read the next epoch's data, and its result would depend on timing. The second session is a second arm over the same database (its own work folder) on one thread. An arm's probes start when its next prep starts and the prep waits for them, so only its own prep carries their load; probe results are compared across arms after the run. A sweep varying churn or probes writes only `churn_cells.tsv`.
  - The break-even lifetime is the shortest lifetime from which every built stream audience living at least that long costs less than in `B`, per cell; the per-complexity view is the cells of one complexity. Costs split segmentation time by rule rows, as the plan said, and are labeled approximate in both files.
  - The small local sweep is the full test `CdpChurnReportTest` (the CI dataset at 12-hour epochs over 3 days, `none`, `steady`, and `agent`, `L0`, `L1`, and `B`, concurrent probes); it exercises the report, and its times are too small to read a break-even from.
