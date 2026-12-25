# cdp-bench: re-anchor the workloads on a production CDP's batch jobs

## Goal

cdp-bench exists to give a production CDP backend generalized Flows and queries that mirror its batch jobs, so each job can be measured, checked, and improved in Wvlet, and each finding maps back to one job. The workloads drifted toward an idealized CDP assembled from public product docs and streaming benchmarks (`2026-12-05-cdp-bench-survey.md`), with application names that don't match the jobs a production backend runs. This plan re-anchors them on five jobs and keeps product names out of the repo: the mapping from each workload to the production code it mirrors is kept outside this repo.

## The five jobs

A production CDP runs one pipeline per refresh, each job a batch over all inputs (or from a saved high-water mark):

```
[1] ID unification ──► [2] Audience build ──► [3] Segmentation ──► [4] Insert statistics
                             │
                             └──────────────► [5] Journey tick ──► (journey simulation)
```

| Job | What production does | cdp-bench today | Gap to close |
| --- | --- | --- | --- |
| 1. ID unification | Per source row, the identifiers sorted by key priority; the first non-empty one leads, and each other identifier is written as its follower. Up to `merge_iterations` passes (small: 2–3) in which each follower adopts its smallest leader; a pass that changes no edge stops early, and reaching the cap is not an error. Outputs: a lookup from every identifier to a minted canonical id, persistent ids (leaders by first seen), source and result key statistics, enriched source tables, and a master table. Incremental runs read sources from a high-water mark. | Identity over a typed key graph with 4 rounds of min-label propagation and a convergence audit; the component is named by its smallest node. | Leader/follower graph with key priority, a pass cap with an edge-diff convergence count, a lookup table, persistent ids, key statistics, enrichment, a master table, and high-water-mark runs. The generator already shows the risk: 7 rounds at 10K people and 11 at 100K. |
| 2. Audience build | One database per audience: `customers` (one row per customer, each column the latest value by time over the master and attribute tables joined by foreign key), one `behavior_<name>` table per event source mapped to customers, and `activities` (each customer's latest events, ranked, up to a cap). Full rebuild, or per-behavior incremental runs. | `profiles` (latest attribute across CRM and updates), one `profile_events` table, computed attributes. | Per-source behavior tables, an activities table with a rank cap, a deterministic tie rule (production's is undefined), and per-behavior incremental builds. |
| 3. Segmentation | A segment rule (attribute conditions, behavior counts in a time window, And/Or nesting, negation, references to other segments) compiled to one query per segment over `customers` and the behaviors; references become a CTE or a join to a materialized segment. Two generators exist and can disagree (time-window bounds, empty rule, regex). | `audience_rules` evaluated by one shared Flow for all audiences. | One generated Wvlet query per segment, compiled to several SQL dialects with the results compared; the time-window semantics as an explicit parameter. The shared evaluation stays as an improvement strategy. |
| 4. Insert statistics | After each audience build, a customer count and then one `count(*)` over each segment's query, one segment at a time, appended with a same-period dedupe that can still double count. | Per-epoch counts and audience sizes in `stats`. | The per-segment count loop as the baseline, one shared pass over all segments as the improvement, and an audit that each (run, segment) has one row. |
| 5. Journey tick | Runs after each audience build. State is one row per customer with entered/left times per stage and step. Each tick evaluates, in order, goals, milestones, re-entry, stage assignment, exits, then steps in reverse journey order (duration and date waits measured from the tick's time, first-match decisions, A/B splits by a stable hash into 100 buckets, jumps); merges the candidates keeping the earliest time per column; runs integrity checks; then appends history and publishes. A simulation mode predicts step counts without publishing. | Two fixed journeys (`cdp_journey`, `cdp_recovery`) with entry, goal, and exit audiences. | A journey definition as data, the tick's ordered evaluation, earliest-time merge, integrity checks before publication, and journey simulation (step counts per tick over the generated stream, and the effect of the tick cadence on wait release). |

## Target engine

The optimization target is the Wvlet engine over L-Store: every strategy, `B` included, runs there, and costs, sweeps, and per-job reports measure it. DuckDB and other SQL engines are secondary, for public use: the same `.wv` queries compile to their SQL so others can run the benchmark on their engine, and the oracle runs on DuckDB as an independent check. A gap found on another engine is recorded but doesn't steer the work.

## Strategies, re-read

- `L0` stays the reference: the policies in the README, deterministic and convergent. It is the correctness spec.
- New `B` (baseline): each job in the production shape above, including its limits (the pass cap, per-segment queries, sequential counts, full rebuilds). `B` is compared with `L0` after every epoch, but a difference is reported as a finding of that job (for example "B split 0.3% of persons at a cap of 3 passes"), not a failure, except where the policies agree by construction.
- `L1`, `L1-retract`, `L1-lazy`, and later L2/L3 are improvement candidates for a job: each is checked against `L0` and costed against `B`.
- Reports are per job: cost of `B`, cost of each candidate, and `B`'s divergence from `L0`. Freshness and sustainable-rate metrics stay; their rows name the job.

## Query files, not one Flow file and no hand-written SQL

Like `spec/tpch` and `spec/tpcds`, cdp-bench keeps one `.wv` file per query or Flow, grouped by job, instead of one large `flows/cdp_bench.wv`: for example `spec/cdp-bench/unify/`, `audience/`, `segment/`, `stats/`, `journey/`, and `oracle/`, each file a model, a Flow, or a query that a reader can run or compile alone (`wvlet compile -t duckdb` / `-t trino`). The driver names files and Flows, not line ranges.

Every workload, including the oracle, is Wvlet. Where a job's production form is SQL, the Wvlet query is compiled to that dialect with Wvlet's SQL generator, and the generated SQL is what runs on DuckDB (and on Trino where a test has one). `spec/cdp-bench/oracle/epoch.sql` moves to `.wv` queries compiled to DuckDB SQL: the oracle stays independent of the Flow executor, the engine, and L-Store, but not of the language. A construct the oracle needs that Wvlet can't express (for example a recursive query run to a fixpoint) is a Wvlet gap: fix it in the compiler, or drive the fixpoint from Scala, and record it.

## Tracks and PRs

P0 goes first, alone, because every track edits the Flows: split `flows/cdp_bench.wv` into one file per Flow or model under per-job folders (identity → `unify/`, profiles, profile events, and computed attributes → `audience/`, audience rules → `segment/`, statistics → `stats/`, journeys → `journey/`, init, offer, and erasure → `pipeline/`), with no behavior change: the same outputs, tests, and expected files. Then three tracks run in parallel, one PR per row, in order within a track, with the usual gates (`./sbt "runnerJVM/testOnly *CdpBenchTest *CdpGenTest"`, hand-derived tiny expectations, every `L*` strategy equal to `L0` after every epoch). Each PR updates the README section it owns and the done/not-done lists of `2026-12-04-cdp-bench.md`.

### U: ID unification

| PR | Content |
| --- | --- |
| U1 | Unification in the leader/follower form: key priority as run data, followers per leader from the CRM and events, a pass cap (`merge_iterations`) with the edge-diff count per pass, `id_lookup(id, id_type, canonical_id)`, and source and result key statistics. `B` uses the cap; `L0` runs to a fixpoint. Report `B`'s split persons and unconverged edges per cap; the generator's conflict rates give the realistic cases. Replaces survey row W7. |
| U2 | Persistent ids (leader by first-seen time, stable across runs and merges), high-water-mark runs (read only source rows after the saved mark; `B`'s incremental mode with its smaller cap), enriched event sources (each event with its canonical id), and the master table built from the lookup. |

### A: audience build, segmentation, statistics

| PR | Content |
| --- | --- |
| A0 | The oracle in Wvlet: `oracle/epoch.sql` becomes `oracle/*.wv` query files compiled to DuckDB SQL by Wvlet and run by `CdpOracle` on DuckDB; same outputs, same tests. |
| A1 | Audience build: `customers` (latest value by time per column over the CRM and attribute updates joined by customer, with an explicit tie rule), `behavior_<source>` per event source, `activities` with a rank cap; `B` rebuilds all three each run, `L1` per behavior. Existing `profiles` and `profile_events` map onto them or are renamed, as the PR decides. |
| A2 | Segmentation: each rule in `audience_rules` generates one Wvlet query over `customers` and the behaviors; `B` runs one query per segment, `L1` keeps the shared evaluation. The queries run on the Wvlet engine; as a secondary check for public use, they also compile to DuckDB SQL and a test checks the members agree. The time-window semantics (bounded at both ends after truncation, or back from the cutoff only) is a run parameter. |
| A3 | Insert statistics: `B` counts customers, then each segment's query in turn, appending `(run, segment, size)`; `L1` counts every segment in one pass; an audit that each (run, segment) appears once, including a rule change and a build in the same period. Then a per-job report across `B` and the `L*` strategies. |

### J: journey tick and simulation

| PR | Content |
| --- | --- |
| J1 | The journey tick: a journey definition as data (stages, steps: duration and date waits, first-match decisions, A/B splits with sticky, re-entry, and periodic modes, milestones, jumps, goal, exit, re-entry), state with entered/left times per stage and step, evaluation in the production order, an earliest-time merge, integrity checks before publication, history tables. The reminder and recovery journeys are re-expressed as definitions. Replaces survey row W5 (quiet hours and local-day caps are dropped). |
| J2 | Journey simulation: run a definition over the generated stream at a tick cadence without publishing, and report entries, step counts, exits, and goal completions per tick; compare cadences (a wait released at the next tick, not at its due time). |
| J3 | Incremental tick (`L1`): evaluate only customers whose audiences, events, or due waits changed since the previous tick; equal to `L0`, costed against `B`. |

## Dropped or deferred from the survey roadmap

- W6 (sessions) is dropped: no production job computes sessions.
- W5's quiet hours, holdouts, and local-calendar-day caps are dropped; caps return only as production defines them (per journey, with an overflow control group), in J1 if needed.
- W7 (identity merge protection) is replaced by U1–U2.
- Kept from the survey: the freshness and maintenance records, the oracle, partition scoring, the sustainable-rate sweeps, the generator realism (G1, G2), computed attributes, erasure, and the merge policy.

## Order

- P0 first. Then start U1, A0, and J1 together. A1 follows A0; A2 follows A1; A3 follows A2. U2 follows U1. J2 follows J1, J3 follows J2.
- Rebase only on conflict; README and plan edits stay inside the section each PR owns.
