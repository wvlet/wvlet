# cdp-bench: follow-ups from a survey of related benchmarks and CDP workloads

## Goal

Turn a survey of analytical, graph, and streaming benchmarks, incremental-view-maintenance systems, and public CDP documentation into a chain of cdp-bench PRs: new use cases, workload knobs, metrics, terminology, and generator realism. Product names stay out of identifiers and docs; the README glossary keeps mapping generic terms to "elsewhere" synonyms.

## What the survey found

- No surveyed benchmark combines a customer-data workload, microbatches with arrival defects, a reference checked after every batch, and a strategy dimension. Per-epoch equality with L0 stays the core gate.
- Closest structure: the [LDBC SNB BI workload](https://www.vldb.org/pvldb/vol16/p877-szarnyas.pdf) (snapshot, insert/delete microbatches, reads after each batch, a score that includes write time, curated parameters, cross-validated expected results). [Graphalytics WCC](https://ldbcouncil.org/ldbc_graphalytics_docs/graphalytics_spec.pdf) validates components by partition equivalence.
- Event realism: [Nexmark](https://beam.apache.org/documentation/sdks/java/testing/nexmark/) out-of-order and delayed-event knobs and session windows; [TPCx-BB](https://www.tpc.org/TPC_Documents_Current_Versions/pdf/TPCX-BB_v1.7.0.pdf) sessionization with a 3600 s gap.
- Metrics: event-time latency and sustainable throughput ([Karimov et al., ICDE 2018](https://arxiv.org/abs/1802.08496)); freshness, query latency, and reaction time, with local vs global lag (streaming databases); per-refresh action labels, row counts, and target lag (warehouse dynamic tables); candidate techniques with costs and reject reasons (lakehouse materialized views), the model for L3 regret.
- Semantics: [DBSP](https://www.vldb.org/pvldb/vol16/p1601-budiu.pdf) and [Differential Dataflow](https://www.cidrdb.org/cidr2013/Papers/CIDR13_Paper111.pdf) keep recursion (connected components) incremental; warehouse IVM falls back to full refresh for it, so identity is where strategies differ most. Time stays an explicit input (cutoff), never a wall-clock function.
- CDP docs agree on profiles, events, audiences, and journeys, and add concepts cdp-bench lacks: computed attributes, membership changes (entered/exited), identity merge protection (per-type limits, blocked values, graph size caps with eviction), attribute merge policies, re-entry, holdouts, conversion goals, per-channel caps in local calendar days, and quiet hours.

## Tracks and PRs

Superseded from 2026-12-06 by [`2026-12-06-cdp-bench-reanchor.md`](2026-12-06-cdp-bench-reanchor.md): W5 becomes J1, W7 becomes U1–U2, and W6 is dropped. Rows that merged stay as they are.

Three tracks run in parallel, one PR per row, in order within a track. Each PR follows the usual gates (`./sbt "runnerJVM/testOnly *CdpBenchTest *CdpGenTest"`, hand-derived tiny expectations, every strategy equal to L0 every epoch) and updates the README and `plans/2026-12-04-cdp-bench.md` done/not-done lists.

### W: workloads (flows)

| PR | Content |
| --- | --- |
| W1 | Membership changes: `audience_changes(epoch, audience, profile_id, change)` with `entered`/`exited`; L0 diffs the snapshots, L1 derives them from affected profiles; churn per audience in statistics. Terminology: fold `cohort` into the audiences or give it a specific name; glossary entries for computed attribute, membership change, merge policy, freshness, reaction time, target lag, re-entry, holdout; define `cutoff` as the epoch's data timestamp. |
| W2 | Audience definitions as data: a rule table (attribute condition, windowed event count, Or group, reference) evaluated by one flow, so the audience count is a knob (4 to 100+); parameters curated from statistics so sizes span about 0.1%–30%. |
| W3 | Computed attributes: `profile_attributes_computed` (windowed count, sum, first/last time, most frequent value with a tie rule, distinct count), an initialization phase, L0 and L1; audiences may reference them. Subsumes the recent-activity table. |
| W4 | Erasure and merge policy: a `deletion_requests` source that retracts a person's keys, events, profile, memberships, and pending intents; an attribute merge-policy parameter (latest by event time, by ingestion time, or by source priority). |
| W5 | Journey controls and caps: audience-driven entry, goal, and exit; re-entry (count and delay), hold-until with a timeout, maximum duration, a deterministic holdout and conversion goal; cap rules by channel and global in rolling windows and in the profile's local calendar day; quiet hours with a cap re-check on release. |
| W6 | Sessions: `sessions` per profile with a gap rule; late events split or merge sessions; a cart-abandonment audience over them. |
| W7 | Identity merge protection (after G1): per-key-type limits in a period, blocked values, at most one customer id per component, a component-size cap with oldest-device eviction; identity becomes non-monotone, so L1 needs splits. |

### M: metrics and reporting (harness)

| PR | Content |
| --- | --- |
| M1 | Freshness and maintenance records: per stage and epoch, pipeline lag (commit wall time − `received_at`) and end-to-end lag (− `event_time`) at p50/p95/p99, journey reaction time; `refresh_action` (`no_data`, `incremental`, `full`, `reinitialize`), rows inserted/deleted/carried, state bytes and versions, CPU-seconds and peak memory; a `target_lag_sec` run parameter and its hit rate. |
| M2 | Correctness beyond L0: an independent oracle (hand-written DuckDB SQL of the policies over the same files) for the tiny fixture and the CI dataset; identity scored by partition equivalence as well as pairwise precision/recall; intents emitted at most once across retries. |
| M3 | Sweeps on the bench hosts: sustainable epoch rate (highest arrival rate with epoch time below the interval and no growing backlog) and the crossover change-set fraction per application, with a report of application × strategy × interval × scale. An optional geometric-mean score is never shown alone. The L3 decision log (candidates, applicability, estimated and actual cost, reject reason, regret) waits for L3. |

### G: generator realism

| PR | Content |
| --- | --- |
| G1 | Attribute updates (preference-center changes, late and out-of-order, ties across sources), duplicate CRM accounts, and identity conflicts: shared household devices, shared emails, recycled phones, junk identifier values, anonymous-id churn on web, logout on shared devices. Conflict entities are seeded by their own id so a range of people still equals the whole run. Rates go in the manifest's targets table. |
| G2 | Lateness knobs (out-of-order group size, delayed-event probability and delay, a tail later than the window), a bot activity class, device clock skew, correlated attributes (country, time zone, currency, lifecycle and activity, push opt-in and app use), and deletion requests once W4 defines them. |

## Order and dependencies

- Start W1, M1, and G1 together. W7 waits for G1; G2's deletion requests wait for W4; M2's oracle covers the tables present when it lands.
- Rebase only on conflict; README and plan edits stay inside the section each PR owns.

## Out of scope

- Fuzzy or probabilistic identity matching (no ground truth that makes equality with L0 well defined).
- Vendor billing units: cost is measured CPU, memory, bytes, and state.
- Delivering intents: activation stays a recorded intent.
