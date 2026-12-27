# cdp-bench U1: leader/follower ID unification with a pass cap

## Goals

- Make cdp-bench's identity job the production unification job (row U1 of [`2026-12-06-cdp-bench-reanchor.md`](2026-12-06-cdp-bench-reanchor.md)), so a finding about it maps back to that job. It replaces the cancelled survey row W7.
- Show the production risk with numbers: with a small pass cap, how many persons the baseline `B` splits and how many edges are still unconverged, per cap, on the generated data.
- Give `L0` a true fixpoint, so the convergence audit stops failing above the CI dataset. Today's 4 fixed rounds of min-label propagation fail at 10K people, which need 7, and at 100K, which need 11. The leader/follower pass needs a different number of passes; measuring it is part of U1.
- Measure everything on the Wvlet engine over L-Store, the optimization target (#2892). DuckDB stays the oracle's independent check and a public compile target.

## Background

- Production's job, in generic terms:
  - Each source row sorts its identifiers by key priority, and the first non-empty one leads that row.
  - Every other identifier in the row becomes a follower of that leader, in a `(follower, leader)` graph.
  - It runs up to `merge_iterations` passes, 3 on a full run and 2 on an incremental one. In each pass, every follower adopts the smallest of its leaders, and its other leaders become followers of that one.
  - The convergence count is the number of edges in the new graph that weren't in the previous one. Zero stops the loop early. Reaching the cap is not an error, and nothing reports it.
  - Outputs: a lookup from every identifier to its canonical id, plus source and result key statistics.
- Today, `cdp_identity_full` is 4 unrolled rounds of min-label propagation over a typed key graph (`c:`, `d:`, `e:`, `p:`). It publishes `identity_map(key_type, key_value, node, component_id)` and `identity_conflicts`, and the prep audit fails the epoch when conflicts are non-empty.
- `cdp_identity_incremental` (`L1`) relabels only the components an epoch touches, with the same 4 rounds.
- The oracle computes components with a recursive query run to a fixpoint.
- Production's edges are the edges we already have: a CRM row leads with its customer id and has the email and phone as followers, and an event leads with its customer id and has the device as a follower. So the components are unchanged.
- If leaders are ordered by key priority, then by value, the smallest leader of a component is its smallest customer id, or the device itself for an anonymous-only component. That equals today's `component_id`, so `L0`'s ids, the oracle's ids, and the tiny expected files keep their values.
- Scripts, including the prep `transaction { … }`, have `for x in range(a, b) { … }`, but the range is evaluated once before the loop. So a fixed number of passes works today, but a loop that stops when a pass changes nothing doesn't. The user allowed fixing Wvlet features for cdp-bench (2026-12-04).
- The prep transaction runs on the Wvlet engine over L-Store, which is the target (#2892). Each unify `.wv` file (extraction, one pass, lookup, statistics) still compiles alone to DuckDB SQL. Only the loop lives in the driver's script.

## Design

Lane: Standard. This is new benchmark behaviour. The direction is row U1 of the merged re-anchor plan, which the user approved with auto-merge, so this card only settles the loop question below.

- **Waits for P0.** The new files go under `spec/cdp-bench/unify/`, one `.wv` file per Flow or model, after P0 splits `flows/cdp_bench.wv`.
- **Key priority as run data.** A `unify_keys(key_type, priority)` table loaded by the driver, with the default order customer id, email, phone, then device. A tiny test with a different order checks that leaders follow it.
- **Graph extraction.** One `(follower, follower_type, leader, leader_type)` edge per follower per source row. The CRM and events are the sources, and every leader is also its own follower, so every identifier appears as a follower.
- **One pass is one Flow.** Each follower's new leader is the smallest of its leaders and its leaders' leaders, so a device led by `c2` moves to `c1` once `c2` follows `c1`. At a fixpoint, every identifier points at the smallest leader of its component. The pass reads the previous graph, writes the next one, and appends `(epoch, pass, updated_count)` to `unify_passes`, where `updated_count` is production's edge-diff count. Production's own query is only partly documented; the PR records where our pass may differ.
- **`B` runs the production shape.**
  - It runs at most `merge_iterations` passes (a run parameter, default 3) and stops early on a zero count.
  - An unconverged graph is published as is, and its unconverged edges (ends with different canonical ids) are recorded, not audited.
  - U1 adds `B` to the harness. Its other jobs run `L0`'s Flows for now, and later rows replace them. Its outputs still differ downstream wherever identity differs (profiles, attributes, audiences, journeys), so every `B` table is compared with `L0` and reported, never failed. `B`'s unconverged edges stay in `identity_conflicts`, which only the converging strategies audit.
  - `B` runs in CI on the tiny fixture and the 100-person dataset.
- **`L0` runs the same pass until the count is zero.** The prep audit fails the epoch if a bound is reached first. That bound is a safety net, not a cap.
- **`L1` keeps its scope:** it rebuilds the components an erasure touched and relabels the components the epoch's links touch. Its two blocks of 4 min-label rounds become the same pass Flow over that subgraph, run until it converges, so it equals `L0` on the generated data too. Incremental runs from a high-water mark are U2.
- **Outputs.**
  - `id_lookup(id, id_type, canonical_id)`, where the canonical id is the leader's typed key. Production's hashed minting is cosmetic and isn't copied.
  - `unify_source_key_stats`: per epoch, source, and key type, the rows and distinct ids.
  - `unify_result_key_stats`: per epoch and key type, the distinct ids, the canonical ids that have one, and the most ids per canonical id.
  - `identity_map` is still published, derived from the lookup, until A1 moves the audience build onto `id_lookup`. Downstream Flows are untouched in this PR.
- **The loop.** Decided on 2026-12-06: a narrow script feature, an early exit for the existing `for` loop, for example stopping once a query returns a row, checked after each iteration. It would come with docs and an update to the bundled skill, and land as its own PR before U1.
  - It works wherever scripts run (the Wvlet engine first, DuckDB too).
  - It gives `B` production's early stop and `L0` a real fixpoint inside the one prep transaction.
  - `L0`'s range bound is only a safety net, and the audit fails the epoch if it is reached.
- **A graph engine is the follow-up this measures (user, 2026-12-06).** A resident graph operator keeps the graph in memory or on L-Store and runs union-find or in-place propagation instead of a self-join per pass. It becomes another strategy: equal to `L0`, and costed against `B`'s passes and `L1`'s touched-subgraph passes. U1 records each pass's cost and count, which gives that comparison. It isn't built in U1.
- **Graph-engine measurements (G0 of the [graph-engine survey](2026-12-06-graph-engine-survey.md), user 2026-12-06).**
  - Per pass: time, `updated_count`, rows read, and staged L-Store bytes.
  - Per epoch: the vertex and edge counts, the component size distribution (max and p99), the passes to a fixpoint, and unification's share of prep time.
  - The 10K and 100K local runs include a dirty-data run with injected hubs, such as a device shared by many people and a placeholder email.
  - `connected_components(follower, leader)` is on main (#2897). It returns `(node, component)`, where `component` is the smallest node, the same as `L0`'s ids. So U1's identifiers keep their type-prefixed form (`c:…`), each identifier also appears as a self edge, and both columns use one type, so that `L2-uf` can call the operator right after U1.
  - These numbers are the baseline for the later strategies: `L1-delta` (G1, a workset pass), `L2-uf` (the engine's connected-components operator from G2), and `L2-resident` (G3).
- **Findings, not failures.**
  - `B` is compared with `L0` after every epoch, and its differences are reported, not asserted. The report gives, per cap: passes run, the last pass's count, unconverged edges, and `L0` components split across `B`'s canonical ids (split persons).
  - CI checks the hand-derived tiny case and the 100-person dataset.
  - A local run at 10K people, and 100K if the engine is fast enough, with caps 1 to 12, goes in the PR body and the README.
- **Oracle and gates.**
  - The `.wv` oracle (A0) derives `id_lookup` and the result key statistics from its own identity map, and the source key statistics from its own CRM and event tables.
  - Every `L*` equals `L0` after every epoch.
  - New tiny expectations are derived by hand: the lookup, the statistics, and `B`'s passes per epoch.
  - The PR updates the README's identity sections and the done/not-done lists of `2026-12-04-cdp-bench.md`. It removes W7 and the convergence-at-scale gap if the 10K run converges.

## Alternatives and Why Not?

- **The existing `for i in range(1, cap + 1)` with no language change.** It gives `B` its cap today. But `L0` would run to a guessed bound, and every pass after convergence would still cost a full pass, which overstates production's cost (production stops early). It's the fallback if the early exit is declined.
- **Let the driver run each pass as its own transaction.** That breaks the one-transaction prep, where a failed stage publishes nothing.
- **Pointer jumping in `L0` so that a few passes always suffice.** It changes the algorithm that `B` is compared against, and it still needs a bound.
- **Hash-minted canonical ids like production.** They are cosmetic, they change every expected id, and they hide which leader won.
