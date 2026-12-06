# cdp-bench J3: the incremental journey tick (`L1-tick`)

## Goals

- Evaluate the journey tick only for the customers whose journeys can move: those whose audiences, profile, or identity changed, those the previous tick moved, and those whose waits come due.
- Keep `B`'s tick exactly: the incremental tick's state, history, and actions equal `B`'s after every epoch.
- Cost it against `B`: the journey step time of each, and how many customers the scope evaluates.

## Background

- J1 (#2898) added `B`: `L0`'s prep, then `cdp_journey_tick` over every customer every epoch. The tick moves a customer at most one step, so it differs from `L0`'s hand-written journeys by design; that gap is reported as findings.
- Row J3 of `plans/2026-12-06-cdp-bench-reanchor.md` says the incremental tick is "equal to `L0`, costed against `B`". The user chose (2026-12-06) "equal to B": `L1-tick` is `B`'s tick restricted to changed customers and must equal `B` exactly; its divergence from `L0` is `B`'s findings.

## Design

Lane: Standard, pre-approved: the launch prompt transcribes row J3 and authorizes the auto-merge chain; the one open question (what it must equal) was answered on a card.

- Strategy `L1-tick` = `L1`'s incremental prep, then `cdp_journey_tick_scope` and `cdp_journey_tick(..., scoped = true)`. `B` calls the same tick with `scoped = false`, so both run one tick Flow.
- `cdp_journey_tick_scope(prev_cutoff, cutoff)` (`journey/tick_scope.wv`) saves `journey_tick_scope(customer_id)`: customers with tick state whose profile is in `audience_scope` (under `L1` the profiles whose membership, attributes, or identity may have changed), each such profile's customer id (a possible entrant), customers with a row entered or left at `prev_cutoff` (the previous tick moved them, so a decision, A/B split, activation, or jump moves them now), customers with an open wait or a re-entry wait due in `(prev_cutoff, cutoff]`, and customers at a periodic A/B step whose period starts anew (a bucket no branch took may match one now).
- With `scoped`, the tick evaluates the rows of scoped customers, keeps every other customer's rows unchanged, and still reads every customer's journey rows where a check spans customers (one customer per profile, blocking entry and re-entry).
- Why the scope is enough: an unchanged customer whose profile kept its memberships and flags can't reach a goal, exit, milestone, or entry it didn't reach at the previous tick, unless the previous tick moved it; a wait only moves when due; a periodic A/B step can move a parked customer only when its period changes; every other step kind moves at the tick after it was entered or stays until its profile changes. The tests check it rather than assume it: `L1-tick`'s three tick tables must equal `B`'s after every epoch, on tiny, on the CI dataset, and in every definition test (date wait, jump, re-entry, A/B modes, a customer parked at a periodic A/B step).
- Cost: `journey_tick_cost.tsv` per epoch: `B`'s and `L1-tick`'s journey step time, the scope size, customers with state, and how many of them were in scope. The CI run asserts that after the first epoch the scope skips some customers.

## Alternatives and Why Not?

- **Equal to `L0`**: would need several moves per tick to reproduce the hand-written journeys' timing, a different tick from production; declined on the card.
- **A second tick Flow for the incremental case.** Duplicates 240 lines that must stay in step; a `scoped` flag keeps one Flow, and `B` pays only a join with an empty scope table.
- **A per-customer profile snapshot to detect identity moves.** `audience_scope` already names the profiles an identity move or erasure touched.
