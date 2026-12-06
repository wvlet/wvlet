# cdp-bench J2: journey simulation at a tick cadence

## Goals

- Run the journey definitions over the generated stream at a tick cadence without publishing: the live arm (`B`) never sees a simulated tick.
- Report per tick and journey: entries, customers per open step, outcomes (goal completions, exits, end steps), actions, and how late each released wait was (due time to the tick that released it).
- Compare cadences: a tick every k-th epoch releases a wait at the next tick, not at its due time, and sees audiences only at its own cutoffs.

## Background

- J1 (#2898) added strategy `B`: `L0`'s prep, then `cdp_journey_tick` every epoch over `journey_tick_state`, `journey_tick_history`, and `journey_tick_actions`.
- A production tick can stop after evaluating, before publication, to preview a definition. Row J2 of `plans/2026-12-06-cdp-bench-reanchor.md` asks for that preview over the generated stream, at several cadences.

## Design

Lane: Standard, pre-approved: the launch prompt transcribes row J2 and its option "a simulation arm per cadence ... on its own state (or an L-Store branch), never touching the live arm", and authorizes the auto-merge chain.

- A simulation ticks on L-Store branches of `B`'s database, so it reuses `B`'s prep and needs no arm of its own. After `B`'s journey of epoch `e`, each cadence `k` with `e % k == 0` creates branch `sim_k_e` from `main`, switches to it, replaces the three tick tables with its own state from its previous branch (empty at its first tick, as of `B`'s init version), and runs `cdp_journey_tick` and the tick's integrity checks there. It reads the report, switches back to `main`, and drops the previous branch.
- Customers erased in the epochs a cadence skipped lose their simulated rows before the tick (the tick itself drops only the current epoch's erasures).
- One model, `cdp_journey_tick_report(epoch, cutoff)` in `spec/cdp-bench/journey/tick_report.wv`, counts a tick from the tick tables: `entries`, `in_step:<step>`, `outcome:<o>`, `action:<a>`, `wait_released`, and `wait_lag_sec` (the sum of tick cutoff minus due time over the waits the tick moved on). The live arm's tick is cadence 1 and is reported with the same model on `main`.
- The run takes `simCadences` (default `2`). The tests also simulate cadence 1 and require its report to equal the live tick's every epoch, which checks that the branch simulation is the tick, and require `main`'s head to be unchanged by a simulation.
- Output: `journey_simulation.tsv` (cadence, epoch, journey, metric, n) and `journey_cadences.tsv` (totals per cadence and journey, levels excluded) in the run folder. Simulation steps are recorded as `simulate-<k>` step metrics of `B`.
- Tests: tiny with cadences 1 and 2 against a hand-derived `tiny/expected/journey_simulation.csv`, and the 100-person CI dataset with cadences 1, 2, and 4 written out.

## Alternatives and Why Not?

- **A simulation arm per cadence, in its own database.** Simple, but each cadence repeats `L0`'s prep every epoch; the branch reuses `B`'s.
- **One long-lived branch per cadence.** A branch never sees `main`'s later prep, so it would need every prep table copied in per tick; a fresh branch per tick copies only the three tick tables.
- **Parameterize the tick's table names.** Wvlet Flows don't take table names, and the branch keeps the tick unchanged.
