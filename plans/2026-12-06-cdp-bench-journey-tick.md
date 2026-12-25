# cdp-bench J1: the journey tick in the production shape

## Goals

- Give cdp-bench's fifth job, the journey tick, the shape a production CDP runs: a journey definition as data, evaluated by one generic tick, so each finding about the tick maps back to that job.
- Add strategy `B` (baseline): the production shape, run and measured on the Wvlet engine over L-Store, with `L0` kept as the reference.
- Report where `B` and `L0` differ per epoch and journey, without failing the run, except where they agree by construction (entries).

## Background

- Today the two journeys are hand-written Flows (`cdp_journey`, `cdp_recovery`) with fixed states (`waiting`, `nudged`, ...). Every strategy runs them unchanged, so the journey job has no baseline and no candidate.
- A production tick (row 5 of `plans/2026-12-06-cdp-bench-reanchor.md`) keeps one row per customer with entered/left times per stage and step, evaluates goal, milestones, re-entry, stage assignment, exits, then steps in reverse journey order, merges the candidates keeping the earliest time per column, runs integrity checks, then appends history and publishes.
- Each evaluation reads the published state of the previous tick, so a customer moves at most one step per tick: a wait released at a tick reaches the following decision or activation at the next tick. This is where `B` and `L0` differ in time.
- Production has no cross-journey frequency cap in the tick; quiet hours, holdouts, and local-day caps are out of scope (W5 cancelled).

## Design

Lane: Standard, pre-approved: the launch prompt transcribes row J1 of the re-anchor plan and authorizes the auto-merge chain.

- Definitions are data saved at init, like the audience rules: journeys (entry audience, goal audience, re-entry mode and wait, A/B salt), stages (order, exit audience, milestone audience, first step), steps (duration wait, date wait, first-match decision, A/B split, activation, jump to a stage, end), and branches (order, condition, bucket range, next step). Conditions are audience membership, a profile flag, or a reached milestone.
- State is long rather than wide: one row per journey, customer, and node (`journey`, `stage:<s>`, `step:<s>`, `milestone:<s>`) with entered and left times and an outcome. It carries the same information as the per-column production table without generating a schema per journey; the earliest-time merge becomes a group-by with `min`.
- One Flow, `cdp_journey_tick`, evaluates every defined journey in the production order. An earlier evaluation claims a customer: a goal excludes it from exits and steps, an exit from steps, and a decision takes its first matching branch.
- A/B buckets are `hash(input) % 100` with Wvlet's `hash` (the same value on DuckDB). Sticky hashes salt, customer, and step; re-entry mode adds the journey entry time; periodic mode adds the period index of the tick.
- An activation step records an action when a customer enters it; an end step closes the journey with its name as the outcome; a jump or re-entry moves the customer's earlier rows to the history table first, so a revisited node starts fresh.
- Integrity checks run inside the journey transaction before publication: one open step and stage per active customer, none after the journey closed, no step entered before its journey, and one active customer per profile and journey. A failed check publishes nothing.
- The reminder and recovery journeys are re-expressed as definitions: reminder = wait, then a decision on the `purchased` milestone (end `converted`) or a `reminder` activation (end `reminded`); recovery = goal `purchased`, stage exit `unsubscribed`, wait, a decision on `push_opt_in` to a `push` or `email` activation, wait, `final_email`, end `completed`.
- Strategy `B` = `L0`'s prep Flows plus the tick in place of the hand-written journeys. Its prep outputs must equal `L0`'s; its journey outputs are checked against hand-derived tiny expectations and compared with `L0` as findings (entries, actions per action, outcomes per epoch and journey) in `journey_findings.tsv`. Entries must agree, since both enter once per profile at the cutoff.
- Tests: the tiny run with `B` beside the `L*` strategies, a test-only definition on the tiny fixture that covers date waits, A/B modes, jumps, milestones, and re-entry, the integrity checks refusing a bad state, and the 100-person CI dataset with `B`'s findings written.

## Alternatives and Why Not?

- **Wide per-journey tables generated from the definition.** Mirrors production column for column, but needs Scala to generate a Flow and schema per journey; the long form keeps one Flow and the definition as data.
- **Evaluate a customer through several steps per tick.** Matches `L0`'s timing, but isn't the production shape; the delay it removes is the finding.
- **Change `L0` to the definition-driven tick.** `L0` is the correctness spec and the oracle mirrors it; `B` is a baseline, not a new reference.
