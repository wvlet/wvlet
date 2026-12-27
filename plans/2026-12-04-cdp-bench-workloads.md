# cdp-bench workloads: reference spec and named strategies

## Goals

- Give cdp-bench the realistic workloads its plan promised: identity resolution scored against hidden truth, an audience that combines behaviour, attributes, and consent, and a journey with branches, an exit rule, and a frequency cap.
- Make materialization and incremental maintenance a measured dimension: one reference (L0, full recompute) and several named hand-written incremental strategies (L1 variants), each checked against the reference after every epoch and recorded in `run.tsv` and `metrics.tsv`.
- Keep every workload step a Wvlet Flow; Scala only generates data, offers batches, measures, and scores.

## Background

- PR 1 (#2848) gave the tiny-v2 fixture and the cohort → journey → statistics Flows; PR 2 (#2852) gave the deterministic generator with `truth/identities`.
- Today the harness has two arms, `incremental` and `full`, each one prep flow and one journey flow. Both compute the same cohort; the plan's Strategies section asks for named strategies instead.
- tiny-v2 input files never change; expected files may be extended by hand. Its stream has no `email_unsubscribe`, so consent is exercised by a derived copy with one extra row, written under `target/`.
- Generated keys belong to one person each (no shared devices), so components are stars around a customer; recall drops when a device hasn't logged in yet. Precision < 1 only appears with data that merges people, which the generator doesn't produce yet.

## Design

Lane: Standard, direction pre-approved by the user (2026-12-04); this note records the workload specifics.

- **Strategy = a list of Flows per step.** A prep block runs one Flow per application in order (events, identity, segments), a journey block runs the journeys, then statistics. Strategies differ only in which Flow fills each slot:
  - `L0`: full recompute of events, identity, and segments from all inputs at the cutoff (the reference).
  - `L1`: incremental events (key lookup dedup), affected-component identity, segments recomputed by scanning the shared events in the window.
  - `L1-retract`: as `L1`, but window membership is a maintained table: new carts upsert, expired carts are retracted.
  - `L1-lazy`: as `L1`, but statistics are not written per epoch; they are computed on read when checked.
  - Shared vs per-app dedup is left out: every app here tolerates duplicates except the event counts, so a per-app arm would only re-run the shared dedup (stated in the plan as later).
- **Stateless apps are queries at the cutoff; journeys are step functions.** Every strategy runs the same journey Flows on its own state; only their inputs differ.
- **Identity resolution:** nodes are typed keys (`c:` customer id, `d:` device/anonymous id, `e:` email, `p:` phone); edges are customer↔email/phone from the CRM and device↔customer from accepted events. Components by min-label propagation for a fixed number of rounds, with an audit that one more round changes nothing (a non-converged graph fails the epoch instead of publishing a wrong map). A component's id is its smallest node, so a component with a customer is named by it. `L1` propagates only over the components touched by the epoch's new edges.
- **Identity score:** pairwise counts over keys present in the map, against `truth/identities` loaded into the database at init (no workload Flow reads it): true-positive pairs, predicted pairs, true pairs; precision, recall, and F1 go to `scores.tsv` per strategy and epoch.
- **Audience `cart_email`:** people with an `add_to_cart` in the window, resolved to a customer through identity (an anonymous cart counts once its device is linked), AND lifecycle `new`/`active`, AND `email_opt_in`, AND no accepted `email_unsubscribe`.
- **Journey `recovery`** over the audience, alongside the existing journey: enter once; any purchase after entry exits (`purchased`) at any epoch, an unsubscribe exits (`opted_out`); after the first wait it branches to a `push` intent (push consent) or an `email` intent, and after a second wait sends `final_email` and completes. A frequency cap suppresses a recovery intent when the customer was already sent `cap_count` intents by either journey in `(cutoff - cap_sec, cutoff]`; a capped intent is recorded as `suppressed` and the customer still advances.
- **Run record:** `run.tsv` lists the strategies (level and Flows) and the new parameters (`cap_sec`, `cap_count`); `metrics.tsv` gets a `strategy` column (replacing `arm`), and lazy statistics are a timed `stats` read step.
- **Expected files:** tiny-v2 gains hand-derived `identity.csv`, `identity_score.csv`, `audience.csv`, `recovery_state.csv`, `recovery_intents.csv`; the CI dataset (sf0.0001, rate 300) runs through all four strategies, agreeing every epoch.
- Tests cover: tiny through all strategies vs expected files, the unsubscribe copy, the generated CI run, and the cap/branch/exit cases visible in tiny.

## Alternatives and Why Not?

- One monolithic prep Flow per strategy: duplicates the dedup and identity stages in every variant; composing per-app Flows keeps the variants small and shows which app a strategy changes.
- Recursive connected components: Wvlet Flows have no fixpoint; fixed rounds with a convergence audit fail loudly instead.
- Changing the existing cohort/journey to use identity: would rewrite PR 1's hand-derived expected files; the new audience and journey use identity instead.
- L2/L3: a Flow language change, behind its own design note.
