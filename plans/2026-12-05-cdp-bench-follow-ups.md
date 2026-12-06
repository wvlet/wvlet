# cdp-bench follow-ups: shared profile assembly, recent activity, generated attribute changes, audience-driven journeys

## Goals

- Close the follow-ups of #2857 so the profile and audience layer is complete enough to benchmark: generated data exercises attribute changes and merges, profiles carry a recent-activity table, and journeys are driven by audiences.
- Remove the known limitations of #2857: L1 profiles unpivot the whole CRM every epoch, L0 and L1 each carry a copy of the latest-value and pivot stages, an empty audience has no statistics row, and the harness picks `cdp_profiles_*` arguments by comparing flow names.

## Background

- A Flow can't take a relation as a parameter, so #2857 duplicated the assembly stages rather than share them. Flows run in one `transaction { … }` block do see each other's staged writes (the L1 profiles flow already reads the identity map the identity flow just wrote), so a small table can carry a relation from one flow to the next.
- `cdp_attribute_rows` unpivots every CRM row and every landed update; L1 joins the result to the affected profiles afterwards, so its cost depends on how far the engine pushes that filter down.
- Top-N recent events has a cheap incremental form: the top N of a union is the top N of the parts' top N. Merging two profiles or adding an epoch's events needs only the prior top N rows, never the full history.
- Journeys today hard-code their rules: the cohort journey enters from `cohort` and converts on "a purchase after entry"; the recovery journey enters from `cart_email` and exits on its own purchase and unsubscribe joins.
- The generator gives each identity key one person and writes an empty `attribute_updates`, so at scale nothing changes a profile's attributes and no two CRM accounts merge.

## Design

Lane: Standard — new benchmark applications, a changed dataset, changed journey semantics, and re-derived expected files.

### PR 1: shared profile assembly and recent activity (limitations + b)

- Profile assembly becomes one Flow, `cdp_profiles_assemble`, shared by L0 and L1. It reads a scope table `profile_scope(profile_id)` and writes only the scope's profiles to a scratch table; it never reads the previous `profiles`.
  - L0 writes every component as the scope and saves the assembled rows as the whole `profiles` table, so the reference still uses no prior state.
  - L1 writes the affected and merged-away profiles as the scope, and its own Flow merges the assembled rows with the kept ones, as today.
  - The attribute rows are built from the scope's customer ids first (identity map → customer ids → CRM and landed updates), then unpivoted, so L1 never touches untouched customers.
  - Profile-event routing and re-keying stay in separate L0 and L1 Flows, as do identity, events, and the cart window. Only assembly, a pure function of its scope, is shared.
- A strategy names each slot, init included, as a list of flow calls, and each call names the run parameters it takes (`epoch`, `prev_cutoff`, `cutoff`, `window_sec`, `recent_n`, …). The harness binds them by name, so nothing compares flow names.
- New output `profile_activity(profile_id, recency, node, event_id, event_type, event_sec)`: each profile's `recent_n` most recent accepted events, one row per event even when it belongs to several event sources. Ties break by event id. `recent_n` is a run parameter (tiny: 3), recorded in `run.tsv`.
  - Separate Flows: `cdp_activity_full` (L0) and `cdp_activity_incremental` (L1; its init runs `cdp_activity_full`).
  - L0: rank all profile events per profile with `row_number()`.
  - L1: re-key the prior activity rows of merged nodes, add the epoch's new events, and re-rank only the affected profiles. Late events that are older than a profile's current top N never enter.
  - Compared with L0 after every epoch, with a hand-derived `expected/profile_activity.csv`.
- Statistics list every audience from one audience-name model, so an empty audience reports 0. Journey-state counts keep their current behavior (a state with no members has no row); the expected `stats.csv` already reads missing as 0.

### PR 2: generated attribute changes and duplicate accounts (a)

- Attribute updates per known customer, from its own random stream, so a range of people still equals the same range of a whole run:
  - consent changes: email opt-out after an unsubscribe and occasional re-opt-in from a preference center; push opt-out and opt-in on mobile customers;
  - lifecycle moves: `new` → `active` after the first purchase, `active` → `lapsing` after a quiet stretch, `lapsing` → `active` on return;
  - arrival delays like events, including a share that arrives late and out of order, so an older update sometimes lands after a newer one and must not win.
- Duplicate accounts: a small share of known people (assumption: 2%) get a second CRM account with its own customer id, email, and consent, created after the first account and before the origin, and used for email only (it never adds to cart). Mid-horizon, the person logs in with that account on one of their devices, which merges the two components. Per the latest-by-time policy, the newer account's attributes then win on the merged profile; that is intended and exercises re-computation. `truth/identities` maps both accounts to the same person, so identity recall reflects the merge.
- An `email_unsubscribe` event comes with an `email_opt_in = false` update, and a later re-opt-in is an `email_opt_in = true` update.
- New targets with stated assumptions in the manifest: updates per customer per week, the late-update share, and the duplicate-account share. `CdpGenTest` checks them, and the pinned row counts and checksum change in this PR.
- The 100-person CI dataset still runs every strategy and must stay in agreement after every epoch. `CdpGenTest` asserts that it contains at least one duplicate-account merge and one update that arrives after a newer one (and doesn't win); the shares or the CI seed are tuned until it does.

### PR 3: audience-driven journeys (c)

- A journey definition model lists each journey's `entry`, `goal`, and `exit` audiences, so a new journey is a row, not new joins:
  - reminder journey: entry `cart_known`, goal `purchased`;
  - recovery journey: entry `cart_email`, goal `purchased`, exit `unsubscribed`.
- New audiences in `audience_members`:
  - `cart_known`: profiles whose customer has its own cart in the window. The `cart_customers` table, its statistic, and `cart_customers.csv` stay as they are.
  - `purchased`: an `orders` event in the window.
  - `unsubscribed`: an `email_unsubscribe` event later than the profile's latest `email_opt_in` value when that value is true, so a re-opt-in clears it. `cart_email` uses the same rule. Profiles gain the time of their `email_opt_in` value for this.
- A journey keeps its own steps (the reminder journey's wait and reminder; the recovery journey's push/email branch, final email, and frequency cap). Only entry, goal, and exit change. Goal and exit are checked at every cutoff while a customer is active, and the cutoff the goal was first met is recorded in the journey state, so a goal met before the reminder journey's wait ends still converts at its end.
- Semantic changes, re-derived by hand in the expected journey files:
  - Time: "a purchase after entry" becomes "a `purchased` member at a cutoff after entry". A purchase still in the window just before entry counts (see the question below). A late purchase that has already left the window when sealed doesn't count.
  - Identity: the goal counts the whole profile's purchases, including an anonymous device's before login and a merged second account's, not only the customer's own.
- Journeys stay keyed by the profile's customer id, because intents are addressed to customers; anonymous profiles never enter. The prep audit adds a check that no profile has two active rows in one journey, since a second account that entered before its merge would otherwise run the journey twice.

### Docs

- Each PR updates the README (schema, policies, strategies) and the plan's done and not-done lists.

## Alternatives and Why Not?

- **Keep separate L0 and L1 assembly for an independent reference.** The duplicated stages were the limitation; assembly is a pure function of its scope, and the reference stays independent in identity, events, and windows.
- **A model with a scope parameter instead of a scope table.** Models take scalars, not relations, so the scope would still have to come from a table.
- **Rank recent activity by self-join counting instead of `row_number()`.** Quadratic per profile; window functions are supported on every engine the runner uses.
- **One generic journey Flow for both journeys.** Their steps differ (one wait vs. two waits, a branch, and a cap); sharing only entry, goal, and exit gets the audience-driven part without forcing one state machine.
- **Key journeys by profile id.** Merges would have to merge journey states, and intents are addressed to customers anyway.

## Decisions

- A goal met before entry counts while it is still in the window (a pure audience goal), as the user chose.
- Zero statistics rows only for audiences, not journey states, as the user chose.

## Status

- Done: PR 1 (#2860), PR 3 (this PR). PR 2 is covered by the generator chain's #2864.
- Not done: journeys re-entering after exit, hold-until, holdouts, and quiet hours (the survey chain's W5 builds them on PR 3).
