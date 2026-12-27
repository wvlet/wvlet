# cdp-bench W4: erasure and attribute merge policy

## Goals

- Survey row W4: a `deletion_requests` source whose requests erase a person's records mid-run, so every L1 flow has to retract (identity loses nodes and may relabel, all-time attribute partials lose events, profiles and memberships disappear, journeys drop state).
- A `merge_policy` run parameter: latest by event time (today), latest by arrival, or by source priority.

## Design

Lane: Standard (benchmark semantics). The launch prompt fixes the direction (survey row W4) and authorizes auto-merge, so this note is an FYI.

- Schema: `deletion_requests(customer_id, received_at)`, in every dataset. `cdp_init` normalizes it to `deletion_source`; `cdp_offer` lands each epoch's requests into `deletion_landing`.
- Policy: only a customer's first request counts. A request for `c` received at `r` erases the records received at or before `r`: `c`'s CRM record, its attribute updates, its event deliveries (`customer_id = c`), and the anonymous deliveries of the devices `c` was seen on in those deliveries; records received after `r` are kept (a returning customer starts again). It also removes `c`'s journey states (no pending wait issues an intent) and recorded intents. Everything follows from that: keys with no records left leave the identity graph, a component can split or be renamed, its profile, profile events, computed attributes, and memberships go with it (membership changes report the exits), and a later delivery of an erased event is a new delivery.
- Order-free: the erased set at a cutoff is a function of the inputs at the cutoff, so L0 stays a query over its inputs and the oracle computes it from the files.
- Flows: a shared `cdp_erasure` flow runs first in every strategy's prep and records `batch_erasures` and the cumulative `erasures` ledger. Inputs aren't rewritten: models `cdp_crm` and `cdp_attribute_updates` leave out erased CRM rows and updates, and `cdp_events_full` leaves out erased deliveries. L1:
  - events: drop the epoch's erased deliveries from the batch, dedup against accepted events that survive, rewrite `events` without the erased ones, and record `batch_erased_events`;
  - identity: rebuild the prior components that held an erased node from the surviving records (min-label propagation over their nodes), then merge the epoch's links as today; `identity_rebuilt` names the old and new profiles of rebuilt components;
  - profiles: the scope adds the rebuilt profiles; profile events drop erased ids;
  - computed attributes: rebuilt profiles recompute their all-time partials from their events instead of moving or adding state;
  - audiences: the scope adds the rebuilt profiles; `L1-retract`'s cart window recomputes the keys of erased carts;
  - journeys (shared): drop the erased customers' states and intents before stepping.
- Merge policy: `cdp_profiles_assemble(merge_policy)` ranks each attribute's records by event time (`event_time`), arrival (`arrival`, the CRM record arriving at its `created_at`), or source then event time (`source_priority`: attribute updates over the CRM); ties keep the greatest value; `email_opt_in_sec` stays the winning record's event time. A run parameter in `run.tsv`.
- Statistics: `erased_customers`.
- Generator: deletion requests at a rate per known customer and week (`WVLET_CDP_BENCH_DELETION_RATE`), from each person's own stream so other values don't move; the CI dataset gets a few.
- Tests: tiny gains one request (`c003` at 11:45, epoch 6): `c:c003` loses its smallest node and becomes `c:c007`, `last_seen` retracts, `c003`'s journey state and reminder go; expected files re-derived by hand. Merge-policy variants of tiny (an older update for `c005` plus the late `lapsing` update of `c004`) give a different profile under each policy. The oracle implements erasure and every policy.

## Alternatives and Why Not?

- **Delete rows with a Flow stage.** A stage can't end with `delete` (a top-level `delete` works), so erasure would need a Flow language change; L1 rewrites `events` with `save to` like `profile_events` already, and the delete stage is a follow-up.
- **Purge the input tables.** Rewriting `landing`, `snapshot_events`, and `customers` in every epoch of every strategy costs more than filtering them by a small ledger.
- **Erase the whole identity component.** It would erase other people merged by a shared key; W7's merge protection is where that is handled.
- **Keep recorded intents.** A returning customer could re-enter and get a second intent for the same action, which the journey audit forbids.
