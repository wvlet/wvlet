# cdp-bench

cdp-bench is a customer-data application benchmark for Wvlet: synthetic profiles and events, a clock of epochs, and Wvlet Flows that keep incremental application state in an L-Store database. The plan and its gates are in [`plans/2026-12-04-cdp-bench.md`](../../plans/2026-12-04-cdp-bench.md); the test is `CdpBenchTest` (`./sbt "runnerJVM/testOnly *CdpBenchTest"`).

## Layout

- `flows/cdp_bench.wv`: the Flows. `cdp_init` loads the snapshot, `cdp_offer` lands an epoch's arrivals (the source simulator), `cdp_prep_incremental` and `cdp_prep_full` prepare an epoch, and `cdp_journey` runs the journey and its statistics.
- `tiny-v1/`: the tiny fixture, version 1. Its files never change; a changed fixture is a new folder.
- `tiny-v1/expected/`: the expected state after each epoch, derived by hand from the fixture and the policies below, not from Wvlet output.

## Tiny fixture v1

- Six profiles (`p1`–`p6`), six snapshot events, and thirteen stream arrivals.
- Logical time is integer minutes from the fixture origin; snapshot events are at or before 0.
- `clock.csv`: six epochs of 30 minutes, cutoffs 30 to 180. Snapshot scale, arrival stream, interval, horizon, and lateness are separate inputs: the stream doesn't depend on the interval.
- The stream holds a duplicate within an epoch (`e101` at 6 and 20), a replay in a later epoch (`e101` at 40), a late event (`e106`, event time 29, arrives in epoch 2), an empty tick (epoch 3), and an arrival after the horizon (`e111` at 185).

## Policies

- Sealing: epoch `b` seals the arrivals with `prev_cutoff < arrival_min <= cutoff`. An event's time doesn't decide its epoch.
- Duplicates: an arrival with an event id that was already accepted is dropped. The first arrival wins. v1 has no conflicting payloads for one id.
- Late events: accepted, and counted as late when `event_min <= prev_cutoff` of the epoch that seals them.
- Cohort: profiles with an `add_to_cart` event in `(cutoff - 60, cutoff]`. Members leave as the window slides past their events.
- Journey: a cohort member not yet in the journey enters at the cutoff and waits 60 minutes. When the wait expires (`wait_until_min <= cutoff`), a purchase after entry makes the profile `converted`; otherwise it becomes `reminded` and gets one `reminder` intent. Profiles enter once, and leaving the cohort doesn't remove a profile from the journey. `exited_min` is -1 until a profile exits.
- Statistics, per epoch: accepted events, sealed arrivals, late events, cohort size, profiles per journey state, and intents so far. Duplicates are sealed arrivals minus accepted stream events.

## Epoch protocol

Epochs run one at a time; an epoch is never skipped.

1. `cdp_offer` lands the epoch's arrivals (the upstream system, not a measured step).
2. Prep: one `transaction { … }` block runs the prep flow and audits it, and commits at version `Vprep(b)`. It refuses an epoch that is already prepared.
3. Journey: one block runs `cdp_journey` against the database as of `Vprep(b)`, whose journey state is the one of `Vjourney(b-1)`, and commits the state, intents, statistics, and batch progress at `Vjourney(b)`. It refuses an epoch that isn't prepared or already ran.

A failed stage or audit publishes nothing. The full-recompute arm runs the same protocol in its own database, with its own journey state.
