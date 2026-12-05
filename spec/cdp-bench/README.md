# cdp-bench

cdp-bench is a customer-data application benchmark for Wvlet: synthetic profiles and events, a clock of epochs, and Wvlet Flows that keep incremental application state in an L-Store database. The plan and its gates are in [`plans/2026-12-04-cdp-bench.md`](../../plans/2026-12-04-cdp-bench.md); the test is `CdpBenchTest` (`./sbt "runnerJVM/testOnly *CdpBenchTest"`).

## Layout

- `flows/cdp_bench.wv`: the Flows. `cdp_init` normalizes a loaded dataset, `cdp_offer` lands an epoch's arrivals (the source simulator), `cdp_prep_incremental` and `cdp_prep_full` prepare an epoch, and `cdp_journey` runs the journey and its statistics.
- `tiny-v2/`: the tiny fixture, version 2. Its files never change; a changed fixture is a new folder.
- `tiny-v2/expected/`: the expected state after each epoch, derived by hand from the fixture and the policies below for the run parameters of the tiny run (30-minute epochs from 09:00, 60-minute window and wait), not from Wvlet output.
- `tiny-v2/truth/`: hidden ground truth (which person each identity key belongs to). No Flow reads it; it is for scoring identity resolution later.

## Dataset schema

Every dataset, tiny or generated, has the same tables with the same columns. The tiny fixture stores them as CSV files; generated datasets will store them as Parquet with a manifest, and the driver binds either to the same raw tables. Times are UTC `yyyy-MM-dd HH:mm:ss`; empty fields are null.

- `customers.csv`: known customers from a CRM: `customer_id`, `email`, `phone`, `country`, `time_zone`, `signup_channel`, `lifecycle_stage`, `email_opt_in`, `push_opt_in`, `created_at`.
- `snapshot_events.csv`: the history before the run, already sealed.
- `stream_events.csv`: the arrivals during the run, in any order. Each row is one delivery: a retry repeats the row with a later `received_at`.
- Event columns: `event_id`, `anonymous_id` (a cookie or device id), `customer_id` (null until the visitor logs in), `session_id`, `source` (`web`, `ios`, `android`, `email`, …), `event_type` (`page_view`, `add_to_cart`, `purchase`, `login`, `email_click`, …), `product_id`, `amount`, `currency`, `event_time`, `received_at`.

The clock isn't part of a dataset: the driver generates it from the run's origin, interval, and number of epochs, so one stream replays at any interval.

## Tiny fixture v2

- Six customers (`c001`–`c006`) and seven devices, one of them anonymous until it logs in; six snapshot events and sixteen stream deliveries over 09:00–12:00 on 2026-03-02.
- The stream holds a retry within an epoch (`e101` at 09:06 and 09:20), a replay in a later epoch (`e101` at 09:40), a late mobile event (`e106`, event time 09:29:40, received in epoch 2), an anonymous cart (`e112`) whose device logs in later (`e113`), an email click, an empty tick (epoch 3), and an arrival after the horizon (`e111` at 12:05).

## Run parameters

A run records its dataset (`fixture_id`, folder), clock (`origin`, `interval_sec`, `epochs`), and policy parameters (`window_sec`, `wait_sec`) in `run.tsv` next to `metrics.tsv`. Policy windows are run parameters so an interval sweep can choose windows that keep outputs comparable across intervals.

## Policies

- Sealing: epoch `b` seals the deliveries with `prev_cutoff < received_at <= cutoff`. An event's time doesn't decide its epoch.
- Duplicates: a delivery with an event id that was already accepted is dropped. The first delivery wins. Payloads of one id never conflict.
- Late events: accepted, and counted as late when `event_time <= prev_cutoff` of the epoch that seals them.
- Cohort: known customers (`customer_id` not null) with an `add_to_cart` event in `(cutoff - window, cutoff]`. Anonymous events are accepted and counted, but don't enter the cohort until identity resolution exists. Members leave as the window slides past their events.
- Journey: a cohort member not yet in the journey enters at the cutoff and waits `wait`. When the wait expires (`wait_until <= cutoff`), a purchase after entry makes the customer `converted`; otherwise it becomes `reminded` and gets one `reminder` intent. Customers enter once, and leaving the cohort doesn't remove a customer from the journey. `exited_sec` is -1 until a customer exits.
- Statistics, per epoch: accepted events, sealed deliveries, late events, cohort size, customers per journey state, and intents so far. Duplicates are sealed deliveries minus accepted stream events.

## Epoch protocol

Epochs run one at a time; an epoch is never skipped. Before the first epoch, one block loads the dataset's files and the generated clock into `raw_*` tables and `clock`, and `cdp_init` normalizes them.

1. `cdp_offer` lands the epoch's arrivals (the upstream system, not a measured step).
2. Prep: one `transaction { … }` block runs the prep flow and audits it, and commits at version `Vprep(b)`. It refuses an epoch that is already prepared.
3. Journey: one block runs `cdp_journey` against the database as of `Vprep(b)`, whose journey state is the one of `Vjourney(b-1)`, and commits the state, intents, statistics, and batch progress at `Vjourney(b)`. It refuses an epoch that isn't prepared or already ran.

A failed stage or audit publishes nothing. The full-recompute arm runs the same protocol in its own database, with its own journey state.
