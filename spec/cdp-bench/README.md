# cdp-bench

cdp-bench is a customer-data application benchmark for Wvlet: synthetic customers and events, a clock of epochs, and Wvlet Flows that keep incremental application state in an L-Store database. The plan and its gates are in [`plans/2026-12-04-cdp-bench.md`](../../plans/2026-12-04-cdp-bench.md); the tests are `CdpBenchTest` and `CdpGenTest` (`./sbt "runnerJVM/testOnly *CdpBenchTest *CdpGenTest"`).

## Terms

The terms are generic; other CDPs name the same things differently.

- Unified profile (`profiles`): one identity-resolved person, the population audiences select from. Elsewhere: unified profile, customer profile, unified individual, parent segment, or parent model.
- Attribute source: a table of per-customer values with a time (the CRM, `attribute_updates`). Elsewhere: traits or profile attributes.
- Event source and profile events (`profile_events`): timestamped records keyed by profile, by source. Elsewhere: events, experience events, behaviors, or event models.
- Audience (`audience_members`): the profiles that satisfy a rule. Elsewhere: audience or segment.
- Membership change (`audience_changes`): a profile that entered or exited an audience since the previous epoch. Elsewhere: audience entry and exit, segment membership delta, or audience diff.
- Cart customers (`cart_customers`): known customers with a cart of their own in the window, the entry set of the reminder journey. Not an audience: it is keyed by customer id, not by profile.
- Cutoff: the data timestamp of an epoch. Epoch `b` sees exactly the deliveries and attribute updates received at or before its cutoff, and every policy window is measured back from it; wall-clock time never enters a result. Elsewhere: batch watermark, as-of time, or snapshot time.
- Computed attribute (`profile_attributes_computed`): a per-profile value derived from its events, such as a windowed count or the last event time, maintained like a stored attribute. Elsewhere: computed trait, calculated attribute, or derived attribute.
- Merge policy (`merge_policy`): the rule that picks an attribute's value when sources or merged customers disagree: latest by event time, latest by arrival, or by source priority. Elsewhere: survivorship rule, attribute precedence, or timestamp-ordered and dataset-precedence merge.
- Erasure (`deletion_requests`): a customer's request that its records be deleted; the records go from every table, and later records start over. Elsewhere: deletion request, right to erasure, or profile deletion.
- Freshness (planned): how far a published output lags the data it reflects: pipeline lag from arrival to commit, and end-to-end lag from event time to commit. Elsewhere: data latency or staleness.
- Reaction time (planned): the time from an event's arrival to the journey decision it causes (an entry, exit, or intent). Elsewhere: time to action or activation latency.
- Target lag (planned): the freshness a run promises; a run reports how often each epoch met it. Elsewhere: refresh target or freshness SLA.
- Re-entry (planned): whether, how often, and after what delay a profile may enter a journey again after leaving it. Elsewhere: re-enrollment.
- Holdout (planned): a deterministic share of a journey's entrants that receive no actions, kept to measure the journey's effect. Elsewhere: control group or global control.

## Layout

- The Flows and models, one `.wv` file each (named without the `cdp_` prefix), grouped by job like `spec/tpch` and `spec/tpcds`. A file uses the models of other folders, so compile it with all six folders in scope, as the driver does (each step's statements compile together with every file).
  - `pipeline/`: `cdp_init` normalizes a loaded dataset and `cdp_offer` lands an epoch's arrivals (the source simulator). Every strategy's prep starts with `cdp_erasure`, which records the epoch's erasures; `cdp_crm` and `cdp_attribute_updates` are the inputs no erasure removed. The events (`cdp_events_full`, `cdp_events_incremental`), and `cdp_progress`, the last flow of each step.
  - `unify/`: identity (`cdp_identity_full`, `cdp_identity_incremental` over `cdp_identity_nodes` and `cdp_identity_edges`), and `cdp_identity_score` and `cdp_identity_partition`, which score identity against the truth.
  - `audience/`: unified profiles and profile events (a scope flow, `cdp_profile_scope_full` or `cdp_profile_scope_incremental`, then the shared `cdp_profiles_assemble`, then `cdp_profiles_full` or `cdp_profiles_incremental`) and computed attributes (a partials flow, `cdp_attribute_partials_full` or `cdp_attribute_partials_incremental`, then the shared `cdp_attributes_finalize`, then `cdp_attributes_full` or `cdp_attributes_incremental`; L1's init seeds its state with `cdp_attribute_state_init`).
  - `segment/`: the cart window (`cdp_window_scan`, `cdp_window_retract`, `cdp_window_init`), and the cart customers, audiences, and membership changes (a scope flow, `cdp_audience_scope_full` or `cdp_audience_scope_incremental`, then the shared `cdp_audiences_evaluate`, then `cdp_audiences_full` or `cdp_audiences_incremental`); `cdp_audience_candidates` counts candidate conditions for generated audiences.
  - `journey/`: `cdp_journey` (the reminder journey) and `cdp_recovery` over their audiences (`cdp_journey_audiences`), and `cdp_intent_due`, the due time of each intent for the reaction time.
  - `stats/`: `cdp_stats`, or the `cdp_epoch_stats` model when read lazily.
- `oracle/epoch.sql`: the independent oracle, the policies below as hand-written DuckDB SQL (see [Oracle](#oracle)).
- `tiny/`: the tiny fixture. Until a first release it is extended in place, with its expected files re-derived by hand.
- `tiny/expected/`: the expected state after each epoch, derived by hand from the fixture and the policies below for the run parameters of the tiny run (30-minute epochs from 09:00, 60-minute window and wait, at most one intent per customer in 60 minutes), not from Wvlet output: cart customers, journey state, intents, statistics, identity components and scores, profiles, profile events, computed attributes (times as `HH:mm:ss`, a most frequent value as `value:count`), audience members and membership changes, and recovery journey state and intents.
- `tiny/truth/`: hidden ground truth (which person each identity key belongs to). No workload Flow reads it; the driver loads it as `truth_identities` and scores identity resolution with it.

## Dataset schema

Every dataset, tiny or generated, has the same tables with the same columns. The tiny fixture stores them as CSV files; generated datasets store them as folders of Parquet files with a manifest, and the driver binds either to the same raw tables (`<table>.csv`, `<table>.parquet`, or a `<table>/` folder, in that order). Times are UTC `yyyy-MM-dd HH:mm:ss`; empty fields are null.

- `customers.csv`: known customers from a CRM: `customer_id`, `email`, `phone`, `country`, `time_zone`, `signup_channel`, `lifecycle_stage`, `email_opt_in`, `push_opt_in`, `created_at`.
- `attribute_updates.csv`: attribute changes arriving during the run, in any order (for example from a preference center): `customer_id`, `lifecycle_stage`, `email_opt_in`, `push_opt_in`, `updated_at`, `received_at`. A null field leaves that attribute unchanged.
- `deletion_requests.csv`: erasure requests arriving during the run: `customer_id`, `received_at`.
- `snapshot_events.csv`: the history before the run, already sealed.
- `stream_events.csv`: the arrivals during the run, in any order. Each row is one delivery: a retry repeats the row with a later `received_at`.
- Event columns: `event_id`, `anonymous_id` (a cookie or device id), `customer_id` (null until the visitor logs in), `session_id`, `source` (`web`, `ios`, `android`, `email`, …), `event_type` (`page_view`, `product_view`, `add_to_cart`, `checkout`, `purchase`, `login`, `logout`, `email_send`, `email_open`, `email_click`, `email_unsubscribe`, `push_send`, `push_open`), `product_id`, `amount`, `currency`, `event_time`, `received_at`.

The clock isn't part of a dataset: the driver generates it from the run's origin, interval, and number of epochs, so one stream replays at any interval.

## Tiny fixture

- Seven customers (`c001`–`c007`) and seven devices, one of them anonymous until it logs in; seven snapshot events, seventeen stream deliveries, and three attribute updates over 09:00–12:00 on 2026-03-02.
- The stream holds a retry within an epoch (`e101` at 09:06 and 09:20), a replay in a later epoch (`e101` at 09:40), a late mobile event (`e106`, event time 09:29:40, received in epoch 2), an anonymous cart (`e112`) whose device logs in later (`e113`), an email click, an empty tick (epoch 3), and an arrival after the horizon (`e111` at 12:05).
- `c007` is a second CRM account of the person behind `c003`. It logs in on `c003`'s device in epoch 5 (`e115`), so profile `c:c007` and its email event are re-keyed into `c:c003`, whose attributes then come from the newer of the two records.
- Attribute updates: `c006` withdraws push consent in epoch 4; `c004` becomes `active` at 11:20 (epoch 5), and an older update saying `lapsing` (11:05) arrives late in epoch 6 and doesn't win by event time. With its 11:50 cart, `c004` joins `cart_email` in epoch 6.
- Erasure: `c003` asks for erasure at 11:45 (epoch 6). Its CRM record and events go; its device stays, linked to `c007` by `c007`'s login, so the component `c:c003` becomes `c:c007` with `c007`'s own attributes, its `last_seen` falls back to 11:10, and `c003`'s journey state and reminder are removed.

## Generated datasets

The generator (`CdpGen`, test scope next to the harness) writes datasets of any scale in the same schema. Data folders are generated, never committed.

- Generate: `WVLET_CDP_BENCH_SF=1 ./sbt "runnerJVM/testOnly *CdpBenchGenerate"` writes `target/cdp-bench-sf1/`, or `<root>/cdp-bench-sf1/` with `WVLET_CDP_BENCH_ROOT=<root>` (bench hosts). Without `WVLET_CDP_BENCH_SF` the class does nothing. Optional: `WVLET_CDP_BENCH_SEED` (default 1), `WVLET_CDP_BENCH_RATE` (behavioural events per day), `WVLET_CDP_BENCH_HORIZON_DAYS` (default 7), the lateness knobs `WVLET_CDP_BENCH_OOO_GROUP` (default 1), `WVLET_CDP_BENCH_DELAYED_SHARE` and `WVLET_CDP_BENCH_DELAY_SEC` (default 0.005 and 21600), and `WVLET_CDP_BENCH_TAIL_SHARE` (default 0.001), and `WVLET_CDP_BENCH_DELETION_RATE` (deletion requests per known customer and week, default 0.001).
- Layout: `customers/`, `attribute_updates/`, `deletion_requests/`, `snapshot_events/`, `stream_events/`, and `truth/identities/`, each a folder of Parquet files (one per block of 10K people), plus `manifest.json`.
- Fixture ID: `cdp-bench-sf<n>-s<seed>`, with `-r<events per day>`, `-h<days>`, `-g<out-of-order group>`, `-d<delayed share>x<delay sec>`, `-t<tail share>`, and `-x<deletion rate>` when those aren't the defaults. Until a first release the ID carries no generator version: `CdpGenTest` pins the row counts and checksum of the CI dataset, so a change to generated values updates them in the same PR. The harness refuses a folder whose manifest names another fixture, and a Parquet folder without a manifest.
- Manifest: the fixture ID and parameters, row counts, a SHA-256 checksum of all rows, the outage windows, observed statistics, and the target statistics with their sources.
- Determinism: each person draws from a random stream seeded by (seed, person); outages and campaigns from streams seeded by the seed alone. A range of people generated alone equals the same range of a whole run, and values don't depend on the machine (SplitMix64, `StrictMath`).
- Scale: sf1 is 1M people and about 10M historical events (7 behavioural events per person over 90 days, plus messages); sf10 and sf100 are proportional. The default arrival rate is the history's daily rate; it is a separate parameter, so a run can use a denser stream than the snapshot's scale.
- CI generates only 100 people (`sf0.0001`, 300 events per day, deletion rate 0.05 so a few customers ask for erasure) to files and runs them through every strategy; it checks calibration targets on 10K people generated in memory.

### Model

- People: 70% are known customers with a CRM record, an email (90%), and a phone (50%); the rest stay anonymous. Each person has one to three devices (`web`, `ios`, `android`) with stable anonymous ids. A device is anonymous until it logs in: its first session after its login time starts with a `login` event, and later events carry the customer id. Further devices log in weeks after sign-up, so some log in during the horizon.
- Activity: a lognormal weight per person (mean 1, sigma 1.2), so most people are quiet and a few are very active. Sessions follow a daily cycle in the person's local time and are busier at weekends.
- Sessions: a landing `page_view`, product views (Zipf popularity over 20K products), then `add_to_cart` → `checkout` → `purchase` with the funnel rates below. Purchases carry an amount in the market's currency.
- Messages: a weekly email campaign to opted-in customers (`email_send`, `email_open`, `email_click`, `email_unsubscribe`, which ends later sends) and a weekly push campaign to a mobile device of customers with push consent (`push_send`, `push_open`).
- Identity conflicts (G1). People 2h and 2h + 1 form a household, whose own random stream decides whether the second logs in on the first's main device (some of those sessions stay anonymous, and half of the logged-in ones end with a `logout`) and whether the second's CRM record shows the first's email. A phone number's own stream (seeded by its first owner) decides whether it is recycled to another customer, whose CRM record then shows it. Some customers type a junk email (`test@example.com`, …) or phone (`0000000000`, …) into the CRM. Some customers have a second CRM account, created later, that one of their devices logs in to (in the history or the horizon). Web cookies are cleared about monthly: the device gets a new anonymous id, is logged out, and logs in again on 30% of its later sessions. Each conflict entity draws from its own stream, so a range of people still equals the same range of a whole run.
- Truth: a key belongs to the person who owns it: every device of a person (a household member may use one its owner never does), the cookies it churned to, the person's own email and phone, and both CRM accounts with their emails. A shared or recycled key keeps its first owner, and a junk value belongs to no one, so identity merges people and precision falls below 1.
- Attribute updates: preference-center changes during the horizon (about 0.05 per customer per week, each toggling a consent or moving the lifecycle stage), an `email_opt_in = false` update with each unsubscribe in the horizon, a preference recorded at sign-up that arrives late and ties the CRM record's `created_at`, and two sources that record different stages in the same second. Most arrive within two minutes; 10% arrive 1–24 hours late, so some arrive after a newer update.
- Arrivals: each delivery arrives at event time + a delay, never at a clock time. 90% of deliveries arrive within a minute, 9% within 30 minutes, and 1% within hours; 12% of mobile sessions upload as one batch 1–12 hours after the session. 1.2% of events are retried (a quarter of those twice). Three outage windows per week (20–120 minutes) hold deliveries back and release them in a burst after the window, which gives empty ticks and a backlog at small intervals. History events that arrive after the origin are late stream events.
- Lateness knobs (G2): 0.5% of events are held back a further 6 hours (`delayed_share`, `delay_sec`), and 0.1% arrive one to three days late, later than any policy window (`tail_share`). With an out-of-order group above 1, the deliveries of each group of a session's events are shuffled among them, never before an event's own time.
- Device clocks: 5% of mobile devices run fast or slow (normal, sigma 15 minutes). The recorded `event_time` carries the offset, capped at the first delivery as collectors do; delays and arrivals follow the true time.
- Bots: 0.1% of people are crawlers, one anonymous web device with a session a day around the clock of six views 2 seconds apart, never a cart. They don't count in the funnel statistics.
- Deletion requests: each known customer asks for erasure at the deletion rate, at a uniform time in the horizon, drawn from the person's own stream, so the rate moves no other value.
- Correlated attributes: market fixes country, time zone, and currency; lifecycle follows history activity; push opt-in is 55% for people whose main device is an app and 30% for web-first people.
- Horizon: 7 days from Monday 2026-03-02 00:00 UTC by default; the snapshot holds the 90 days before it, already sealed.

### Targets

The manifest lists each target with its tolerance and source; `CdpGenTest` checks them. Published figures are aggregates cited by the numbers they report; no rows of any dataset were read or copied, and nothing is downloaded. The rest are stated assumptions of this model.

| Statistic | Target | Source |
| --- | --- | --- |
| Sessions with an add-to-cart | 7% | [Littledata](https://www.littledata.io/average-website-performance) (7.6% median), [Dynamic Yield via Smart Insights](https://www.smartinsights.com/ecommerce/ecommerce-analytics/ecommerce-conversion-rates/) (6.8%) |
| Carts that purchase | 30% | [Baymard Institute](https://baymard.com/lists/cart-abandonment-rate): 70.22% average cart abandonment |
| Checkouts that purchase | 46% | Littledata: 46% median checkout completion |
| Session conversion | 2.1% | Littledata (1.4% median), Dynamic Yield (2.9%) |
| Email open / click / unsubscribe per send | 35.6% / 2.6% / 0.22% | [Mailchimp benchmarks](https://mailchimp.com/resources/email-marketing-benchmarks/), all industries |
| Push opt-in / direct open | 50% (55% app-first, 30% web-first) / 3.2% | [Airship 2025 benchmarks](https://growth.airship.com/rs/313-QPJ-195/images/Airship-2025-Push-Notification-Benchmarks-EN.pdf): medians 49–60% and 3.1–3.4% |
| Known customers, email opt-in | 70%, 60% | assumption |
| Anonymous-only active people | 25% | assumption |
| Snapshot events per person | 10 | the sf1 scale (10M events) |
| Events of the most active 10% | 45% | assumption (heavy-tailed activity) |
| Delays within 1 / 30 minutes, mobile batches | 83% / 92%, 5% | assumption |
| Duplicate deliveries | 1.5% | assumption |
| Known customers with a duplicate account / a shared household device / a shared email / a recycled phone | 3% / 4% / 1.6% / 1.05% | assumption |
| Junk CRM emails / phones | 0.5% / 1% | assumption |
| Cookie churns per web device per month | 1 | assumption |
| Attribute updates per customer per week, late (over an hour) | 0.065, 16% | assumption |
| Events over a day late, from a skewed clock, from bots | 0.1%, 2.5%, 5% | assumption |

## Run parameters

A run records its dataset (`fixture_id`, folder), clock (`origin`, `interval_sec`, `epochs`), policy parameters (`window_sec`, `wait_sec`, `cap_sec`, `cap_count`, `merge_policy`), the number of `audiences` and computed `attributes`, `target_lag_sec`, reference, and strategies (each with its level and Flows) in `run.tsv`. `merge_policy` (default `event_time`) is one of `event_time`, `arrival`, or `source_priority` (see Unified profiles under [Policies](#policies)). Policy windows are run parameters so an interval sweep can choose windows that keep outputs comparable across intervals. `target_lag_sec` (default: twice the interval) bounds how stale a stage's output may get.

## Audience rules

`audience_rules` holds one row per value of a condition: `audience`, `grp`, `cond`, `kind`, `negate`, `attribute`, `value`, `event_source`, `event_type`, `window_sec`, `min_count`, `ref`, `key_type`, `after_attribute`. The driver writes it at init; no workload Flow changes it.

- An audience is an Or of its groups (`grp`), a group an And of its conditions (`cond`), and a condition matches when any of its rows does. `negate` flips a condition.
- `attribute`: the profile's `attribute` (`lifecycle_stage`, `country`, `email_opt_in`, or `push_opt_in`, as text) equals `value`; list several rows to allow several values.
- `events`: at least `min_count` profile events of `event_source` (empty: any source, each event once) and `event_type` (empty: any type) in `(cutoff - window_sec, cutoff]`, or ever when `window_sec` is 0. When set, only events whose identity key is of `key_type` (`customer_id` or `anonymous_id`) count, and only events later than the time of the profile's `after_attribute` value (`email_opt_in`; every event when it has no value).
- `computed`: the profile's computed `attribute` (see [Computed attributes](#computed-attributes)) has the text value `value`, or, when `value` is empty, a number of at least `min_count`.
- `audience`: a member of `ref`, which must be an audience without references, so evaluation takes two levels.
- Every group has a positive condition, so no audience needs the whole population; the driver refuses rules that break these limits.
- The number of audiences is a run parameter, `audiences` (default 7: the base audiences; the sweep reads `WVLET_CDP_BENCH_AUDIENCES`). Beyond the base seven, the driver curates audiences `g001`, `g002`, … from the dataset: after init, `cdp_audience_candidates` counts the identity keys (a stand-in for profiles) that meet each candidate condition at the origin (each attribute value; event counts per event source and type in the last day, week, 30 days, or ever, at thresholds 1 to 50). Audience `i` targets a share log-spaced from 0.1% to 30% and takes the closest unused definition of its family, cycling through one event count, an attribute and an event count, an Or of two event counts, one attribute, and an earlier generated audience without an event count. Shares of compound audiences assume independent conditions (so a compound never pairs two thresholds of one event source, type, and window), and sizes are approximate. A dataset too small to give every audience its own definition is refused. Counts come from the snapshot, so a stream denser than the history (the CI dataset's 300 events per day) makes windowed audiences larger than their targets. The same dataset always gets the same rules.

## Computed attributes

`computed_attribute_defs` holds one row per computed attribute: `attribute`, `function`, `event_source`, `event_type`, `field`, `window_sec`. The driver writes it at init (the base definitions over the run's `window_sec` unless the run gives others); no workload Flow changes it.

- An attribute's matching events are the profile events of `event_source` (empty: any source, each event once) and `event_type` (empty: any type) in `(cutoff - window_sec, cutoff]`, or ever when `window_sec` is 0.
- Functions: `count`, `first_time` and `last_time` (event times), `sum` (of `amount` in cents, in the event's currency as is), `distinct_count` and `most_frequent` (of `field`: `product_id`, `event_type`, or `currency`). `most_frequent` gives the value (`text_value`) and its count (`num_value`); ties go to the smallest value.
- `profile_attributes_computed(profile_id, attribute, num_value, text_value)` has a row when at least one event matches, with an amount or a value of `field` for the functions that read one. Values are integers and times are epoch seconds, so engines agree exactly; `text_value` is empty except for `most_frequent`.
- Base attributes, one per function and both window kinds: `orders_ever` (count of `orders`), `spend_ever` (sum over `orders`), `first_seen`, `last_seen`, `products_ever` (distinct `product_id`), all time; `carts_window` (count of `add_to_cart`) and `top_product` (most frequent `product_id`) in the run's window.
- Initialization phase: before the first epoch, L1's init computes every attribute over the snapshot (the backfill) and keeps the all-time partials as its state; the init step's metrics and maintenance rows time and size it.

## Metrics

Each run writes, next to `run.tsv` under `target/cdp-bench/<run>/`:

- `metrics.tsv`: per strategy, epoch, and step (init, offer, prep, journey, lazy stats), compile and execute time, status, process CPU-seconds, peak heap, and the database's version.
- `scores.tsv`: per strategy and epoch, identity precision, recall, and F1, and the partition scores: persons and components over the mapped keys, persons split across components, components merging persons, persons whose keys are exactly one component, and whether the partition is exact.
- `flows.tsv`: every flow run's wall time and each stage's state, time, and output rows, read from the arm's own flow-run records under `<arm>-work/`.
- `state.tsv`: per epoch, arrivals, accepted events, events in state, bytes on disk of the database and warehouse, and the head version.
- `freshness.tsv`: per strategy, epoch, and stage (`prep`, `journey`), the accepted events, queue delay, commit time after the cutoff, the stage's maximum lag, whether it met the target, pipeline lag and end-to-end lag at p50/p95/p99, and the journey's intents with their reaction time at p50/p95/p99.
- `freshness_summary.tsv`: per strategy and stage, the target hit rate, the largest queue delay, and the lags and reaction times pooled over the run.
- `maintenance.tsv`: per strategy, epoch, step, and output table, the refresh action, rows inserted, deleted, and carried, total rows, state bytes, versions, and the step's CPU-seconds and peak heap.

Definitions:

- Replay clock: a run replays a recorded stream, so times are on the dataset's clock. Epoch `b` is ready at its cutoff and starts when the previous epoch's journey has committed (the queue delay, or backlog); prep commits after its measured duration (compile and execute), and the journey after its own.
- Pipeline lag: a stage's commit time − an accepted event's `received_at`. End-to-end lag: commit time − `event_time`. Both are over the events the epoch accepted. Elsewhere: freshness or latency, with pipeline lag as local lag and end-to-end lag as global lag.
- Maximum lag: commit time − the previous cutoff, how stale the stage's output was just before the commit. An epoch meets the target lag when it is at most `target_lag_sec`. Elsewhere: target lag, lag target, or freshness SLA.
- Reaction time: the journey's commit time − when each of its intents became due (the end of the wait it closes). Entries aren't timed: which cart made a customer eligible isn't defined once identities merge.
- Refresh action: `reinitialize` (built at init), `full` (recomputed by the flow), `incremental` (maintained), or `no_data` (a maintained table in an epoch that sealed nothing). The journeys are always `incremental`: their timers fire in empty epochs too. Elsewhere: refresh action or refresh mode.
- Rows inserted, deleted, and carried count physically, from the table's L-Store data files before and after the step: rows in added, removed, and kept files. A `save to` rewrites a table even when few rows change, which `rows_carried` shows. State bytes are the live files' bytes; versions are the table versions the run created.
- CPU-seconds and peak heap are the JVM process's during the step; the flows of a step share one transaction block, so every table of a step repeats them (`flows.tsv` has each flow's wall time). Peak heap sums the heap pools' peaks, including garbage not yet collected: an upper bound.

## Interval sweep

`WVLET_CDP_BENCH_SWEEP=all ./sbt "runnerJVM/testOnly *CdpBenchSweep"` runs every strategy over one dataset at 7d, 2d, 24h, 1h, 30m, 5m, and 1m (or a comma list such as `24h,1h`); without the variable the class does nothing. The dataset is the CI one unless `WVLET_CDP_BENCH_SF` (and the generator's other variables) name another, generated when missing.

- Policy at every interval: cart window 24h, frequency cap 24h, journey wait `max(1h, interval)`.
- Horizon: the dataset's 7 days at 7d, 24h, 1h, and 30m; 6 days at 2d; 1 day at 5m; 6 hours at 1m. Override with `WVLET_CDP_BENCH_SWEEP_HORIZON=1m=6h,5m=1d`. The 7d and 2d intervals batch most of the horizon at once, for large change-set fractions.
- Every strategy is checked against `L0` after every epoch by a fingerprint of each output table (row count and a sum of row hashes over the values as text) and the statistics; a disagreement fails the run.
- `WVLET_CDP_BENCH_STRATEGIES=L1` limits the strategies (`L0` always runs); `WVLET_CDP_BENCH_SWEEP_KEEP=1` keeps the databases, which are deleted after each interval by default.
- Output: each interval's TSV files (freshness and maintenance included) under `target/cdp-bench/<sweep>/<interval>/`, and `summary.md` and `sweep.tsv` after every interval: per strategy and application, init, epoch 1, steady median, and per-stream-hour cost; ratios to `L0` with their geometric mean; the crossover interval; the sustainable rate; and the crossover change-set fraction.
- Sustainable rate: `k*` is the largest speed-up of the recorded stream at which the steady epochs (from epoch 2) take at most the interval at p95 and the backlog stays under one interval, computed on the replay clock from the measured epoch costs. Arrivals come `k*` times faster while each batch stays the same, so one run gives the answer without re-running at other rates. The report gives the maximum epochs per hour and arrivals per second at `k*`, says whether the run's own interval is sustained (`k* >= 1`), and names the bottleneck application (the lowest `k*` of its own flows). A denser stream changes the batches: sweep another dataset with `WVLET_CDP_BENCH_RATE`.
- Crossover change-set fraction: a cell's change-set fraction is the median over steady epochs of the epoch's accepted events over the events in state. Per application and incremental strategy, the crossover is the fraction where the steady cost ratio to `L0` reaches 1, interpolated on log fraction between the cells around it; `> f` means the strategy wins at every fraction run.
- Report: `WVLET_CDP_BENCH_SWEEP_REPORT=<sweep dir>,<sweep dir> ./sbt "runnerJVM/testOnly *CdpBenchSweep"` runs nothing and merges the `sweep.tsv` of finished sweeps (other scales or arrival rates) into `target/cdp-bench/report-<time>/report.md` and `report.tsv`: application × strategy × interval × scale. The geometric mean of the steady ratios is shown only next to the per-application ratios.

## Oracle

`CdpOracle` runs [`oracle/epoch.sql`](oracle/epoch.sql) in an in-memory DuckDB (through the JDBC driver) over the dataset's own files, and `CdpBenchTest` and `CdpGenTest` compare its outputs with the reference's after every epoch: every output table as sorted rows, and the statistics. It is written from the policies above, not from the Flows, and shares nothing with them but the files: stateless outputs are queries at the cutoff, identity components come from a recursive query run to a fixpoint (not a fixed number of rounds), and the journeys keep their own state tables across epochs. It implements erasure and every merge policy, and runs on the tiny fixture (CSV, Parquet, and the unsubscribe, erasure, and merge-policy variants) and the 100-person CI dataset, not in the interval sweep. The oracle implements the seven base audiences and the seven base computed attributes, so audience members, membership changes, audience statistics, and computed attributes are compared for those; generated audiences and other computed attributes are checked by every strategy agreeing with the reference. A PR that changes a policy or adds an output table updates the oracle in the same PR.

## Strategies

Each application has a reference spec: stateless applications (events, identity, cart window, cart customers, audiences, statistics) are a query over all inputs at the cutoff, and the journeys and membership changes are step functions `state(b) = f(state(b-1), inputs(b))`. A strategy picks the Flow of each step; every strategy runs in its own database and is compared with the reference after every epoch on every output table.

| Strategy | Events | Identity | Profiles | Computed attributes | Cart window | Audiences | Statistics |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `L0` (reference) | rebuilt from the snapshot and all sealed arrivals | components of the whole graph | assembled for every component | every attribute over all profile events | scan of the events in the window | every rule over every profile, diffed with the previous members | appended every epoch |
| `L1` | key-lookup dedup, drop erased events (a rewrite, since a Flow stage can't delete rows) | rebuild the components an erasure touched, then relabel only the components the epoch's links touch | assemble only the profiles the epoch touches or rebuilt, re-key merged nodes, drop erased events, add the epoch's events | all-time attributes from maintained partials (the epoch's events added, merged profiles combined, rebuilt profiles recomputed); windowed ones recomputed for the affected profiles | scan | every rule over the affected profiles only, diffed for those | appended every epoch |
| `L1-retract` | as `L1` | as `L1` | as `L1` | as `L1` | maintained: upsert the epoch's carts, recompute keys with erased carts, retract expired keys | as `L1` | appended every epoch |
| `L1-lazy` | as `L1` | as `L1` | as `L1` | as `L1` | scan | as `L1` | computed on read (a timed `stats` step) |

Every strategy evaluates audiences with the same Flow, `cdp_audiences_evaluate`: it evaluates every rule for exactly the profiles named in `audience_scope` (L0: every profile; L1: the affected ones). Every strategy assembles profiles with the same Flow, `cdp_profiles_assemble`: it rebuilds exactly the profiles named in `profile_scope` and never reads the previous `profiles`, so L0 still uses no prior state. L1 reads and unpivots only the CRM and update rows of the scope's customers. The journeys run the same Flows in every strategy, on the strategy's own state.

A strategy names the flows of each step in order, and each flow call names the run values it takes (`epoch`, `prev_cutoff`, `cutoff`, `window_sec`, `wait_sec`, `cap_sec`, `cap_count`); the driver binds them by name. Init flows run with epoch 0, whose cutoffs are the origin. Declared incremental stages with Wvlet-derived deltas (L2) and an optimizer's choice (L3) are later.

## Policies

- Sealing: epoch `b` seals the deliveries and attribute updates with `prev_cutoff < received_at <= cutoff`. An event's or update's own time doesn't decide its epoch.
- Duplicates: a delivery with an event id that was already accepted is dropped. The first delivery wins. Payloads of one id never conflict.
- Erasure: only a customer's first deletion request counts. Sealed at received time `r`, it erases the records received at or before `r`: the customer's CRM record, its attribute updates, its event deliveries (`customer_id` is the customer), and the anonymous deliveries of the devices it was seen on in those deliveries. Records received after `r` are kept, so a later delivery of an erased event is accepted as new, and a returning customer is a customer missing from the CRM. Everything derived follows: keys with no records leave the identity graph (a component can lose nodes, split, or be renamed), the profile, profile events, computed attributes, and memberships go with them (membership changes report the exits), and the customer's journey states and recorded intents are removed before the journeys step. The inputs aren't rewritten: every reader leaves the erased records out by the ledger of erasures.
- Late events: accepted, and counted as late when `event_time <= prev_cutoff` of the epoch that seals them.
- Identity: a graph of typed keys (`c:` customer id, `d:` anonymous device id, `e:` email, `p:` phone). The CRM links a customer to its email and phone; an accepted event with both ids links its device to the customer (a customer id missing from the CRM is a node too). A component is named by its smallest node, so one with a customer is `c:<customer_id>`. Components come from four rounds of min-label propagation; an epoch fails if any edge's ends still disagree. A device seen only anonymously is its own component until it logs in.
- Identity score: over the keys in the map, pairs in one component and one person (true positives), pairs in one component (predicted), and pairs of one person (truth) give precision, recall, and F1. On generated data, shared, recycled, and junk keys merge people, so precision is below 1, and recall shows devices not yet linked.
- Identity partition: over the same keys, a person is split when its keys are in more than one component, and a component merges persons when it holds keys of more than one; the predicted partition is exact when neither happens. Pairwise scores weigh large components quadratically; these count people.
- Unified profiles: one profile per identity component, with the component id as the profile id, so anonymous devices are profiles until they log in. A profile's customer id is the smallest customer id in its component. Each attribute takes one value across the attribute sources (the CRM, whose records have event time and arrival `created_at`, and the sealed attribute updates, with event time `updated_at` and arrival `received_at`), ignoring nulls and erased records, by the run's merge policy: the latest by event time (`event_time`), the latest by arrival (`arrival`), or an attribute update over a CRM record, then the latest by event time (`source_priority`). Ties keep the greatest value. When identity merges components, the merged profile takes over their attributes and events, and the profiles merged away disappear. `email_opt_in_sec` is the event time of the profile's `email_opt_in` value (the latest among the records giving it).
- Event sources: `web` (source `web`), `app` (`ios`, `android`), `email` (source `email`), and `orders` (`purchase` events of any source). An accepted event is a profile event of every source it matches, keyed by the profile of its customer, or of its device when it has none (`profile_events`).
- Computed attributes (`profile_attributes_computed`): each profile's values of the computed attribute definitions (see [Computed attributes](#computed-attributes)) at the cutoff. A merged profile's values are over both profiles' events. `L1` keeps, for the all-time attributes, partials per profile, attribute, and value key (count, cents, first and last time): the epoch's profile events add to them, a merged-away profile's partials move to the profile that absorbed it, and the profiles of a component an erasure rebuilt recompute theirs from their events, since partials can't lose events. It recomputes windowed attributes for the profiles with an accepted event, a merge, or a profile event that crossed the edge of an attribute window in the epoch.
- Cart window: the latest `add_to_cart` per key in `(cutoff - window, cutoff]`; the key is the event's customer id, or its device id when the event has none.
- Cart customers: known customers whose own carts (`customer_id` not null) are in the window. Anonymous carts are accepted and counted but stay out. Customers leave as the window slides past their carts.
- Audiences (`audience_members`, one row per audience and profile) are rules over profiles and profile events, given as data in `audience_rules` (see [Audience rules](#audience-rules)). Every run has seven base audiences, which the journeys and the oracle use:
  - `email_reachable` (an attribute condition): `lifecycle_stage` is `new` or `active`, and `email_opt_in`.
  - `cart_recent` (an event count in a window): at least one `add_to_cart` profile event of any source in the window, so an anonymous cart counts for its device's profile.
  - `reachable` (an Or group): `email_opt_in`, or `push_opt_in` with an `app` event.
  - `cart_known` (an event count with a key type): an `add_to_cart` profile event with a customer id in the window, so the profile whose customer has a cart of its own in the window.
  - `purchased` (an event in a window): an `orders` event in `(cutoff - window, cutoff]`.
  - `unsubscribed` (an Or group with an attribute-time bound): an `email_unsubscribe` email event, and either `email_opt_in` isn't true or the event is later than the time of the profile's `email_opt_in` value, so a re-opt-in at or after the unsubscribe clears it.
  - `cart_email` (audience references): in `cart_recent` and `email_reachable`, and not in `unsubscribed`.
- Membership changes (`audience_changes(epoch, audience, profile_id, change)`): after epoch `b`'s audiences, a member that wasn't in the audience after epoch `b-1` has `entered`, and a member of `b-1` that isn't in it now has `exited`. Membership before the first epoch is empty, so every first-epoch member enters. A profile merged away by identity exits all its audiences. `L1` re-evaluates only the affected profiles: those with an accepted event or attribute update of one of their keys, a key moved by identity, a component an erasure rebuilt (before and after), a profile whose computed attributes were recomputed, or a profile event that crossed the edge of a rule window in the epoch (event time in `(prev_cutoff, cutoff]`, or in `(prev_cutoff - w, cutoff - w]` for a rule window `w`), plus the profiles merged away; the first epoch affects every profile.
- Journey audiences (`cdp_journey_audiences`): each journey's entry, goal, and exit audience. The reminder journey enters from `cart_known` with goal `purchased`; the recovery journey enters from `cart_email` with goal `purchased` and exit `unsubscribed`. Journeys are keyed by the customer id of the entry audience's profiles, because intents are addressed to customers, so anonymous profiles never enter. Goal and exit read the customer's current profile, so they follow identity merges and count the whole profile's events, an anonymous device's before login too. A goal is met at a cutoff after entry when the profile is in the goal audience; a purchase still in the window from before entry counts (a pure audience goal).
- Reminder journey (`cdp_journey`): a customer in its entry audience, not yet in the journey, enters at the cutoff and waits `wait`. Every epoch while waiting, `goal_sec` records the first cutoff after entry at which the goal was met (-1 until then). When the wait expires (`wait_until <= cutoff`), a met goal makes the customer `converted`; otherwise it becomes `reminded` and gets one `reminder` intent. Customers enter once, a customer whose profile already has a customer in the journey doesn't enter (a merged person runs it once), and leaving the entry audience doesn't remove a customer from the journey. `exited_sec` is -1 until a customer exits.
- Recovery journey (`cdp_recovery`): a customer in its entry audience, not yet in the journey, enters at the cutoff and waits `wait`. In every epoch, a met goal exits as `purchased`, otherwise membership of the exit audience exits as `opted_out`. When the first wait ends, a customer whose profile has `push_opt_in` gets a `push` intent and the others an `email` intent, and waits `wait` again (`nudged`); when that ends, a `final_email` intent completes the journey. Customers enter once.
- Frequency cap: a recovery intent is `suppressed` when the customer was sent `cap_count` intents by either journey in `(cutoff - cap_sec, cutoff]`, by the cutoff of the epoch that issued them. A suppressed intent is recorded and the customer still advances. The reminder journey's reminders count toward the cap but aren't capped themselves; the recovery journey runs after it, so the cap counts its reminders of the same epoch.
- Statistics, per epoch: accepted events, sealed deliveries, late events, cart customers, customers per journey state, intents so far, profiles (the population), members per audience (0 for an empty audience), members that entered and exited each audience in the epoch (churn, 0 when none), identity keys and components, recovery customers per state, recovery intents sent and suppressed, and customers erased so far. The tiny test counts duplicates as sealed deliveries after the first of an event in the event table.

## Epoch protocol

Epochs run one at a time; an epoch is never skipped. Before the first epoch, one block loads the dataset's files and the generated clock into `raw_*` tables and `clock`, and `cdp_init` normalizes them.

1. `cdp_offer` lands the epoch's arrivals (the upstream system, not a measured step).
2. Prep: one `transaction { … }` block runs the strategy's events, identity, profiles, computed-attribute, and cart-window Flows and `cdp_audiences`, audits them (no duplicate events, no event an erasure removed, no identity conflicts, one component per key, one row per profile, per profile event, and per profile and computed attribute), and commits at version `Vprep(b)`. It refuses an epoch that is already prepared.
3. Journey: one block runs `cdp_journey` and `cdp_recovery` (and `cdp_stats` unless statistics are lazy) against the database as of `Vprep(b)`, whose journey states are those of `Vjourney(b-1)`, audits them (one row per customer in each journey state, and each intent at most once per customer and action in both journeys), and commits the states, intents, statistics, and batch progress at `Vjourney(b)`. It refuses an epoch that isn't prepared or already ran, and a retry after a failed block commits each intent once.

A failed stage or audit publishes nothing. Every strategy runs the same protocol in its own database, with its own journey states. Before the first epoch, a strategy's init also builds its maintained state (`L1`: the identity map, profiles, and computed attributes of the snapshot with their partials; `L1-retract`: also the cart window).
