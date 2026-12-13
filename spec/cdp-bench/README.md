# cdp-bench

cdp-bench is a customer-data platform (CDP) benchmark for Wvlet. It replays a stream of synthetic customer data in batches (epochs) through Wvlet Flows that keep the application state of a CDP in an L-Store database: deduplicated events, resolved identities, unified profiles, audiences, and marketing journeys. Each strategy computes the same outputs a different way (full recompute, hand-written incremental Flows, or the shape of a production CDP), and the harness checks every strategy against a reference after every epoch while it measures cost and freshness.

- New here? Read [The scenario](#the-scenario), then [Quick start](#quick-start) and [How a run works](#how-a-run-works).
- Changing a Flow or a policy? The [Reference](#reference) sections define every output exactly; the plan and its gates are in [`plans/2026-12-04-cdp-bench.md`](../../plans/2026-12-04-cdp-bench.md).

## The scenario

An online retailer collects data about its customers from several systems and acts on it every few minutes:

- **Inputs.** A CRM holds known customers (email, phone, country, consent flags). The web site and the mobile apps send events (page views, carts, purchases, logins), and the email and push systems send message events. A visitor is anonymous (a cookie or device id) until it logs in. A preference center sends attribute updates (consent changes, lifecycle stage), and customers can ask for their data to be erased.
- **Arrivals are messy.** Events arrive late, out of order, or more than once (retries), mobile apps upload sessions hours later, and outages release a burst after a quiet period.
- **Every epoch, the CDP:**
  1. lands the epoch's arrivals and applies erasures;
  2. deduplicates the events;
  3. resolves identity: links cookies, devices, emails, phones, and customer ids into one person (ID unification);
  4. builds one unified profile per person with its attributes, behavior tables, an activity feed, and computed attributes (order count, total spend, last seen, …);
  5. evaluates audiences (rules such as "added to cart in the last hour, is reachable by email, and hasn't unsubscribed") and records who entered and exited each one;
  6. runs journeys over the audiences: the reminder journey waits after a cart and sends a reminder when no purchase follows, and the recovery journey nudges by push or email under a frequency cap;
  7. publishes statistics.

The tiny fixture shows the whole loop in six 30-minute epochs from 09:00 (all expected values are in [`tiny/expected/`](tiny/expected)):

- Customer `c001` adds an item to its cart at 09:05 and `c006` had added one at 08:40. At epoch 1 (cutoff 09:30) both are in the `cart_known` audience, so both enter the reminder journey and wait 60 minutes.
- `c001` buys at 09:45, so at epoch 2 its goal (`purchased`) is met. At epoch 3 (10:30) the wait ends: `c001` is `converted` and `c006`, who didn't buy, is `reminded` and gets a `reminder` intent (a stand-in for sending a message).
- Meanwhile `c007` turns out to be a second account of the person behind `c003` (it logs in on `c003`'s device), so identity merges their profiles; `c003` later asks for erasure, and its records, profile, and journey state disappear. See [Tiny fixture](#tiny-fixture).

```mermaid
flowchart LR
  subgraph sources["Dataset files"]
    crm["customers"]
    ev["snapshot_events<br/>stream_events"]
    upd["attribute_updates"]
    del["deletion_requests"]
  end
  subgraph epoch["Each epoch: one L-Store database per strategy"]
    offer["offer<br/>land arrivals ≤ cutoff"]
    subgraph prep["prep transaction"]
      erase["erasure"] --> events["events<br/>dedup"] --> unify["identity<br/>unification"] --> profiles["profiles, behaviors,<br/>activities"] --> attrs["computed<br/>attributes"] --> aud["cart window,<br/>audiences, changes"]
    end
    subgraph journey["journey transaction"]
      j1["reminder and recovery journeys<br/>(B: journey tick)"] --> stats["statistics"]
    end
    offer --> prep --> journey
  end
  sources --> offer
```

What the benchmark asks is how cheaply and how freshly each strategy keeps these outputs correct as the epoch interval shrinks from days to a minute:

| Strategy | Idea |
| --- | --- |
| `L0` | Reference: recompute every output from all inputs at the cutoff. |
| `L1`, `L1-retract`, `L1-lazy` | Hand-written incremental Flows: touch only what the epoch changed. Must equal `L0`. |
| `L2-uf` | `L0` with identity resolved by one `connected_components` step. Must equal `L0`. |
| `B` | Baseline in the shape of a production CDP (capped unification passes, one query per segment, a journey tick over journey definitions). Differences from `L0` are reported as findings. |
| `L1-tick` | `L1` plus `B`'s journey tick evaluated only for customers that can move. |

An independent oracle (Wvlet queries compiled to DuckDB SQL, written from the policies, not from the Flows) checks the reference. Details: [Strategies](#strategies), [Oracle](#oracle).

## Quick start

All commands run from the repository root. Each step writes under `target/`.

1. Build the `cdp-bench` command:

   ```sh
   ./sbt bench/pack
   wvlet-bench/target/pack/bin/cdp-bench --help
   ```

   It runs from the repository root, where it reads the Flows of `spec/cdp-bench`. `cdp-bench <command> --help` lists each command's options. Without packing, `./sbt "bench/runMain wvlet.lang.cdpbench.CdpBenchMain <command> <options>"` runs the same commands.

2. Run the quick checks (seconds to a few minutes; this is what CI runs):

   ```sh
   ./sbt "bench/testOnly *CdpBenchTest *CdpGenTest"
   ```

3. Run the tiny fixture through every strategy and compare each with the reference, the oracle, and the expected files. The tiny run itself takes about 10 minutes and the whole class with its policy tests over half an hour on a laptop; CI skips these, and a PR changing cdp-bench runs them on a bench host:

   ```sh
   WVLET_CDP_BENCH_FULL=1 ./sbt "bench/testOnly *CdpBenchTest"
   ```

   Each run writes `target/cdp-bench/<run>/` with one L-Store database per strategy (`L0/`, `L1/`, `B/`, …) and the metrics TSV files (see [Metrics](#metrics)).

4. Generate a dataset. Scale factor 1 is 1M people and about 10M historical events; start smaller:

   ```sh
   cdp-bench generate --sf 0.01
   ```

   This writes `target/cdp-bench-sf0.01/`: a folder of Parquet files per table and `manifest.json`. Without `--sf`, it is the 100-person CI dataset. Options (seed, arrival rate, horizon, lateness, erasures) are in [Generated datasets](#generated-datasets).

5. Run the benchmark: replay the dataset at several epoch intervals through every strategy, checking each against `L0` after every epoch:

   ```sh
   cdp-bench sweep --sf 0.01 --intervals 24h,1h
   ```

   The dataset is generated when missing. Results go to `target/cdp-bench/<sweep>/`: `summary.md` (cost per strategy and application, ratios to `L0`, crossover interval, sustainable rate) and each interval's TSV files. Options are in [Interval sweep](#interval-sweep).

6. Explore a database the run kept, such as `target/cdp-bench/tiny-<id>/L0` from step 3. Build the CLI with `./sbt cli/packInstall` (or `cli/pack` for `wvlet-cli/target/pack/bin/`), start the REPL with `wv`, and import the database as `cdp`, the name the Flows write to:

   ```sql
   import database 'target/cdp-bench/<run>/L0' as cdp
   show tables in cdp
   from cdp.journey_state
   from cdp.audience_changes where audience = 'cart_known' order by epoch
   show versions in cdp.audience_members
   from cdp.audience_members at version 15
   ```

   Every epoch commits its offer, prep, and journey block at one version each, so `show versions` lists one version per step that changed a table, and `at version` reads the state after it. Times are epoch seconds (`entered_sec`, `cutoff_sec`, …).

7. Re-run one Flow by hand on a copy of a database, with the Flow's job folder as the working folder (`-w`) so its definition is in scope:

   ```sh
   cp -R target/cdp-bench/<run>/L0 target/cdp-l0-copy
   wvlet run -w spec/cdp-bench/segment "import database 'target/cdp-l0-copy' as cdp
   run flow cdp_window_scan(cutoff = 1772452800, window_sec = 7200)"
   wvlet run "import database 'target/cdp-l0-copy' as cdp
   from cdp.cart_window"
   ```

   `run flow` prints each stage's state. This works for a Flow whose models are in its own folder; the driver compiles every Flow with all six job folders in scope, so a Flow that uses another folder's models (most of `journey/` and `audience/`) runs only through the driver. `-w` leaves a git-ignored `target/` folder in the job folder.

## How a run works

The driver is `CdpBenchArm` in [`CdpBenchHarness.scala`](../../wvlet-bench/src/main/scala/wvlet/lang/cdpbench/CdpBenchHarness.scala): one arm runs one strategy over one database. It sends only Wvlet statements, so every step can be reproduced by hand. Each statement compiles with every `.wv` file of the six job folders in scope (see [Layout](#layout)).

1. **Init** (epoch 0), one transaction:

   ```
   create database 'target/cdp-bench/<run>/L0' as cdp
   transaction {
     from 'spec/cdp-bench/tiny/customers.csv' save to cdp.main.raw_customers
     -- … the other dataset tables, the truth, and the generated clock
     from [['customer_id', 1], ['email', 2], ['phone', 3], ['anonymous_id', 4]]
       as t(key_type, priority) save to cdp.main.unify_keys
     -- … audience_rules, computed_attribute_defs, and journey definitions as data
     run flow cdp_init | where state != 'success' test _.size should be 0
     -- … the strategy's init flows (L1: the identity map, profiles, and attribute state)
   }
   ```

   The run data (key priority, audience rules, computed attributes, journeys) are tables, not code: the Flows read them, so changing an audience is a data change.

2. **Offer**: `run flow cdp_offer(prev_cutoff = …, cutoff = …)` lands the arrivals with `prev_cutoff < received_at <= cutoff` into the landing tables. It plays the upstream system and isn't measured.

3. **Prep**, one transaction: the strategy's Flows in order, each called with the run values it names (`epoch`, `cutoff`, `window_sec`, …), then audits written as `test` statements (no duplicate events, one component per identity key, one row per profile, …). For `L0`:

   ```
   transaction {
     from cdp.main.batch_progress where epoch = 3 and phase = 'prepared' test _.size should be 0
     run flow cdp_erasure(prev_cutoff = …, cutoff = …)
     run flow cdp_events_full(epoch = 3, prev_cutoff = …, cutoff = …)
     run flow cdp_unify_extract(epoch = 3, incremental = false)
     for p in range(1, 65) until (…) { run flow cdp_unify_pass(epoch = 3, pass = p) }
     run flow cdp_unify_lookup
     -- … unification outputs, profiles, activities, computed attributes
     run flow cdp_window_scan(cutoff = …, window_sec = 3600)
     run flow cdp_audience_scope_full
     run flow cdp_audiences_evaluate(cutoff = …)
     run flow cdp_audiences_full(epoch = 3)
     run flow cdp_progress(epoch = 3, cutoff = …, phase = 'prepared')
     -- audits
   }
   ```

   A failed Flow or audit publishes nothing, and the epoch can't be prepared twice. The flow lists of every strategy are `CdpStrategy` in the same file.

4. **Journey**, one transaction on top of the prep version: `cdp_journey` and `cdp_recovery` (`B`: `cdp_journey_tick` and its integrity checks), `cdp_stats`, `cdp_insert_statistics`, and their audits.

5. **Check and measure**: after each epoch the test compares every output table with `L0` (and on the tiny fixture with the oracle and `tiny/expected/`), and records step times, CPU, heap, table maintenance, and freshness on the replay clock.

The full protocol is in [Epoch protocol](#epoch-protocol).

### Where the code is

The `wvlet-bench` module (sbt project `bench`), under [`wvlet-bench/src/main/scala/wvlet/lang/cdpbench/`](../../wvlet-bench/src/main/scala/wvlet/lang/cdpbench) and its tests under [`wvlet-bench/src/test/scala/wvlet/lang/cdpbench/`](../../wvlet-bench/src/test/scala/wvlet/lang/cdpbench):

| File | What it holds |
| --- | --- |
| `CdpBenchMain.scala` | The `cdp-bench` command and its options |
| `CdpBenchHarness.scala` | `CdpRun` (run parameters and clock), `CdpStrategy` (the flows of each strategy), `CdpBenchArm` (the driver), metrics output |
| `CdpBenchTest.scala`, `CdpChecks.scala` | The tiny-fixture tests and policy tests; the agreement checks they and the sweep share |
| `CdpGen.scala`, `CdpDataset.scala`, `CdpBenchGenerate.scala` | The data generator, the Parquet dataset and manifest, and its entry point |
| `CdpGenTest.scala`, `CdpGenStats.scala` | Generator determinism, calibration targets, and a generated run through every strategy |
| `CdpBenchSweep.scala`, `CdpCapacity.scala` | The interval sweep and its reports |
| `CdpGraphBench.scala`, `CdpUnifyReport.scala` | The unification benchmarks (`cdp-bench graph`, `cdp-bench unify-report`) |
| `CdpOracle.scala` | The DuckDB oracle over [`oracle/`](oracle) |
| `CdpAudienceRules.scala`, `CdpComputedAttributes.scala`, `CdpJourneyDefs.scala` | Audience rules, computed attributes, and journey definitions as data |
| `CdpRuleStream.scala` | The rule-change stream (see [Rule churn](#rule-churn)) |
| `CdpProbeStream.scala` | Agents' exploratory probe queries and their checks (see [Probes](#probes)) |
| `CdpSegmentQueries.scala`, `CdpInsertStatistics.scala`, `CdpJourneyTick.scala`, `CdpJourneySim.scala` | Strategy `B`'s production-shaped jobs |

# Reference

The sections below define the outputs, policies, and metrics exactly. Tests run with `./sbt "bench/testOnly *CdpBenchTest *CdpGenTest"`; by default only the quick checks run, and the tests that take minutes each (every strategy over the tiny fixture, its Parquet copy, or the generated dataset, and the multi-strategy policy and journey tests) run only with `WVLET_CDP_BENCH_FULL=1`.

## Terms

The terms are generic; other CDPs name the same things differently.

- Unified profile (`profiles`): one identity-resolved person, the population audiences select from. Elsewhere: unified profile, customer profile, unified individual, parent segment, or parent model.
- Attribute source: a table of per-customer values with a time (the CRM, `attribute_updates`). Elsewhere: traits or profile attributes.
- Event source, behavior, and profile events: timestamped records keyed by profile, one behavior table per event source (`behavior_<source>`); `cdp_profile_events` is their union. Elsewhere: events, experience events, behaviors, or event models.
- Activities (`activities`): each profile's latest events across its behaviors, ranked newest first up to a cap. Elsewhere: activity feed or timeline.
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
- Re-entry: whether, and after what delay, a customer may enter a journey again after leaving it (the journey tick's `after_exit` mode). Elsewhere: re-enrollment.
- Journey definition: a journey as data (stages, steps, and branches) that one generic tick evaluates (see [Journey tick](#journey-tick)). Elsewhere: journey, campaign flow, or orchestration canvas.

## Layout

- The Flows and models, one `.wv` file each (named without the `cdp_` prefix), grouped by job like `spec/tpch` and `spec/tpcds`. A file uses the models of other folders, so compile it with all six folders in scope, as the driver does (each step's statements compile together with every file).
  - `pipeline/`: `cdp_init` normalizes a loaded dataset and `cdp_offer` lands an epoch's arrivals (the source simulator). Every strategy's prep starts with `cdp_erasure`, which records the epoch's erasures; `cdp_crm` and `cdp_attribute_updates` are the inputs no erasure removed. The events (`cdp_events_full`, `cdp_events_incremental`), and `cdp_progress`, the last flow of each step.
  - `unify/`: ID unification. `cdp_unify_extract` writes the leader/follower graph by key priority, `cdp_unify_pass` is one pass (the driver repeats it), `cdp_unify_components` replaces the passes with one `connected_components` step (L2-uf), and `cdp_unify_lookup` publishes the identity map; L1 runs `cdp_identity_incremental_seed`, the passes over the touched graph, then `cdp_identity_incremental_finish`. Every strategy then publishes the job's other outputs with the same full Flows: `id_lookup` (`cdp_unify_id_lookup`), first sightings (`cdp_unify_first_seen`), `persistent_id_lookup` (`cdp_unify_persistent_ids`, each group named by its identifier seen first), `events_enriched` (`cdp_unify_enrich_events`, each event with its canonical id), and `unify_master` (`cdp_unify_master`, one row per canonical id). The models `cdp_unify_source_key_stats` and `cdp_unify_result_key_stats` give the key statistics, `cdp_identity_nodes` and `cdp_identity_edges` the identity graph, and `cdp_identity_score` and `cdp_identity_partition` score identity against the truth.
  - `audience/`: the audience build. Unified profiles (the job's customers table) and the behavior tables (a scope flow, `cdp_profile_scope_full` or `cdp_profile_scope_incremental`, then the shared `cdp_profiles_assemble`, then `cdp_profiles_full` or `cdp_profiles_incremental`; `cdp_profile_events` is the union of the behaviors), the activities (`cdp_activities_full` or `cdp_activities_incremental`), and computed attributes (a partials flow, `cdp_attribute_partials_full` or `cdp_attribute_partials_incremental`, then the shared `cdp_attributes_finalize`, then `cdp_attributes_full` or `cdp_attributes_incremental`; L1's init seeds its state with `cdp_attribute_state_init`).
  - `segment/`: the cart window (`cdp_window_scan`, `cdp_window_retract`, `cdp_window_init`), the product catalog's and campaigns' current versions (`cdp_product_catalog_full` and `cdp_campaign_catalog_full`, or `cdp_product_catalog_incremental` and `cdp_campaign_catalog_incremental` for the products and campaigns the epoch changed) and the order lines' status (`cdp_order_lines_full`, or `cdp_order_lines_incremental` for the orders the epoch changed), and the cart customers, audiences, and membership changes (a scope flow, `cdp_audience_scope_full` or `cdp_audience_scope_incremental`, then the shared `cdp_audiences_evaluate` and the levels of `cdp_audiences_level`, then `cdp_audiences_full` or `cdp_audiences_incremental`); `cdp_audience_candidates` counts candidate conditions for generated audiences.
  - `journey/`: `cdp_journey` (the reminder journey) and `cdp_recovery` over their audiences (`cdp_journey_audiences`), `cdp_intent_due`, the due time of each intent for the reaction time, and `cdp_journey_tick`, strategy `B`'s tick over journey definitions (see [Journey tick](#journey-tick)).
  - `stats/`: `cdp_stats`, or the `cdp_epoch_stats` model when read lazily, and `cdp_insert_statistics`, the `L*` strategies' insert statistics (see [Insert statistics](#insert-statistics)).
- `oracle/`: the independent oracle, the policies below as one Wvlet query per step, grouped by job (`load/`, `pipeline/`, `unify/`, `audience/`, `segment/`, `journey/`, `stats/`), with the state tables declared in `tables.wv` (see [Oracle](#oracle)).
- `tiny/`: the tiny fixture. Until a first release it is extended in place, with its expected files re-derived by hand.
- `tiny/expected/`: the expected state after each epoch, derived by hand from the fixture and the policies below for the run parameters of the tiny run (30-minute epochs from 09:00, 60-minute window and wait, at most one intent per customer in 60 minutes), not from Wvlet output: cart customers, journey state, intents, statistics, identity components and scores, profiles, profile events, activities (for an activity cap of 2), computed attributes (times as `HH:mm:ss`, a most frequent value as `value:count`), audience members and membership changes, recovery journey state and intents, and strategy `B`'s journey tick: each customer's position per journey (`journey_tick.csv`) and its actions (`journey_tick_actions.csv`).
- `tiny/truth/`: hidden ground truth (which person each identity key belongs to). No workload Flow reads it; the driver loads it as `truth_identities` and scores identity resolution with it.

## Dataset schema

Every dataset, tiny or generated, has the same tables with the same columns. The tiny fixture stores them as CSV files; generated datasets store them as folders of Parquet files with a manifest, and the driver binds either to the same raw tables (`<table>.csv`, `<table>.parquet`, or a `<table>/` folder, in that order). Times are UTC `yyyy-MM-dd HH:mm:ss`; empty fields are null.

- `customers.csv`: known customers from a CRM: `customer_id`, `email`, `phone`, `country`, `time_zone`, `signup_channel`, `lifecycle_stage`, `email_opt_in`, `push_opt_in`, `created_at`.
- `attribute_updates.csv`: attribute changes arriving during the run, in any order (for example from a preference center): `customer_id`, `lifecycle_stage`, `email_opt_in`, `push_opt_in`, `updated_at`, `received_at`. A null field leaves that attribute unchanged.
- `deletion_requests.csv`: erasure requests arriving during the run: `customer_id`, `received_at`.
- `snapshot_events.csv`: the history before the run, already sealed.
- `stream_events.csv`: the arrivals during the run, in any order. Each row is one delivery: a retry repeats the row with a later `received_at`.
- Event columns: `event_id`, `anonymous_id` (a cookie or device id), `customer_id` (null until the visitor logs in), `session_id`, `source` (`web`, `ios`, `android`, `email`, …), `event_type` (`page_view`, `product_view`, `add_to_cart`, `checkout`, `purchase`, `login`, `logout`, `email_send`, `email_open`, `email_click`, `email_unsubscribe`, `push_send`, `push_open`), `product_id`, `amount`, `currency`, `event_time`, `received_at`, `campaign_id` (the campaign of an `email_*` or `push_*` event, null otherwise).
- `order_lines.csv`: the lines of each order from the order system, arriving on their own: `order_id` (the `event_id` of the order's `purchase` event, which is its header and whose `amount` is the paid total), `line_no`, `product_id`, `quantity`, `unit_price` (the list price at the order time, in the order's currency), `received_at`. A line can arrive before or after its purchase event.
- `order_updates.csv`: later status changes of orders: `order_id`, `line_no` (0 for the whole order), `status` (`cancelled` for a whole order, `returned` for a line), `updated_at`, `received_at`.
- `products.csv`: the product catalog as versions: `product_id`, `category`, `brand`, `price_tier` (`low`, `mid`, `high`), `list_price` (USD cents), `currency`, `updated_at`, `received_at`. Each row holds every column as of its `updated_at`; later rows recategorize or reprice a product.
- `campaigns.csv`: campaign metadata as versions: `campaign_id`, `channel` (`email`, `push`), `objective` (`promo`, `newsletter`, `winback`, `launch`), `category` (the featured product category, null for none), `updated_at`, `received_at`.

The clock isn't part of a dataset: the driver generates it from the run's origin, interval, and number of epochs, so one stream replays at any interval.

### What the dataset covers

The CRM, attribute updates, deletion requests, and events are keyed by a customer or a device. Orders, the catalog, and campaigns aren't about one customer:

- Orders are `purchase` events with their lines in `order_lines` and later cancellations and returns in `order_updates`; `behavior_orders` selects the purchase events.
- Products have a catalog (`products`) whose rows recategorize and reprice them over time.
- Campaigns have metadata (`campaigns`), and message events name theirs in `campaign_id`.
- Stores and offline purchases, support tickets, loyalty programs, B2B accounts, and households aren't modelled.

The Flows land order lines, order updates, catalog rows, and campaign rows by arrival like the other inputs (`order_line_landing`, `order_update_landing`, `product_landing`, `campaign_landing`). Order lines and their status feed `order_line_state`, catalog rows `product_catalog`, and campaign rows `campaign_catalog`, which the `order_lines`, `product`, and `campaign` conditions read (see [Audience rules](#audience-rules)). Events, behaviors, and profile events carry `campaign_id`. The design is [`2026-12-12-cdp-bench-reference-data.md`](../../plans/2026-12-12-cdp-bench-reference-data.md).

## Tiny fixture

- Seven customers (`c001`–`c007`) and seven devices, one of them anonymous until it logs in; eight snapshot events, seventeen stream deliveries, and three attribute updates over 09:00–12:00 on 2026-03-02.
- The stream holds a retry within an epoch (`e101` at 09:06 and 09:20), a replay in a later epoch (`e101` at 09:40), a late mobile event (`e106`, event time 09:29:40, received in epoch 2), an anonymous cart (`e112`) whose device logs in later (`e113`), an email click, an empty tick (epoch 3), and an arrival after the horizon (`e111` at 12:05).
- `c007` is a second CRM account of the person behind `c003`. It logs in on `c003`'s device in epoch 5 (`e115`), so profile `c:c007` and its email event are re-keyed into `c:c003`, whose attributes then come from the newer of the two records.
- Attribute updates: `c006` withdraws push consent in epoch 4; `c004` becomes `active` at 11:20 (epoch 5), and an older update saying `lapsing` (11:05) arrives late in epoch 6 and doesn't win by event time. With its 11:50 cart, `c004` joins `cart_email` in epoch 6.
- Orders: `e002` (a snapshot order of `c002`) has two lines in the snapshot, `sku-1042` (apparel), returned in epoch 4, and `sku-3307` (toys), a product none of `c002`'s events has; `e104`'s line arrives with it in epoch 2 and the order is cancelled in epoch 5; `e107`'s line arrives in epoch 3, before its purchase (epoch 4), and counts only from then; `e109`'s line arrives in epoch 6, after its purchase (epoch 5). The return and the cancellation move `c002` and `c001` out of `category_buyers` (apparel) in epochs with no event, identity change, or window edge of theirs.
- Catalog: `sku-3307` is recategorized as apparel at 11:10 (epoch 5), so `c002` enters `category_buyers` again through its order line; an older row (11:00, back to toys) arrives late in epoch 6 and doesn't win. `c002` viewed `sku-1042` (`e008`, web) before its order, which puts it in `brand_viewers`.
- Campaigns: `c006` clicks the promo campaign `email-2026-02-24-2` in epoch 5 (`e114`), but the campaign's metadata arrives only in epoch 6, so `c006` enters `promo_clickers` then, with no event of its own.
- Erasure: `c003` asks for erasure at 11:45 (epoch 6). Its CRM record and events go; its device stays, linked to `c007` by `c007`'s login, so the component `c:c003` becomes `c:c007` with `c007`'s own attributes, its `last_seen` falls back to 11:10, and `c003`'s journey state and reminder are removed.

## Generated datasets

The generator (`CdpGen`, in `wvlet-bench` next to the harness) writes datasets of any scale in the same schema. Data folders are generated, never committed.

- Generate: `cdp-bench generate --sf 1` writes `target/cdp-bench-sf1/`, or `<root>/cdp-bench-sf1/` with `--root <root>` (bench hosts); an existing folder of the same fixture is reused. Without `--sf` it writes the CI dataset. Options, which `sweep` takes too: `--seed` (default 1), `--rate` (behavioural events per day), `--horizon-days` (default 7), the lateness knobs `--ooo-group` (default 1), `--delayed-share` and `--delay-sec` (default 0.005 and 21600), and `--tail-share` (default 0.001), and `--deletion-rate` (deletion requests per known customer and week, default 0.001).
- Layout: `customers/`, `attribute_updates/`, `deletion_requests/`, `snapshot_events/`, `stream_events/`, `order_lines/`, `order_updates/`, and `truth/identities/`, each a folder of Parquet files (one per block of 10K people), `products/` and `campaigns/`, which don't depend on the people (one file each), plus `manifest.json`.
- Fixture ID: `cdp-bench-sf<n>-s<seed>`, with `-r<events per day>`, `-h<days>`, `-g<out-of-order group>`, `-d<delayed share>x<delay sec>`, `-t<tail share>`, and `-x<deletion rate>` when those aren't the defaults. Until a first release the ID carries no generator version: `CdpGenTest` pins the row counts and checksum of the CI dataset, so a change to generated values updates them in the same PR. The harness refuses a folder whose manifest names another fixture, and a Parquet folder without a manifest.
- Manifest: the fixture ID and parameters, row counts, a SHA-256 checksum of all rows (the block digests, then one digest of the catalog and campaigns), the outage windows, observed statistics, and the target statistics with their sources.
- Determinism: each person draws from a random stream seeded by (seed, person); outages and campaign times from streams seeded by the seed alone, and each product and campaign from its own stream. Order lines and updates and each send's campaign draw from separate per-person streams, so adding them moved no other value. A range of people generated alone equals the same range of a whole run, and values don't depend on the machine (SplitMix64, `StrictMath`).
- Scale: sf1 is 1M people and about 10M historical events (7 behavioural events per person over 90 days, plus messages); sf10 and sf100 are proportional. The default arrival rate is the history's daily rate; it is a separate parameter, so a run can use a denser stream than the snapshot's scale.
- CI generates only 100 people (`sf0.0001`, 300 events per day, deletion rate 0.05 so a few customers ask for erasure) to files and runs them through every strategy; it checks calibration targets on 10K people generated in memory.

### Model

- People: 70% are known customers with a CRM record, an email (90%), and a phone (50%); the rest stay anonymous. Each person has one to three devices (`web`, `ios`, `android`) with stable anonymous ids. A device is anonymous until it logs in: its first session after its login time starts with a `login` event, and later events carry the customer id. Further devices log in weeks after sign-up, so some log in during the horizon.
- Activity: a lognormal weight per person (mean 1, sigma 1.2), so most people are quiet and a few are very active. Sessions follow a daily cycle in the person's local time and are busier at weekends.
- Sessions: a landing `page_view`, product views (Zipf popularity over 20K products), then `add_to_cart` → `checkout` → `purchase` with the funnel rates below. Purchases carry an amount in the market's currency.
- Messages: a weekly email campaign to opted-in customers (`email_send`, `email_open`, `email_click`, `email_unsubscribe`, which ends later sends) and a weekly push campaign to a mobile device of customers with push consent (`push_send`, `push_open`). Each week's sends of a channel go to one of that week's campaigns (3 email, 2 push), picked per send. A campaign's metadata arrives days before its sends, except 10% that arrive after the first sends; 10% are relabeled with another objective a few days later.
- Orders: a purchase's first line is the product its event carries, then up to three more of the session's viewed products, each with a quantity (mostly 1) at its list price at the order time. Lines arrive 1–15 minutes after the order (90%) or 1–6 hours after. 2% of orders are cancelled within a day; otherwise each line is returned with probability 10%, 3 to 30 days after the order, so returns during the horizon mostly change history orders. Status changes arrive like attribute updates, and only those before the end of the horizon are written.
- Catalog: 20K products in 20 categories (Zipf-like popularity), 500 brands, and a lognormal list price by category, with price tiers `low` (under $20), `mid` (under $100), and `high`. Each product's first version is 30 days before the history; over the history and horizon, 1% of products per week are recategorized and 5% repriced, each change arriving like an attribute update, so some arrive after a newer one. The paid `amount` of a purchase isn't the sum of its lines (discounts, shipping, and tax).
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
| Orders cancelled / lines returned | 2% / 10% | assumption |

## Run parameters

A run records its dataset (`fixture_id`, folder), clock (`origin`, `interval_sec`, `epochs`), policy parameters (`window_sec`, `wait_sec`, `cap_sec`, `cap_count`, `merge_policy`, `activity_cap`, `segment_window`), the number of `audiences` and their complexity (`segment_complexity`, `segment_conditions`, `segment_groups`, `segment_any_source`, `segment_ref_depth`; see [Audience rules](#audience-rules)), the rule churn (`rule_churn`, `rule_adds_per_day`, `rule_short_share`, `rule_short_median_sec`, `rule_long_median_sec`, `rule_edits_per_day`, `rule_max_live`; see [Rule churn](#rule-churn)), the probes (`probes`, `probe_target`, `probe_overlaps`, `probe_bg_per_day`; see [Probes](#probes)), the number of computed `attributes`, `target_lag_sec`, reference, and strategies (each with its level and Flows) in `run.tsv`. `segment_window` (default `cutoff`) is the time-window semantics of `B`'s segment queries (see [Segment queries](#segment-queries)). `merge_policy` (default `event_time`) is one of `event_time`, `arrival`, or `source_priority` (see Unified profiles under [Policies](#policies)). `activity_cap` (default 1000, as a production audience build keeps) is the number of ranks `activities` keeps per profile; the tiny run uses 2. Policy windows are run parameters so an interval sweep can choose windows that keep outputs comparable across intervals. `target_lag_sec` (default: twice the interval) bounds how stale a stage's output may get.

## Audience rules

`audience_rules` holds one row per value of a condition: `audience`, `grp`, `cond`, `kind`, `negate`, `attribute`, `value`, `event_source`, `event_type`, `window_sec`, `min_count`, `ref`, `key_type`, `after_attribute`. The driver writes it at init, and a rule-change stream changes it between epochs (see [Rule churn](#rule-churn)); no workload Flow changes it.

- An audience is an Or of its groups (`grp`), a group an And of its conditions (`cond`), and a condition matches when any of its rows does. `negate` flips a condition.
- `attribute`: the profile's `attribute` (`lifecycle_stage`, `country`, `email_opt_in`, or `push_opt_in`, as text) equals `value`; list several rows to allow several values.
- `events`: at least `min_count` profile events of `event_source` (empty: any source, each event once) and `event_type` (empty: any type) in `(cutoff - window_sec, cutoff]`, or ever when `window_sec` is 0. When set, only events whose identity key is of `key_type` (`customer_id` or `anonymous_id`) count, and only events later than the time of the profile's `after_attribute` value (`email_opt_in`; every event when it has no value).
- `computed`: the profile's computed `attribute` (see [Computed attributes](#computed-attributes)) has the text value `value`, or, when `value` is empty, a number of at least `min_count`.
- `product`: as `events` without `key_type` and `after_attribute`, counting only the events whose product's current `attribute` (`category`, `brand`, or `price_tier`, in `product_catalog`) is `value`.
- `order_lines`: at least `min_count` kept order lines (see Order lines under [Policies](#policies)) of the profile's orders whose purchase event is in `(cutoff - window_sec, cutoff]`, or ever when `window_sec` is 0, of any product when `attribute` and `value` are empty, else of a product whose current `attribute` (`category`, `brand`, or `price_tier`) is `value`.
- `campaign`: as `events` without `key_type` and `after_attribute`, counting only the events whose campaign's current `attribute` (`campaign_id`, `objective`, or `category`, in `campaign_catalog`) is `value`. An event of a campaign with no metadata yet doesn't count.
- Product, campaign, and order-lines conditions read the catalog's current version at the cutoff, not the version at the event's time, as a CDP's join to its current product table does: a recategorization changes past events' and lines' categories.
- `audience`: a member of `ref`. References form chains without cycles, at most `segment_ref_depth` long (default 1: a referenced audience has no references itself). The `L*` strategies evaluate level by level: `cdp_audiences_evaluate` matches every other condition for the scope's profiles into `audience_matches`, and the driver repeats `cdp_audiences_level` for levels 0 to `segment_ref_depth`. Each level evaluates the audiences whose references the earlier levels evaluated, appends their members to `audience_evaluated`, and records in `audience_levels` how many audiences it added and left pending; the loop stops when none are pending or a level adds none. `B` inlines each referenced audience's query instead (see [Segment queries](#segment-queries)), so depth multiplies its query size.
- Every group has a positive condition, so no audience needs the whole population; the driver refuses rules that break these limits.
- The number of audiences is a run parameter, `audiences` (default 10: the base audiences; the sweep's `--audiences`). Beyond the base audiences, the driver curates audiences `g001`, `g002`, … from the dataset: after init, `cdp_audience_candidates` counts the identity keys (a stand-in for profiles) that meet each candidate condition at the origin (each attribute value; event counts per event source and type in the last day, week, 30 days, or ever, at thresholds 1 to 50). Audience `i` targets a share log-spaced from 0.1% to 30% and takes the closest unused definition of its family, cycling through one event count, an attribute and an event count, an Or of two event counts, one attribute, and an earlier generated audience without an event count. Shares of compound audiences assume independent conditions (so a compound never pairs two thresholds of one event source, type, and window), and sizes are approximate. A dataset too small to give every audience its own definition is refused. Counts come from the snapshot, so a stream denser than the history (the CI dataset's 300 events per day) makes windowed audiences larger than their targets. The same dataset and complexity always get the same rules.
- Segment complexity bounds how wide and deep curated audiences get, so a run can grow each segment's query, not only the number of segments. Four run parameters, recorded in `run.tsv`: `segment_conditions`, the most conditions in one And group; `segment_groups`, the most Or groups in one audience; `segment_any_source`, the share of events conditions with no event source (each unions all four behaviors); and `segment_ref_depth`, the longest chain of references. The sweep's `--segment-complexity` names a preset, and `--segment-conditions`, `--segment-groups`, `--segment-any-source`, and `--segment-ref-depth` override its values:

  | Preset | Conditions per group | Groups | Any-source share | Reference depth |
  | --- | --- | --- | --- | --- |
  | `simple` (default) | 2 | 2 | 0 | 1 |
  | `medium` | 4 | 3 | 0.25 | 2 |
  | `complex` | 8 | 4 | 0.5 | 3 |

  The `simple` values keep the five-shape cycle above, so default runs keep their rules. Under other values, each generated audience draws its number of groups and of conditions per group from its own seeded stream, up to the limits. Its groups target shares that combine by Or to the audience's target, assuming independence. A group adds conditions greedily, each the one that brings the group's estimated share closest to a target stepping down to the group's, and never two of one event source, type, and window or of one attribute. Conditions after a group's first may be negated event counts, and broad conditions (shares up to 0.9) keep wide groups from shrinking to empty. An events condition has no source with the any-source share; `cdp_audience_candidates` counts those too, each event once. Every fifth generated audience starts with a reference to an earlier one, among the deepest whose chain stays within `segment_ref_depth`, so chains reach the limit. Sizes stay approximate; the actual sizes are in `segment_statistics`.

## Rule churn

AI agents defining segments from data characteristics and campaign goals add, edit, and retire segments often, many for hours. A rule-change stream models that load (plan: [`2026-12-13-cdp-bench-agent-segment-workloads.md`](../../plans/2026-12-13-cdp-bench-agent-segment-workloads.md)).

- The driver generates the stream at init, seeded by the fixture ID, from the same candidate counts as curation, and writes it to `rule_stream.tsv`: one line per rule row of each change (`time_sec`, `audience`, `change`, then the `audience_rules` columns; a `retire` has empty rule columns). `--rule-stream <file>` replays a saved stream instead; `tiny/rule_stream.tsv` is a hand-written one.
- Times are on the run's clock, not epoch numbers, so every interval replays the same changes. Changes up to the first cutoff are part of the initial rules.
- Stream audiences are `a0001`, `a0002`, …, never reused; base and curated audiences never change. Adds come at `rule_adds_per_day`, each curated like a generated audience under the run's segment complexity toward a share log-uniform in 0.1%–30%; a fifth start with a reference to a live stream audience. A lifetime is short (log-normal around `rule_short_median_sec`) with probability `rule_short_share`, else long (around `rule_long_median_sec`); a referenced audience retires only after its last referrer. Edits come at `rule_edits_per_day` per live audience and change one thing: an event count's `min_count`, an attribute value, or a condition added or removed (never a reference). An add over `rule_max_live` live stream audiences is dropped. Every change validates against the rules live at its time.
- `--rule-churn` names a preset; `--rule-adds-per-day`, `--rule-edits-per-day`, `--rule-short-share`, and `--rule-max-live` override it:

  | Preset | Adds per day | Short share | Short median | Long median | Edits per live audience per day | Most live |
  | --- | --- | --- | --- | --- | --- | --- |
  | `none` (default) | 0 | – | – | – | 0 | 0 |
  | `steady` | 2 | 0.2 | 12h | 30d | 0.1 | 100 |
  | `agent` | 24 | 0.6 | 4h | 7d | 1 | 300 |

- Before epoch `b`'s prep, a `rules` step applies the changes in `(prev_cutoff, cutoff]` in one transaction, in every strategy: it saves `audience_rules`, appends the epoch's net changes to `audience_rule_changes(epoch, audience, change)`, saves the audiences `L1` must rebuild to `audience_rebuilt(epoch, audience)` (the added and edited ones and those referencing one, through any chain), and runs the rule-change statistics job of each edited audience (see [Insert statistics](#insert-statistics)). Changes of one epoch net out: an add and a retire leave nothing (the audience is never built), several edits one edit, an add and edits one add. The step has its own row in `metrics.tsv` and counts toward the epoch on the replay clock; an epoch without changes runs none.
- `L0` and `B` need nothing more: they evaluate every profile against the current rules. `L1`'s scope is per profile, so in an epoch that rebuilds audiences it backfills them after its scoped evaluation (`spec/cdp-bench/segment/audiences_backfill.wv`): it keeps the scoped members aside, evaluates the rebuilt audiences' rules over every profile level by level, starting from this epoch's members of the audiences they reference, and merges both. `cdp_audiences_incremental` then diffs a rebuilt audience against all its prior members, and drops a retired audience, every prior member exiting.
- `rule_churn.tsv`, per strategy and epoch: the net adds, edits, and retires, the audiences never built, the live stream audiences, the audiences rebuilt, and the `rules` step's, `L1`'s backfill flows', the prep's, and the statistics' times.
- `rule_lifetimes.tsv`, per strategy and stream audience: when it was added and retired, its lifetime (to its retirement or the run's last cutoff), the epochs it was built in, the backfills that rebuilt it, and its approximate cost. Each epoch's segmentation time (the audience flows, and `B`'s segment statements), less `L1`'s backfill, is split over the epoch's audiences by their share of rule rows, and each backfill evenly over the audiences it rebuilt.

## Probes

Agents explore the data before they define a segment. With `--probes` (off by default), each arm runs those exploratory queries after each epoch's journey, in the sweep and in tests. See [`2026-12-13-cdp-bench-agent-segment-workloads.md`](../../plans/2026-12-13-cdp-bench-agent-segment-workloads.md).

- The driver generates the probe stream at init from the rule-change stream and writes it to `probe_stream.tsv` (`time_sec`, `session`, `kind`, `audience`, `detail`; the drafts are in `rule_stream.tsv`). A session is the burst before one change, at the change's time:
  - Before each `add`: a `size` probe per condition of the draft, alone (`detail` `grp.cond`); an `overlap` probe of the draft with each of up to 3 live audiences, picked per session (`detail` the live audience); and a `whatif` count of the draft.
  - Before each `edit`: a `whatif` probe of the profiles the edit adds and removes.
  - Background `profile` probes, 4 a day, independent of the rule stream: profiles per value of a candidate attribute (`attribute:<name>`), or profiles per count of their events of a source in the last week (`events:<source>`). With `--rule-churn none`, these are the only probes.
- The agent sees the rules as of its session, so a draft may reference an audience added since the last cutoff, and an edit's what-if compares the draft with the rules at that time.
- A probe runs after the last epoch whose cutoff is before its time, over that epoch's data, so a session runs before the epoch that applies its change.
- Probes read only the base tables (`profiles`, the behaviors, and the reference tables), through the same query generator as `B`'s segment queries, so they don't depend on the strategy.
- `--probe-target main` (default) runs probes on `main` at the version the epoch committed. `--probe-target branch` runs each session on a branch of its own (`probe_<epoch>_<session>`): it saves the draft's members to a scratch table `probe_draft` that the session's `overlap` and `whatif` probes read, then drops the branch. `--probe-target concurrent` runs the epoch's probes on a second session over a snapshot branch of the committed version (`probe_snapshot_<epoch>`) starting when the arm's next prep starts; the prep waits for them before it returns, and drops the branch. So the prep's time includes its own arm's probe load and no other arm's.
- Probes don't count toward the replay clock or any step's time.
- Every converging arm's probes must return the same rows as the reference's (compared by a digest of the sorted rows); a mismatch fails the run. `B`'s probes are timed but not checked, as its outputs aren't. In tests, the first probe of each kind after every epoch also runs on DuckDB over the oracle's tables.
- `probes.tsv`, per strategy and probe: the epoch, session, index in the session, kind, target, audience, detail, rows returned, and compile and execute times. A branch session's rows add `branch` (create and drop) and `scratch` rows at indexes 0 and after its last probe.

## Reading the churn report

`churn_cells.tsv` has one row per sweep cell and strategy: the cell's `interval_sec`, `audiences`, `complexity`, `churn` preset, and `probes` target (`off` without probes), then the epochs, the stream audiences built, the total `rules`, backfill, prep, and probe times, the mean approximate cost per built stream audience, and `break_even_sec`.

- Compare a strategy's `prep_ms` across the `churn` presets of one interval, audiences, and complexity to see what churn costs it; `backfill_ms` is the part `L1` spends rebuilding added and edited audiences over every profile.
- `approx_cost_per_audience_ms` compares strategies on the stream's audiences: `B` pays for every audience in every epoch it's built, `L1` mostly once, for the backfill. The split by rule rows is an approximation (see `rule_lifetimes.tsv` under [Rule churn](#rule-churn)), so compare it between strategies of one cell, not as an absolute time.
- `break_even_sec`, per strategy other than `B` in a cell with `B`: the shortest lifetime from which every built stream audience living at least that long costs less in the strategy than in `B`. Empty means the longest-lived audience still costs more than in `B`, so short-lived agent segments favor `B`'s per-run rebuild. Compare it across complexity presets: deeper references make `L1`'s backfill evaluate more levels.
- `probes_ms` is the probes' own time. With `--probe-target concurrent`, compare `prep_ms` with a `noprobes` cell (`--probes off,on`) to see how probes slow the next prep.
- A short local sweep (the CI dataset at 12-hour epochs over 3 days) only exercises the report; its times are too small to read a break-even from.

## Computed attributes

`computed_attribute_defs` holds one row per computed attribute: `attribute`, `function`, `event_source`, `event_type`, `field`, `window_sec`. The driver writes it at init (the base definitions over the run's `window_sec` unless the run gives others); no workload Flow changes it.

- An attribute's matching events are the profile events of `event_source` (empty: any source, each event once) and `event_type` (empty: any type) in `(cutoff - window_sec, cutoff]`, or ever when `window_sec` is 0.
- Functions: `count`, `first_time` and `last_time` (event times), `sum` (of `amount` in cents, in the event's currency as is), `distinct_count` and `most_frequent` (of `field`: `product_id`, `event_type`, or `currency`). `most_frequent` gives the value (`text_value`) and its count (`num_value`); ties go to the smallest value.
- `profile_attributes_computed(profile_id, attribute, num_value, text_value)` has a row when at least one event matches, with an amount or a value of `field` for the functions that read one. Values are integers and times are epoch seconds, so engines agree exactly; `text_value` is empty except for `most_frequent`.
- Base attributes, one per function and both window kinds: `orders_ever` (count of `orders`), `spend_ever` (sum over `orders`), `first_seen`, `last_seen`, `products_ever` (distinct `product_id`), all time; `carts_window` (count of `add_to_cart`) and `top_product` (most frequent `product_id`) in the run's window.
- Initialization phase: before the first epoch, L1's init computes every attribute over the snapshot (the backfill) and keeps the all-time partials as its state; the init step's metrics and maintenance rows time and size it.

## Metrics

Each run writes, next to `run.tsv` under `target/cdp-bench/<run>/`:

- `metrics.tsv`: per strategy, epoch, and step (init, offer, prep, journey, statistics, lazy stats), compile and execute time, status, process CPU-seconds, peak heap, and the database's version.
- `scores.tsv`: per strategy and epoch, identity precision, recall, and F1, and the partition scores: persons and components over the mapped keys, persons split across components, components merging persons, persons whose keys are exactly one component, and whether the partition is exact.
- `flows.tsv`: every flow run's wall time and each stage's state, time, and output rows, read from the arm's own flow-run records under `<arm>-work/`.
- `state.tsv`: per epoch, arrivals, accepted events, events in state, bytes on disk of the database and warehouse, the head version, and the files on disk of the database; and for unification, the identifiers and identity edges, the components with the largest and 99th-percentile size, the passes, whether the extraction was incremental and the source rows it read, the identifiers kept from the previous epoch whose canonical or persistent id changed, and the wall time of the unification flows against the prep step's (each pass's own time and rows are in `flows.tsv`); and for reference data, the products, campaigns, and orders with a row sealed in the epoch (`ref_products`, `ref_campaigns`, `ref_orders`, the same in every strategy), the profiles the audience step evaluated (`scope_profiles`) and those with an event accepted in the epoch (`event_profiles`), and for `L1` the profiles a reference change put in scope (`reference_profiles`) and those only it did (`reference_added`, saved by the scope flow in `reference_scope(profile_id, added)`). A recategorization of a product many profiles touched makes `reference_added` large in an epoch with few events: that fan-out is the cost of `L1`'s rule-independent scope.
- `freshness.tsv`: per strategy, epoch, and stage (`prep`, `journey`), the accepted events, queue delay, commit time after the cutoff, the stage's maximum lag, whether it met the target, pipeline lag and end-to-end lag at p50/p95/p99, and the journey's intents with their reaction time at p50/p95/p99.
- `freshness_summary.tsv`: per strategy and stage, the target hit rate, the largest queue delay, and the lags and reaction times pooled over the run.
- `maintenance.tsv`: per strategy, epoch, step, and output table, the refresh action, rows inserted, deleted, and carried, total rows, state bytes, versions, and the step's CPU-seconds and peak heap.
- `segment_cost.tsv`: per epoch and segment of `B`, its segment query's text length, plan nodes (subqueries included), and compile time, the same for its insert-statistics count query, and with `--segment-probe`, the count query's execute time when it runs alone on the committed version (`probe_ms`). The queries are compiled alone, after the statistics step and outside every measured step, so recording them adds nothing to the step times. The probe is off by default: it about doubles `B`'s statistics work.
- `rule_stream.tsv` and `rule_churn.tsv` with a rule-change stream (see [Rule churn](#rule-churn)).
- `probe_stream.tsv` and `probes.tsv` with probes (see [Probes](#probes)).
- `segment_shapes.tsv`: per audience, its groups, conditions, reference conditions, events conditions with no source (`any_source`), and the length of `B`'s query for it at the last cutoff (`query_chars`).

Definitions:

- Replay clock: a run replays a recorded stream, so times are on the dataset's clock. Epoch `b` is ready at its cutoff and starts when the previous epoch's journey has committed (the queue delay, or backlog); prep commits after its measured duration (compile and execute), and the journey after its own.
- Pipeline lag: a stage's commit time − an accepted event's `received_at`. End-to-end lag: commit time − `event_time`. Both are over the events the epoch accepted. Elsewhere: freshness or latency, with pipeline lag as local lag and end-to-end lag as global lag.
- Maximum lag: commit time − the previous cutoff, how stale the stage's output was just before the commit. An epoch meets the target lag when it is at most `target_lag_sec`. Elsewhere: target lag, lag target, or freshness SLA.
- Reaction time: the journey's commit time − when each of its intents became due (the end of the wait it closes). Entries aren't timed: which cart made a customer eligible isn't defined once identities merge.
- Refresh action: `reinitialize` (built at init), `full` (recomputed by the flow), `incremental` (maintained), or `no_data` (a maintained table in an epoch that sealed nothing). The journeys are always `incremental`: their timers fire in empty epochs too. Elsewhere: refresh action or refresh mode.
- Rows inserted, deleted, and carried count physically, from the table's L-Store data files before and after the step: rows in added, removed, and kept files. A `save to` rewrites a table even when few rows change, which `rows_carried` shows. State bytes are the live files' bytes; versions are the table versions the run created.
- CPU-seconds and peak heap are the JVM process's during the step; the flows of a step share one transaction block, so every table of a step repeats them (`flows.tsv` has each flow's wall time). Peak heap sums the heap pools' peaks, including garbage not yet collected: an upper bound.

## Interval sweep

`cdp-bench sweep` runs every strategy over one dataset at 7d, 2d, 24h, 1h, 30m, 5m, and 1m, or at `--intervals 24h,1h`. The dataset is the CI one unless `--sf` (and the generator's other options) name another, generated when missing.

- Policy at every interval: cart window 24h, frequency cap 24h, journey wait `max(1h, interval)`.
- Horizon: the dataset's 7 days at 7d, 24h, 1h, and 30m; 6 days at 2d; 1 day at 5m; 6 hours at 1m. Override with `--horizon 1m=6h,5m=1d`. The 7d and 2d intervals batch most of the horizon at once, for large change-set fractions.
- Every strategy is checked against `L0` after every epoch by a fingerprint of each output table (row count and a sum of row hashes over the values as text) and the statistics; a disagreement fails the run.
- `--strategies L1` limits the strategies (`L0` always runs); naming `B` adds the baseline, timed but not checked against `L0`; `--keep` keeps the databases, which are deleted after each interval by default.
- `--audiences <n>` sets the number of audiences, and `--segment-complexity simple|medium|complex` (with `--segment-conditions`, `--segment-groups`, `--segment-any-source`, and `--segment-ref-depth`) how wide the curated ones get (see [Audience rules](#audience-rules)).
- `--audiences` and `--segment-complexity` also take comma lists, crossed with each other and the intervals: `--intervals 24h --audiences 7,24,100,300 --segment-complexity simple,medium,complex --strategies B,L1` runs 12 cells, each under `<interval>/a<audiences>-<complexity>/`, and writes the segment scaling report (see [Segment scaling](#segment-scaling)) in place of the interval summary. `--segment-probe` turns on `B`'s per-segment probe.
- `--rule-churn` takes a preset or a list (`none,steady,agent`; with `--rule-adds-per-day`, `--rule-edits-per-day`, `--rule-short-share`, and `--rule-max-live` applied to each), and `--probes` takes `on`, `off`, or `off,on`; lists are crossed with `--audiences` and `--segment-complexity`, and the cell folder names add the preset and `probes`/`noprobes` when those vary. A sweep that varies churn or probes writes only `churn_cells.tsv`, not `summary.md` or the segment scaling report, which key cells by interval and size. `--rule-stream <file>` replays one stream in every cell (see [Rule churn](#rule-churn)), and `--probe-target main|branch|concurrent` sets where probes run (see [Probes](#probes)). With a stream or probes in any cell, the sweep writes `churn_cells.tsv` (see [Reading the churn report](#reading-the-churn-report)), and `cdp-bench report` merges the sweeps' `churn_cells.tsv`.
- `--retention-versions <n>` sets each database's retention to n versions and no days (`call set_retention(days: 0, versions: n)`), so automatic expiry deletes retired files during the sweep; `state.tsv` then shows the file count and bytes it keeps.
- Output: each interval's TSV files (freshness and maintenance included) under `target/cdp-bench/<sweep>/<interval>/`, and `summary.md` and `sweep.tsv` after every interval: per strategy and application, init, epoch 1, steady median, and per-stream-hour cost; ratios to `L0` with their geometric mean; the crossover interval; the sustainable rate; and the crossover change-set fraction.
- Sustainable rate: `k*` is the largest speed-up of the recorded stream at which the steady epochs (from epoch 2) take at most the interval at p95 and the backlog stays under one interval, computed on the replay clock from the measured epoch costs. Arrivals come `k*` times faster while each batch stays the same, so one run gives the answer without re-running at other rates. The report gives the maximum epochs per hour and arrivals per second at `k*`, says whether the run's own interval is sustained (`k* >= 1`), and names the bottleneck application (the lowest `k*` of its own flows). A denser stream changes the batches: sweep another dataset with `--rate`.
- Crossover change-set fraction: a cell's change-set fraction is the median over steady epochs of the epoch's accepted events over the events in state. Per application and incremental strategy, the crossover is the fraction where the steady cost ratio to `L0` reaches 1, interpolated on log fraction between the cells around it; `> f` means the strategy wins at every fraction run.
- Report: `cdp-bench report <sweep dir> <sweep dir>` merges the `sweep.tsv` of finished sweeps (other scales or arrival rates) into `target/cdp-bench/report-<time>/report.md` and `report.tsv`: application × strategy × interval × scale. The geometric mean of the steady ratios is shown only next to the per-application ratios.

## Segment scaling

Production insert statistics run each segment's full query, so their cost grows with each segment's rules, not only with the number of segments. A segment sweep measures both: `B` compiles and runs one query per segment (references inlined), and the `L*` strategies interpret every rule in one set-at-a-time pass per reference level.

- `segment_cells.tsv`: one row per cell and strategy: `audiences`, `complexity`, `epochs`, and per epoch (median) `segmentation_ms` and `statistics_ms`, then for `B` `compile_ms` (its segment and count queries' compile time per epoch) and the total `query_chars` and `plan_nodes` of its segment queries at the last epoch. Segmentation is the audience flows' time (`cdp_audience_*`, `cdp_audiences_*`); for `B` it adds the prep step's execute time outside its flows, which is its segment queries. `statistics_ms` is the `statistics` step, compile included.
- `segment_scaling.tsv`: the same rows sorted by strategy, complexity, and audiences, plus `segmentation_exponent` and `statistics_exponent`: per strategy and complexity, the least-squares slope of log time over log audiences. 1 means time grows linearly with the segment count; `B` near 1 with a larger slope at higher complexity means each segment's query got heavier, and an `L*` slope well below 1 means its per-pass cost dominates.
- `cdp-bench report <sweep dirs>` merges the `segment_cells.tsv` of finished sweeps into one `segment_scaling.tsv` next to the report.
- Read `B`'s rows with `segment_cost.tsv`: `compile_ms` and `plan_nodes` show what each segment costs before it runs, and `probe_ms` (with `--segment-probe`) what its count query costs alone, so a slow statistics step can be traced to its segments.

## Unification benchmarks

- `cdp-bench graph --people 10000,100000` times ID unification over the identity graphs of generated people with and without `connected_components` (`--variants`: `A` min-label passes on the engine, `A_lstore` the same saved to L-Store, `B`/`C` the operator with union-find on/off, `D_passes`/`D_recursive` on DuckDB; `--dirty clean|dirty|both`, `--runs`, `--root`, `--duckdb-memory`). Every variant is checked against an in-memory union-find first; the report goes to `<root>/cdp-graph-bench/report-<time>.md`.
- `cdp-bench unify-report --sf 0.01,0.1 --hubs 0,1000` prints what each unification pass cap up to `--max-cap` (default 12) loses: passes run, edges the last pass added, unconverged identity edges, and split persons.

## Oracle

`CdpOracle` compiles the queries under [`oracle/`](oracle) to DuckDB SQL with Wvlet's SQL generator and runs them in an in-memory DuckDB (through the JDBC driver) over the dataset's own files, in the order `CdpOracle` lists them; each epoch's run values (`run_epoch`, `run_cutoff`, `run_window_sec`, `run_merge_policy`, …) are `val`s placed before the queries, and `CdpBenchTest` and `CdpGenTest` compare its outputs with the reference's after every epoch: every output table as sorted rows, and the statistics. It is written from the policies above, not from the Flows, and shares nothing with them but the files: stateless outputs are queries at the cutoff, identity components come from min-label rounds that `CdpOracle` repeats until no label changes (a fixpoint, not a fixed number of rounds; Wvlet has no recursive query), and the journeys keep their own state tables across epochs. It implements erasure and every merge policy, and runs on the tiny fixture (CSV, Parquet, and the unsubscribe, erasure, and merge-policy variants) and the 100-person CI dataset, not in the interval sweep. The oracle implements the base audiences and the seven base computed attributes, so audience members, membership changes, audience statistics, and computed attributes are compared for those; generated audiences and other computed attributes are checked by every strategy agreeing with the reference, and generated audiences also by `B`'s compiled queries, which inline references, on L-Store and DuckDB. A PR that changes a policy or adds an output table updates the oracle in the same PR.

## Strategies

Each application has a reference spec: stateless applications (events, identity, cart window, cart customers, audiences, statistics) are a query over all inputs at the cutoff, and the journeys and membership changes are step functions `state(b) = f(state(b-1), inputs(b))`. A strategy picks the Flow of each step; every strategy runs in its own database and is compared with the reference after every epoch on every output table.

| Strategy | Events | Identity | Profiles | Computed attributes | Cart window | Audiences | Statistics |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `L0` (reference) | rebuilt from the snapshot and all sealed arrivals | unification of the whole graph to its fixpoint | assembled for every component; every behavior table and the activities rebuilt | every attribute over all profile events | scan of the events in the window | every rule over every profile, diffed with the previous members | appended every epoch |
| `B` (baseline) | as `L0` | high-water-mark unification: in full at the first epoch (at most `merge_iterations` passes, default 3), afterwards the events after the mark added to the previous graph, with an erased customer's previous component re-derived (at most `merge_iterations_incremental` passes, default 2); unconverged edges are reported, not failed | as `L0`: the production audience build rebuilds the profiles, every behavior, and the activities in every run | as `L0` | as `L0` | one generated query per audience (see [Segment queries](#segment-queries)), diffed with the previous members | as `L0`, and insert statistics count each segment's query in turn (see [Insert statistics](#insert-statistics)) |
| `L1` | key-lookup dedup, drop erased events (a rewrite, since a Flow stage can't delete rows) | unification passes to the fixpoint over a touched graph: the components an erasure rebuilt and the epoch's links between components | assemble only the profiles the epoch touches or rebuilt; each behavior table on its own: re-key merged nodes, drop erased events, add the epoch's events; re-rank the activities of those profiles and of profiles that lost a listed event | all-time attributes from maintained partials (the epoch's events added, merged profiles combined, rebuilt profiles recomputed); windowed ones recomputed for the affected profiles | scan | every rule over the affected profiles only, diffed for those; audiences a rule change rebuilds are backfilled over every profile (see [Rule churn](#rule-churn)) | appended every epoch |
| `L1-retract` | as `L1` | as `L1` | as `L1` | as `L1` | maintained: upsert the epoch's carts, recompute keys with erased carts, retract expired keys | as `L1` | appended every epoch |
| `L1-lazy` | as `L1` | as `L1` | as `L1` | as `L1` | scan | as `L1` | computed on read (a timed `stats` step) |
| `L2-uf` | as `L0` | the whole graph in one `connected_components` step (union-find on the Wvlet engine), recorded as one pass | as `L0` | as `L0` | as `L0` | as `L0` | as `L0` |

Every `L*` strategy evaluates audiences with the same Flow, `cdp_audiences_evaluate`: it evaluates every rule for exactly the profiles named in `audience_scope` (L0: every profile; L1: the affected ones). Every strategy assembles profiles with the same Flow, `cdp_profiles_assemble`: it rebuilds exactly the profiles named in `profile_scope` and never reads the previous `profiles`, so L0 still uses no prior state. L1 reads and unpivots only the CRM and update rows of the scope's customers. The journeys run the same Flows in every strategy, on the strategy's own state.

`B` (baseline) is each job in the production shape, limits included, and the baseline the `L*` strategies are costed against. Today that is high-water-mark unification with its pass caps (see the identity policy under [Policies](#policies)), the full audience build of `L0` (it rebuilds the profiles, every behavior table, and the activities in every run), one query per segment (see [Segment queries](#segment-queries)), and the journey tick (see [Journey tick](#journey-tick)); the other jobs take their production shape in later tracks of [`2026-12-06-cdp-bench-reanchor.md`](../../plans/2026-12-06-cdp-bench-reanchor.md). `B` runs beside the `L*` strategies in its own database and is compared with `L0` after every epoch; its differences are findings (for example a cap that splits persons), not failures. `L1-tick` (see [Incremental tick](#incremental-tick)) runs beside it: `L1`'s prep with the tick evaluated for changed customers only, equal to `B`'s tick. Its prep outputs must equal `L0`'s, and its journeys are compared with `L0`'s as findings, not failures. The L strategies must equal `L0`.

A strategy names the flows of each step in order, and each flow call names the run values it takes (`epoch`, `prev_cutoff`, `cutoff`, `window_sec`, `wait_sec`, `cap_sec`, `cap_count`, `merge_policy`, `activity_cap`, `merge_iterations`, `merge_iterations_incremental`, `fixpoint_passes`); the driver binds them by name, and a call can fix an argument (`cdp_unify_extract`'s `incremental`). A unification pass repeats as `for p in range(1, <cap> + 1) until (<the pass added no edge>)`; `B`'s loop also stops at `merge_iterations_incremental` after an incremental extraction. Init flows run with epoch 0, whose cutoffs are the origin. Declared incremental stages with Wvlet-derived deltas (L2) and an optimizer's choice (L3) are later.

## Policies

- Sealing: epoch `b` seals the deliveries and attribute updates with `prev_cutoff < received_at <= cutoff`. An event's or update's own time doesn't decide its epoch.
- Duplicates: a delivery with an event id that was already accepted is dropped. The first delivery wins. Payloads of one id never conflict.
- Erasure: only a customer's first deletion request counts. Sealed at received time `r`, it erases the records received at or before `r`: the customer's CRM record, its attribute updates, its event deliveries (`customer_id` is the customer), and the anonymous deliveries of the devices it was seen on in those deliveries. Records received after `r` are kept, so a later delivery of an erased event is accepted as new, and a returning customer is a customer missing from the CRM. Everything derived follows: keys with no records leave the identity graph (a component can lose nodes, split, or be renamed), the profile, profile events, computed attributes, and memberships go with them (membership changes report the exits), and the customer's journey states and recorded intents are removed before the journeys step. The inputs aren't rewritten: every reader leaves the erased records out by the ledger of erasures.
- Late events: accepted, and counted as late when `event_time <= prev_cutoff` of the epoch that seals them.
- Identity: a graph of typed keys (`c:` customer id, `d:` anonymous device id, `e:` email, `p:` phone). The CRM links a customer to its email and phone; an accepted event with both ids links its device to the customer (a customer id missing from the CRM is a node too). A device seen only anonymously is its own component until it logs in.
- Unification (leader/follower): each source row (a CRM record, or a distinct customer and device pair of the accepted events) sorts its identifiers by key priority (run data `key_priority`, default customer id, email, phone, device; saved as `unify_keys`); the first non-empty one leads the row, and every identifier of the row, the leader too, follows it in `unify_graph(follower, leader)`. A pass makes every follower adopt the smallest of its leaders and their leaders, and each of its previous leaders follow that one; `unify_passes(epoch, pass, updated_count, edges)` records each pass, where `updated_count` is the number of edges it added and 0 means the fixpoint. Each identifier's canonical id is its smallest leader, which at the fixpoint is the smallest leader of its component: with the default priority, the smallest customer id, or the device itself, which is the component's smallest node. `L0` and `L1` run passes until one adds no edge (at most `fixpoint_passes`, default 64; an epoch fails if any identity edge's ends still disagree); `B` stops after `merge_iterations` passes and publishes what it has, its unconverged edges in `identity_conflicts`. `B`'s extraction is incremental, as production's: `unify_marks(epoch, since_sec, mark_sec, source_rows)` records each run's high-water mark (the latest arrival of the events it saw) and the source rows it read; the next run reads only the events that arrived after the mark and adds their edges to the previous graph, then stops after `merge_iterations_incremental` passes. The first run is a full refresh (`since_sec` -1). In an epoch with an erasure, an incremental run also drops the previous components (`identity_map`) that held an erased customer or a device it was seen on, and re-derives their edges from the remaining rows that touch them, as L1 does, so it stays incremental. The CRM is loaded once, so an incremental run reads none of it.
- ID lookup (`id_lookup(id, id_type, canonical_id)`): every identifier with its type and canonical id. Key statistics: per source table and key type the rows with the key and its distinct values (`cdp_unify_source_key_stats`); per key type the identifiers, the canonical ids that have one, and the most under one canonical id (`cdp_unify_result_key_stats`).
- Identity score: over the keys in the map, pairs in one component and one person (true positives), pairs in one component (predicted), and pairs of one person (truth) give precision, recall, and F1. On generated data, shared, recycled, and junk keys merge people, so precision is below 1, and recall shows devices not yet linked.
- Identity partition: over the same keys, a person is split when its keys are in more than one component, and a component merges persons when it holds keys of more than one; the predicted partition is exact when neither happens. Pairwise scores weigh large components quadratically; these count people.
- Unified profiles: one profile per identity component, with the component id as the profile id, so anonymous devices are profiles until they log in. A profile's customer id is the smallest customer id in its component. Each attribute takes one value across the attribute sources (the CRM, whose records have event time and arrival `created_at`, and the sealed attribute updates, with event time `updated_at` and arrival `received_at`), ignoring nulls and erased records, by the run's merge policy: the latest by event time (`event_time`), the latest by arrival (`arrival`), or an attribute update over a CRM record, then the latest by event time (`source_priority`). Ties keep the greatest value. When identity merges components, the merged profile takes over their attributes and events, and the profiles merged away disappear. `email_opt_in_sec` is the event time of the profile's `email_opt_in` value (the latest among the records giving it).
- Event sources: `web` (source `web`), `app` (`ios`, `android`), `email` (source `email`), and `orders` (`purchase` events of any source). An accepted event is a profile event of every source it matches, keyed by the profile of its customer, or of its device when it has none, in that source's behavior table (`behavior_web`, `behavior_app`, `behavior_email`, `behavior_orders`).
- Activities (`activities`): each profile's events across its behaviors ranked by event time, newest first, as a dense rank (`activity_index` 1 is the latest; events at the same time share a rank, and an event of two behaviors has a row in each); ranks above `activity_cap` are dropped, so a tie at the cap keeps every tied event. Production leaves the order of tied events undefined; here the tie rule is explicit.
- Computed attributes (`profile_attributes_computed`): each profile's values of the computed attribute definitions (see [Computed attributes](#computed-attributes)) at the cutoff. A merged profile's values are over both profiles' events. `L1` keeps, for the all-time attributes, partials per profile, attribute, and value key (count, cents, first and last time): the epoch's profile events add to them, a merged-away profile's partials move to the profile that absorbed it, and the profiles of a component an erasure rebuilt recompute theirs from their events, since partials can't lose events. It recomputes windowed attributes for the profiles with an accepted event, a merge, or a profile event that crossed the edge of an attribute window in the epoch.
- Product catalog (`product_catalog`): each product's current version among the catalog rows sealed by the cutoff, the latest by `updated_at`; ties go to the greatest row (by category, brand, price tier, list price, currency, then arrival). A late row older than the current version is sealed but doesn't win. `L0` and `B` recompute it; `L1` compares the epoch's rows with the current version of their products and records those products in `reference_changes` (kind `product`), a row that doesn't win too.
- Campaigns (`campaign_catalog`): each campaign's current metadata among the rows sealed by the cutoff, by the catalog's rule (ties by channel, objective, category with null as empty, then arrival). `L1` maintains it like the catalog and records the campaigns in `reference_changes` (kind `campaign`).
- Order lines (`order_line_state(order_id, line_no, product_id, quantity, unit_price, status)`): every line sealed by the cutoff, `cancelled` when a sealed update cancels its order (`line_no` 0), else `returned` when one returns the line, else `kept`. A line counts for a profile only while its order's purchase event is accepted and not erased: it belongs to the profile of that event in `behavior_orders`, timed by the event. A line sealed before its purchase waits for it, and an erased purchase delivered again counts its lines again. `L0` and `B` recompute every line; `L1` recomputes the lines of the orders with a line or update sealed in the epoch and records those orders in `reference_changes(epoch, kind, key)` (kind `order`).
- Cart window: the latest `add_to_cart` per key in `(cutoff - window, cutoff]`; the key is the event's customer id, or its device id when the event has none.
- Cart customers: known customers whose own carts (`customer_id` not null) are in the window. Anonymous carts are accepted and counted but stay out. Customers leave as the window slides past their carts.
- Audiences (`audience_members`, one row per audience and profile) are rules over profiles and profile events, given as data in `audience_rules` (see [Audience rules](#audience-rules)). Every run has ten base audiences, which the journeys and the oracle use:
  - `email_reachable` (an attribute condition): `lifecycle_stage` is `new` or `active`, and `email_opt_in`.
  - `cart_recent` (an event count in a window): at least one `add_to_cart` profile event of any source in the window, so an anonymous cart counts for its device's profile.
  - `reachable` (an Or group): `email_opt_in`, or `push_opt_in` with an `app` event.
  - `cart_known` (an event count with a key type): an `add_to_cart` profile event with a customer id in the window, so the profile whose customer has a cart of its own in the window.
  - `purchased` (an event in a window): an `orders` event in `(cutoff - window, cutoff]`.
  - `unsubscribed` (an Or group with an attribute-time bound): an `email_unsubscribe` email event, and either `email_opt_in` isn't true or the event is later than the time of the profile's `email_opt_in` value, so a re-opt-in at or after the unsubscribe clears it.
  - `cart_email` (audience references): in `cart_recent` and `email_reachable`, and not in `unsubscribed`.
  - `category_buyers` (order lines by category): a kept order line of a product currently in `apparel`, at any time, so a return, a cancellation, or a recategorization moves a member with no new event.
  - `promo_clickers` (campaign events in a window): an `email_click` email event in the window of a campaign whose current objective is `promo`.
  - `brand_viewers` (product events): a `product_view` of a product currently of brand `b065` (the brand of the most viewed product, `sku-1`, in generated datasets of the default seed), at any time.
- Membership changes (`audience_changes(epoch, audience, profile_id, change)`): after epoch `b`'s audiences, a member that wasn't in the audience after epoch `b-1` has `entered`, and a member of `b-1` that isn't in it now has `exited`. Membership before the first epoch is empty, so every first-epoch member enters. A profile merged away by identity exits all its audiences. A rule change follows the same diff: a new audience's members all enter at its first build, an edit records who moved, and a retired audience's members all exit. `L1` re-evaluates only the affected profiles: those with an accepted event or attribute update of one of their keys, a key moved by identity, a component an erasure rebuilt (before and after), a profile whose computed attributes were recomputed, a profile with an order whose line or status update was sealed in the epoch (found through `reference_changes` and the order's purchase in `behavior_orders`), a profile with a profile event, at any time, of a product with a catalog row sealed in the epoch, a profile with an order line of such a product (lines needn't appear in the profile's events), a profile with a message event, at any time, of a campaign with a metadata row sealed in the epoch, or a profile event that crossed the edge of a rule window of any kind in the epoch (event time in `(prev_cutoff, cutoff]`, or in `(prev_cutoff - w, cutoff - w]` for a rule window `w`), plus the profiles merged away; the first epoch affects every profile.
- Journey audiences (`cdp_journey_audiences`): each journey's entry, goal, and exit audience. The reminder journey enters from `cart_known` with goal `purchased`; the recovery journey enters from `cart_email` with goal `purchased` and exit `unsubscribed`. Journeys are keyed by the customer id of the entry audience's profiles, because intents are addressed to customers, so anonymous profiles never enter. Goal and exit read the customer's current profile, so they follow identity merges and count the whole profile's events, an anonymous device's before login too. A goal is met at a cutoff after entry when the profile is in the goal audience; a purchase still in the window from before entry counts (a pure audience goal).
- Reminder journey (`cdp_journey`): a customer in its entry audience, not yet in the journey, enters at the cutoff and waits `wait`. Every epoch while waiting, `goal_sec` records the first cutoff after entry at which the goal was met (-1 until then). When the wait expires (`wait_until <= cutoff`), a met goal makes the customer `converted`; otherwise it becomes `reminded` and gets one `reminder` intent. Customers enter once, a customer whose profile already has a customer in the journey doesn't enter (a merged person runs it once), and leaving the entry audience doesn't remove a customer from the journey. `exited_sec` is -1 until a customer exits.
- Recovery journey (`cdp_recovery`): a customer in its entry audience, not yet in the journey, enters at the cutoff and waits `wait`. In every epoch, a met goal exits as `purchased`, otherwise membership of the exit audience exits as `opted_out`. When the first wait ends, a customer whose profile has `push_opt_in` gets a `push` intent and the others an `email` intent, and waits `wait` again (`nudged`); when that ends, a `final_email` intent completes the journey. Customers enter once.
- Frequency cap: a recovery intent is `suppressed` when the customer was sent `cap_count` intents by either journey in `(cutoff - cap_sec, cutoff]`, by the cutoff of the epoch that issued them. A suppressed intent is recorded and the customer still advances. The reminder journey's reminders count toward the cap but aren't capped themselves; the recovery journey runs after it, so the cap counts its reminders of the same epoch.
- Statistics, per epoch: accepted events, sealed deliveries, late events, cart customers, customers per journey state, intents so far, profiles (the population), members per audience (0 for an empty audience), members that entered and exited each audience in the epoch (churn, 0 when none), identity keys and components, recovery customers per state, recovery intents sent and suppressed, and customers erased so far. The tiny test counts duplicates as sealed deliveries after the first of an event in the event table.

## Segment queries

Strategy `B` runs segmentation the way a production CDP does: each audience's rules compile to one Wvlet query over `profiles` (the job's customers table), the behavior tables, and `profile_attributes_computed`, and the prep runs the queries one at a time, each saving its members to `audience_evaluated` before `cdp_audiences_full` diffs them. `CdpSegmentQueries` generates them; a run writes each audience's query to `segments/<audience>.wv` in its folder.

- An audience is an Or of its groups and a group an And of its conditions. An attribute condition is a test on the profile's column (null never matches); an events condition is `profile_id in (...)` over the event source's behavior table, or over the union of the behaviors with each event once when the source is empty, grouped and counted when `min_count` is above 1; a computed condition reads the computed attribute; a product or campaign condition is an events condition joined with `product_catalog` or `campaign_catalog`; an order-lines condition is `profile_id in (...)` over `behavior_orders` joined with the kept lines of `order_line_state` (and `product_catalog` when it tests an attribute), timed by the purchase; a reference inlines the referenced audience's query. `negate` wraps the condition in `not`.
- Time window (`segment_window`): `cutoff` counts events in `(cutoff - window, cutoff]`, the policy; `truncated` truncates the cutoff to the window's unit (the largest of a day, an hour, or a minute that divides the window) and counts events in `[end - window, end)`, bounded at both ends as one production generator does. Under `cutoff`, `B`'s members equal `L0`'s.
- The queries also compile to DuckDB SQL: after every epoch of the tiny runs and of the CI dataset's `medium` and `complex` runs, each audience's query runs on `B`'s L-Store database and over the oracle's DuckDB tables in both window modes, and the members must agree; under `cutoff` a base audience's members must also be the oracle's. The member counts per mode are written to `segment_windows.tsv`, and their differences are findings of the segmentation job.

## Insert statistics

After each audience build, a `statistics` step writes the insert statistics in a transaction of its own after the journey block, as production runs them as a separate job: the customer count (`audience_statistics(epoch, size, created_sec)`) and each segment's size (`segment_statistics(epoch, segment, size, job, created_sec)`), where `epoch` is the build's run, `job` is `build` or `rule_change`, and `created_sec` is the build's cutoff or the rule change's time. An audit in the statistics step refuses a build that writes a segment twice for its run. The step has its own row in `metrics.tsv`, and its time counts toward the epoch on the replay clock but not toward the journey's freshness.

- `L*` (`cdp_insert_statistics`): one pass over `audience_members`, every audience with a row (0 for an empty one).
- `B` (`CdpInsertStatistics`), as a production CDP's batch job: count the customers, then each segment's generated query (see [Segment queries](#segment-queries)) in turn, in rule order, skipping a segment that already has a statistic created in `[cutoff, cutoff + 1 day)` (the same-period dedupe).
- Rule change (`CdpBenchArm.changeRules`, and a stream's edits in the `rules` step): saving new rules runs the segment job for each changed audience at once, for the last build's run. A stream's adds run no job; a new audience's first statistic comes from its first build, and the audit checks each audience only in the runs it was live. `B` appends the count without a dedupe, as production's segment job does; `L*` replace the run's row of the segment.
- So a rule edit during a build, after the previous build's statistics, makes `B` count the segment twice for the previous run and skip it in the new one; the test reports both as audit findings (`auditStatistics`), and `L0` has none. In every epoch of the tiny runs, each strategy's statistics, `B`'s count loop included, equal the profiles and audience sizes of the reference's checked statistics.

## Journey tick

Strategy `B` runs journeys the way a production CDP's batch tick does: each journey is a definition saved as data at init, and one Flow, `cdp_journey_tick`, evaluates every definition at each epoch's cutoff.

- Definitions (`journey_defs`, `journey_stages`, `journey_steps`, `journey_branches`, from `CdpJourneyDefs` or a run's own): a journey has an entry audience, an optional goal audience, a re-entry mode (`none`, or `after_exit` after a wait), and an A/B salt. A stage has steps (the first is where customers enter), an optional exit audience, and an optional milestone audience. A step is a duration wait (released when it was entered at or before `cutoff - wait`), a date wait (released at a time), a first-match decision, an A/B split, an activation (records an action when a customer enters it), a jump to a stage, or an end (closes the journey with its name as the outcome). A branch's condition is always, an audience, a profile flag (`push_opt_in`, `email_opt_in`), a milestone reached before the tick, or an A/B bucket range.
- A/B buckets: `hash(salt:customer:step) % 100`, with Wvlet's `hash` (DuckDB's value). Sticky mode hashes that; re-entry mode adds the journey entry time, so a re-entered customer is assigned again; periodic mode adds the start of the tick's period.
- State (`journey_tick_state`): one row per journey, customer, and node (`journey`, `stage:<s>`, `step:<s>`, `milestone:<s>`) with entered and left times (-1 while unset) and an outcome on the journey row (`goal`, `exit`, or an end step). A customer is in a step when it entered it and hasn't left. The rows carry the per-column entered and left times of a production state table without a schema per journey.
- Order: goal, milestones, re-entry, stage assignment (entry into the first stage and step), exits, then steps. Every evaluation reads the previous tick's state, so a customer moves at most one step per tick, and a wait released at a tick reaches the next decision or activation at the following tick. An earlier evaluation claims a customer: a goal excludes it from exits and steps, an exit from steps, and a decision takes its first matching branch.
- Entry: the customer id of each entry-audience profile enters, unless a customer of its profile is in the journey (a merged person runs it once); a re-entrant's own earlier rows don't count.
- Merge: the candidates and the kept rows group by node, keeping the earliest entered and left time. Re-entry moves every earlier row of the customer to `journey_tick_history` (kind `reentry`); a jump moves its stage, step, and milestone rows (kind `jump`) and enters the target stage's first step.
- Integrity checks, in the journey block before it publishes: an active customer has exactly one open stage and one open step, an open stage or step belongs to an active journey, no row entered before its journey, one active customer per profile and journey, and an action at most once per epoch, customer, and step. A failed check publishes nothing.
- The reminder and recovery journeys as definitions: reminder = a wait, then a decision on the `purchased` milestone (end `converted`) or a `reminder` activation (end `reminded`); recovery = goal `purchased`, stage exit `unsubscribed`, a wait, a decision on `push_opt_in` to a `push` or `email` activation, a wait, then a `final_email` activation (end `completed`). Quiet hours, holdouts, and frequency caps are not part of the tick, so recovery intents aren't capped.
- Findings: after every epoch, `B`'s entries, actions per action, and outcomes per journey are counted beside `L0`'s (a recovery purchase is the goal, an opt-out the exit) in `journey_findings.tsv`. Entries agree by construction and are checked; the rest is reported. On the tiny fixture, decisions and actions come one tick after `L0`'s, and the capped recovery email is sent.

### Journey simulation

The journey simulation runs `B`'s definitions over the stream at a slower tick cadence without publishing, as a production tick can stop before publication to preview a journey.

- Cadence `k` ticks at the epochs divisible by `k` (`simCadences`; 1 is the live tick). Each simulated tick runs on a new L-Store branch of `B`'s database, forked after `B`'s journey of the epoch: it restores the cadence's tick tables from its previous branch (empty at its first tick), drops the customers erased in the epochs it skipped, and runs `cdp_journey_tick` and the integrity checks. `main` never changes, and the previous branch is dropped.
- `cdp_journey_tick_report(epoch, cutoff)` counts a tick per journey: `entries`, `in_step:<step>` (active customers per open step after the tick), `outcome:<o>`, `action:<a>`, `wait_released` (waits the tick moved on), and `wait_lag_sec` (their summed lag past the due time). `journey_simulation.tsv` has every tick, `journey_cadences.tsv` the totals per cadence and journey.
- A slower cadence releases a wait at the first tick after its due time and sees the audiences only at its own cutoffs: on the tiny fixture, cadence 2 never enters `c006` (in `cart_known` only at epoch 1) and misses `c001`'s recovery goal (its purchase is over by the next tick), so `c001` gets a push, and cadence 3 releases `c004`'s wait 1800 seconds late.

### Incremental tick

Strategy `L1-tick` is `L1`'s prep plus `B`'s tick evaluated only for the customers whose journeys can move; its journey tables must equal `B`'s after every epoch, and its cost is compared with `B`'s.

- `cdp_journey_tick_scope` saves `journey_tick_scope`: customers with tick state whose profile is in `audience_scope` (membership, attributes, or identity may have changed), the customer id of each such profile (a possible entrant), customers the previous tick moved (a row entered or left at `prev_cutoff`), customers with a wait or re-entry wait due in `(prev_cutoff, cutoff]`, and customers at a periodic A/B step whose period starts anew.
- `cdp_journey_tick(epoch, cutoff, scoped)`: with `scoped`, the evaluations read only the scoped customers' rows and every other row is kept; checks across customers (one customer per profile, entry and re-entry blocking) still read every customer. `B` runs it with `scoped = false`.
- `journey_tick_cost.tsv`: per epoch, `B`'s and `L1-tick`'s journey step time, the scope size, customers with state, and those in scope. On the tiny fixture every profile changes in every epoch, so the scope is everyone; the generated run shows the skipped customers.

## Epoch protocol

Epochs run one at a time; an epoch is never skipped. Before the first epoch, one block loads the dataset's files and the generated clock into `raw_*` tables and `clock`, and `cdp_init` normalizes them.

1. `cdp_offer` lands the epoch's arrivals (the upstream system, not a measured step).
2. Prep: one `transaction { … }` block runs the strategy's events, identity, profiles, computed-attribute, and cart-window Flows and `cdp_audiences`, audits them (no duplicate events, no event an erasure removed, no identity conflicts, one component per key, one row per profile, per profile event, and per profile and computed attribute), and commits at version `Vprep(b)`. It refuses an epoch that is already prepared.
3. Journey: one block runs `cdp_journey` and `cdp_recovery` (`B`: `cdp_journey_tick` and its integrity checks) (and `cdp_stats` unless statistics are lazy) against the database as of `Vprep(b)`, whose journey states are those of `Vjourney(b-1)`, audits them (one row per customer in each journey state, and each intent at most once per customer and action in both journeys), and commits the states, intents, statistics, and batch progress at `Vjourney(b)`. It refuses an epoch that isn't prepared or already ran, and a retry after a failed block commits each intent once.

A failed stage or audit publishes nothing. Every strategy runs the same protocol in its own database, with its own journey states. Before the first epoch, a strategy's init also builds its maintained state (`L1`: the identity map, profiles, and computed attributes of the snapshot with their partials; `L1-retract`: also the cart window).
