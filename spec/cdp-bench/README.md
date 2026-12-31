# cdp-bench

cdp-bench is a customer-data platform (CDP) benchmark for Wvlet. It replays a stream of synthetic customer data in batches (epochs) through Wvlet Flows that keep the application state of a CDP in an L-Store database: deduplicated events, resolved identities, unified profiles, audiences, and marketing journeys. Each strategy computes the same outputs a different way (full recompute, hand-written incremental Flows, or the shape of a production CDP), and the harness checks every strategy against a reference after every epoch while it measures cost and freshness.

This page is a walk-through:

1. [The scenario](#the-scenario): what the CDP does, and the question the benchmark asks.
2. [A first run](#a-first-run): one command, about 7 minutes on a laptop, then open the result.
3. [Ask a question](#ask-a-question): the command, run time, and report for each question the benchmark answers.
4. [How a run works](#how-a-run-works): the statements the driver sends, and where the code is.

[`REFERENCE.md`](REFERENCE.md) defines every output, policy, option, and metric exactly; the plan and its gates are in [`plans/2026-12-04-cdp-bench.md`](../../plans/2026-12-04-cdp-bench.md).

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
- Meanwhile `c007` turns out to be a second account of the person behind `c003` (it logs in on `c003`'s device), so identity merges their profiles; `c003` later asks for erasure, and its records, profile, and journey state disappear. See [Tiny fixture](REFERENCE.md#tiny-fixture).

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
| `L2-auto` | `L0`'s queries as incremental models: the engine derives every delta itself. Must equal `L0`. Runs when named in `--strategies`. |
| `B` | Baseline in the shape of a production CDP (capped unification passes, one query per segment, a journey tick over journey definitions). Differences from `L0` are reported as findings. |
| `L1-tick` | `L1` plus `B`'s journey tick evaluated only for customers that can move. Only the tests run it; `--strategies` doesn't take it. |

An independent oracle (Wvlet queries compiled to DuckDB SQL, written from the policies, not from the Flows) checks the reference. Details: [Strategies](REFERENCE.md#strategies), [Oracle](REFERENCE.md#oracle).

## A first run

All commands run from the repository root and write under `target/`.

1. Build the `cdp-bench` command:

   ```sh
   ./sbt bench/pack
   ```

   It reads the Flows under `spec/cdp-bench`, so run it from the repository root. `wvlet-bench/target/pack/bin/cdp-bench <command> --help` lists a command's options.

2. Run the [tiny fixture](REFERENCE.md#tiny-fixture) through `L0` (the reference), `L1` (incremental Flows), and `B` (the shape of a production CDP):

   ```sh
   wvlet-bench/target/pack/bin/cdp-bench run
   ```

   It takes about 7 minutes on a laptop and prints a line per epoch:

   ```
   run-cdp-bench-tiny-20261213-200324: L0, L1, B, 6 epochs
   epoch 1 of 6 (cutoff 2026-03-02 09:30) done
   …
   epoch 6 of 6 (cutoff 2026-03-02 12:00) done
   Summary: target/cdp-bench/run-cdp-bench-tiny-20261213-200324/summary.md
   ```

   After every epoch, `L1`'s outputs must equal `L0`'s, or the run stops with the table that differs. `B` isn't checked: its differences from `L0` are findings (see [Strategies](REFERENCE.md#strategies)).

3. Read `summary.md`. Its first table follows the [scenario](#the-scenario) epoch by epoch, from `L0`'s `stats` table:

   | epoch | cutoff (UTC) | events | profiles | in cart | waiting | converted | reminded | intents |
   |---|---|---:|---:|---:|---:|---:|---:|---:|
   | 1 | 2026-03-02 09:30 | 12 | 8 | 3 | 3 | 0 | 0 | 0 |
   | 2 | 2026-03-02 10:00 | 15 | 8 | 4 | 5 | 0 | 0 | 0 |
   | 3 | 2026-03-02 10:30 | 15 | 8 | 1 | 2 | 1 | 2 | 2 |
   | 4 | 2026-03-02 11:00 | 18 | 7 | 1 | 1 | 1 | 4 | 4 |
   | 5 | 2026-03-02 11:30 | 21 | 6 | 1 | 1 | 1 | 4 | 4 |
   | 6 | 2026-03-02 12:00 | 19 | 6 | 1 | 0 | 2 | 3 | 3 |

   - Carts put customers in the reminder journey (`waiting`). At epoch 3 the first 60-minute waits end: `c001` bought, so it's `converted`, and the others are `reminded`, each with an intent.
   - `profiles` drops from 8 to 6 at epochs 4 and 5 as identity resolution merges accounts of one person, such as `c007` into `c003`'s. At 11:45 `c003` asks for erasure, so at epoch 6 its events are gone and `events` falls from 21 to 19.

   Then come the audiences (members at the end, entries and exits over the run) and the cost of each strategy's prep and journey transactions per epoch, in milliseconds. On six tiny epochs, `L1` isn't faster than `L0`: there is little data to skip, so compilation dominates. Whether incremental Flows pay off is what the sweeps under [Ask a question](#ask-a-question) measure.

   After the step costs, the summary breaks each strategy's epochs down per job (ingestion, unification, audience build, segmentation, statistics, journey) and lists where `B`'s outputs differ from `L0`'s (see [Per-job report](REFERENCE.md#per-job-report)).

   Options: `--strategies L1` leaves out `B`. `--fixture generated --sf 0.01 --interval 1h --epochs 24` runs a [generated dataset](REFERENCE.md#generated-datasets) of 10,000 people instead, generated when missing. All options: [Single run](REFERENCE.md#single-run).

4. Open a strategy's database. The run keeps one L-Store database per strategy under `target/cdp-bench/<run>/`, next to the [metrics](REFERENCE.md#metrics) TSV files. Build the Wvlet CLI of this repository (the release CLI may not read the current format), start its REPL, and import the database as `cdp`, the name the Flows write to:

   ```sh
   ./sbt cli/pack
   wvlet-cli/target/pack/bin/wv
   ```

   ```sql
   import database 'target/cdp-bench/<run>/L0' as cdp
   show tables in cdp
   from cdp.audience_changes where audience = 'cart_known' order by epoch
   from cdp.journey_state
   show versions in cdp.audience_members
   from cdp.audience_members at version 29
   ```

   Every epoch commits its offer, prep, and journey steps as one version each, so `show versions` lists a version per step that changed a table, and `at version` reads a table as of one of them. Times are epoch seconds (`entered_sec`, `cutoff_sec`, …).

5. Re-run one Flow by hand on a copy of a database, with the Flow's job folder as the working folder (`-w`) so its definition is in scope. Give the database's absolute path: a relative one resolves against the job folder.

   ```sh
   cp -R target/cdp-bench/<run>/L0 target/cdp-l0-copy
   wvlet-cli/target/pack/bin/wvlet run -w spec/cdp-bench/segment "import database '$PWD/target/cdp-l0-copy' as cdp
   run flow cdp_window_scan(cutoff = 1772452800, window_sec = 7200)"
   wvlet-cli/target/pack/bin/wvlet run "import database 'target/cdp-l0-copy' as cdp
   from cdp.cart_window"
   ```

   `run flow` prints each stage's state. With a 2-hour window instead of the run's 1 hour, the cart window at 12:00 has `c005` as well as `c004`. This works for a Flow whose models are in its own folder; most of `journey/` and `audience/` use other folders' models and run only through the driver.

## Ask a question

Each question below is one command over a generated dataset, and each writes a markdown report next to its TSV files. The commands run the 100-person CI dataset unless `--sf` names a larger one (generated when missing). On such small data the times show how the work is shaped, not what it costs at scale.

| Question | Command | Laptop time | Report |
|---|---|---|---|
| [How does cost change as epochs get shorter (fresher outputs)?](#cost-and-freshness) | `cdp-bench sweep --intervals 1d,6h --strategies L1` | 25 min | `summary.md` |
| [How does cost grow with the number of segments?](#cost-and-segment-count) | `cdp-bench sweep --intervals 1d --audiences 10,30 --strategies L1,B` | 15 min | `segment_scaling.md` |
| [Do short-lived segments, as agents create them, pay off incrementally?](#segment-churn) | `cdp-bench sweep --intervals 12h --horizon 12h=3d --strategies L1,B --rule-churn none,agent` | 14 min | `churn.md` |
| [What does capping identity unification lose?](#identity-pass-caps) | `cdp-bench unify-report --sf 0.01 --hubs 0,100 --max-cap 5` | seconds | printed |

A sweep writes under `target/cdp-bench/sweep-<dataset>-<time>/`, a cell folder per interval (and per swept size or preset), and logs the report's path after each cell. It deletes each cell's databases unless `--keep` is given. Every strategy but `B` is checked against `L0` after every epoch, as in `run`.

### Cost and freshness

A shorter epoch publishes fresher outputs but runs the pipeline more often. The interval sweep replays the same dataset at each interval and compares each strategy's cost with `L0`'s, which recomputes everything every epoch.

```sh
wvlet-bench/target/pack/bin/cdp-bench sweep --intervals 1d,6h --strategies L1
```

In `summary.md`:

- **Runs**: per interval and strategy, the epochs, the cost of epoch 1 and of a steady epoch (the median of epochs 2 on), and the cost per hour of stream.
- **Steady ms per epoch by application**: where the time goes (events, identity, profiles, audiences, journeys, statistics).
- **Ratio to L0**: below 1, the strategy is cheaper than recomputing. The crossover is the shortest interval at which it stops being cheaper.
- **Sustainable rate**: how much faster the stream could arrive before epochs fall behind.

For example, on the 100-person CI dataset (`L1`'s steady epoch over `L0`'s, from the ratio table):

| strategy | interval | identity | profiles | audiences | prep step | epoch |
|---|---|---:|---:|---:|---:|---:|
| L1 | 6h | 0.89 | 1.57 | 1.34 | 1.35 | 1.27 |
| L1 | 24h | 1.44 | 1.70 | 1.61 | 1.42 | 1.45 |

At this size, `L1` costs more than `L0` at both intervals: an epoch touches 4% to 14% of the events, and `L1`'s bookkeeping costs more than recomputing 100 people. The crossover row says the same, `6h` for most applications: `L1` is no faster even at the shorter interval. Larger datasets and shorter intervals change fewer events per epoch, which is where incremental Flows should win.

Run every interval from 7 days to 1 minute with `--intervals all` (the default), and a larger dataset with `--sf 0.01`; those take hours. On a shared host, split them into chunks with `--name` and `--budget` ([Resumable sweeps](REFERENCE.md#resumable-sweeps)). Options and definitions: [Interval sweep](REFERENCE.md#interval-sweep).

### Cost and segment count

A CDP evaluates every segment (audience) each epoch, and production computes each segment's statistics with one query per segment. A segment sweep adds curated audiences to the 10 base ones and measures how segmentation and statistics time grow with their number.

```sh
wvlet-bench/target/pack/bin/cdp-bench sweep --intervals 1d --audiences 10,30 --strategies L1,B
```

`segment_scaling.md` has, per strategy and audience count, the median ms per epoch of segmentation and of statistics, and per strategy a growth exponent: 1 means time grows linearly with the number of segments. `B` compiles and runs a query per segment, so it grows about linearly; `L1` evaluates every rule in one pass per reference level. Add `--segment-complexity simple,medium,complex` to make each segment's rules larger.

For example, on the CI dataset at 24-hour epochs:

| strategy | audiences | segmentation ms | statistics ms | compile ms | query chars |
|---|---:|---:|---:|---:|---:|
| B | 10 | 408 | 647 | 784 | 6424 |
| B | 30 | 804 | 641 | 1666 | 13128 |
| L1 | 10 | 1932 | 438 | 0 | 0 |
| L1 | 30 | 1411 | 384 | 0 | 0 |

`B`'s compile time and query text double with three times the segments. `L1`'s time falls instead: on 100 people, a 7-epoch cell's timings are noise, and the first cell also warms up the JVM. Read exponents from a larger dataset (`--sf 0.01` or more) and more audience counts (`--audiences 10,30,100,300`).

Details: [Segment scaling](REFERENCE.md#segment-scaling) and [Audience rules](REFERENCE.md#audience-rules).

### Segment churn

AI agents add, edit, and retire segments often, and many live a short time. `L1` maintains a segment incrementally but must first build it over every profile (the backfill); `B` rebuilds every segment every epoch. A churn sweep replays a stream of rule changes and charges each strategy's cost to the segments it built.

```sh
wvlet-bench/target/pack/bin/cdp-bench sweep --intervals 12h --horizon 12h=3d --strategies L1,B --rule-churn none,agent
```

`churn.md` has, per preset and strategy, the time spent on rule changes, backfills, the whole prep, and probes, and the approximate cost per stream audience. Its **Break-even** section says, per strategy, from which lifetime a segment costs less than under `B`, or that none does.

For example, on the CI dataset at 12-hour epochs over 3 days, the `agent` preset added 62 stream audiences:

| churn | strategy | stream audiences | rules ms | backfill ms | prep ms | cost per audience ms | break-even |
|---|---|---:|---:|---:|---:|---:|---|
| none | L1 | 0 | 0 | 0 | 47722 | 0 | |
| agent | L1 | 62 | 2865 | 4907 | 39055 | 198 | |
| agent | B | 62 | 3458 | 0 | 29096 | 81 | |

`L1` spent 4.9 s rebuilding added and edited audiences over every profile, and its cost per audience is over twice `B`'s, so `churn.md` says no lifetime pays off. On 100 people, rebuilding every segment every epoch is cheap; whether long-lived segments pay off incrementally needs a larger dataset.

Add `--probes on` to also run the exploratory queries an agent issues before it defines a segment, and `--probe-target concurrent` to run them while the next epoch prepares. Details: [Rule churn](REFERENCE.md#rule-churn), [Probes](REFERENCE.md#probes), and [Reading the churn report](REFERENCE.md#reading-the-churn-report).

### Identity pass caps

Identity resolution links cookies, devices, emails, and customer ids into persons by repeated passes until nothing changes. `B` caps the passes (3 at the first epoch, as production does), which can leave a person split across two ids. `unify-report` generates identity graphs and shows, per cap, what is left unconverged.

```sh
wvlet-bench/target/pack/bin/cdp-bench unify-report --sf 0.01 --hubs 0,100 --max-cap 5
```

Its first table, for clean data at sf 0.01:

```
sf 0.01, 10000 people, 0 hubs: 26804 identifiers, 15381 identity edges, 11424 persons (largest 64 identifiers, p99 6); unification converges in 5 passes

| pass cap | passes run | edges the last pass added | unconverged edges | split persons |
|---:|---:|---:|---:|---:|
| 1 | 1 | 249 | 351 | 173 |
| 2 | 2 | 359 | 22 | 4 |
| 3 | 3 | 23 | 13 | 1 |
| 4 | 4 | 6 | 0 | 0 |
| 5 | 5 | 0 | 0 | 0 |
```

At `B`'s cap of 3, 13 identity edges stay unconverged and one person keeps two ids; 5 passes reach the fixpoint. With 100-customer hubs, cap 3 leaves 6 unconverged edges and the largest person grows from 64 to 439 identifiers.

`--hubs 100` adds dirty data: a device and a placeholder email shared by 100 customers each, which merge unrelated people. `cdp-bench graph` times the unification variants themselves. Details: [Unification benchmarks](REFERENCE.md#unification-benchmarks).

## Tests

Contributors changing a Flow, a policy, or the driver run the tests. The quick checks take seconds to a few minutes; CI runs them:

```sh
./sbt "bench/testOnly *CdpBenchTest *CdpGenTest"
```

With `WVLET_CDP_BENCH_FULL=1`, the tests that take minutes each also run: every strategy over the tiny fixture, compared with `L0`, the [oracle](REFERENCE.md#oracle), and the hand-derived expected files under `tiny/expected/`, and the policy and journey tests. The whole `CdpBenchTest` class takes over half an hour on a laptop:

```sh
WVLET_CDP_BENCH_FULL=1 ./sbt "bench/testOnly *CdpBenchTest"
```

They also run weekly outside CI, see [Test tiers](../../design/testing.md#test-tiers).

`cdp-bench run` uses the same driver and the same check against `L0`, but not the oracle or the expected files.

## How a run works

The driver is `CdpBenchArm` in [`CdpBenchHarness.scala`](../../wvlet-bench/src/main/scala/wvlet/lang/cdpbench/CdpBenchHarness.scala): one arm runs one strategy over one database. It sends only Wvlet statements, so every step can be reproduced by hand. Each statement compiles with every `.wv` file of the six job folders in scope (see [Layout](REFERENCE.md#layout)).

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

4. **Journey**, one transaction on top of the prep version: `cdp_journey` and `cdp_recovery` (`B`: `cdp_journey_tick` and its integrity checks), `cdp_stats`, and their audits. `cdp_insert_statistics` follows as a step and a transaction of its own.

5. **Check and measure**: after each epoch the test compares every output table with `L0` (and on the tiny fixture with the oracle and `tiny/expected/`), and records step times, CPU, heap, table maintenance, and freshness on the replay clock.

The full protocol is in [Epoch protocol](REFERENCE.md#epoch-protocol).

### Where the code is

The `wvlet-bench` module (sbt project `bench`), under [`wvlet-bench/src/main/scala/wvlet/lang/cdpbench/`](../../wvlet-bench/src/main/scala/wvlet/lang/cdpbench) and its tests under [`wvlet-bench/src/test/scala/wvlet/lang/cdpbench/`](../../wvlet-bench/src/test/scala/wvlet/lang/cdpbench):

| File | What it holds |
| --- | --- |
| `CdpBenchMain.scala` | The `cdp-bench` command and its options |
| `CdpBenchRun.scala` | `cdp-bench run` and its `summary.md` |
| `CdpBenchHarness.scala` | `CdpRun` (run parameters and clock), `CdpStrategy` (the flows of each strategy), `CdpBenchArm` (the driver), metrics output |
| `CdpBenchTest.scala`, `CdpChecks.scala` | The tiny-fixture tests and policy tests; the agreement checks they and the sweep share |
| `CdpGen.scala`, `CdpGenReference.scala`, `CdpDataset.scala`, `CdpBenchGenerate.scala` | The data generator, its products and campaigns, the Parquet dataset and manifest, and its entry point |
| `CdpGenTest.scala`, `CdpGenStats.scala` | Generator determinism, calibration targets, and a generated run through every strategy |
| `CdpBenchSweep.scala`, `CdpCapacity.scala` | The interval sweep and its reports |
| `CdpSegmentScaling.scala`, `CdpChurnReport.scala` | The reports over audience counts, and over rule churn and probes |
| `CdpMetrics.scala` | Percentiles, freshness, and maintenance of a run |
| `CdpAutoModels.scala` | The incremental models of `L2-auto` |
| `CdpJobReport.scala`, `CdpJobCells.scala` | The cost of each job in a run, and over the cells of sweeps |
| `CdpSweepCellRun.scala`, `CdpSweepCheckpoint.scala` | One cell of a sweep, and its stored progress |
| `wvlet-bench/scripts/cdp-bench-chunks` | Runs a named sweep in chunks under a host's bench lock |
| `CdpGraphBench.scala`, `CdpIdentityGraph.scala`, `CdpUnifyReport.scala`, `CdpUnifyModel.scala` | The unification benchmarks (`cdp-bench graph`, `cdp-bench unify-report`), with their graphs and the passes in memory |
| `CdpOracle.scala` | The DuckDB oracle over [`oracle/`](oracle) |
| `CdpAudienceRules.scala`, `CdpComputedAttributes.scala`, `CdpJourneyDefs.scala` | Audience rules, computed attributes, and journey definitions as data |
| `CdpRuleStream.scala` | The rule-change stream (see [Rule churn](REFERENCE.md#rule-churn)) |
| `CdpProbeStream.scala` | Agents' exploratory probe queries and their checks (see [Probes](REFERENCE.md#probes)) |
| `CdpSegmentQueries.scala`, `CdpInsertStatistics.scala`, `CdpJourneyTick.scala`, `CdpJourneySim.scala` | Strategy `B`'s production-shaped jobs |
