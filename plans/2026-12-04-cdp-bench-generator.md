# cdp-bench data generator

## Goals

- Generate cdp-bench inputs at any scale (sf1 and up) that look like the data of a real customer data platform, so results convince someone who runs one.
- Same fixture ID (generator version, seed, parameters) gives the same rows on every run and machine, so results compare across engines, runs, and later AI-agent tasks.
- One arrival stream replays at 24h, 1h, 30m, 5m, and 1m over the same horizon; rows per batch follow from the stream.
- Cover all five application families from the first version, so adding identity resolution later doesn't force a new corpus and new baselines.

## Background

- `tiny-v1` (#2846) is a toy on purpose: 6 profiles, 3 event types, integer minutes, and events already keyed by a clean `profile_id`. It proves correctness by hand but doesn't look like CDP data, and its schema can't feed identity resolution.
- Real CDP inputs differ in ways that drive cost:
  - anonymous cookie and device ids next to emails, phones, and CRM ids from several sources, stitched into people
  - events with properties: sessions, product views, carts, checkouts, orders with values, and email or push sends, opens, clicks, and unsubscribes
  - profile attributes that change: consent, lifecycle stage, sign-up channel
  - UTC timestamps with daily and weekly cycles, mobile batches uploaded hours late, and duplicates from retries
  - heavy-tailed activity: most profiles dormant, a few very active, part of the traffic never identified
- At large scales, hand-derived expected state isn't possible. Correctness comes from the two arms agreeing after every epoch, plus an independent oracle.
- The engine's `TpchGen` already shows how: each table is cut into blocks of 10K rows, each block draws from its own seeded random stream, and blocks generate in parallel. It is deterministic per (table, block) on the JVM. No test pins its values across platforms.
- The Flows read `tiny-v1` by literal paths (`spec/cdp-bench/flows/cdp_bench.wv`), so another dataset needs a binding.

## Design

Lane: Standard. It fixes the dataset contract (schema, scale, arrival model, calibration) that later PRs and recorded baselines depend on.

How a developer uses it:

- Generate: `WVLET_CDP_BENCH_SF=1 ./sbt "runnerJVM/testOnly *CdpBenchGenerate"` writes `target/cdp-bench-sf1/` (on bench hosts `<root>/cdp-bench-sf1`, as for the other suites), with `manifest.json`. Without the variable, the class does nothing.
- Run: the bench takes a dataset folder, an interval, and a horizon. It runs both arms epoch by epoch through the Flows and stops at the first epoch where they disagree.
- Record: every run writes the fixture ID, the interval, and the policy parameters next to `metrics.tsv`, so a result names exactly what produced it.
- CI runs only a very small generated scale (about 100 people) and the tiny fixture.

The data:

- **A realistic schema, one for all scales.**
  - People live behind identity keys: anonymous cookie and device ids, plus emails, phones, and CRM ids, from several sources. Some keys link people, and the true person behind each key is kept as hidden ground truth.
  - Profile attributes with change events: country, time zone, consent per channel, lifecycle stage, and sign-up channel.
  - Events with properties: sessions, product and category views, carts, checkouts, orders with value and currency, and email and push messages with opens, clicks, and unsubscribes.
  - UTC timestamps; ids are stable strings.
  - The tiny fixture is rewritten in this schema as `tiny-v2` (still small and checked by hand), and the Flows move to it.
- **Calibrated against stated targets.** The manifest holds target statistics, and a test checks them on generated data:
  - events per person and the share of dormant people
  - share of anonymous-only traffic and keys per person
  - funnel rates: view → cart → checkout → purchase
  - session length, message open and click rates, consent rates
  - late and duplicate rates

  The targets come from public e-commerce clickstream data (for example Google's GA4 sample dataset and the UCI Online Retail dataset): aggregate shapes only, never rows, each with its source and licence checked first. No product or customer data.
- **Arrival model.** Each event gets an event time, then an arrival time = event time + a delay. The clock never enters this step.
  - Arrival rate is its own parameter (events per day, with a default per scale), separate from the snapshot scale.
  - Delays: most events within a minute, some within 30 minutes, and mobile batches hours late.
  - Duplicates: retries resend some events with the same id and payload.
  - Outage windows hold arrivals back, then release them in a burst. That gives empty ticks and backlog at small intervals.
  - The default horizon is 7 days, so even 24h has 7 epochs.
- **Policy windows are run parameters.** The cohort window and journey wait are recorded with each run, so an interval sweep can pick values that keep outputs comparable across intervals (a fixed 60-minute window at 24h would only see the last hour before each cutoff).
  - The snapshot holds the history before the horizon, already sealed.
- **Scale.** sf1 = 1M people and 10M historical events, as proposed. sf10 and sf100 are proportional. The stream volume per scale is a manifest default.
- **Versioned fixtures.**
  - The fixture ID is `cdp-bench-sf<n>@g<generator version>-s<seed>`, stored in the manifest.
  - The harness refuses a folder whose manifest doesn't match the requested ID. Any change to generated values bumps the generator version.
  - A test pins row counts and a value checksum at a small scale.
- **Binding.** The harness loads a dataset's files into input tables of the run's database before `cdp_init`. `cdp_init` and `cdp_offer` read those tables instead of literal paths, so the tiny fixture and generated data take the same path.
- **Code location.** Test scope in `wvlet-runner/.jvm` next to `CdpBenchArm`, block-seeded like `TpchGen`. It adds no product code, and no engine gates apply.
- **Correctness at scale.**
  - The arms agree after every epoch.
  - A follow-up PR adds an independent oracle: hand-written DuckDB SQL of the README policies over the same files.
- **PRs:**
  1. The realistic schema, the tiny fixture rewritten in it (`tiny-v2`), and the Flows and binding moved to it.
  2. The generator, its manifest, and the calibration and determinism tests.
  3. Realistic workloads: identity resolution, and audiences that combine behaviour, attributes, and consent. Also a journey with branches, an exit rule, and a frequency cap.
- **Docs.** `spec/cdp-bench/README.md` gains a generated-datasets section (parameters, manifest, fixture ID, commands). The parent plan's lists are updated.

## Alternatives and Why Not?

- **Keep the `tiny-v1` schema for generated data.** It is quicker, but the data wouldn't look like CDP data, and identity resolution would force a new corpus and new baselines later.
- **A built-in `cdpbench.sf1.*` catalog, like `tpch`.** It needs no files, but it fixes a user-visible surface and a value contract before the benchmark settles. We can add it later on top of the same generator.
- **Generate with DuckDB SQL or Python.** That adds a dependency and a second implementation of the policies. DuckDB is better used as the independent oracle.
- **Draw batches per interval.** Each interval would then see different events, so the interval sweep would compare different workloads.
- **Store the data as an L-Store database instead of Parquet plus a manifest.** Baselines on other engines can't read it directly.
