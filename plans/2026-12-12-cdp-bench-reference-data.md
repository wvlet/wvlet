# cdp-bench: reference data (product catalog, order lines, campaigns)

## Goals

- Add the data a CDP joins customers with but that isn't about one customer: a product catalog that changes over time, order lines whose status changes after the order, and campaign metadata for message events.
- Let segment conditions test it ("bought a kept item in category X in the last 30 days", "viewed brand Y", "clicked a promo campaign"), in every strategy, the oracle, and `B`'s generated queries.
- Measure the incremental case it creates: a recategorized product or a relabeled campaign moves members that have no new events of their own, and a return changes a past order. `L1`'s affected-profile rule misses both today. Every `L*` strategy must still equal `L0` after every epoch.

## Background

- "What the dataset covers" in `spec/cdp-bench/README.md` (#3036): every source is keyed by a customer or a device. Orders are `purchase` events with one product and one amount. Products are bare ids (`sku-<n>`, Zipf over 20K, `CdpGen.ProductCdf`). Campaigns exist only as the weekly email and push schedules in `CdpGen.person`, whose events carry a per-person message id in `session_id`.
- Audiences are rules as data (`audience_rules`, interpreted by `cdp_audiences_evaluate` for `L*` and compiled per audience by `CdpSegmentQueries` for `B`). Condition kinds are `attribute`, `events`, `computed`, and `audience`.
- `L1` evaluates only `audience_scope` (`cdp_audience_scope_incremental`). A profile is in scope when one of its keys had an event, an attribute update, or an identity change, when an erasure rebuilt its component, when its computed attributes were recomputed, or when a profile event crossed a rule window's edge. Nothing in that list follows a change to shared data.
- Generator determinism: people draw from streams seeded by (seed, person), and outages and campaign times from streams seeded by the seed alone. A range of people equals the same range of a whole run. `CdpGenTest` pins the CI dataset's row counts and checksum.
- The segment-complexity plan (`2026-12-11-cdp-bench-segment-complexity.md`) also changes `CdpAudienceRules`: curation presets and reference depth. The compiler-maintained arm `L2-auto` is planned in `2026-12-07-incremental-materialization.md`.

## Design

Lane: Standard (new dataset tables and benchmark semantics). The launch prompt fixes the direction and authorizes auto-merge for cdp-bench work, so this note is posted as an FYI. Five PRs after this note, in order. Each PR keeps every strategy equal to `L0` and `L0` equal to the oracle.

### Data model

New dataset tables, in every dataset (tiny CSV and generated Parquet), plus one event column. Times are UTC as elsewhere.

- `products(product_id, category, brand, price_tier, list_price, currency, updated_at, received_at)`: catalog versions. Every product has a first version before the history starts. Later rows recategorize a product (new `category`) or reprice it (new `list_price` in USD cents, and `price_tier` when the price crosses a tier). The current version at a cutoff is the latest by `updated_at` among the rows sealed by then, ties to the greatest row, as for attribute updates under `event_time`. A late, older row is sealed but doesn't win.
- `order_lines(order_id, line_no, product_id, quantity, unit_price, received_at)`: the lines of an order, whose header is its `purchase` event (`order_id` = the purchase's `event_id`, `amount` the paid total). Lines come from the order system, with their own arrival delay, so they can arrive before or after the purchase event. A line counts only while its purchase event is accepted and not erased.
- `order_updates(order_id, line_no, status, updated_at, received_at)`: `cancelled` (`line_no` 0, the whole order, within a day of the order) or `returned` (one line, 3 to 30 days after the order). A line is kept at a cutoff unless a sealed update cancels its order or returns it. Most returns in a 7-day horizon change history orders, so they update rows sealed long ago.
- `campaigns(campaign_id, channel, objective, category, updated_at, received_at)`: campaign metadata, versioned like the catalog (`objective` one of `promo`, `newsletter`, `winback`, `launch`; `category` the featured product category, or empty). Some campaigns arrive after their first sends, and some are relabeled later.
- Events gain `campaign_id`: set on `email_*` and `push_*` events, null otherwise.
- Erasure: reference tables aren't customer records and are never erased. Order lines and updates have no erasure rule of their own: a line or update counts exactly while its order's purchase event is accepted and not erased, whatever its own `received_at`. So when an erased purchase is delivered again after the erasure and accepted as new, its earlier lines count again.

### Generator

- The catalog and campaigns come from streams seeded by (seed, product) and (seed, campaign), so they don't depend on the people generated. They are written once per dataset, not per block, so the manifest gives them their own row counts and digest, folded into the checksum. Products keep the 20K ids and Zipf popularity. Categories (about 20) and brands (about 500) are drawn per product, and the list price is lognormal by category.
- Catalog changes over history and horizon (assumptions, in the manifest's targets): about 1% of products recategorized and 5% repriced per week, each with an arrival delay like attribute updates (most within minutes, 10% hours late, so some arrive after a newer row). `CdpGenTest` requires the CI dataset to have at least one recategorization of a product that its people bought or viewed. Otherwise the incremental case never runs in CI.
- Each week's send of a channel goes to one of that week's campaigns (3 email, 2 push), picked from a per-person stream of its own.
- Order lines and updates draw from a stream seeded by (seed, person) in a new family. The existing per-person stream draws exactly what it draws today, so every existing table except the events' new `campaign_id` keeps its values. A purchase's first line is the product its event carries (`products.head`, the session's first view, which isn't always the carted one; the event's `product_id` stays as is), plus 0 to 3 more of the session's viewed products, priced at their list price at the order time in the market's currency. The paid `amount` stays as generated (discounts, shipping, and tax make it differ from the lines).
- Order rates are assumptions in the manifest, with sources where a published aggregate exists: about 2% of orders cancelled and 10% of lines returned.
- The fixture ID doesn't change (no generator version before a first release). The pinned row counts and checksum change in PR 1.

### Conditions

Three new rule kinds reuse the columns of `audience_rules`: `attribute` names the reference column, `value` its value, and `event_source`, `event_type`, `window_sec`, and `min_count` keep their meaning. `validate` refuses unknown columns.

- `product`: at least `min_count` profile events of `event_source` and `event_type` in the window whose product's current `attribute` (`category`, `brand`, `price_tier`) is `value`. Example: viewed brand Y twice.
- `order_lines`: at least `min_count` kept order lines of the profile's orders in the window (by the purchase's event time) whose product's current `attribute` is `value`. An empty `attribute` means any product. Example: bought a kept item in category X.
- `campaign`: at least `min_count` message events of `event_type` in the window whose campaign's current `attribute` (`campaign_id`, `objective`, `category`) is `value`. Example: clicked a promo campaign in the window.
- Conditions read the current catalog and campaign versions at the cutoff, not the versions at the event's time. So a recategorization changes past purchases' categories, as a CDP's join to its current product table does.
- Three base audiences use them, one per kind, so the oracle and the tiny fixture check every kind: `category_buyers` (`order_lines`, all time), `brand_viewers` (`product`, `product_view`, all time), and `promo_clickers` (`campaign`, `email_click` with `objective` `promo`, in the run's window). All-time windows let a return or recategorization of a snapshot order move a member in the 3-hour tiny run, and add no new window edge. The base count goes from 7 to 10, and `audiences` defaults to 10. Curated audiences stay drawn from attribute and event candidates (see Assumptions).
- `L*`: `cdp_audiences_evaluate` gets one match stage per kind over its scope, which feeds the existing And/Or levels. `B`: `CdpSegmentQueries` emits `profile_id in (...)` over the behavior table joined with the current-version models. The oracle adds the same three conditions, and the DuckDB segment check covers them.

### State and L1's handling

- Shared models give the current versions (`cdp_products_current`, `cdp_campaigns_current`) and each line's kept status at the cutoff (`cdp_order_lines_kept`). `L0` and `B` recompute them every epoch. `L1` maintains `product_catalog`, `campaign_catalog`, and `order_line_state` by applying the epoch's sealed rows per key (a row replaces the current version when its `updated_at` is later, or equal with a greater row, the same tie rule as `L0`).
- Each epoch records `reference_changes(epoch, kind, key)`: the products and campaigns with a row sealed in the epoch, and the orders with a line or status update sealed in the epoch. A row that doesn't win still lists its key, which over-approximates safely.
- `L1`'s affected profiles add:
  - the profiles with a profile event of a listed product or campaign, at any time (rules with `window_sec` 0 look at all history);
  - the profiles of orders with a line of a listed product, through the line's order, its purchase event, the event's node, and `identity_map`. A line's product needn't appear in any of the profile's events (its view can arrive later, or a line can be hand-written), so the event rule alone misses them;
  - the profiles of listed orders, found through the order's purchase event, its node, and `identity_map`.
- Window edges: the rule windows that `crossed_edge` uses come from every windowed kind, not only `events`. An order line's time is its purchase's event time, which is already a profile event.
- The rule stays rule-independent, like W2's: a recategorization of a head product (Zipf puts about a tenth of views on `sku-1`) puts most of the population in scope. That fan-out is the finding. `state.tsv` reports the epoch's reference changes and the profiles they added to the scope.
- `L2-auto`: the same shape is a join of a large fact table with a small, keyed, versioned dimension. Its delta is ΔF ⋈ D + F ⋈ ΔD + ΔF ⋈ ΔD, and the F ⋈ ΔD term is what `L1` hand-writes here. "Current version" is an arg-max per key, which isn't linear, so it is recomputed for the changed keys. When `L2-auto` lands, its arm runs these audiences against `L0` like every other output. This is a test case for that plan, not a change to it.

### PRs

1. Dataset: the four tables and `campaign_id` in `CdpGen`, `CdpDataset`, the manifest (row counts, checksum, targets), and the tiny CSVs. The harness loads them, `cdp_init` normalizes them, and `cdp_offer` lands them. No output reads them yet, so every expected file stays the same. Tests cover range determinism for the new tables and the CI recategorization guarantee. README: dataset schema, model, targets, and "What the dataset covers".
2. Order lines and status: `order_line_state`, the `order_lines` kind with an empty `attribute` only, the base audience `category_buyers` initially as "any kept line in the window", `L1`'s order changes, `B`'s query, and the oracle. Tiny: lines for its purchases, one cancellation and one return of a snapshot order, each moving a member with no new event; hand-derived expected members, changes, and statistics.
3. Catalog: `product_catalog`, the `product` kind, catalog attributes on `order_lines` (`category_buyers` becomes its category form), `brand_viewers`, and `L1`'s product changes. Tiny: a recategorization in a quiet epoch that moves `category_buyers`, and a late older row that doesn't win.
4. Campaigns: `campaign_catalog`, the `campaign` kind, `promo_clickers`, and `L1`'s campaign changes. Tiny: a campaign whose metadata arrives after its click, so the clicker enters with no new event.
5. Report: the reference-change columns in `state.tsv`, a CI test that a recategorization's scope is larger than the profiles with events in that epoch, and a 24h sweep on a Spark at sf0.1 recording the `L1` cost spike in epochs with head-product changes. Results go in `plans/2026-12-04-cdp-bench.md`.

Each PR updates the README's Reference sections (schema, audience rules, policies, `L1`'s affected set, oracle) and the done and not-done lists of `plans/2026-12-04-cdp-bench.md`.

## Gates

- `./sbt "bench/testOnly *CdpBenchTest *CdpGenTest"`, and with `WVLET_CDP_BENCH_FULL=1` for the strategy runs, plus `./sbt bench/scalafmtCheckAll`.
- Tiny: every strategy and the oracle equal the hand-derived expected files after every epoch, including the new audiences' members and changes. The tiny files are extended in place.
- CI dataset: every strategy equals `L0` and `L0` equals the oracle after every epoch, with the three base audiences in the rule set.
- PR 1 changes only the pinned row counts and checksum. Existing tables keep their values, apart from the events' new column, and a test checks that.

## Alternatives and Why Not?

- **A separate order header table.** It would repeat the purchase events (customer, device, time, total) and add an identity source. The purchase event already is the header the web and app collectors send.
- **Conditions over the catalog version at the event's time.** No reference change would ever move a member, which drops the incremental case this plan exists for. Production CDPs join events to the current product table.
- **The campaign id parsed from the message id in `session_id`.** That parses strings in every engine and the oracle. A nullable column is what message events carry in practice.
- **A rule-aware L1 scope** (only changes whose old or new value some rule references). It is smaller, but it ties the affected set to the rules, which W2 removed. It is a later optimization, measured against this rule in PR 5.
- **Order-line amounts that sum to the purchase `amount`.** That moves every purchase's amount, and with it `spend_ever` and the order-value target, for no condition this plan needs.

## Assumptions

Open questions, recorded instead of blocking:

- Curated audiences don't draw from the new kinds. Their candidates would need the catalog joins in `cdp_audience_candidates`, and the segment-complexity session is rewriting curation. That is a follow-up once both land.
- Computed attributes over order lines or categories (net spend, top category) aren't in scope. A recategorization would invalidate `L1`'s all-time partials keyed by category, a further case for later.
- The catalog has 20K products at every scale, as today.
- Rates (recategorizations, repricing, cancellations, returns, late campaign metadata, relabels) are stated assumptions until a source is cited in PR 1.
- Coordination with the segment-complexity session: both edit `CdpAudienceRules` (validate, base rules). Rebase only on conflict. If its pinned default rule set lands first, PR 2 updates the pin for the new base audiences.

## Status

- PR 1 (dataset) merged (#3045). PR 2 (order lines and status) merged (#3054). PR 3 (catalog) merged (#3060). PR 4 (campaigns) merged (#3062). PR 5 (report) adds the reference-change columns in `state.tsv` and the CI dataset's scope check; its 24h sf0.1 sweep on a Spark is deferred to the measurement phase (no Spark runs while the scenarios change).
