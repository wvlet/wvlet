# cdp-bench: unified profiles, profile events, and rule-based audiences

## Goals

- Model the CDP data shape that real audience and journey workloads run on: unified profiles, named profile-event tables keyed by profile, and audiences defined by rules over both.
- Today audiences read the raw CRM table, attributes are frozen at the origin, behaviors are one `events` table with a hard-coded cart window, and `cohort` ignores identity. Profile attribute changes and profile-event materialization are on the plan's "Not done" list.
- Keep every workload step a Wvlet Flow over L-Store tables, with an L0 reference and an L1 incremental strategy compared after every epoch, as the existing applications are.

## Background

- The common CDP shape: attribute sources (latest value per attribute by time) and event sources (timestamped records keyed by the profile key) are joined onto identity-resolved profiles. Audiences are rules over them: attribute conditions, event aggregates in time windows, And/Or groups, and references to other audiences.
- Terms vary by vendor. "Parent segment" is one vendor's word for the profile population, and it reads as a kind of segment, which it isn't. Across vendors, the shared terms are:
  - The population: unified profile (Segment), Real-Time Customer Profile (Adobe), unified individual (Salesforce), user profile (mParticle), parent model (Hightouch).
  - Per-profile timestamped records: events (Segment, mParticle), experience events (Adobe), event models (Hightouch).
  - The rule-defined subset: audience in almost all of them; Salesforce says segment.
- cdp-bench's `audience` (`cart_email`) already uses the common meaning, so the clash in the item exists only against the "parent segment" vocabulary.
- The identity map already names each component by its smallest node (`c:<customer_id>` once a customer is in it), so a component id is a ready-made profile key. Merges already happen in tiny: device `a-e5c3` is anonymous until epoch 4 and then joins `c:c005`.
- The generator must keep producing the same tables as the tiny fixture.
- No version of the fixture or generator has been released, so the fixture is extended in place.

## Design

Lane: Standard — new benchmark applications, a changed dataset schema, and changed expected outputs.

### Fixture

- Rename `spec/cdp-bench/tiny-v2` to `spec/cdp-bench/tiny` and extend it in place. Drop the "a changed fixture is a new folder" rule from the README and the plan.
- New dataset table `attribute_updates`: a second attribute source arriving as a stream (customer id, nullable `lifecycle_stage`, `email_opt_in`, `push_opt_in`, `updated_at`, `received_at`). A null means "not set by this row". It is sealed by `received_at`, like events.
- The CRM `customers` table is the first attribute source; its time is `created_at`.
- Additions to tiny:
  - c004 (`lapsing`) becomes `active` at 11:20 (received in epoch 5); an older row saying `lapsing` arrives late in epoch 6 and must not win. With its 11:50 cart, c004 enters `cart_email` in epoch 6.
  - c007, a second CRM account of the same person as c003 (truth `P3`), with its own email and one snapshot `email_open`. It logs in on c003's device in epoch 5. Profile `c:c007`, with its `email` profile event, is re-keyed into `c:c003`, and the merged profile takes each attribute's latest value across both records.
- Expected files are re-derived by hand. Identity, identity scores, and truth change in every epoch, because c007 is a component from the start. Cohort and cohort-journey files stay as they are.
- The rename and the new table reach the harness, the tests, and the Parquet and unsubscribe copies of the fixture that tests derive.
- Two deliberate narrowings of the item:
  - Event sources are named views over the shared deduplicated events, not separate raw files. See Alternatives.
  - The two attribute sources are the CRM snapshot (time `created_at`) and the new `attribute_updates` stream. The CRM table gains no time column.

### Unified profiles

- Terminology in code and docs: unified profile (table `profiles`), attribute source, event source, profile events, audience. The README's glossary maps them to other vendors' words in one line each, without product names in identifiers.
- The definition is Wvlet models, no YAML or JSON: the attribute sources as one model of (customer id, attribute, value, time) rows, and the event sources as one table-valued model of matching rules (`source`, `event_type`), so L0 and L1 share one definition.
- Event sources are named views over the shared deduplicated events, so dedup, sealing, and late events stay shared: `web` (source web), `app` (ios, android), `email` (source email), `orders` (purchases, possibly overlapping the others).
- Profile key = identity component id. Anonymous components are profiles too, so a cart on an anonymous device is a profile event of `d:<device>` until the device logs in.
- A profile's primary customer id is the smallest customer id in its component, which is the component name for any profile with a customer. Anonymous profiles have none.
- Outputs: `profiles` (profile id, primary customer id, the merged attributes) and one `profile_events` table (event source, profile id, the source node, event columns), like the single `audience_members` table. A recent-activity table is later.
- L0 rebuilds both from all inputs at the cutoff.
- L1 recomputes only affected profiles: those whose keys appear in the epoch's events or attribute rows, and those whose component changed. The L1 identity flow also publishes the nodes whose component changed this epoch. Profile events of those nodes are re-keyed, and the new events are appended.
- Compared with L0 on every new table after every epoch, as the existing strategies are.

### Rule-based audiences

- Audiences read only `profiles`, `profile_events`, and the maintained cart window, and write one table `audience_members(audience, profile_id)`, replacing `audience`.
- The four rule shapes:
  - An attribute condition: `email_reachable` (lifecycle `new` or `active`, email opt-in).
  - An event count in a window: `cart_recent` (at least one `add_to_cart` in `(cutoff - window, cutoff]`). It keeps the cart-window strategies (scan or retraction), resolved to profiles through identity.
  - An Or group: `reachable` (email opt-in, or push opt-in with an `app` profile event).
  - An audience reference: `cart_email` = `cart_recent` and `email_reachable`, and no `email_unsubscribe` profile event.
- `cohort` (known customers with their own cart in the window) stays as it is, because the cohort journey's semantics depend on it.
- The recovery journey enters from `cart_email` (the profile's primary customer id) and reads `push_opt_in` from `profiles`, so attribute changes reach it. Audience-driven entry, goal, and exit for journeys come later.

### Statistics and docs

- Statistics add `profiles_total` (the population) and one size per audience.
- Update the README schema, policies, and naming, and the plan's done and not-done lists.

### PR split

- This PR covers the fixture, unified profiles and profile events (L0 and L1), the four audiences, population and audience statistics, the renames, and docs.
- Generated datasets stop versioning until a first release (user decision): drop `CdpGen.Version` and the `@g<n>` fixture-ID suffix, and keep the pinned row counts and checksum.
- The generator writes `attribute_updates` with no rows for now, so every dataset keeps the same tables. Modeling attribute updates and duplicate accounts in the generator comes next, then recent activity, then audience-driven journey entry, goal, and exit.

## Alternatives and Why Not?

- **Split raw events into one file per event source.** Would duplicate dedup, sealing, and late-event handling per source, and would change the generator's layout for no benchmark gain.
- **Key profiles by customer id.** Anonymous behavior would have no profile, and there would be no re-keying to measure.
- **A YAML or JSON profile definition format.** Out of scope by design: the definition stays Wvlet.
- **Keep one table per audience.** One `audience_members` table keeps the audience count out of the schema and makes size statistics a single group-by.
- **Keep "parent segment" and "behavior".** Vendor-specific, and "parent segment" suggests a subset when it is the whole population.
