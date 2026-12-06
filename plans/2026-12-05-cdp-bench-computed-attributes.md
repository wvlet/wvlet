# cdp-bench W3: computed attributes

## Goals

- Add the most common CDP concept cdp-bench lacks: per-profile values derived from events (windowed count, sum, first and last time, most frequent value, distinct count), maintained like stored attributes, and usable in audience rules.
- Give L1 a mix of easy and hard maintenance: counts, sums, and first/last over all time combine across epochs and identity merges; a window's expiry and holistic functions need recomputation.
- Replace the recent-activity table, which is a special case (the latest events of a profile).

## Design

Lane: Standard (benchmark semantics). The launch prompt fixes the direction (survey row W3) and authorizes auto-merge, so this note is an FYI.

- Definitions as data, like audience rules: `computed_attribute_defs(attribute, function, event_source, event_type, field, window_sec)`, written by the driver at init. `function` is `count`, `sum` (of `amount`, in cents), `first_time`, `last_time`, `most_frequent`, or `distinct_count` (of `product_id`, `event_type`, or `currency`). The matching events are the profile events of `event_source` (`''`: any, each event once) and `event_type` (`''`: any) in `(cutoff - window_sec, cutoff]`, or ever when 0, and for `sum`, `most_frequent`, and `distinct_count` only those whose field isn't null.
- Output `profile_attributes_computed(profile_id, attribute, num_value, text_value)`: a row when a profile has at least one matching event. `most_frequent` gives the value in `text_value` and its count in `num_value`; ties go to the smallest value. Times are epoch seconds. Every value is an exact integer, so engines can't disagree on float sums.
- Seven default attributes, one per function and both window kinds: `orders_ever`, `spend_ever`, `first_seen`, `last_seen`, `products_ever` (all time) and `carts_window`, `top_product` (the run's window, so the tiny run sees expiry).
- Flows, in the profile and audience shape: a strategy flow writes `attribute_partials` (per profile, attribute, and value key: count, cents, first, last) for a scope of profiles into `attribute_scope`; the shared `cdp_attributes_finalize` turns partials into values; the strategy's publish flow writes the table.
  - L0: partials of every profile from all profile events.
  - L1: all-time attributes keep `attribute_state` (the partials of every profile): the epoch's new profile events add to it, and a merged-away profile's rows move to the profile that absorbed it. Windowed attributes are recomputed from profile events for the affected profiles: new events, merges, and profile events that crossed a window edge. The scope gets state rows for all-time attributes and recomputed partials for windowed ones; the rest is kept.
  - Initialization phase: L1's init computes every attribute over the snapshot (the backfill) and seeds `attribute_state` from it; `metrics.tsv` and `maintenance.tsv` already time and size init separately.
- Audiences: a `computed` condition kind: the profile's computed `attribute` has `text_value` = `value` when `value` is set, otherwise `num_value >= min_count`. L1's audience scope adds the computed attributes' window edges.
- The recent-activity table and the `recent_n` run parameter go away; `last_seen` and `top_product` cover its top-1 and holistic maintenance.
- Oracle: the seven default attributes in DuckDB SQL from profile events at the cutoff (the oracle's events gain `product_id`, `amount`); `profile_activity` is dropped.
- Tests: hand-derived `tiny/expected/profile_attributes_computed.csv` for every epoch (expiry of `carts_window` and `top_product`, the merges of `d:a-e5c3` into `c:c005` and `c:c007` into `c:c003`); the rules test gains two `computed` audiences; the CI dataset compares the table across strategies and with the oracle.

## Alternatives and Why Not?

- **L1 recomputes every affected profile from its events, like audiences.** Simple, but every function would maintain the same way; keeping all-time partials in state is the maintenance the survey asked for.
- **A wide table with one column per attribute.** Definitions as data would need generated flow text.
- **Keep `profile_activity` next to computed attributes.** The roadmap folds it in; a top-N list isn't a per-profile value.
- **Curated audiences over computed attributes.** Candidate counts would need the attribute functions over the snapshot at curation time; left for later.
