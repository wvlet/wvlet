# cdp-bench W2: audience definitions as data

## Goals

- Make the audience count a workload knob (4 to 100+), the way real CDPs run many audiences over one population, instead of four rules written into the flows.
- Replace W1's duplicated rules: today `cdp_audience_rules` (L0) and `cdp_audiences_incremental` (L1) each spell out the four rules, so a new audience means editing both and keeping them equal by hand.
- Generated audiences should have sizes that spread over about 0.1%–30% of profiles, so the knob exercises both selective and broad audiences (the LDBC idea of parameters curated from statistics).

## Background

- A Flow can't take a relation or generate SQL, so "rules as data" means one fixed set of stages that interprets a rule table with joins and group-bys.
- The four audiences use every rule kind the roadmap names: an attribute condition (`email_reachable`), a windowed event count (`cart_recent`), an Or group (`reachable`), and audience references with a negated condition (`cart_email`).
- L1's window exits come from the cart window compared with the prior `cart_recent` members. That trick only works for the one cart rule; generated rules have their own event types and windows.
- Profiles are now assembled by a scope flow, one shared flow, and a publish flow per strategy (#2860). Audiences can use the same shape.
- The tiny expected files are hand-derived and must not change for the four audiences; #2867 (oracle) writes the same four rules in DuckDB SQL.

## Design

Lane: Standard (benchmark semantics and a new run knob). The launch prompt fixes the direction (survey row W2) and authorizes auto-merge, so this note is posted as an FYI.

- Rule table `audience_rules(audience, grp, cond, kind, negate, attribute, value, event_source, event_type, window_sec, min_count, ref)`, loaded at init like the clock. An audience is an Or of groups; a group is an And of conditions; a condition is one of:
  - `attribute`: the profile's attribute equals `value`; several rows with one `cond` mean "any of these values".
  - `events`: at least `min_count` profile events of `event_source` (`''` = any source, each event once) and `event_type` (`''` = any type) in `(cutoff - window_sec, cutoff]`, or ever when `window_sec` is 0; optionally only events keyed by a customer id (`key_type`) or later than the time of the profile's `email_opt_in` value (`after_attribute`), which #2874's `cart_known` and `unsubscribed` need.
  - `audience`: the profile is a member of `ref`.
  - `negate` flips a condition. Every group needs at least one positive condition, and references point only to audiences without references (two levels), so evaluation never needs the whole profile universe or recursion. The harness validates both when it writes the table.
- The seven audiences (#2874 added `cart_known`, `purchased`, and `unsubscribed` while this PR was open) become rule rows with unchanged meaning, so every tiny expected file stays as it is. `cart_recent` now counts `add_to_cart` profile events in the window instead of reading the cart window; for every source the datasets use, the two agree. The cart window stays for `cart_customers`.
- One evaluation flow for every strategy, mirroring profiles: a scope flow writes `audience_scope` (L0: every profile; L1: the affected profiles), `cdp_audiences_evaluate(cutoff)` evaluates every rule for the scope's profiles only, and `cdp_audiences_full` / `cdp_audiences_incremental` publish members and membership changes as today.
- L1's affected profiles become rule-independent: an accepted event or attribute update, a key moved by identity, a merged-away profile, or a profile event that crossed a window edge this epoch (`event_sec` in `(prev_cutoff - w, cutoff - w]` for each rule window `w`, or in `(prev_cutoff, cutoff]`). This replaces the `cart_recent` special case and covers every windowed rule.
- Audience names for zero-filled statistics come from the rule table.
- The knob: a run parameter `audiences` (default 4, recorded in `run.tsv`; `WVLET_CDP_BENCH_AUDIENCES` for the sweep and generated runs). Beyond the four, the harness adds curated audiences:
  - After init, a model over the snapshot reports candidate conditions and their share of profiles: each attribute value, and event counts per event source and type at a few windows and thresholds.
  - The harness picks targets log-spaced from 0.1% to 30% and, for each, the unused candidate closest in log share, cycling through families: single attribute or event conditions, And of an attribute and an event count, Or of two conditions, and a reference to a base audience with a negated condition. Shares of compound audiences are estimated assuming independence, so sizes are "about".
  - Deterministic for a dataset, so every strategy and interval gets the same rules.
- Tests:
  - tiny: unchanged expected files with the four default rules, plus a hand-written extra rule set (several values, `min_count` > 1, an all-time count, an Or across groups, a negated reference) with hand-derived members.
  - CI dataset: every strategy equal to L0 after every epoch with 24 curated audiences.
  - The curated sizes on a larger generated dataset are reported in the PR, not gated.
- Docs: README audience policy, rule-table schema, the knob, the L1 affected set; the plan's done/not-done lists.

## Alternatives and Why Not?

- **Rules in a Wvlet model instead of a loaded table.** A count knob and curated parameters need generated rows; a table also keeps the flow file independent of the rule count.
- **One stage set per audience, generated into the flow text.** The flow file would change with the knob, and L0 and L1 would again carry copies.
- **Keep the cart window for `cart_recent`.** It covers one rule only; window edges in profile events cover every windowed rule.
- **Curate from a fixed table of shares from the generator's targets.** It wouldn't follow the tiny fixture, other seeds, or later generator changes.
