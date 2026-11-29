# Engine: keep eager aggregation in H q10's join order

## Goals
- TPC-H q10 at SF100 always gets the plan that sums lineitem per customer key first and reads customer's strings for the top 20 rows, with no plan change that slows another query.

## Background
- The two join orders of q10 cost exactly the same (they differ in the last digit of a double), so rounding picks one, and the date window flips it. Evidence: cost dump on full q10 at SF100.
- The good order is worth about half the query: `eager_aggregation_in_join_trees` fires only with customer joined last, and `late_columns` only once that has moved the aggregation below customer.
- The search can't see the aggregation above it: the binder orders an aggregation's input before it builds the aggregation.

## Design
Lane: Express. Non-UI engine optimization behind a toggle, direction given by the work item, no always-gate area.

- `eager_join_order`: when the binder builds an aggregation whose input's order doesn't keep the eager aggregation, search again with the aggregated inputs kept in one subtree, and take that tree if the eager pass rewrites it and its cost is at most 1.1x the cheapest.
- The gate is the eager pass itself, so only trees it rewrites are chosen.
- The join cost model is unchanged, so no other plan moves.
- Tests: the tie on tiny TPC-H, the guard that declines, the constrained search on random graphs.

## Alternatives and Why Not?
- Row width in join costs: measured before, q65 better but q01/q54 worse.
- Credit the aggregation inside the DP: needs a second plan per input set and moves more plans.
- Break ties by another arbitrary rule: leaves the flip to the noise in the estimates.
