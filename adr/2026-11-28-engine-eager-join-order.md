# ADR: Revisit the join order under an aggregation that could be computed early

Date: 2026-11-28 · PR #PRNUM

## Context

At SF100, TPC-H q10 built customer ⋈ orders with all of customer's strings and probed it with lineitem; at some date windows it summed the lines per `o_custkey` first and read the strings for the top 20 rows only, at about DuckDB's speed. The exact join search costs both orders the same: an order has four lines and a quarter of them were returned, so lineitem ⋈ orders is estimated at the rows of orders, and the costs were 47312331.15398692 and 47312331.15398693. The rounding of the last digit chose the plan. The search can't prefer the good one, as the aggregation above isn't part of its costs: `EagerAggregation` and `LateColumns` run later, on the order it chose, and `LateColumns` only fires once the aggregation is below the customer join.

## Decision

- `eager_join_order` revisits the order where the binder builds the aggregation, as its input's joins are already ordered by then. When `EagerAggregation` doesn't apply to that order, the exact search runs again with the inputs the calls read, and those the group keys don't, kept in one subtree. The result is taken if `eager_aggregation_in_join_trees` replaces the aggregation over it, and its cost is at most 1.1x the cheapest.
- The margin covers more than exact ties because the estimates (a quarter of the lines) are no better than that. The decision uses the pass's own guards, so a tree it doesn't rewrite is never chosen.
- Join costs stay as they are. Row widths in the cost model were measured before and made TPC-DS q65 faster but q01 and q54 slower; crediting the aggregation inside the search would need a second plan per input set.

## Consequences

- Only aggregations whose chosen order doesn't aggregate early are searched again, so other plans are unchanged. Each aggregation over three or more joined inputs pays one check of the eager aggregation's guards at planning.
- An input with a LEFT join, which `commute_left_joins` may move above the tree, is left alone, as are graphs past the exact search's limits.
- A replan over computed shared CTEs (`replan_bound_cte_joins`) orders the input again without the aggregation, as before.
