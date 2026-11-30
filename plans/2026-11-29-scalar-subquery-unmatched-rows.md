# NULL for unmatched rows of a correlated scalar subquery without an aggregate

## Goals

- `(select 42 from r where r.b = l.a)` is NULL for an outer row that matches nothing, as in SQL. The engine returned 42.
- The same for every item that isn't NULL on a row of NULLs: `coalesce(c, 0)`, `c is null`, CASE, `random()`, an inner subquery.

## Background

- `Planner.decorrelateScalar` groups the body by the correlation keys and left-joins the groups. For an unmatched outer row it projects the item's value over no rows (`emptyGroupValue`), so that `count(*)` is 0.
- That value assumes a global aggregate, which returns one row over no input. Without an aggregate call the subquery returns no row, and its value is NULL. The planner evaluated the item on a row of NULLs anyway.
- It is in the binder: `decorrelate` on or off gives the same rows, and `GenSQL` is right on DuckDB.
- The Lean model covered aggregates only, the generated queries had only `min`, `max`, and `count` in a comparison, and the conformance fixture had only aggregates.

## Design

Lane: Express. The diagnosis is clear, and the change fixes wrong rows without new behavior.

- Evaluate the value over no rows only when binding the item met an aggregate call (`AggContext.callsAggregate`). `calls` can't tell, since a column outside the keys becomes an implicit `arbitrary` call.
- A constant correlation key (`1 = l.a`) keeps its value over no rows: `count(*) + 1` reads its 1 from the key.
- No toggle: it isn't an optimization, and off would mean wrong rows. Plans of aggregating subqueries don't change.
- Lean: `planItem_sound` and `item_over_nulls_unsound`, with item cases in the fixture.
- Generated queries: a third family of seeds puts items, near misses of them, and aggregates over the same rows side by side.

## Alternatives and Why Not?

- **Search the item for aggregate names (`containsAggregate`).** It stops at IN subqueries, so `count(*) in (select 0)` would lose its 0.
- **Replace the item by a match flag and a CASE above the join.** The left join's NULL is already the value.
- **Raise the error for several rows here.** A separate item, not authorized.
