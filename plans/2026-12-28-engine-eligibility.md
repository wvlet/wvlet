# Which engines can run a query with the same result

A pure function from a typed query to the engines that may run it. Each refusal has its reason. Nothing uses it for routing yet: the dispatcher does later.

## Declaring that engines share tables

- A connector's property `sharedTables: <name>` in the profile puts it in a group. The profile belongs to the operator, unlike `wvlet.json`, which comes with a project.
- Members of a group read the same tables under the same schema and table names, each in the `catalog` of its connector. A table in any other catalog of a connector isn't shared.
- Without the property a query stays where it is.

## The function

`EngineEligibility.of(statement, origin, connectors)` gives, for each other connector, `Eligible` or `Refused(reasons)`. It knows only what it lists, so an unknown plan node, expression, type, or function is a refusal.

| Input | Refused when |
| --- | --- |
| Group | The target isn't in the group of the origin |
| Tables | A table is outside the origin's own catalog, on another connector, pinned to a version, or a file |
| Statement | It writes, or does anything but read |
| Pins | `in <connector>`, raw SQL |
| Volatile calls | `IncrementalSources.volatileCall` finds one |
| Functions | The stdlib function isn't in the list of the target and of the origin |
| Types | A form differs by type: `/` of integers, `avg` or `/` of decimals |
| Row order | `limit` or `first` without a complete order: the engines may pick other rows |
| Access | The principal may not use the target connector or may not read the table there. A policy that is not known is a refusal |

## The list of functions

`StdLibAgreementTest` compares each function's examples with the Wvlet engine. A function is on an engine's list only when it has an example and all of them agree there. The test writes the list and fails when it is out of date, so it can't be widened by hand without a run. Two engines agree on a function when both have it on their lists. The function must also be in a short list that was read through, since examples have few rows and valid values.

## How a query's functions are found

- The typer replaces a call of a stdlib function with its SQL, so the typed plan has no function names. They are read from the plan before typing, of the statement and of every model it reads.
- A method may be called without parentheses (`x.median`) and a function as a bare name (`now`). So every name in an expression that some function in scope has counts as a call, also when it is a column. This refuses a query too often, never too seldom.
- A call by a name that no list has, such as one of the project's own `def`s, is refused.
- A name stands for all types it is defined on: one example that differs on one type takes the name off the list.

## Why not the rule of federation

`FragmentPortability` decides which expressions a remote part may run. It covers no function but five aggregates, no sort, and not Hive, so few whole queries would pass. It also has no reasons to show. So this check has its own list of syntax, which is as strict about floats and division. `FederationSplit` stays as it is, so the Lean model needs no change.

## Data boundary

A query that moves sends no rows, only its text. Its literals then stay in the target's query history, as they do at the origin. So a query that reads anything but shared tables is refused. `values` beside a table are part of the text.

## Tests

One test per refusal, each with the same query in a form that is allowed. The contract "a queue never moves a query to another connector" in `design/jobs.md` changes to: only between connectors that the profile declares to share tables.
