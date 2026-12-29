# Engine choice

Where a repeated query runs, chosen from its past runs: on a server's local engine or its cluster, or on another connector that reads the same tables. This page owns the templates that recognize a query, the policy, the check of which engines return the same rows, and the moves. The past runs are stored by [jobs](jobs.md#usage-history).

A choice may change where a query runs and how long it takes, but never its rows or who may read them. A missing history, a full engine, or a form that the check doesn't know leaves the query where it was.

## Query templates

A repeated query is recognized by its template (`engine/dispatch/QueryTemplates`), so that its past runs can tell how it will run.

- A template is a version and the SHA-256 of the owner, the profile, and the compiled plan in a normal form. The normal form holds names of tables and columns, and is never stored, logged, or sent: only the hash leaves `QueryTemplates`.
- It comes from the compiler's plan with models expanded, not from the engine's bound plan, which has already computed subqueries into constants and doesn't exist for a query that runs on Trino.
- Left out: literals, the values of `in` lists and `values`, limits, aliases, the order of `and` conditions, and dates in the names of tables and files. Columns are written as the expressions that compute them, so subqueries, `with` queries, models, and flow steps give the template of the SQL query they stand for.
- A window or aggregate function is written with the rows it reads, which are other rows after a limit, a `group by`, or a join. An expression computed below an outer join is marked, since it is null in the rows without a match.
- When the rules can't tell what a name or node means, it is written as it stands, so that a query gets two templates rather than two queries one. A template that two queries share by mistake makes a prediction worse, and never changes rows: it must not decide more than where a query runs.
- Raise `QueryTemplates.Version` when the hash of a query changes. `QueryTemplatesTest` keeps one hash as it is.
- A flow stage also has a template of its project, flow, and stage names, which holds when its query is edited. The id of a run or an attempt is never part of a template.
- `PlanFeatures` holds the numbers of the plan: scans, joins, aggregates, sorts, and windows, and from the engine the input bytes after pruning and the input rows, which are absent when a table doesn't tell them.

## Policy

`DispatchPolicy` (`engine/dispatch`) chooses among the engines that can run a query, from the past runs of its template. `ModeSelector.learn` asks it between the local engine and the cluster, and `EngineRouter` between connectors.

- It is a function without I/O, clock, or randomness: `DispatchRequest` holds the history, the engines, and the time.
- It needs the latest ten runs of the template on each engine, and the number of each run among all of the template's.
- The caller gives only engines that return the same rows, and only runs that the user may see.
- An engine's prediction comes from the template's own runs, or else from similar plans, or else from the size rule (`PredictionBasis`). An unknown input size scales nothing.
- The default engine stays without a clear gain. An engine that ran out of memory or time isn't used for the next run, and is avoided until `failureAge` has passed, doubled for each further failure, and the query ran elsewhere a few times. Only a run on an input of about the same size clears a failure. A query that failed for another reason says nothing about its engine.
- Trials are off by default (`DispatchOptions.trials`). A trial is the only run of the query, never a second one.
  - An engine is tried by its estimate, or by similar queries. When no engine has an estimate, as between connectors (`EngineRouter`) or for an input of unknown size, each engine that never ran the query is tried once, if the query takes at least twice `minGainMillis`. A run on several engines counts as a try of each (`QueryHistory.tried`), although it teaches nothing. A connector counts as tried once one of its engines finished the query.
- Bars, checked by `DispatchSimulationTest` on simulated engines with noise, growing data, wrong statistics, rare long runs, sudden changes, and little memory: with trials, in total within 10% of the best engine per query from the fourth run on, and better than each single engine. Change the policy only with these passing.
- Known limitation: when an engine that a query doesn't use becomes faster, the policy sees it at the next comparison, after 20 runs on another engine or more. An engine known to be slower is compared less often.

## Local engine or cluster

- `distributed_learned_modes` off, `clusterLearning: off`, a forced mode (`clusterMode`, `use device`, a queue's target), no worker, or no past run each leave the size rule's choice as it was.
- Only the plan of the whole query is changed (`PlanAccelerator.offersQuery`). The past runs say nothing about a subquery computed while planning.
- The runs come from the job store ([usage history](jobs.md#usage-history)) through `QueryProgressMonitor.history`, and only when they can change the choice. A query that can't read them runs without them. Runs outside a server have none.
- Durability follows the predicted cluster time instead of the size rule's. The wait for a first worker is added to every prediction of the cluster, since past runs count it as time in the queue (`QueryProgressMonitor.workerAwaited`).
- A run that used both engines (a race, or a plan that the cluster ran in part) teaches nothing. A race goes on until past runs tell the cluster's time, or that it failed.
- A query that fails while the server computes a part of it for planning counts as a failure of the local engine.
- The reason is at the end of the line that says where the query runs, in the query's details and in `explain`.

## Connectors that share tables

- A query runs on the connector it was written for. It may move to another only between connectors whose `properties` in the profile set the same `sharedTables: <name>`: the operator declares with it that they read the same tables under the same schema and table names, each in its own `catalog`. A project's `wvlet.json` can't set it.
- `EngineEligibility.of` (wvlet-lang) tells for each other connector whether it returns the same rows, or every reason why it may not. It allows only what it lists, so a new plan node, expression, or type keeps a query where it is until it is added with a test.
- A function may be called only if it is in `reviewedFunctions` and every example of it gave the Wvlet engine's result on both engines. `AgreedFunctions` is made from `spec/stdlib-agreement/`, and `AgreedFunctionsTest` fails when it is out of date. Examples alone aren't enough: they have few rows and valid values, so they don't show estimates, the order of a list, failed casts, or letters outside ASCII.
- Every name in the text must be a column, a table, a model, or a function. A `val` or a `select as` of another statement is refused, since the text doesn't show what it computes.
- Refused: floats, decimals that may pass 38 digits, comparisons of different types, a `limit` without an order of all columns, `concat`, `values`, and joins by column names. With Hive, so are whole numbers that may overflow, which wrap there, sums that may pass 38 digits, which are NULL there, and SQL that sorts without saying where NULLs go.
- Calls are allowed by the form and types of their arguments, and a subquery only as `x in {...}` that is a condition of a filter by itself and reads nothing around it. Full joins, joins of relations that share a column name, system schemas such as `information_schema`, decimals compared past 38 digits, conditions that aren't booleans, column lists in an alias, and SQL that filters, groups, or sorts by an expression over an alias are refused.
- Outside an aggregate, only the keys of a group may be read. With the Wvlet engine, sorting text and its `min` and `max` are refused, since it orders by UTF-16 units and the others by bytes of UTF-8.
- By setting `sharedTables`, an admin declares that the engines read the same rows from these tables. So they must be base tables, not views, and with Hive hold no dates before 1582-10-15, which Hive may read by another calendar. The check can't see either.
- Whole-number arithmetic, and a sum of longs, is refused for every pair unless its result surely fits. A number that is too large wraps on Hive and fails elsewhere, but for other rows, since engines evaluate conditions in different orders.
- Refused for every pair, as generated queries showed: `<` and `between` over text (Hive compares some by UTF-16 units), a filter condition that reads no column (Hive ignores some after an aggregation), any step but a `limit` after `order by` (an engine may drop the order of a subquery), and a part of a date in a query with a number of more than 4 digits (Trino fails).
- Before allowing one more form, look for the case where the engines differ (NULLs, no rows, an empty string, a wrong type, the largest value), and add a test of it. Five reviews found 51 such cases in forms that agree on ordinary rows. Then run `EligibilityAgreementTest`, which compares the rows of generated queries on real engines, and make its generator write the new form.
- Names of functions come from the plan before typing, since the typer replaces the calls. A column with the name of a function counts as a call.

## Moves between connectors

- `QueryExecutor.executeQueryOnSites` moves a query when it is all that its script does (`soleQueryStarts`), runs whole on the profile's default connector, and isn't read by a `test`. A `use` of a connector, schema, or device, a queue's target, a selected part of a statement, and a model keep it where it is: a model's body stays compiled for the origin. So does a result that streams from the Wvlet engine, since other engines return at most the row limit.
- `EngineRouter` chooses from the past runs of the query's template with `DispatchPolicy`, with the origin as the default. `engineLearning` on the origin's connector is `on` (default), `off`, or `trials`. Runs outside a server have no past runs.
- The statement is compiled again as if the other connector were in use (`onConnection`), so names, types, and the dialect are that connector's. If that fails, or `QueryProgressMonitor.roomOn` has no room, the query stays. The server's room is one more query on that engine within its `engines` limit; the job also keeps the slot it was admitted with.
- A query whose engine runs out of memory runs again on the next one, with or without past runs and `engineLearning`. One that fails on another connector for any other reason runs on its own, and stays off that connector for a day (`FailurePause`). If all fail, the error is that of its own connector. A canceled or timed-out query doesn't run again. Writes don't move.
- Each run is recorded for its engine: `QueryProgressMonitor.queryRestarts` ends the first one, and the job keeps both ([usage history](jobs.md#usage-history)).
- A query that moves sends its text and no rows. The principal needs `usage` on the other connection and `read` on each table under that connection's catalog.

## Overrides

- The writer of a query: `use <connector>`, `use device local` or `cluster`. A queue's `target` does the same for its queries. Past runs then change nothing.
- The admin: `sharedTables` on connectors (off without it), `engineLearning` on a connector, and `clusterLearning` in the server's settings.

## Tests

- Policy: `./sbt "engineJVM/testOnly *DispatchPolicyTest *DispatchSimulationTest *QueryTemplatesTest"`.
- Same rows: `./sbt "langJVM/testOnly *EngineEligibilityTest *AgreedFunctionsTest"`. The TPC-H queries it allows must be among those that `TPCHAgreementTest` finds to agree. After a change of the check, also run `EligibilityAgreementTest` on Trino and Hive ([Hive](testing.md#hive)).
- Moves: `./sbt "runnerJVM/testOnly *EngineRouterTest *EngineMoveTest"`. `EngineMoveTest` runs moves, reruns, and their controls on Trino, Hive, and the Wvlet engine (daily tier).
