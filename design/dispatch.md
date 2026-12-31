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
- An engine's prediction comes from the template's own runs, or else from similar plans, or else from the size rule (`PredictionBasis`). An unknown input size scales nothing. When a template takes longer than the size rule expects, only the work of the other engine is expected to take longer too, not its start (`EngineCandidate.startMillis`).
- The default engine stays without a clear gain. An engine that ran out of memory or time isn't used for the next run, and is avoided until `failureAge` has passed, doubled for each further failure, and the query ran elsewhere a few times. Only a run on an input of about the same size clears a failure. A query that failed for another reason says nothing about its engine.
- Trials are off by default (`DispatchOptions.trials`). A trial is the only run of the query, never a second one.
  - Only the second and third run of a template may be trials by an estimate, or repeat a run that took far longer than expected. With four engines, one may then never be tried.
  - An engine is tried by its estimate, or by similar queries. When no engine has an estimate, as between connectors (`EngineRouter`) or for an input of unknown size, each engine that never ran the query is tried once, if the query takes at least twice `minGainMillis`, or from the fourth run on, at least a second, which the start of an unknown engine may take. A run on several engines counts as a try of each (`QueryHistory.tried`), although it teaches nothing. A connector counts as tried once one of its engines finished the query.
- Bars, checked by `DispatchSimulationTest` on simulated engines with noise, growing data, wrong statistics, rare long runs, sudden changes, and little memory: with trials, in total within 10% of the best engine per query from the fourth run on, and better than each single engine. Change the policy only with these passing.
- Known limitation: when an engine that a query doesn't use becomes faster, the policy sees it at the next comparison, after 20 runs on another engine or more. An engine known to be slower is compared less often.

## Local engine or cluster

- `distributed_learned_modes` off, `clusterLearning: off`, a forced mode (`clusterMode`, `use device`, a queue's target), no worker, or no past run each leave the size rule's choice as it was.
- Past runs decide for the whole query (`PlanAccelerator.offersQuery`). Subqueries computed while planning come before its plan, so they are decided by the input of the latest run (`ModeSelector.learnAhead`). When that is the cluster, the subqueries and then the query run there. Otherwise the size rule decides for each subquery, and past runs for the query by its real input.
- The input of a query includes that of those subqueries, in the decision and in the history.
- The runs come from the job store ([usage history](jobs.md#usage-history)) through `QueryProgressMonitor.history`, and only when they can change the choice. A query that can't read them runs without them. Runs outside a server have none.
- Durability follows the predicted cluster time instead of the size rule's. The wait for a first worker is added to every prediction of the cluster, since past runs count it as time in the queue (`QueryProgressMonitor.workerAwaited`).
- A run that used both engines (a race, or a plan that the cluster ran in part) teaches nothing. A race goes on until past runs tell the cluster's time, or that it failed.
- A query that fails while the server computes a part of it for planning counts as a failure of the local engine.
- The reason is at the end of the line that says where the query runs, in the query's details and in `explain`.

## Connectors that share tables

- A query runs on the connector it was written for. It may move to another only between connectors whose `properties` in the profile set the same `sharedTables: <name>`: the operator declares with it that they read the same tables under the same schema and table names, each in its own `catalog`. A project's `wvlet.json` can't set it.
- `EngineEligibility.of` (wvlet-lang) tells for each other connector whether it returns the same rows, or every reason why it may not. It allows only what it lists, so a new plan node, expression, or type keeps a query where it is until it is added with a test.
- A function may be called only if it is in `reviewedFunctions` and every example of it gave the Wvlet engine's result on both engines. `AgreedFunctions` is made from `spec/stdlib-agreement/`, and `AgreedFunctionsTest` fails when it is out of date. Examples alone aren't enough: they have few rows and valid values, so they don't show estimates, the order of a list, failed casts, or letters outside ASCII.
- Every name in the text must be a column, a table, a model, a function, or a name that the query itself gives. A `val` or a `select as` of another statement is refused, since the text doesn't show what it computes.
- Refused: floats, decimals that may pass 38 digits, comparisons of different kinds of values, such as a number and a string, a `limit` whose order may leave ties (it must name every column, or every key of the groups, or have a single row), `values`, and joins by column names. With Hive, so are sums that may pass 38 digits, which are NULL there, and SQL that sorts without saying where NULLs go.
- Calls are allowed by the form and types of their arguments, and a subquery only as a condition of a filter by itself: `in`, `not_in`, `exists`, or a comparison with one aggregate. `exists` and an aggregate may read the row around them if one condition is an equality of an inner and an outer column. For an aggregate, all such conditions must be, and it can't be a count, which is 0 without rows and not NULL. Full joins, joins of relations that share a column name unless a `select` or `agg` over them names each column so that only one table can have it, system schemas such as `information_schema`, decimals compared past 38 digits, conditions that aren't booleans, column lists in an alias, and SQL that filters, groups, or sorts by an expression over an alias are refused.
- `concat`, `intersect`, and `except` need the same column names and types on both sides, and no order or limit in them. The checks look up a column by its name, so other names would hide what one side computes.
- Outside an aggregate, only the keys of a group may be read. With the Wvlet engine, sorting text and its `min` and `max` are refused, since it orders by UTF-16 units and the others by bytes of UTF-8.
- With Hive, also refused: comparisons and branches of a decimal with another number, unless one is a literal or both are stored columns of one type, and `in` with a subquery when either side is a decimal, since Hive holds some decimals of up to 18 digits in another form and fails when the two forms meet; decimals of more than 6 fraction digits, whose small values it writes as `1E-7`; and a computed value of a `group by` or an `agg` named like a column of its input, whose order by fails.
- A whole number beside a decimal counts at least 10 digits, or 19 when it has more, since Hive takes the digits of its type and cuts the scale of a result past 38.
- By setting `sharedTables`, an admin declares that the engines read the same rows from these tables. So they must be base tables, not views, and with Hive hold no dates before 1582-10-15, which Hive may read by another calendar. The check can't see either.
- Whole-number arithmetic, and a sum of longs, is refused for every pair unless its result surely fits. A number that is too large wraps on Hive and fails elsewhere, but for other rows, since engines evaluate conditions in different orders.
- Refused for every pair, as generated queries showed: `<` and `between` over text (Hive compares some by UTF-16 units), a filter condition that reads no column (Hive ignores some after an aggregation), any step but a `limit` after `order by` (an engine may drop the order of a subquery), and a part of a date in a query whose text has a whole number of more than 4 digits (Trino fails).
- A computed name, such as `x` in `select a * 2 as x`, has the kind and the most digits of every value that the query gives that name, in any scope, with the stored columns of that name. So a sum, `min`, or `max` of it can be judged, and a name computed from itself can't. A sum is judged by its own input: other `long` columns in the query don't matter.
- Before allowing one more form, look for the case where the engines differ (NULLs, no rows, an empty string, a wrong type, the largest value), and add a test of it. Five reviews found 51 such cases in forms that agree on ordinary rows. Then run `EligibilityAgreementTest`, which compares the rows of generated queries on real engines, and make its generator write the new form.
- Names of functions come from the plan before typing, since the typer replaces the calls. A column with the name of a function counts as a call.

The benchmark queries that may move, as `spec/tpch` and `spec/tpcds` write them, with the column types of the built-in tables:

| Pair | TPC-H (22) | TPC-DS (99) |
| --- | --- | --- |
| Trino, Wvlet | q5, q6, q13, q19 | q38, q87, q96 |
| Trino, Hive | q4, q12, q13, q16, q21 | q25, q38, q69, q76, q87, q96 |
| Wvlet, Hive | q13 | q38, q87, q96 |

What keeps most others: the order of texts (with the Wvlet engine), sums that may pass 38 digits (with Hive), limits that leave ties, and `avg` and `/` of decimals.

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

## Four engines

Measured on 2026-12-28 with `scripts/bench/dispatch.py`: how close learned choices come to the best engine of each query. The numbers are for these machines, data sizes, and settings, and don't rank the engines.

Setup:

- Two DGX Sparks (20 threads and 121 GB each, a direct link), with nothing else running. Every engine reads the same Parquet files on local disks.
- Wvlet `local` uses one host with a 64 GB heap; `cluster` uses a worker with 64 GB on each. The server, on the first host, has another 16 GB with the cluster. Trino 484 has two nodes with 64 GB, allows 32 GB per query and node and 64 GB per query, and doesn't spill to disk, its default; Wvlet spills. Hive 4.2.1 runs on Tez, YARN, and HDFS with 64 GB of containers per host.
- TPC-H SF10, SF100, and SF1000 with three parameter sets per query, TPC-DS SF10 and SF100 with one. A warm-up, then three rounds: two at SF1000 on local and cluster, one on Trino, both without a warm-up. Hive ran one round after a single warm-up query, without TPC-DS SF100 and TPC-H SF1000, to save time.
- Left out: TPC-H q11 and q20 at SF1000, which return more than the 100,000 rows that the benchmark keeps.
- `distributed_local_versions` is off, since the copies of a file on the two hosts may have other times.

Sum of the median seconds of the queries that all listed engines finished:

| Data | Queries | local | cluster | Trino | Hive | Best per query |
| --- | --- | --- | --- | --- | --- | --- |
| TPC-H SF10 | 22 | 3.1 | 5.7 | 11.8 | 163.0 | 3.0 |
| TPC-DS SF10 | 87 | 9.3 | 24.7 | 47.1 | 405.3 | 9.2 |
| TPC-H SF100 | 22 | 30.7 | 30.7 | 76.8 | 601.7 | 25.8 |
| TPC-DS SF100 | 89 | 68.6 | 76.3 | 211.0 | | 59.1 |
| TPC-H SF1000 | 18 | 416.0 | 273.5 | 455.8 | | 268.9 |

`DispatchReplay` runs the policies over these measurements: 4,000 queries per order, some templates far more often than others, counted from the fourth run of a template on. Two thirds of the query names were held out before any result was seen, at every scale. `minGainMillis` was chosen on the others. The results of the held-out part, over 9 orders:

| Default engine | Policy | Time over the best engine per query: median (lowest to highest) | Over the best single engine: median | Slow choices, total | Failures, total (repeated) |
| --- | --- | --- | --- | --- | --- |
| local (184 templates) | stay | 1.338 (1.156 to 1.739) | 1.206 | | 188 (188) |
| | learned | 1.233 (1.155 to 1.676) | 1.129 | 0 | 6 (0) |
| | learned, trials | 1.019 (1.007 to 1.044) | 0.941 | 0 | 6 (0) |
| Trino (172) | stay | 2.245 (1.896 to 3.009) | 1.846 | | 458 (458) |
| | learned | 2.240 (1.352 to 3.005) | 1.841 | 0 | 4 (0) |
| | learned, trials | 1.033 (1.016 to 1.098) | 0.903 | 0 | 4 (0) |
| Hive (98) | stay | 22.5 (7.0 to 37.0) | 20.3 | | 0 |
| | learned | 22.5 (7.0 to 37.0) | 20.3 | 0 | 0 |
| | learned, trials | 1.074 (1.023 to 1.138) | 0.991 | 0 | 0 |

- A slow choice takes over 1.2 times the default engine's time plus 1 s. The totals are of about 32,000 counted queries per row.
- The best single engine is the one with the least time in that order, known only afterwards. The fastest other engine runs what it can't.
- A template counts for a default engine that can run it, so the rows of two default engines cover other queries and can't be compared.
- The size rule for local and cluster chooses local for each of these queries, so it equals `stay`.

Misses and limits:

- These aren't results on unseen data. Held-out results for local and Trino were seen before #4127 fixed how trials start. A review then found two faults in the replay: engines that disagreed two against two about a query's rows were left out by chance, and a slow default engine ran what a single engine couldn't. With them, the medians with trials were 1.040 (local), 1.063 (Trino), and 1.107 (Hive), so Hive missed the goal of 1.10 that it now meets.
- The table is a third look, after #4130 fixed the policy with the other part. Before it, the medians with trials were 1.042, 1.055, and 1.069, with 4 slow choices for local and 20 for Trino, which were trials in the fourth run or later. [New parameters](#new-parameters) are the test on unseen ones.
- Single orders still exceed 1.10 with Hive as the default, and there the gain over always using the best single engine, Wvlet's local one, is under 1%.
- Without trials, which is the default, the policy leaves an engine only after a failure. It then saves little, since it never sees the other engines' times.
- The long queries of SF1000 dominate the sums, so look at each data size alone, as below.
- The first three runs of a template aren't counted. With trials, they take 1.3 times the best engine's time with local as the default, 1.6 times with Trino, and 6.4 times with Hive (18.5 times without trials).
- The replay lets a query move only to an engine that returned the same rows, which a server can't check. A server moves far fewer queries between connectors, only those that `EngineEligibility` allows, so the numbers for Trino and Hive are a bound. Between local and cluster, every query may move.
- The replay gives the policy the size rule's estimates for local and cluster, also where the default is Trino or Hive. `EngineRouter` has none, and tries each engine once instead.

A live run before #4130, where a server with an empty history chose between local and cluster with trials on (all queries, 48 GB per engine as both share the first host, compared from the fourth run of a template on with one run of each query on each engine):

| Data | Runs, compared | Over the better engine per query | Always local | Always cluster | Slow choices |
| --- | --- | --- | --- | --- | --- |
| TPC-H SF100 | 198, 132 | 1.047 | 1.127 | 1.334 | 0 |
| TPC-DS SF100 | 792, 495 | 1.123 | 1.135 | 1.561 | 0 |

- TPC-DS missed the goal of 1.10. The server tried the cluster for 36 of 99 queries, and most of the time lost is in queries that it never tried there. The size rule expects the cluster to be too slow for them.
- Each of these runs finished, with the same rows as on the other engine.
- Four TPC-H queries at SF1000, three parameter sets, three rounds: q18 ran out of memory on local in its first run, and its eight later runs finished on the cluster. From the fourth run of each on, q13 and q16 ran on the cluster (17 and 5.4 s; at 64 GB, local takes 31 to 40 and 11 to 14 s) and q22 on local (4.9 s). All rows were the same as before.

Other rows, compared as sets, where numbers may differ by 0.001% or by the rounding of the coarser engine:

- Hive returns wrong subtotals for the rollups with a limit in TPC-DS q05, q14, and q80, without an error. The cause isn't known. `EngineEligibility` refuses every rollup, cube, and grouping set.
- Trino rounds averages and quotients of decimals, which changes the rows of TPC-DS q44, q49, and q78, and of TPC-H q22 at SF100 and SF1000 (a balance between the two thresholds). Hive agrees with Trino on q49 and q78, and with Wvlet on q44.
- Trino refuses ten TPC-DS queries as Wvlet writes them, and Hive four.
- TPC-H q18 at SF1000 runs out of memory on local and Trino, and q9 on Trino.

### New parameters

Local and cluster again, after #4130, with two parameter sets per query that no earlier run used (`dispatch.py --parameters new`; the query names are the same). Each control ran twice per query after a warm-up, once at SF1000 without one. No option was changed afterwards.

Replayed with trials and local as the default, median over 9 orders (highest), with no slow choice in any row:

| Data | Tuning names | Held-out names | Always local, held-out names |
| --- | --- | --- | --- |
| All | 1.022 (1.036) | 1.021 (1.035) | 1.527 |
| TPC-H SF10 | 1.027 (1.088) | 1.000 (1.001) | 1.000 |
| TPC-DS SF10 | 0.999 (1.002) | 1.008 (1.020) | 1.008 |
| TPC-H SF100 | 1.001 (1.003) | 1.006 (1.009) | 1.190 |
| TPC-DS SF100 | 1.080 (1.245) | 1.030 (1.102) | 1.146 |
| TPC-H SF1000 | 1.009 (1.011) | 1.011 (1.014) | 1.804 |

Live, from an empty history, five rounds, compared from the fourth run of a template on:

| Data | Runs, compared | Over the better engine per query | Its choices at the controls' times | Always local | Always cluster | Runs over 1.2 times local plus 1 s |
| --- | --- | --- | --- | --- | --- | --- |
| TPC-H SF100 | 220, 154 | 1.075 | 1.079 | 1.151 | 1.231 | 0 |
| TPC-DS SF100 | 980, 686 | 1.170 | 1.068 | 1.148 | 1.382 | 3 |

- **Live TPC-DS SF100 still misses the goal of 1.10**, and took longer than always using local. The replay meets it.
- Of the 72 s over the better engine, 29 s come from the choices: 52 of 98 queries were never tried on the cluster, and q23 stayed on local. The other 43 s are runs that took longer than the control on the same engine.
- The cluster was slower than its control in both suites: 1.16 to 1.19 times on TPC-DS and 1.21 to 1.31 on TPC-H, summed per round from the third round on. Local was 1.06 to 1.12 on TPC-DS and 0.95 to 0.96 on TPC-H. [Live runs and their controls](#live-runs-and-their-controls) has the causes. The replay can't show this, since it uses the controls' times.
- The three runs over the limit all ran on local, the default, so no choice of another engine caused them. Two are q23, which had half of its usual peak memory and spilled 11.6 GB instead of 0.2 GB. One is q78, which used three times its usual CPU time.
- All runs finished, except q18 on local at SF1000 (out of memory). The rows are equal but for the last of six digits in averages of TPC-DS q47, q53, q57, and q63.

### Live runs and their controls

Why a live run was slower than controls on the same engine, found on 2026-12-30 with TPC-DS SF100 on the same machines. Each cause was tested by one change between two runs.

- **The workers' heap (cluster, fixed in #4163).** A control sends queries back to back. A live run sends one in ten to the cluster, and G1 shrank the workers' heap in between, so each query collected more often and grew the heap again. Forced to the same engines in the same order, 20 cluster queries took 18.2 s, and 15.0 s with a heap that doesn't shrink. A worker now keeps its heap ([distributed](distributed.md)).
- **Attached workers (local).** Queries forced to local took 1.056 times as long with two idle workers attached, one on the server's host, as without any, and the live run took 1.005 times that. About half is q23, which at random gets half of its usual memory and spills, also without workers. The rest is spread over all queries, and its cause isn't known.
- **The choice itself** costs about 25 ms per query on the cluster (3%), which includes reading the past runs.
- Not causes, at most 3% together: tables that leave the page cache, two heaps on one host, a second host that lowers its clock speed while it waits, and few earlier queries on the workers.

A live run after the fix, with one or two parameter sets per query that no earlier run used (`dispatch.py --parameters newest`, 96 queries, 890 runs, 602 compared), against controls measured in the same way as before:

| Over the better engine per query | Its choices at the controls' times | Always local | Always cluster | Cluster over its control | Local over its control | Runs over 1.2 times local plus 1 s |
| --- | --- | --- | --- | --- | --- | --- |
| 1.143 | 1.092 | 1.174 | 1.581 | 1.069 | 1.043 | 0 |

- **It still misses the goal of 1.10**, but is now faster than always using local. All runs finished with the same rows.
- Of the 45 s over the better engine, 29 s come from the choices: 13 s in the 47 queries that were never tried on the cluster, and 16 s in others.
- Eight of the 178 queries (q14 twice, and q29, q34, q46, q68, q73, q79) also read years after the sales end. Without them the result is 1.141, and 1.093 for the choices. `dispatch.py` leaves them out since.
- Two causes in the comparison remain: the controls have no idle workers beside the local engine, and q23's time depends on chance in both.
