# Federation

A statement may read tables of several connectors of the active profile: the in-process wvlet engine (with its imported L-Store databases), DuckDB, Trino, Snowflake, and source connectors like Slack. Each part runs where its data lives, and the wvlet engine runs only the seam between connectors. The JVM runner owns this (`QueryExecutor`, `wvlet-runner/.jvm/.../federation/`); the npm and Native CLIs keep the single-engine error.

## Where a statement runs

- Every leaf gets a site (`FederationSplit.leafSite`): a table resolved through a profile connector (`TableScan.connectorName`) that connector, other tables, raw SQL, and table functions the active connector, and `values` and files the engine. The in-process engine connector, source connectors, and databases imported on the engine (`Context.isEngineDatabase`, which carry no connector name) are the engine's site.
- Model scans are inlined (`GenSQL.expand`) before placement and the cut, so each table a model reads has its own site rather than the active connector's.
- `QueryExecutor.placementOf` decides from the leaves' sites, ignoring `values`:
  - One site that is the active connector: run as before federation, including the auto-switch to the engine for statements reading only local files.
  - One other site: run there whole (R2), whichever connector is active.
  - Several sites, or files with a site that can't read local files: the wvlet engine coordinates (R3), also while DuckDB, Trino, or Snowflake is active.
- Tables of an `oltp` connector (a source connector with `keyedTables`) are read on the engine at one version per statement, or per `transaction` block, together with the statement's or block's own writes; writes to them run in `QueryExecutor.executeSave` as store transactions, never through a SQL site ([OLTP language path](oltp.md#language-path)).
- Source-connector tables are copied into an active DuckDB as before when the statement runs there whole. Under Trino and Snowflake, a statement reading them goes to the engine.
- A statement leaving the active connector is compiled again for the dialect of the site that runs it (`CompilationUnit.dbTypeOverride`, set by `WvletScriptRunner`), so stdlib functions are inlined for the engine (federated) or the target connector (whole). A function with only an `in trino` variant fails to compile in a federated statement.

## Pinned parts

- `in <connector>` pins a part to a profile connector (`FederationSplit.pinnedConnector`): raw SQL (`RawSQL.connector`, parsed after a `from` or `join` input) and models (`ModelDef.connector`, copied onto `ModelScan.connector`). Their leaf site is that connector's, so they become a remote part like a connector-qualified table, or run there whole when they are the statement's only site.
- A pinned part's columns come from the connector's result metadata, not the compile-time type. An alias over it stays on the engine, and a bare model scan is aliased by the model's name.
- A pinned model's body is typed in a context carrying the connector's catalog (`Context.pinnedCatalog`): unqualified tables resolve in that connector, and `Context.dbType` is its dialect even when the statement around it is recompiled for the engine, so `def … in trino` variants are inlined.
- `QueryExecutor.checkPinned` rejects unknown connectors and connectors without SQL, and a pinned model whose expanded body reads an input on another site whose rows may not go to its connector (see the data boundary below), naming the input and the setting.
- A pinned model's inputs on other sites are delivered into its body (`QueryExecutor.shipPinnedInputs`): each input table is evaluated on the engine and replaced in the body, which then runs on its connector as pinned raw SQL. Each input table is shipped whole, before the model's own filters on it apply. This doesn't depend on `federation_ship_small_side`, since without it the statement can't run. Each input is evaluated once (up to the copy limit) and takes the first step of the delivery ladder that fits (`QueryExecutor.deliverInput`):
  1. Inline `VALUES` within the connector's `shipMaxRows` and `shipMaxBytes`.
  2. A temporary copy (`PinnedCopies`): `create table _wv_copy_<ulid> (c1 <type>, …)` with the shipping type mapping, loaded by `insert into … select * from (values …)` statements each within `shipMaxRows` and `shipMaxBytes`, and read as `(select * from <table>)` under the input's alias and column names. Names and columns are unquoted, so every dialect folds them alike. DuckDB always takes copies, as regular tables (parts read on their own session, which doesn't see the creating session's temp tables) in the connector's current schema, or in `stagingSchema` when set; Trino and Snowflake only in `stagingSchema` (`<schema>` or `<catalog>.<schema>`, written as given). A copy holds at most `copyMaxRows` (default 1,000,000) rows, since the engine holds the evaluated rows while they're loaded. The data boundary is the same as for step 1.
  3. Otherwise `NOT_IMPLEMENTED` naming the input, its row count, the inline limits, and `stagingSchema` (or `copyMaxRows`, or that the dialect takes no copies).
- Copies are statement-scoped: `executeQuery` drops every copy created during the statement in a `finally`, with the thread's interrupt cleared, so a statement that succeeds, fails, or is cancelled leaves none (a failed drop is logged). Loading checks for cancellation (the thread's interrupt, the current `QueryToken`, `QueryCancel`) between inserts. A copy is registered for dropping before its `create` runs. `FederationShippingTest` covers the success, failure, and cancel paths on DuckDB; `TrinoPinnedCopyTest` the hint error and a copy into a Trino staging schema.
- Only raw SQL and models are pinned: the parser rejects `in` after a stored table (it already has a site) and after an inline `{ … }` query. Flow stages use the same keyword (`stage s in <connector>`), and `stage s on` is a syntax error.
- `wvlet build` builds a pinned model on its connector (`ModelBuildSpec.engine`); an `engine:` config naming another connector is an error.
- Limitation: a pinned model referenced only inside another model's body is inlined with that body and isn't checked or cut separately.

## The cut

- `FederationSplit.cut` follows `formal/WvletFormal/Federation/Cut.lean`: bottom-up, a node takes its inputs' common site when that site runs it, else it is mixed; each maximal subtree on a SQL connector's site becomes a remote part. Changes to the labeling or the cut update the Lean model first; `FederationPushdownConformanceTest` replays the model's cut cases (see [formal verification](formal-verification.md)).
- A node calling a user-defined function runs on the engine, however portable its other expressions ([UDFs](udf.md)).
- A SQL connector runs a node of a part when every expression in it is portable to its dialect and reads only columns of the node's input: filters, inner and LEFT joins (`on` conditions), projections, `group by` with `agg`, and `limit`. A grouping is never a part's root without its aggregation. Joins and aggregations of one connector's tables therefore run inside one part.
- Each part's SQL is `GenSQL.generateFragmentSQL` output in its connector's dialect. A construct may be pushed to a dialect only with generation tests for that dialect (`FragmentSqlTest`).
- A part joining several tables names their columns uniquely (`<alias>_<column>` for a name two tables share), and `FederationParts` rewrites the references above it to read them from the part. An unnamed select item or grouping key over a rewritten reference keeps the column's own name, so output names match one engine's. A join runs in a part only when the aliases it qualifies columns by name nothing else in the statement.
- A part is registered on the engine session as a `RemoteFragmentSource` under a statement-scoped name and dropped after the statement, which closes its open remote queries. An alias over a part stays on the engine.

## Pushdown

`FederationParts.split` runs four passes before and after the cut. Each is a runner-side `FederationOptions` toggle, all on by default, turned off by name in the `wvlet.federation.disabled` system property or the `WVLET_FEDERATION_DISABLED` environment variable (comma-separated), or by `QueryExecutor.setFederationOptions`:

| Toggle | What it does |
| --- | --- |
| `federation_filter_pushdown` | `FederationPushdown.pushFilters` moves each conjunct of a filter over a join to the input whose columns it reads, as `formal/WvletFormal/Federation/Split.lean` states: both inputs of an inner join, only the left (preserved) input of a LEFT join, none of a RIGHT, FULL, or asof join. A conjunct reading both inputs, or holding a subquery, stays above. Off, filters stay on the engine. |
| `federation_column_pruning` | Each part selects only the columns the statement reads (by name, anywhere above the parts), unless every path from it to the root passes its columns on (`select *`, no projection or aggregation). |
| `federation_limit_pushdown` | A `limit` runs inside the part below it. A `limit` over a cross-connector join, and an `order by` (NULL ordering differs between dialects), stay on the engine. |
| `federation_remote_stats` | Each part's connector estimates its rows (see [Estimates](#estimates)). Off, every part is unknown to the engine and the guard counts rows only as they arrive. |
| `federation_ship_small_side` | Small-side shipping (below): a small join input from another site is inlined into the other input's part as typed `VALUES`. Off, the engine joins it. |
| `federation_partial_agg` | `FederationAggregation` runs a partial aggregation of one input of a cross-connector join inside its part, when estimates say it shrinks the rows read (see [Partial aggregation](#partial-aggregation)). Off, aggregations over parts of several connectors run whole on the engine. |
| `federation_parquet_transport` | Not a pass: DuckDB parts are read through temporary Parquet files instead of text rows (see [Transport](#transport)). Off, every part is read as text rows. |

Changing which way a conjunct moves, or when a partial aggregation is pushed, updates the Lean model first; `FederationPushdownConformanceTest` replays the model's single-conjunct sides, filter movement, cut, and eager aggregation cases against the runner.

### Partial aggregation

`FederationAggregation` follows `formal/WvletFormal/Federation/Eager.lean` (`eagerSide`, proved by `eager_left`/`eager_right` and `groups_left`/`groups_right`). It runs after small-side shipping and before the cut:

- A join that shipping moved into a part runs there, so no partial aggregation applies below it; when the shipped input turns out not to fit at run time, the engine joins without a partial aggregation.

- It applies to a `group by` with a `select` or `agg` over inner joins and filters whose inputs sit on several sites. It aggregates first the one input that runs whole on a SQL connector and that every aggregate reads, grouped by that input's columns that the join conditions compare with `=` and that the grouping keys and select items read. The engine folds the partial values: sums and partial counts are summed, minimums and maximums kept, and `avg` divides the sum of partial sums by the sum of partial counts as a double, as the engine's `avg` returns.
- Nothing is pushed for `count(distinct)` or any other function, an aggregate reading another input, only `count(*)`, an outer or asof join between the aggregation and the input, no `group by` or no column of the input to group by (an aggregate without keys has one row even over no rows), a column read through a nested qualifier such as `o.addr.city`, or a condition, outside an `=` between columns, reading a column of the input that isn't a key. A subquery in a condition reads the input only through names its own relations don't have.
- The partial aggregation must run whole on the input's connector (portable keys, `sum` of exact numbers, and so on, as above). Partial sums of decimal arithmetic are read as `decimal(38, s)` with the scale the connector computes (a product adds its operands' scales), so the text rows are parsed without rounding; anything else is not summed partially.
- It is pushed when the part's estimate (`PartEstimator`, `QueryExecutor.setPartEstimator`) puts its groups at most half its rows; with no estimate, only on Trino and Snowflake, where every fetched row costs more than grouping it there. The default estimator knows nothing yet: [Estimates](#estimates) gives a part's rows but not the partial's groups, so DuckDB parts aren't aggregated yet; `FederationConformanceSuite` sets an estimator that always pushes.
- Rewritten select items keep their names, including the expression-text names of unnamed items (q18's `l_quantity.sum`).
- In TPC-H tiny split across connectors, the rows read from the parts drop from 39,883 to 15,900 in q3, from 17,038 to 8,654 in q10, and from 136,850 to 91,675 in q18 (lineitem is summed per order); the suite asserts the drop.

### Portable expressions

`FragmentPortability` (wvlet-lang) is the whitelist, per dialect. A construct joins it for a dialect only with a generation test in `FragmentSqlTest` for DuckDB, Trino, and Snowflake.

| Construct | Pushed to |
| --- | --- |
| Column references; `null`, boolean, integer, decimal, and string literals (no backslash in Snowflake strings) | all |
| `=`, `!=` over numbers, strings, booleans, and dates of one kind | all |
| `<`, `<=`, `>`, `>=`, `between` over numbers and dates | all |
| The same over strings | DuckDB, Trino (byte collation) |
| `and`, `or`, `not`, `is null`, `is not null` | all |
| `in` over literals; `not in` over literals without NULL | all |
| `like` and `not like` with a constant pattern without backslashes, over strings | all |
| `+`, `-`, `*` over integers and decimals | all |
| A string literal cast to `date` (`'1995-03-15'::date`) | all |
| `count(*)`, `count(x)`, `count(distinct x)` (no floats), `sum` of integers and decimals, `min`/`max` of numbers and dates | all |
| `min`/`max` of strings | DuckDB, Trino |

Everything else stays on the engine: floating-point comparisons (NaN), `char` columns (padding), `timestamp with time zone`, `/` and `%`, other casts (`long` has no Trino or Snowflake spelling, and narrowing casts may round differently), `avg` (its result type differs between dialects), `order by`, and every stdlib function call.

## Saves

- A save or append on the in-process engine whose query `placementOf` puts on another site cuts that query like a federated statement (`QueryExecutor.saveWithRemoteParts`), and the engine writes the rows. A query with one other site is cut too, since the engine must read its rows to write them. Parts have no `maxRemoteRows` budget, as in flow stages: a save may copy a whole table.
- An update or delete names its rows by filters over the target table, so its plan isn't cut: tables of other connectors in its subqueries are staged whole.
- On an active DuckDB, tables of other connectors are staged whole (`SourceTableStaging.stageTable`), OLTP tables by their key filters.
- `save as view` over another connector's table fails (`QueryExecutor.checkViewInputs`): a view keeps its query, and staged tables are dropped after the statement.

## Flow stages

- A flow stage on the wvlet engine cuts its body like a federated statement (`FlowExecutor.readRemoteParts` over `FederationParts.split`, the same `FragmentPortability` rules and `FederationOptions` toggles): each part on a SQL connector is registered as a run-scoped staging table (`FlowStageEngine.stageRemotePart`, a `RemoteFragmentSource`) and dropped after the stage. Source-connector tables (Slack) are staged whole through `stageTableOnEngine`.
- Stage parts have no `maxRemoteRows` budget: flows copied whole tables before, and a batch stage is not an interactive query. Their estimates are fetched as for statements, unless `federation_remote_stats` is off.
- A stage on DuckDB copies each foreign table whole as JSON lines (`SourceTableStaging.stageTable`); other SQL engines can't stage yet.

## Estimates

- While a statement is cut, `RemotePartStats` asks each part's connector for an estimate of its result, in the background, so a statement's parts wait for their connectors together. Each (connector, SQL) is fetched once per statement; nothing is cached across statements.
  - Trino: `SHOW STATS FOR (<part>)`: the summary row's `row_count` and each column's `distinct_values_count`.
  - DuckDB: the first `Estimated Cardinality` of `EXPLAIN (FORMAT JSON) <part>`, from the root down.
  - Snowflake and others: none. Snowflake's `EXPLAIN USING JSON` reports partitions and bytes, not rows.
- A fetch waits at most `RemotePartStats.defaultTimeout` (3 seconds) and is cancelled past it (Trino query closed, JDBC statement cancelled). A timeout or a failure gives an unknown estimate and never fails the statement.
- A part's source (`SqlFragmentSource`) reports the estimate as `estimatedRows` and `estimatedDistinct` (capped by the rows), so the engine's join order builds on the smaller known side. Unknown parts count as the engine's default for an unknown scan (1M rows). Estimates move build sides; they never change results.
- `explain` of a federated statement fetches the same estimates, so it contacts each part's connector (no part query runs). The fetches a statement started are cancelled when it ends, read or not.
- DuckDB: when the root has no estimate, only projections are searched below it, so a part with a pushed `limit` is unknown rather than estimated at its table's rows.
- Toggle: `federation_remote_stats`. `RemotePartStatsTest` checks the build side with a 10-row and a 60K-row part, the timeout and failure fallbacks, and the plan-time guard.

## Small-side shipping

`FederationShipping.ship` runs between filter movement and the cut, as `formal/WvletFormal/Federation/Ship.lean` states it; changes to which input ships update the Lean model first, and `FederationPushdownConformanceTest` replays its shipping cases.

- Bottom-up, a join whose one input runs on a SQL connector's site and whose other input runs whole on another site gets that other input evaluated first (on the engine, reading its own parts if it has any) and inlined into the remote query as `(values …) as <alias>(<columns>)`. The join, and the nodes above it that the connector runs (filters, the aggregation, a limit), then run in that part. A statement whose every input ends up on one connector is one remote query.
- Which input: the right input of an inner or LEFT join first, then the left input of an inner join. The preserved input of a LEFT join never ships. Semi and anti joins are subqueries in the runner, so they don't ship yet (the model has their cases). The input must name its columns through one alias, the connector must run the join once the input is there (its condition portable), and an input over pinned raw SQL or models doesn't take shipments.
- **The data boundary** (`DataBoundary`). What is written into a remote's query stays in its query history, so rows reach another connector only with an opt-in in the profile, which its operator owns (not `wvlet.json`, which comes with a project). One rule covers inlined `VALUES`, temporary copies, and the join keys of [dynamic filters](#dynamic-filters):
  - Rows of engine tables, imported databases, and files go only to a connector whose `properties` set `acceptLocalRows: true`. The receiver holds the setting, since a profile may have no entry for the engine, and an operator trusts one warehouse, not all.
  - Rows of a source connector (Slack) or another SQL connector go only when that connector's `properties` set `shipRows: true`.
  - `values` of the query go anywhere: they are query text already.
  - A leaf of any other kind counts as the engine's, and rows of flow runs and tool calls never go.
  - A pinned model's result counts as rows of its connector and of every input sent into it, so local rows don't go on to a third connector because the model's one sets `shipRows`.
  - A saved table or an earlier flow stage's result on the engine is an engine table, wherever its rows came from.
  - Whole tables that a statement running on an active DuckDB copies there from source connectors, and a flow stage on DuckDB from every other connector (`DataBoundary.checkCopies`): a DuckDB database on this machine takes them without a setting. One that is hosted elsewhere, by its path or by what `duckdb_databases()` says of the current database (`DuckDBConnector.isHostedElsewhere`; any type but `duckdb` and `sqlite` counts), needs `shipRows` of the source.
  - DuckDB connectors are no exception, as their database may be shared or hosted. A DuckDB part that reads a local file by itself sends nothing.
  - `explain` prints `-- ships <input> into <connector>` for every input that may ship, with the part's SQL as it would run, and `-- keeps the rows and join keys of <input> out of <connector>'s queries` for local inputs without the opt-in. The errors of `maxRemoteRows` and of pinned models name the setting.
- **The size check** is made at run time from the evaluated rows: at most `shipMaxRows` rows (default 1,000) per input, and `shipMaxBytes` bytes of SQL text (default 262,144) for all inputs inlined into one connector's queries of a statement, properties of the receiving connector. An input that already holds inlined rows doesn't ship again. Over either, or with a column type that has no literal (below), the input isn't shipped and the engine joins it. TD Trino rejects query text over 1,000,000 characters (measured 2026-12-03); Snowflake documents 1 MB.
- **Literals** (`FederationShipping.render`): the first row casts every column to its type, NULLs as `cast(null as t)`; decimals as `cast('<exact text>' as decimal(p, s))`, timestamps as `cast('<text>' as timestamp(p))` (`timestamp` on DuckDB, `timestamp_ntz(p)` on Snowflake; the engine keeps microseconds), dates and floats cast from text, in every row. Strings double `'`, and on Snowflake also `\`. Booleans, integers, decimals, floats, strings, dates, and timestamps without time zone ship; other types (`char`, `timestamp with time zone`, arrays, maps, structs, JSON) don't. An empty input is `(select cast(null as t1), … where false)`.
- `FederationShippingTest` checks that a connector with default settings receives no local rows or join keys (its DuckDB query log), the remote queries a statement sends (`QueryExecutor.lastRemoteQueries`), the boundary, the limits, LEFT joins, empty inputs, pinned models, and the literals round-tripping on DuckDB; `TrinoInlineRowsTest` round-trips them on Trino.

## Moving a whole query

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
- `QueryExecutor.executeQueryOnSites` moves a query when it is all that its script does (`soleQueryStarts`), runs whole on the profile's default connector, and isn't read by a `test`. A `use` of a connector, schema, or device, a queue's target, a selected part of a statement, and a model keep it where it is: a model's body stays compiled for the origin. So does a result that streams from the Wvlet engine, since other engines return at most the row limit.
  - `EngineRouter` chooses from the past runs of the query's template with [`DispatchPolicy`](distributed.md#learned-choices), with the origin as the default. `engineLearning` on the origin's connector is `on` (default), `off`, or `trials`. Runs outside a server have no past runs.
  - The statement is compiled again as if the other connector were in use (`onConnection`), so names, types, and the dialect are that connector's. If that fails, or `QueryProgressMonitor.roomOn` has no room, the query stays. The server's room is one more query on that engine within its `engines` limit; the job also keeps the slot it was admitted with.
  - A query whose engine runs out of memory runs again on the next one, with or without past runs and `engineLearning`. One that fails on another connector for any other reason runs on its own, and stays off that connector for a day (`FailurePause`). If all fail, the error is that of its own connector. A canceled or timed-out query doesn't run again. Writes don't move.
  - Each run is recorded for its engine: `QueryProgressMonitor.queryRestarts` ends the first one, and the job keeps both ([usage history](jobs.md#usage-history)).
  - `EngineMoveTest` runs moves, reruns, and their controls on Trino, Hive, and the Wvlet engine (daily tier).
- A query that moves sends its text and no rows. The principal needs `usage` on the other connection and `read` on each table under that connection's catalog.
- Gate: `./sbt "langJVM/testOnly *EngineEligibilityTest *AgreedFunctionsTest"`. The TPC-H queries it allows must be among those that `TPCHAgreementTest` finds to agree.

## Dynamic filters

- A remote part on the probe side of an engine hash join that drops unmatched probe rows (the inputs `Lowering.filteredProbe` picks, as for Parquet scans) receives the build's keys when the build is done, and its scan query adds them as a `where` condition (`SqlFragmentSource.scanQuery`): `"k" in (<keys>)` for at most `KeyFilter.MaxKeys` (10,000) distinct keys, otherwise, or for consecutive keys, `"k" between <min> and <max>`. The connector returns only rows that may match.
- Keys are rows of the statement's other inputs, so a part takes them (`sendsKeys` of `RemoteFragmentSource.ofSQL`, off by default) only when [the data boundary](#small-side-shipping) lets every other leaf of the statement, or of the flow stage, go to the part's connector. The check is per statement, not per join: a build's keys may be narrowed by any input below it. Tables staged whole for updates and deletes take no keys.
- Integer, bigint, and date keys (`SqlFragmentSource.canRowFilterOn`); dates are `date 'yyyy-MM-dd'` literals. `KeyFilterSQL` renders the condition for DuckDB, Trino, and Snowflake, each with generation tests in `KeyFilterSqlTest`; other dialects get no condition.
- String keys (`remote_string_key_filters`): the build sets `RuntimeFilter.stringKeys`, its distinct keys in ascending order, only when there are at most `KeyFilter.MaxKeys` of them and their quoted text is at most `KeyFilter.MaxStringBytes` (256 KB, the `shipMaxBytes` default); a NULL key (a build whose NULLs match) or a spilled build sets none. The scan hands them to the source as `ScanSpec.stringKeyFilters`, and the part's query adds `"k" in ('…')` (`KeyFilterSQL.stringCondition`). Strings double `'`, and on Snowflake also `\`; keys with NUL or a lone UTF-16 surrogate send no condition. Only columns declared `varchar`, `char`, or `string` take them (`SqlFragmentSource.takesStringKeys`): types the engine reads as strings (uuid, json, timestamps with zones) may not compare with a string literal. A connector's collation or `char` padding can only make the condition keep more rows, never fewer, since equal strings compare equal under any collation. The engine has no per-row string filter, so the hash join drops the extra rows.
- Ordering: the engine reads a hash join's probe after its build, so the probe part's query starts once the keys are known. Keys are sent only when the build is estimated at most `KeyFilter.MaxKeys` rows and the probe at least 10 times as many (`Lowering.remoteKeys`; an unknown part counts as 1M rows), so a large build, whose keys would be a long list or a wide range, leaves the probe's SQL unchanged.
- The condition only narrows what the connector returns: the engine still tests each row against the build's per-row filter and joins exactly, so a range or a stale key list never changes results.
- Engine toggles `remote_key_filters` and `remote_string_key_filters` (`Optimization`s, not `FederationOptions` toggles, as the engine decides which scans take keys). `RemoteKeyFilterTest` counts the rows read from a 60K-row probe part joined with a 10-row part on another DuckDB: 6,000 with the toggle, 60,000 without, for integer, date, and string keys (with a quote, a backslash, and non-ASCII text); `FederationConformanceNoRemoteKeyFiltersTest` and `FederationConformanceNoRemoteStringKeyFiltersTest` run the conformance suite with each off.
- Small-side shipping (PR 7) moves a small engine-side input into the remote's query instead; key filters cover the cases it doesn't, such as a small side that is itself a part on another connector.

## Transport

- Parts arrive as text rows parsed into the compile-time types (`ResultSetBatches`, `StringRows`), except DuckDB parts with `federation_parquet_transport` on: `ParquetPartTransport` has DuckDB run `COPY (<scan query>) TO '<tmp>.parquet'` on a session of its own, and the engine reads the file with `ParquetSource`, deleting it when the scan closes. DuckDB runs in the JVM, so the file stays local; JVM-only, like JDBC.
- Exactness: a scan takes Parquet only when every column it reads is declared as an integer, `double`, decimal, `boolean`, `date`, `timestamp` without a zone, or a string (`RemoteFragmentSource.parquetColumns`). `real` is widened differently (1.1 reads as 1.100000023841858), and uuid, json, `hugeint`, zoned timestamps, and nested types are written in other layouts, so those scans stay text rows. When the file's types still don't match the declared ones (other than integers and decimals widened as the text path parses them), a column is a Parquet `FLOAT`, or the copy fails for a reason other than a cancel (disk, `enable_external_access`), the scan falls back to text rows, and so do the source's later scans. `ParquetPartTransportTest` compares both paths column by column, edge values and NULLs included.
- The copy writes the whole part before the engine counts rows, so with a `maxRemoteRows` budget the copy query has `limit <remaining + 1>`, and the scan still fails past the budget. The file needs local disk as large as the part (Snappy-compressed).
- Measured on spark2 (DGX Spark, 20 cores, idle) on 2026-12-04 with `FederationTransportBench`: TPC-H SF1 lineitem in an in-process DuckDB, median of 5 runs, every value read. CPU is the process's, DuckDB's threads included; allocation is the reading thread's.

| Part | Text rows: wall / CPU / alloc | Parquet: wall / CPU / alloc |
| --- | --- | --- |
| Whole table (6M rows, 16 columns) | 16,017 ms / 16,700 ms / 26.0 GB | 1,611 ms / 5,130 ms / 3.2 GB |
| Selective filter (16K rows) | 50 ms / 130 ms / 70 MB | 16 ms / 100 ms / 9 MB |
| Four columns (6M rows) | 1,567 ms / 1,640 ms / 8.1 GB | 293 ms / 690 ms / 0.9 GB |

- Uncompressed files were 8–10% faster in wall time but larger on disk and no better in CPU, so the copy uses DuckDB's default (Snappy). Arrow (`arrowExportStream`) wasn't tried: the plan kept it for the case where Parquet loses, and it adds a JVM-only dependency the engine doesn't use. Trino and Snowflake parts stay text rows.
- `FederationConformanceNoParquetTransportTest` runs the conformance suite with the toggle off.

## Limits and cancellation

- Rows read into the engine from a connector count against its `maxRemoteRows` property (default 1,000,000 for Trino and Snowflake, off for others; 0 turns it off). Every part of a statement on that connector shares the budget, and reading past it fails with `RESOURCE_EXHAUSTED` naming the connector and the part's SQL.
- The guard checks estimates first: when the estimated rows of a connector's parts sum past its budget, the statement fails with `RESOURCE_EXHAUSTED` (naming the connector and each estimated part's SQL) before any remote query starts. Parts without an estimate pass this check and are still counted at run time.
- A remote scan registers with the statement's `QueryToken` (`onCancel`): cancelling the statement cancels the JDBC statement or closes the Trino query, so the engine isn't left waiting on a blocked read.
- `explain` prints where a statement runs, and for a federated one each part's connector, estimate, and SQL, then the engine's physical plan over the parts (`WvletEngineSession.explain`), which shows the build side of each join.

## Conformance

- `FederationConformanceTest` (runner JVM) runs TPC-H q1–q22 and a type matrix (decimal(38,10) sums, timestamps, timestamptz as output, NULL keys in joins and `not in`, empty parts, `limit` over a join) split across two DuckDB connectors and an imported L-Store database, with the engine active and with a DuckDB connector active, and compares each with the same query on one DuckDB connector holding every table. Its `dims` connector sets `shipRows: true` and `facts` sets `acceptLocalRows: true`, so small tables ship into `facts` parts; `FederationConformanceDefaultBoundaryTest` runs it without `acceptLocalRows`. It also checks that queries reading several sites federate and one-site queries run whole.
- A change to placement, the cut, or what a part runs must keep it passing. A federation toggle has a subclass of `FederationConformanceSuite` passing `options` with it off (`FederationConformanceNo*Test`), so the suite runs with each one off; an engine toggle that changes how parts are read passes `engine` instead (`FederationConformanceNoRemoteKeyFiltersTest`, `FederationConformanceNoRemoteStringKeyFiltersTest`). Its pushdown tests check that TPC-H q3, q5, and q10 parts carry their filters and only the columns read, that a `limit` under a join runs in its part, that q3, q10, and q18 read fewer rows with partial aggregation, and that aggregations that don't decompose over one input stay on the engine.

## Correctness rules

These decide what may be pushed into a part; they bind from the first pushdown change.

| Topic | Rule |
| --- | --- |
| Decimals | Rows arrive as text parsed into the compile-time `decimal(p, s)`. `/` is never pushed. |
| Timestamps | Remote `timestamp with time zone` columns are output-only: comparing, joining, grouping, or ordering on them stays an error, not a text comparison. |
| Collation | String `<`, `>`, and `order by` push only to byte-collation sites (DuckDB, Trino). |
| NULL | `not in` pushes only when NULL can't appear; outer-join filters move only to the preserved side. |
| NaN | Floating-point comparisons stay on the engine. |
| Aggregates | `count(distinct)` pushes only when its whole input is one part. A partial aggregation pushes only decomposable aggregates of one input of inner joins, grouped by every column of it read above. |
| Snapshot | No shared snapshot: each part is one remote query, and two parts on one connector may see two versions of a table. |
| Limits | A pushed `limit` without `order by` may return other rows than one engine would. |
| Identifiers | Part SQL takes table names from catalog metadata, quoted by the target dialect's rules. |
