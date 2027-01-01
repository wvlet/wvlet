/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine.plan

import wvlet.lang.api.StatusCode
import wvlet.lang.skill.SkillEnv

/**
  * An optimization of the engine planner that can be turned off. The names are stable: they are the
  * values of `wvlet.engine.optimizer.disabled`, and the optimizer passes reuse them.
  *
  * The cases are grouped by the planning phase that reads them, in the order a query is planned. A
  * new case goes at the end of its phase's group
  */
enum Optimization(val name: String):
  // --- Plan setup: sources, shared subqueries and scans, and planning memos (before binding) ---

  /** Evaluate uncorrelated scalar subqueries over the same input as one query */
  case PrefetchScalarSubqueries extends Optimization("prefetch_scalar_subqueries")

  /**
    * Read a table once, filtered by the conjuncts an uncorrelated scalar subquery and the rest of
    * the query share, as a CTE of the columns the query names, when the conjuncts keep few rows:
    * the subquery computes it at plan time, and the other reads scan it (TPC-H q22, TPC-DS q44)
    */
  case ShareSubqueryScans extends Optimization("share_subquery_scans")

  /**
    * Compute identical aggregating subqueries of a FROM list once, as a shared CTE that each copy
    * reads under its own alias (TPC-DS q65, [[DuplicateSubqueries]])
    */
  case ShareDuplicateSubqueries extends Optimization("share_duplicate_subqueries")

  /**
    * A folder (or glob) of plain Parquet files, without partition folders or Iceberg / Delta
    * metadata and whose files all have its columns, is read as its files' single-file sources
    * (`catalog/ParquetFolder.scala`): a scan splits into every file's row groups and tests a row
    * filter while decoding, and planning gets row counts, ranges and samples from the files'
    * footers. Otherwise uni's dataset reader reads the folder on one thread without statistics:
    * TPC-DS q17 over a folder of store_sales files took ~10x its single-file time
    */
  case FolderFileScans extends Optimization("folder_file_scans")

  /**
    * A local Iceberg table is read file by file (`catalog/DatasetFiles.scala`): a scan splits into
    * the data files that partition values and manifest statistics don't skip, each read through
    * uni's dataset reader (which applies deletes, field-ID column mapping and defaults) with an
    * exact row filter, and planning gets row counts, ranges and per-file part ranges from the
    * manifests. A folder whose files hold only some of its columns (with the same types, in any
    * order) is read as its files (`ParquetFolder`), missing columns as NULLs. Otherwise uni's
    * dataset reader reads the whole table on one thread without statistics
    */
  case DatasetFileScans extends Optimization("dataset_file_scans")

  /**
    * With `folder_file_scans`, a folder of Hive partitions read as its files takes a row filter, as
    * a single file does: each file decides the conjuncts on partition keys by its values, skipping
    * the file when they reject it, and tests the rest while decoding. Per-row join filters on other
    * keys (store_sales' tickets in TPC-DS q17, q25) and pushed-down conditions then skip decoding
    * the rows they drop, rather than decoding every row and filtering after
    */
  case PartitionRowFilters extends Optimization("partition_row_filters")

  /**
    * An Iceberg table whose data files all read as plain Parquet files (uni's
    * `ParquetDataset.readsAsPlainFile`: no deletes, no renamed or dropped columns, no defaults) is
    * read as a folder of single files (`ParquetFolder`) instead of file by file through uni's
    * dataset reader: a scan splits into every file's row groups and tests a row filter while
    * decoding, and planning reads the files' footers. Needs `dataset_file_scans`
    */
  case IcebergRowGroups extends Optimization("iceberg_row_groups")

  /**
    * Keep the parsed footers of local Parquet files across opens, keyed by path and checked against
    * the file's size and last-modified time ([[wvlet.lang.engine.catalog.ParquetFooterCache]]), so
    * that planning and each scan don't parse the same footer again (DuckDB's
    * `parquet_metadata_cache`)
    */
  case ParquetFooterCache extends Optimization("parquet_footer_cache")

  /**
    * A local Parquet folder read as its files parses their footers in parallel when it opens, and
    * reads their row counts and per-file statistics in parallel, instead of one file after another
    * on the planning thread while a distributed worker's other task threads wait (about 4–5 s for
    * TPC-H SF1000's 500 lineitem files on a cold worker). Set by the engine's options for the
    * sources it opens: a worker's shared task sources and the files a query names
    */
  case ParallelFolderFooters extends Optimization("parallel_folder_footers")

  /**
    * A local CSV or JSON Lines file larger than one part ([[wvlet.lang.engine.catalog.CsvLayout]])
    * is typed and read as parts in parallel, instead of one part after another on the thread of its
    * query. Set by the engine's options for the files a query names
    */
  case ParallelTextScans extends Optimization("parallel_text_scans")

  /**
    * A local JSON Lines file larger than one part is typed and read from the bytes of its lines
    * ([[wvlet.lang.engine.catalog.JsonFields]]), instead of building a JSON value for every line in
    * both passes. Lines that aren't common, strict JSON still go to the parser
    */
  case JsonFromBytes extends Optimization("json_from_bytes")

  /**
    * Bound [[wvlet.lang.engine.catalog.ParquetFooterCache]] by the column chunks its footers
    * describe (up to 8192 files) instead of by 256 files, so that a table of more files, such as
    * TPC-H SF1000's 500-file tables, keeps its footers across scans and queries. The cache is
    * shared by the process, so the `wvlet.engine.optimizer.disabled` system property (or
    * environment variable) of the process turns this off, not a query's options
    */
  case ParquetFooterCacheChunks extends Optimization("parquet_footer_cache_chunks")

  /**
    * Keep the footers of as many remote files as of local ones
    * ([[wvlet.lang.engine.catalog.RemoteFiles]]: up to 8192 files, bounded by the column chunks
    * they describe) instead of 256 files, so that a query doesn't request every footer of a table
    * of more files on S3 again. The cache is shared by the process, so the
    * `wvlet.engine.optimizer.disabled` system property (or environment variable) of the process
    * turns this off, not a query's options
    */
  case RemoteFooterCacheChunks extends Optimization("remote_footer_cache_chunks")

  /**
    * Keep the schema of a local Parquet folder across queries
    * ([[wvlet.lang.engine.catalog.ParquetFooterCache.datasetSchema]]), keyed by its files' paths,
    * sizes, and last-modified times, so that each source of a folder doesn't parse every file's
    * footer again for its schema (TPC-H SF1000's 500-file tables on every distributed worker in
    * every query). The cache is shared by the process, so the `wvlet.engine.optimizer.disabled`
    * system property (or environment variable) of the process turns this off, not a query's options
    */
  case ParquetDatasetSchemaCache extends Optimization("parquet_dataset_schema_cache")

  /**
    * Decode the row groups of a Parquet footer directly into its metadata
    * ([[wvlet.lang.engine.catalog.ParquetFooterReader]]) instead of through uni's generic Thrift
    * values: the first query on a file waits for its footer, which describes thousands of column
    * chunks in a large file (TPC-DS SF10's fact tables). The footers are shared by the process, so
    * the `wvlet.engine.optimizer.disabled` system property (or environment variable) of the process
    * turns this off, not a query's options
    */
  case ParquetDirectFooter extends Optimization("parquet_direct_footer")

  /**
    * Read the row groups that a column's statistics (distinct strings, run lengths) come from as
    * tasks of the engine's pool, and the files of a remote table at once, as each waits for its
    * requests: planning the first query on a file waits for them. The statistics are shared by the
    * process, so its `wvlet.engine.optimizer.disabled` system property (or environment variable)
    * turns this off, not a query's options
    */
  case ParallelColumnSamples extends Optimization("parallel_column_samples")

  /**
    * Keep the column statistics (distinct strings, value samples, run lengths) of a remote folder
    * whose files have strong ETags, or of a remote Iceberg table, for later queries that read the
    * same versions with the same S3 settings. Shared by the process, so its system property turns
    * this off, as with [[ParallelColumnSamples]]
    */
  case SharedRemoteStatistics extends Optimization("shared_remote_statistics")

  /**
    * The files of a local folder read as single-file sources
    * ([[wvlet.lang.engine.catalog.ParquetFolder]]) read their schema, row counts, and statistics
    * through [[wvlet.lang.engine.catalog.ParquetFooterCache]], even when the folder's source
    * doesn't cache footers (a table registered in the catalog, or a distributed worker's source for
    * one), so that each query's sources don't parse every file's footer again. The cache is shared
    * by the process, so the `wvlet.engine.optimizer.disabled` system property (or environment
    * variable) of the process turns this off, as does disabling `parquet_footer_cache` there; a
    * query's options don't
    */
  case FolderFileFooterCache extends Optimization("folder_file_footer_cache")

  /**
    * Planning remembers whether a subquery is correlated (`planning_memo`), as it plans the
    * subquery to see whether a column is missing. The binder's missing-column signal, which these
    * checks and `bindsIn` catch, carries no stack trace. Small TPC-DS queries with a correlated
    * scalar subquery (q32, q41, q92) planned it two or three times, and filling in the stack traces
    * of ~75 missed bindings took ~5% of their planning
    */
  case PlanningMemo extends Optimization("planning_memo")

  /**
    * A filter whose scan is shared (`share_subquery_scans`) is found by value with its templates
    * expanded too, not only as the tree's node. Splitting a condition into conjuncts expands its
    * templates, which copies the subqueries in it: TPC-H q22's `avg(c_acctbal)` subquery was bound
    * as such a copy and read `customer` again instead of the shared scan
    */
  case MatchCopiedSubqueryScans extends Optimization("match_copied_subquery_scans")

  /**
    * Evaluate uncorrelated scalar subqueries and cross-joined global aggregations over the same
    * input with different filters as one aggregation over the `or` of the filters, each aggregate
    * masked by its own filter, when the estimated cost doesn't grow (TPC-DS q09, q28, q88, q90;
    * [[FuseAggregates]]). Needs `prefetch_scalar_subqueries`
    */
  case FuseAggregates extends Optimization("fuse_aggregates")

  /**
    * With `fuse_aggregates`, fuse any aggregate the engine binds through its FILTER clause, not
    * only the NULL-skipping calls of the `if` form: calls with their own FILTER, and any aggregate
    * that runs in two phases. One that runs on one thread (DISTINCT, ordered, `array_agg`,
    * `string_agg`, `max_by`, …) keeps its own read: fused, it would aggregate every group's rows on
    * that thread
    */
  case FuseAllAggregates extends Optimization("fuse_all_aggregates")

  /**
    * With `fuse_aggregates`, fuse aggregates whose inputs differ by an extra inner join to a table
    * T on a unique key of T (TPC-DS q61's `promotion`): the fused read left-joins T, with every
    * condition over T in the ON clause, and the side with the join masks its aggregates by T's key
    * being matched. The key is unique, so the left join repeats no row of the other side
    */
  case FuseJoinedAggregates extends Optimization("fuse_joined_aggregates")

  // --- Binding: subqueries, aggregations, and constants bound into the runtime plan ------------

  /**
    * Bind [NOT] EXISTS / [NOT] IN filter conjuncts over uncorrelated subqueries as semi and anti
    * joins on the runtime plan; disabled, they are plan-time constants in a filter (a value set for
    * [NOT] IN), evaluated with SQL NULL semantics
    */
  case Decorrelate extends Optimization("decorrelate")

  /**
    * Join an uncorrelated IN conjunct over an inner join tree that reads one input, over a subquery
    * no larger than it, onto that input before join order, instead of over the ordered tree (with
    * `decorrelate`)
    */
  case PlaceSemiJoins extends Optimization("place_semi_joins")

  /**
    * With `place_semi_joins`, compute an uncorrelated IN subquery estimated larger than the input
    * it would join at plan time, and place its semi join by the exact row count, building on the
    * computed rows (estimates pass through aggregations, e.g. TPC-H q18's group by having)
    */
  case CountInSubqueries extends Optimization("count_in_subqueries")

  /**
    * Plan ROLLUP / CUBE (grouping sets whose key union is one of the sets) by aggregating the input
    * once, by the finest set, into partial results, then each coarser set from the partial results
    * of its smallest finer set, instead of one aggregation over the whole input per set
    */
  case ChainGroupingSets extends Optimization("chain_grouping_sets")

  /**
    * Compute an aggregation's groups at plan time when scalar subqueries of its condition aggregate
    * the same input, and total the subqueries' sums, mins, and maxes over the groups instead of
    * reading the input again (TPC-H q11)
    */
  case HavingTotalsFromGroups extends Optimization("having_totals_from_groups")

  /**
    * Compute an aggregation's groups at plan time when its input is filtered by `key in (subquery)`
    * on a grouping key and the subquery aggregates the same input (by keys insensitive to
    * inner-join order and table aliases): the subquery merges the groups, which the filter then
    * applies to, instead of reading the input twice (TPC-DS q70)
    */
  case ShareInSubqueryGroups extends Optimization("share_in_subquery_groups")

  /**
    * Replace a table of an aggregation's inner join by the groups of an IN subquery that groups it
    * by the join key, when the aggregation only sums, mins, or maxes its columns: the aggregation
    * totals the subquery's per-key values instead of reading the table again (TPC-H q18)
    */
  case ReuseInSubqueryAggregates extends Optimization("reuse_in_subquery_aggregates")

  /**
    * Expressions over literals become literals as they are bound (`1200 + 11`, `cast(1 + 10 as
    * decimal(21,2))`), so that filter pushdown and scan filters see the folded bounds
    * ([[BoundExprSimplifier.fold]])
    */
  case FoldBoundConstants extends Optimization("fold_bound_constants")

  /**
    * A comparison of a lossless cast with literals (`cast(x as decimal(12,2)) > 50.00`) compares
    * the uncast expression with the literals converted to its type, when they convert exactly
    * ([[BoundExprSimplifier.unwrapCompare]])
    */
  case UnwrapCasts extends Optimization("unwrap_casts")

  /**
    * With `unwrap_casts`, a comparison of a cast that only adds fraction digits to an integer or
    * decimal `x` with a literal (`cast(x as decimal(38,12)) > 81029137.652468`) compares x with the
    * literal rounded to x's scale: down for `>` and `<=`, up for `>=` and `<`, since x's values lie
    * on that grid. Only casts that the binder adds are unwrapped, also to fewer integer digits:
    * they keep every value, while an explicit cast fails past the target's precision. TPC-H q11's
    * HAVING filter cast each of its plan-time groups through BigDecimal on the calling thread
    * ([[BoundExprSimplifier.unwrapCompare]])
    */
  case RoundUnwrappedLiterals extends Optimization("round_unwrapped_literals")

  /**
    * A comparison of a date cast to a timestamp with a timestamp literal (`l_shipdate <= date
    * '1998-12-01' - interval '90' day`, a timestamp as in DuckDB) compares the date with a date
    * literal: the same day at midnight, or the day rounded towards the side that keeps the result
    * ([[BoundExprSimplifier.unwrapDateCompare]]). An IN list of timestamps compares the date with
    * their days, dropping values off midnight ([[BoundExprSimplifier.unwrapDateInList]])
    */
  case UnwrapDateCasts extends Optimization("unwrap_date_casts")

  /**
    * `connected_components` runs a union-find over the dictionary-encoded nodes, linking the larger
    * root under the smaller one: one pass over the edges. Off, the same operator propagates the
    * smallest label along the edges until no label changes, which takes O(diameter) passes
    * ([[wvlet.lang.engine.exec.ConnectedComponentsOp]])
    */
  case UnionFindComponents extends Optimization("union_find_components")

  /**
    * `connected_components` encodes its nodes as dense ids in key order with tasks over hash
    * partitions of the keys: each partition builds its own dictionary and sorts its keys, and a
    * merge of the sorted partitions, cut into ranges, ranks them. Off, one dictionary and one sort
    * of every key run on the calling thread ([[wvlet.lang.engine.exec.ParallelComponentIds]])
    */
  case ParallelConnectedComponents extends Optimization("parallel_connected_components")

  /**
    * `reachable` walks only from the start nodes a `where` on its `origin` column keeps, instead of
    * from every node with the filter applied to the walks ([[wvlet.lang.engine.exec.ReachableOp]])
    */
  case ReachableSeeds extends Optimization("reachable_seeds")

  /**
    * `reachable` computes its node ids and runs the searches from its start nodes as parallel tasks
    * ([[wvlet.lang.engine.exec.ReachableOp]])
    */
  case ParallelReachable extends Optimization("parallel_reachable")

  /**
    * `search` tokenizes and matches rows in the tasks of the scan below it. Off, one thread does
    * ([[wvlet.lang.engine.exec.SearchMatchOp]])
    */
  case ParallelSearch extends Optimization("parallel_search")

  /**
    * A sort by the score of `search` with a limit gets only the rows that can be in its result,
    * instead of all matches ([[wvlet.lang.engine.exec.SearchScoreOp]])
    */
  case SearchTopK extends Optimization("search_top_k")

  /**
    * `search` over an L-Store table reads the text index of the files that have one, and other
    * columns only of the row groups with matches. Off, it scans every file
    * ([[wvlet.lang.engine.exec.SearchIndexOp]])
    */
  case SearchTextIndex extends Optimization("search_text_index")

  /**
    * The tasks of the scan below `nearest` compute the distances, and each keeps only its nearest
    * rows. Off, one thread does ([[wvlet.lang.engine.exec.NearestOp]])
    */
  case ParallelNearest extends Optimization("parallel_nearest")

  /**
    * Below a sort with a small limit, rows that can't be among the first ones are dropped as they
    * are read, by the tasks of a scan when there are some, so that the sort doesn't hold its whole
    * input ([[wvlet.lang.engine.exec.TopRowsOp]])
    */
  case TopRowsBeforeSort extends Optimization("top_rows_before_sort")

  /**
    * The inputs of an unnest, an ASOF join, and a user-defined table function run in parallel, and
    * their aggregations can spill. Off, one thread reads them, except below a sample
    */
  case ParallelRowInputs extends Optimization("parallel_row_inputs")

  /**
    * `nearest` over an L-Store table with a vector index of the column and metric searches the
    * index of the files that have one, which may miss some of the nearest rows. Off, or with
    * `exact = true`, it compares all rows ([[wvlet.lang.engine.exec.NearestIndexOp]])
    */
  case NearestVectorIndex extends Optimization("nearest_vector_index")

  // --- Logical passes over the runtime plan (`Optimizer`) --------------------------------------

  /** `(a and b) or (a and c)` => `a and (b or c)` */
  case FactorOr extends Optimization("factor_or")

  /**
    * Push filter conjuncts down the runtime plan: through projections, aggregates (grouping keys
    * only), and sorts, into the preserved side of outer joins and into inner join trees, with
    * equalities to constants inferred transitively there
    */
  case PushDownFilters extends Optimization("push_down_filters")

  /**
    * With `push_down_filters`, carry a conjunct over the join keys of one input of a hash join to
    * the other input, with the keys replaced by their partners: from the preserved input of a LEFT
    * or RIGHT join, from the left input of a semi or anti join, and both ways for an inner join.
    * Conjuncts also move into the inputs of inner joins the binder already ordered
    */
  case JoinKeyFilters extends Optimization("join_key_filters")

  /**
    * With `push_down_filters`, turn a LEFT join into an inner join when a filter over it, or a
    * condition of the inner join tree it is an input of, is never TRUE on a NULL-padded row, so
    * that [[ReorderJoins]] orders its inputs with the other inner joins (TPC-DS q93)
    */
  case OuterToInner extends Optimization("outer_to_inner")

  /** Cost-based order of inner joins; disabled, the inputs are joined in written order */
  case ReorderJoins extends Optimization("reorder_joins")

  /**
    * Move a LEFT join that is an input of an inner join tree above the tree when no condition of
    * the tree reads its right input, so that the inner joins reduce its left input before it probes
    * or builds (TPC-DS q80, q40). Its build side is then chosen over the joined tree's estimated
    * rows. Only with `reorder_joins`, which otherwise keeps the written order
    */
  case CommuteLeftJoins extends Optimization("commute_left_joins")

  /**
    * Also move a LEFT join whose right input is read by conditions over the LEFT join alone, and
    * filter its rows by them above the inner joins, when those joins add no rows: TPC-DS q78's
    * sales without a return (`sr_ticket_number is null`) join date_dim before store_returns, so
    * that a cluster exchanges only one year's sales. Needs `commute_left_joins`
    */
  case CommuteFilteredLeftJoins extends Optimization("commute_filtered_left_joins")

  /**
    * Where only the set of rows matters (the subquery side of a semi or anti join, the input of a
    * DISTINCT or of a group-by without aggregates, and a shared CTE all of whose readers are such),
    * turn an inner join whose needed columns come from one side into a semi join of that side
    */
  case ReduceSemiJoins extends Optimization("reduce_semi_joins")

  /**
    * Replace a semi join of a table with itself on an equal key and a different value (`t1.k = t2.k
    * and t1.x <> t2.x`, both sides whole scans) by a semi join on the key with the keys whose group
    * holds two different values (`group by k having min(x) <> max(x)`), or, where only the distinct
    * keys matter, by those keys alone (TPC-DS q95). Applied by [[ReduceSemiJoins]]' walk, so it
    * needs `reduce_semi_joins` too
    */
  case SelfJoinAggregate extends Optimization("self_join_aggregate")

  /**
    * Filter the input of an aggregation that a join reads by a group key to the keys a small
    * relation on the join's other side holds, with a semi join, so that the groups the join can
    * never match are not computed
    */
  case GroupKeySemiJoins extends Optimization("group_key_semi_joins")

  /**
    * Compute a min, max, or avg per key that a join reads back over the join's own rows, as a
    * window partitioned by the key, when those rows are the aggregation's input joined with other
    * relations on the key alone (TPC-H q17, q2): the input is read once ([[AggregateWindows]])
    */
  case AggregateWindows extends Optimization("aggregate_windows")

  /**
    * A window call whose frames hold one row (`rows between current row and current row`, or a
    * partition key that is unique) becomes a projection
    * ([[wvlet.lang.engine.runtime.CollapseWindowFrames]])
    */
  case CollapseWindowFrames extends Optimization("collapse_window_frames")

  /**
    * With `push_down_filters`, a filter whose value the PARTITION BY keys determine, through
    * expressions or declared unique keys, moves below the window, and a comparison of a date adds
    * the bound of the whole `year(d)` or `date_trunc(unit, d)` partitions it reaches below the
    * window ([[wvlet.lang.engine.runtime.WindowPartitions]])
    */
  case WindowPartitionFilters extends Optimization("window_partition_filters")

  /**
    * A semi or anti join on the PARTITION BY keys of a window removes whole partitions, so it runs
    * below the window ([[wvlet.lang.engine.runtime.WindowSemiJoins]])
    */
  case WindowSemiJoins extends Optimization("window_semi_joins")

  /**
    * A window partitions and sorts only by the keys that the others, constants, and declared unique
    * keys don't determine ([[wvlet.lang.engine.runtime.ReduceWindowKeys]])
    */
  case ReduceWindowKeys extends Optimization("reduce_window_keys")

  /** Read and pass only the columns the operators above use */
  case PruneColumns extends Optimization("prune_columns")

  /**
    * With `push_down_filters`, an `or` condition of an inner join tree that reads several inputs
    * also filters each input by the `or`, over its branches, of the conjuncts that read only that
    * input, when every branch has one (TPC-H q19's part filter, q7's nation names). The `or` stays,
    * so the rows are the same ([[PushDownFilters]])
    */
  case OrImpliedFilters extends Optimization("or_implied_filters")

  /**
    * With `group_key_semi_joins`, an aggregation on the left (probe) input of an inner join is
    * reduced too, as the join's inputs swap with the same build side (TPC-H q20 once its lineitem
    * aggregation is estimated larger than the partsupp side)
    */
  case LeftGroupKeySemiJoins extends Optimization("left_group_key_semi_joins")

  /**
    * Aggregate the side of an inner join that an aggregation's calls read by its join keys and the
    * group keys it holds before the join, when that is estimated to reduce it at least 4 times and
    * the other side keeps most of its rows: the join then probes, and gathers the other side's
    * group keys for, one row per partial group (TPC-DS q04, q11, q74 sum the sales per customer key
    * and year before joining the seven customer strings they group by)
    */
  case EagerAggregation extends Optimization("eager_aggregation")

  /**
    * With [[EagerAggregation]], also aggregate one side of the join eagerly when the other calls
    * are mins and maxes of the other side's columns, which the outer aggregation computes over the
    * joined rows as before (duplicates don't change them), and when the other side is a cross join
    * with one row: TPC-DS q23's best customers sum 27M store sales per customer key before joining
    * the customers crossed with the scalar maximum they compare the sums to
    */
  case EagerOtherSideMinMax extends Optimization("eager_other_side_min_max")

  /**
    * An aggregation groups only by the keys that determine its others through declared unique keys
    * and inner join equalities, carrying the rest as `any_value` of each group
    * ([[wvlet.lang.engine.runtime.DependentGroupKeys]]): TPC-H q10 groups by `c_custkey` alone
    * instead of seven customer columns and the nation name
    */
  case DependentGroupKeys extends Optimization("dependent_group_keys")

  /**
    * With [[EagerAggregation]], aggregate an input deeper in the join tree under an aggregation
    * before the joins above it, when the calls read that input only, every join above looks up one
    * row by a declared unique key, and the group keys determine the input's: the outer aggregation
    * becomes a projection ([[wvlet.lang.engine.runtime.EagerAggregation]]). TPC-H q10 sums its
    * order lines per `o_custkey` before looking up customer and nation, so the customer join builds
    * 380K rows instead of 1.15M at SF10
    */
  case EagerAggregationInJoinTrees extends Optimization("eager_aggregation_in_join_trees")

  /**
    * With [[EagerAggregation]], when the join under an aggregation looks up at most one row of its
    * other side by a declared unique key, and the group keys determine the partial groups, the
    * outer aggregation becomes a projection of the partial results: each outer group is one partial
    * group joined to one row. TPC-DS q04, q11 and q74 sum their sales per customer key and year,
    * look up the customer, and no longer group the sums again by `c_customer_id` and year
    */
  case EagerLookupProjection extends Optimization("eager_lookup_projection")

  /**
    * An aggregation grouped by string columns of a dimension that a larger input looks up by its
    * declared unique key groups by a representative key of those strings instead (`min(key) over
    * (partition by strings)` over the dimension's rows), and joins the strings back per group
    * ([[wvlet.lang.engine.runtime.DimensionGroupIds]]): TPC-DS q47 and q89 group store sales by two
    * item and two store strings
    */
  case DimensionGroupIds extends Optimization("dimension_group_ids")

  /**
    * A sort with a limit reads the string columns of a scan that only pass through to its output
    * for its N rows alone: the top-N is computed without them, and a second scan of the table,
    * filtered by the N rows' declared unique key, joins them back
    * ([[wvlet.lang.engine.runtime.LateColumns]]). TPC-H q10 decoded the name, address, phone and
    * comment of 381K customers for its top 20
    */
  case LateColumns extends Optimization("late_columns")

  /**
    * With [[EagerAggregation]], a DISTINCT (an aggregation without calls) over a projection of an
    * inner join is computed over the join with the projection inlined into its keys, so that the
    * join's input is first deduplicated by the columns the keys and join keys read. TPC-DS q38 and
    * q87 deduplicate 5.4M store sales rows by customer key and date (481K at SF10) before joining
    * the customer names, instead of gathering and hashing the names of every sale row
    */
  case EagerDistinct extends Optimization("eager_distinct")

  /**
    * With [[EagerAggregation]], an aggregation of counts over an outer join, grouped by columns of
    * the preserved side, counts the other side's rows per join key before the join
    * ([[wvlet.lang.engine.runtime.OuterCounts]]): TPC-H q13 counts its orders per customer key and
    * joins the counts to the customers
    */
  case OuterCountPushdown extends Optimization("outer_count_pushdown")

  /**
    * Under an aggregation, the build of an inner join that only that join reads is grouped by its
    * keys with the rows of each, and sums and counts multiply by them, instead of joining every
    * duplicate ([[wvlet.lang.engine.runtime.CountJoinDuplicates]]): TPC-DS q23 joins its sales with
    * the items that sold often, one row per item and date, and reads no column of them
    */
  case CountJoinDuplicates extends Optimization("count_join_duplicates")

  /**
    * The join search also joins inputs by the equalities that follow from the written ones: column
    * equalities of inner joins form equivalence classes, and every two columns of a class on
    * different inputs may be a join key ([[wvlet.lang.engine.plan.JoinEdge.eqClass]]). A join keys
    * on one column pair per class, and its rows are estimated once per class. TPC-H q5 writes
    * `c_nationkey = s_nationkey and s_nationkey = n_nationkey`, so customer joined only through
    * supplier and came last, after the engine built all 2.3M orders of the year; with
    * `c_nationkey = n_nationkey`, ASIA's 300K customers filter the orders first, as in DuckDB
    */
  case ImpliedJoinEqualities extends Optimization("implied_join_equalities")

  /**
    * With [[PruneColumns]], an aggregation computes only the aggregates that the operators above
    * use, so an overflow in another one doesn't fail the query
    */
  case PruneAggregates extends Optimization("prune_aggregates")

  /**
    * With [[PruneColumns]], a scan that no operator reads a column of, as under `count(*)`, reads
    * none, so that Parquet row counts come from the footers with no data read. Off, it reads the
    * first column for its row count
    */
  case RowCountScans extends Optimization("row_count_scans")

  /**
    * Answer `min` and `max` of integer and date columns of whole Parquet files from their footers,
    * reading no data, in an aggregation without keys that computes only those over an unfiltered
    * scan. Off, it reads the columns
    */
  case FooterMinMax extends Optimization("footer_min_max")

  // --- Estimates and join order (`Stats`, the join search) -------------------------------------

  /**
    * Estimate a prefix pattern `x like 'p%'` as the range `x >= 'p' and x < next(p)` it is, two
    * range conditions of the default selectivity each, instead of one
    */
  case PrefixLikeSelectivity extends Optimization("prefix_like_selectivity")

  /**
    * With [[EagerAggregationInJoinTrees]], when the cheapest join tree under an aggregation looks
    * up the group keys before the rows are aggregated, and one that costs about the same doesn't,
    * take the latter ([[wvlet.lang.engine.runtime.EagerJoinOrder]]): the two orders of TPC-H q10
    * cost the same, and the rounding of the cost decided whether it built 5.7M customers with their
    * strings or summed the lines per customer key first
    */
  case EagerJoinOrder extends Optimization("eager_join_order")

  /**
    * Estimate `x = c` and `x in (c1, ...)` by the distinct values of x when the compared values are
    * constant expressions (`1999 + 1`), not only literals, so a dimension filtered by such a list
    * reads as small as it is and an aggregated star join over it builds the final join (TPC-DS q68,
    * q46's `d_year in (1999, 1999 + 1, 1999 + 2)`)
    */
  case ConstantListSelectivity extends Optimization("constant_list_selectivity")

  /**
    * Enumerate the join trees of small inner join graphs exactly, including bushy trees, instead of
    * multi-start greedy search
    */
  case ExactJoinOrder extends Optimization("exact_join_order")

  /** Build the hash table on the smaller input of a join */
  case SwapBuildSide extends Optimization("swap_build_side")

  /**
    * Estimate an aggregated input of an inner join graph from the joins and filters below its
    * aggregation, instead of the rows of its probe source, so that a join with an aggregated star
    * join builds on the aggregate (TPC-DS q73, q34, q68, q46)
    */
  case AggregateInputRows extends Optimization("aggregate_input_rows")

  /**
    * With `swap_build_side`, a semi / anti join of an EXISTS / IN subquery builds on the outer
    * input (a RIGHT SEMI / RIGHT ANTI join) whenever the subquery input is estimated larger, not
    * only [[JoinOrderOptimizer.SwapBuildRatio]] times larger: a swapped semi join outputs only the
    * outer columns, so it needs no reordering projection, and its build keys filter the larger
    * probe scan (TPC-H q4, q21 build on orders instead of lineitem)
    */
  case SemiJoinBuildSide extends Optimization("semi_join_build_side")

  /**
    * Estimate a range comparison of an integer or date column with a constant (`<`, `>`, `between`,
    * date ranges) from the column's [min, max] in the Parquet statistics, with the bounds on one
    * column combined into one interval ([[wvlet.lang.engine.runtime.RangeSelectivity]]), instead of
    * the default selectivity per comparison
    */
  case RangeSelectivity extends Optimization("range_selectivity")

  /**
    * Choose the build side of the joins planned outside the join search (EXISTS / IN semi and anti
    * joins, outer joins, and the semi joins of `reduce_semi_joins` and `group_key_semi_joins`) from
    * join-tree estimates ([[wvlet.lang.engine.runtime.Stats.treeRows]]): filters by their
    * selectivity and inner joins as the join search estimates them, instead of the probe source's
    * rows. The semi joins of `reduce_semi_joins` and `group_key_semi_joins` then build on the
    * smaller side by any margin, as `semi_join_build_side` does for subqueries (TPC-DS q16 builds
    * its EXISTS join on the filtered outer orders instead of catalog_sales)
    */
  case JoinTreeBuildEstimates extends Optimization("join_tree_build_estimates")

  /**
    * Estimate string `=`, IN, LIKE and IS NULL conditions (and AND / OR / NOT of them) over one
    * column of a Parquet file from the values of a few sampled row groups
    * ([[wvlet.lang.engine.catalog.ValueCounts]]), cached per file version, for the scan row-filter
    * gate (`selective_scan_row_filters`) and the join search, instead of 1 / ndv or the default 0.3
    * (TPC-H q3's `c_mktsegment = 'BUILDING'` keeps 20%)
    */
  case StringValueSelectivity extends Optimization("string_value_selectivity")

  /**
    * Group counts of rows that come in clusters sharing their keys, such as the lines of an order
    * sharing its customer and date, are estimated over the clusters instead of the rows
    * ([[wvlet.lang.engine.runtime.ClusteredGroups]]), with cluster sizes from the mean run length
    * of the key columns in sampled Parquet row groups. They feed the join-tree aggregation
    * estimates and the eager-aggregation guard: TPC-DS q74's web (customer, year) groups were
    * estimated at 1M where there are 213K, so its partial aggregation below the customer join was
    * skipped
    */
  case ClusteredGroupEstimates extends Optimization("clustered_group_estimates")

  /**
    * The join search estimates an equi-join on several columns from the unique keys its tables
    * declare ([[wvlet.lang.engine.catalog.TableSource.uniqueKeys]]): keys covering a declared key
    * of one side join as a foreign key to that primary key, and keys that are no declared key of
    * either side as independent columns, without the cap that treats them as one correlated key.
    * TPC-DS q25's catalog_sales ⋈ store_returns on (item, customer) was estimated at 35K rows for
    * 13 real ones
    */
  case KeyJoinEstimates extends Optimization("key_join_estimates")

  /**
    * The exact join search charges each join whose probe side is one input for the probe rows the
    * runtime join filters of its build are expected to keep (the smallest ratio of build to probe
    * distinct keys), so that it prefers orders that shrink a large fact probe early: TPC-DS q25
    * joins catalog_sales with its date filter before store_returns, so the scan skips row groups
    */
  case ProbeScanCost extends Optimization("probe_scan_cost")

  /**
    * With [[ProbeScanCost]], a probe side that is itself a join is charged too, for its output rows
    * that the build's runtime join filters are expected to keep (its distinct keys capped by the
    * rows of the joins holding them). Otherwise only single-input probes pay, so the search builds
    * on a large single input to make it no probe: TPC-H q10 built on customer, all seven of its
    * grouped columns, rather than probing it with the filtered order lines
    */
  case JoinProbeScanCost extends Optimization("join_probe_scan_cost")

  /**
    * The exact join search credits a probe scan with the parts it skips by a build's join keys,
    * when every part of the scan (a Hive partition, or a row group) holds one value of its key
    * column, as the partitions of a date-partitioned table do: the scan reads only the parts
    * holding build keys (`key_set_row_groups`), the build keys' share of the column's values. A
    * runtime join filter on another key reads every part and drops rows after decoding them, so
    * without the credit TPC-DS q25 over store_sales in date partitions built store_sales ⋈
    * (catalog_sales ⋈ store_returns) and probed it with d1's 30 dates, reading all 1823 partitions
    * instead of 30. Needs `key_set_row_groups`
    */
  case PartitionProbeScanCost extends Optimization("partition_probe_scan_cost")

  /**
    * An outer join builds on its other input once its build input is estimated
    * [[JoinOrderOptimizer.SwapOuterBuildRatio]] times larger instead of
    * [[JoinOrderOptimizer.SwapBuildRatio]], as `parallel_outer_tail` (which it needs) emits a RIGHT
    * join's unmatched build rows in parallel. The build's keys then filter the larger input's scan
    * (TPC-DS q75 builds on the filtered sales rows and probes the returns)
    */
  case SmallerOuterBuilds extends Optimization("smaller_outer_builds")

  /**
    * An `or` of comparisons of one expression with literals (`d_year = 2002 or d_year = 2001`)
    * keeps n / ndv of the rows, as `x in (n literals)` does, instead of the default selectivity.
    * TPC-DS q75's CTE readers push such an `or` into its body
    */
  case OrEqualsSelectivity extends Optimization("or_equals_selectivity")

  /**
    * The estimated groups of an aggregation read its keys' distinct values through the grouping
    * keys of an aggregation below it (`Stats.treeRows`), instead of taking the inner aggregation's
    * rows: TPC-DS q65's average revenue by store, over sums by store and item, is about 100 rows,
    * not the 5.8M of the sums, so the join builds on it
    */
  case NestedGroupEstimates extends Optimization("nested_group_estimates")

  /**
    * An input of an inner join graph that filters a row_number() or rank() by a constant (`rnk <
    * 11`) is estimated as at most that many rows per partition of the window, instead of the rows
    * below the window, so that TPC-DS q44's two top-10 rankings are built on and the item scans
    * probe them
    */
  case RankFilterRows extends Optimization("rank_filter_rows")

  /**
    * A string join key with no distinct count (files over `ParquetSource.DistinctScanLimit` rows)
    * takes the distinct values of the column's value sample when the sample has seen almost every
    * value (`ValueCounts.sampledDistinct`), instead of the unknown-keys rule that treats the
    * smaller side as unique: TPC-DS q85 at SF100 joined customer_demographics to itself on
    * (cd_marital_status, cd_education_status) first, estimated 1.9M rows for ~9B
    */
  case SampledStringDistinct extends Optimization("sampled_string_distinct")

  // --- Shared CTEs and results, and replanning -------------------------------------------------

  /** Compute a CTE referenced more than once only once */
  case ShareCTEs extends Optimization("share_ctes")

  /**
    * Filter a shared CTE's body by what its readers' filters agree on, when every reader reports
    * one (with `push_down_filters`)
    */
  case PushDownCTEFilters extends Optimization("push_down_cte_filters")

  /**
    * Move the readers' filters pushed into a shared CTE body below the body's own filters when they
    * can't throw, so they reach the joins and scans under them (TPC-DS q64: `syear in (1999, 2000)`
    * below the `cd_marital_status <>` filter, down to `date_dim`)
    */
  case CTEFiltersThroughFilters extends Optimization("cte_filters_through_filters")

  /**
    * Compute the shared CTEs that joins of the query read once they are planned, and order those
    * joins again with the exact row counts
    */
  case ReplanMaterializedCTEs extends Optimization("replan_materialized_ctes")

  /**
    * With `replan_materialized_ctes`, also order again the joins the binder ordered while binding
    * (aggregation, pivot, and subquery inputs) when they read a computed shared CTE
    */
  case ReplanBoundCTEJoins extends Optimization("replan_bound_cte_joins")

  /**
    * With `replan_materialized_ctes`, also compute the shared CTEs read below semi and anti joins,
    * and choose those joins' build sides again with the exact row counts
    */
  case ReplanSemiJoinBuilds extends Optimization("replan_semi_join_builds")

  /**
    * With `replan_materialized_ctes`, also compute the shared CTEs that joins in another shared
    * CTE's body read, and order that body's joins again with the exact row counts
    */
  case ReplanCTEBodies extends Optimization("replan_cte_bodies")

  /**
    * With `replan_materialized_ctes`, also compute the shared CTEs that joins in a shared input of
    * grouping sets or unpivot read, and order that input's joins again with the exact row counts
    */
  case ReplanSharedInputs extends Optimization("replan_shared_inputs")

  /**
    * With `replan_materialized_ctes`, estimate the reads of a computed shared CTE from its result:
    * the distinct values of its columns, and the rows passing a reader's own filter conditions
    */
  case CTEReaderStats extends Optimization("cte_reader_stats")

  /**
    * With `parallelize`, compute the shared CTE results a plan reads at the same time, each drained
    * on a coordinator thread outside the task pool, instead of one by one on the calling thread
    */
  case ConcurrentSharedCTEs extends Optimization("concurrent_shared_ctes")

  /**
    * Run [[EagerAggregation]] over the body of a shared input the planner builds while binding (the
    * finest aggregation of chained grouping sets ([[ChainGroupingSets]]), and the inputs of other
    * grouping sets and unpivots), which the runtime passes don't visit: TPC-DS q22's ROLLUP of 26M
    * inventory rows by four item strings sums them per item key before joining the 102K items
    */
  case EagerGroupingSets extends Optimization("eager_grouping_sets")

  /**
    * Count the distinct values of an integer column of a shared CTE result computed for planning
    * ([[CTEReaderStats]]) in a set of longs sized for its rows instead of a growing group table:
    * the same counts, so the same plans, for less planning time (TPC-DS q01 counts 540K customer
    * keys when it orders its joins again at SF10)
    */
  case PrimitiveResultDistinct extends Optimization("primitive_result_distinct")

  /**
    * Readers of a shared CTE joined on a string column that copies a declared unique key join on a
    * long declared key of the same table instead, which the body carries as one more column
    * ([[wvlet.lang.engine.runtime.CTEJoinKeys]]). TPC-DS q04, q11 and q74 join their `year_total`
    * readers on `c_customer_sk` instead of `c_customer_id`
    */
  case CTEDeterminingJoinKeys extends Optimization("cte_determining_join_keys")

  /**
    * The statistics of a shared CTE result computed for planning ([[CTEReaderStats]]) are computed
    * by the engine's tasks instead of on the planning thread, and a string column's distinct values
    * are counted by their hash codes and lengths in a set of longs instead of a string group table
    * ([[wvlet.lang.engine.runtime.ParallelResultStats]]). TPC-DS q11 counts its 1M-row `year_total`
    * result's customer ids and its readers' filtered rows at SF10
    */
  case ParallelResultStats extends Optimization("parallel_result_stats")

  // --- Physical: scans and filters -------------------------------------------------------------

  /** Skip Parquet row groups by the filters directly over a scan */
  case PushScanFilters extends Optimization("push_scan_filters")

  /**
    * An L-Store table's scan reads only the data files whose column statistics in the catalog can
    * match its row-group filter, without opening the other files' footers, and planning takes the
    * table's row counts and value ranges from the catalog. A copy-on-write `delete` or keyed
    * `append to` lists only such files, and conflicts only with a concurrent append whose files can
    * hold a row it changes. Off, every visible file is read and planned from its footer
    */
  case LogCatalogPruning extends Optimization("log_catalog_pruning")

  /**
    * After a write to an L-Store table, once the inline `AddFiles` rows applied since the last root
    * take more than `LogWarehouse.compactionBytes` of the log, or more than
    * `LogWarehouse.compactionBatches` log batches follow it, the catalog writes a root that moves
    * their column statistics into root partition sets (`root/<seq>`). Not a commit, and no query
    * result changes; pruning then reads the statistics by row group. Off, writes never compact
    * (roots others wrote are still used)
    */
  case LogCatalogCompaction extends Optimization("log_catalog_compaction")

  /**
    * After a write to an L-Store table, once writes retired more than `LogWarehouse.expiryBytes` of
    * data files since the last expiry, the catalog expires the versions its retention policy no
    * longer keeps and deletes the files no retained version reads. Not a commit, and no read at a
    * retained version changes. Off, files are deleted only by `call expire()`
    */
  case LogCatalogExpiry extends Optimization("log_catalog_expiry")

  /**
    * After a write to an L-Store table that leaves it with more than
    * `RewriteOptions.DefaultTriggerFiles` small inline data files, the table's small files are
    * merged into sorted ones by a `RewriteFiles` commit, which changes no read. Off, files are
    * merged only by `call rewrite_files()`
    */
  case LogFileRewrite extends Optimization("log_file_rewrite")

  /**
    * After a write to an L-Store table whose Iceberg export follows the latest version (`call
    * export_iceberg('t')` without a version), the export is rewritten at the new version, so other
    * engines read the table as of its last write. Off, exports change only by `call
    * export_iceberg()`
    */
  case LogIcebergExportRefresh extends Optimization("log_iceberg_export_refresh")

  /**
    * A write to an L-Store table with a text index builds the index for the files it adds. Off,
    * only `call build_text_index(...)` builds it, and searches scan the other files
    */
  case LogTextIndexBuild extends Optimization("log_text_index_build")

  /**
    * A write to an L-Store table with a vector index builds the index for the files it adds. Off,
    * only `call build_vector_index(...)` builds it, and searches scan the other files
    */
  case LogVectorIndexBuild extends Optimization("log_vector_index_build")

  /**
    * A write to an L-Store table on an object store keeps the Parquet footers of its data files in
    * one index file per transaction. Off, it writes none
    */
  case LogFooterIndex extends Optimization("log_footer_index")

  /**
    * Open the data files of L-Store tables on object stores with the size in their catalog entry
    * and the footer in a footer index, and read files under 1 MiB whole, instead of sending a HEAD
    * and footer reads per file. What is known is shared by the process, so the
    * `wvlet.engine.optimizer.disabled` system property (or environment variable) of the process
    * turns this off, not a query's options
    */
  case LogFooterIndexReads extends Optimization("log_footer_index_reads")

  /**
    * `alter table` adds, drops, renames, or widens an L-Store table's columns by committing only
    * the new schema: data files keep the columns they were written with and are read by column id
    * (Parquet `field_id`). Off, every column change rewrites all the table's files
    */
  case LogMetadataSchemaChanges extends Optimization("log_metadata_schema_changes")

  /**
    * A scan of an L-Store table with delete files applies to each data file only the delete files
    * whose key column statistics overlap the file's (`DeleteFiles.lean`, `prune_sound`). Off, every
    * delete file dated after a data file's rows applies to it, which returns the same rows
    */
  case LStoreDeletePruning extends Optimization("lstore_delete_pruning")

  /**
    * The data files that a write to an L-Store or Iceberg table makes hold a row group per
    * `DataFileWriter.RowGroupRows` rows (more on an object store), so that a scan of a few files
    * still reads them on every core. Off, a row group ends only at 128 MB
    */
  case WarehouseRowGroupRows extends Optimization("warehouse_row_group_rows")

  /**
    * A scan of an L-Store table with delete files is planned as one without: it skips data files by
    * their catalog statistics and row groups by its filter, reads row groups in parallel, and
    * filters rows as it decodes them, then hides the rows the delete files delete
    * (`DeleteFiles.lean`, `visible_file_pruned`, `filter_first`). Row counts from statistics are
    * upper bounds, for estimates only. Off, it reads every data file whole, one part per file, and
    * plans without statistics
    */
  case LStoreDeleteFileScans extends Optimization("lstore_delete_file_scans")

  /**
    * Scans of L-Store data files that share several delete files look each row up once in the
    * merged keys of the delete files, after enough lookups to make up for merging them. Off, they
    * look each row up in every delete file's keys
    */
  case LStoreMergedDeleteKeys extends Optimization("lstore_merged_delete_keys")

  /**
    * A scan of an L-Store table with delete files remembers which rows of each row group they hide,
    * so that later scans of the same files read no key columns that the query doesn't ask for
    * (`DeleteFiles.lean`, `remembered_rows`). Off, each scan looks its rows up by key
    */
  case LStoreHiddenRows extends Optimization("lstore_hidden_rows")

  /**
    * An open L-Store catalog moves on to the latest root another process wrote, so that a process
    * that only reads keeps bounded history in memory. Off, it keeps the root it opened from until
    * it compacts the catalog itself. Reads give the same rows either way
    */
  case LStoreFollowRoots extends Optimization("lstore_follow_roots")

  /**
    * Opening an L-Store catalog leaves the workspace chunks of its root unread, and reads each one
    * when a read or write first touches its paths. Off, opening reads every chunk, which gives the
    * same reads
    */
  case LStoreLazyWorkspaceChunks extends Optimization("lstore_lazy_workspace_chunks")

  /**
    * The conjuncts of a filter directly over a single-file Parquet scan that uni's row filter
    * evaluates exactly move into the scan ([[wvlet.lang.engine.catalog.ScanSpec.rowFilter]]), most
    * selective first: uni decodes their columns first and the other columns only for the matching
    * rows (DuckDB's filter-first Parquet decode). The others stay in the engine's filter
    */
  case ScanRowFilters extends Optimization("scan_row_filters")

  /**
    * With `scan_row_filters`, a scan's exact conjuncts move into its row filter only when they are
    * estimated to keep at most [[ScanFilters.MaxRowFilterSelectivity]] of its rows. uni evaluates
    * the row filter row by row and gathers the other columns for the rows it keeps, which costs
    * more than decoding them all when few rows drop (TPC-H q1's `l_shipdate <= ...` keeps 96%,
    * TPC-DS q09's `ss_quantity between` ranges 20% each)
    */
  case SelectiveScanRowFilters extends Optimization("selective_scan_row_filters")

  /**
    * With `scan_row_filters`, the exact conjuncts of a scan that reads a list column move into its
    * row filter when they are estimated to keep at most [[ScanFilters.MaxListRowFilterSelectivity]]
    * of its rows, and `<`, `<=`, and `=` on its floating-point columns count as exact. uni passes
    * over the pages of a list column without a row to keep
    */
  case ListScanRowFilters extends Optimization("list_scan_row_filters")

  /**
    * With `scan_join_row_filters`, the per-row join filters in a probe scan's row filter are
    * ordered by expected pass rates that count the probe column's distinct values rather than the
    * width of its [min, max] range, which overstates a sparse column's values: TPC-H's order keys
    * use a quarter of their range, so q7's `l_orderkey` Bloom filter looked four times as selective
    * as it is and ran ahead of the cheaper and equally selective `l_suppkey` bitmap, testing every
    * lineitem row. Which filters go into the row filter is decided as before
    */
  case SparseKeyPassRates extends Optimization("sparse_key_pass_rates")

  /**
    * Per-row runtime join filters over a bitmap or a few build keys (a Bloom filter over at most
    * `RowKeyFilter.MaxSortedKeys` rows) also skip a Parquet probe scan's row groups whose [min,
    * max] holds no build key, not only those outside the keys' range. TPC-DS q17 and q25 probe
    * store_sales, clustered by ticket number, with the ~15 tickets of a catalog_sales ⋈
    * store_returns build: the range spans most of the file, but the keys hit a few row groups.
    * Needs `row_join_filters`
    */
  case KeySetRowGroups extends Optimization("key_set_row_groups")

  /**
    * A pipeline scan of a Parquet file with a single row group to read (no parts to run in
    * parallel) decodes its columns as tasks of the engine's runner, the calling thread taking one.
    * TPC-H supplier holds 100K rows in one row group at SF10: q2's supplier join build decoded its
    * four string columns on one thread for ~20 ms while every other thread waited
    */
  case ParallelColumnDecode extends Optimization("parallel_column_decode")

  /**
    * A filter over AND / OR evaluates each conjunct only on the rows the earlier ones kept (each
    * disjunct only on the rows not yet accepted), and stops when no row remains (DuckDB's
    * `ExpressionExecutor::Select`)
    */
  case ShortCircuitFilters extends Optimization("short_circuit_filters")

  /**
    * With `short_circuit_filters`, the conjuncts and disjuncts of a filter run cheapest first by a
    * static cost (primitive comparisons before string, IN, LIKE, and function calls); parts that
    * can throw stay in place
    */
  case ReorderConjuncts extends Optimization("reorder_conjuncts")

  /**
    * Parquet scans read the rows of a string column decoded from a dictionary page as their
    * dictionary entries only, without copying each row's bytes (uni's
    * `ParquetReadOptions.dictionaryCodesOnly`): every row's String is the entry's one String
    * anyway, so the per-row copy only fed a buffer nothing reads (TPC-H q1's `l_returnflag` /
    * `l_linestatus`, DuckDB's dictionary vectors). Columns a scan row filter reads are read as
    * before
    */
  case DictionaryEntryScans extends Optimization("dictionary_entry_scans")

  /**
    * Parquet string vectors decoded from a dictionary hold only their rows' codes and their batch's
    * entry strings, building the per-row String array on first use ([[StrVec.ofEntries]]). Grouping
    * by the codes (`dictionary_group_keys`) and per-entry filters never build it, so a scan skips
    * one String store per row (TPC-H q1's `l_returnflag` / `l_linestatus`, DuckDB's dictionary
    * vectors). Needs `dictionary_group_keys`, whose scans keep the codes
    */
  case LazyDictionaryStrings extends Optimization("lazy_dictionary_strings")

  /**
    * Parquet string columns without a dictionary (PLAIN pages) are held as their UTF-8 bytes and
    * offsets ([[StrVec.ofBytes]]), sharing uni's arrays, instead of one String per row. LIKE reads
    * the bytes, so a column used only by a filter never builds Strings (TPC-H q13's `o_comment`);
    * other readers build them once per source vector, and gathers share the bytes through a row
    * index
    */
  case PlainStringBytes extends Optimization("plain_string_bytes")

  /**
    * Parquet lists of FLOAT or DOUBLE without NULL elements are held as ranges of their row group's
    * primitive array ([[FlatDoubles]]) instead of a boxed Double per element, which the vector
    * distance functions read in place ([[wvlet.lang.engine.expr.VectorDistance]])
    */
  case FlatFloatLists extends Optimization("flat_float_lists")

  /**
    * Filter conditions over one string column, made of comparisons, IN lists, LIKE, and IS NULL,
    * run once per distinct dictionary entry of a batch whose column carries the codes that
    * `dictionary_group_keys` scans keep, and each row takes its entry's result (TPC-H q16's
    * `p_type not like`, DuckDB's dictionary vectors). Without codes, or with more entries than half
    * the rows, they run per row ([[wvlet.lang.engine.expr.PerDictEntry]])
    */
  case DictionaryFilters extends Optimization("dictionary_filters")

  /**
    * In filters that short-circuit AND / OR (`short_circuit_filters`), a `dictionary_filters` part
    * runs once per dictionary entry of the rows still selected and returns their positions, so an
    * AND of such parts looks at fewer rows part by part instead of building a mask over the whole
    * batch for each (TPC-DS q41's OR of ANDs over item's strings, DuckDB's selection vectors)
    */
  case DictionarySelection extends Optimization("dictionary_selection")

  /**
    * With `push_scan_filters`, comparisons of decimal columns with constants, and `<`, `<=` and `=`
    * of floating-point columns, also skip Parquet row groups by their min/max statistics
    * ([[ScanFilters]]). Floating-point `>` and `>=` stay out: writers leave NaN out of the
    * statistics while the engine orders NaN above every number
    */
  case DecimalFloatScanFilters extends Optimization("decimal_float_scan_filters")

  /**
    * `substring(s, k, n) IN ('a', ...)` with constant `k >= 1` and `n` looks up each string's
    * region in a hash table of the values, without building the substrings (TPC-H q22's
    * `c_phone.substring(1, 2).in(...)`)
    */
  case SubstringInLists extends Optimization("substring_in_lists")

  /**
    * IS NULL of a column that a join or filter output has not gathered yet reads the column's row
    * positions (-1 for a padded NULL row) and its source's nulls, without gathering the column
    * (TPC-DS q97's null checks over the FULL join output)
    */
  case DeferredNullChecks extends Optimization("deferred_null_checks")

  /**
    * With `scan_row_filters`, an `or` conjunct of a filter over a scan that reads several columns
    * also gives the scan's row filter, for each column that every branch tests, the `or` over the
    * branches of their conjuncts on that column ([[ScanFilters.columnImplied]]), as DuckDB derives
    * them: uni decodes the other columns only for the rows those keep. The `or` stays in the
    * engine's filter, so the rows are the same (TPC-H q19's part filter keeps 0.24% of the rows but
    * reads three columns, so it was estimated to keep 30% and decoded every row). Estimated by
    * `string_value_selectivity` for the row-filter gate, as string estimates of 0.3 let selective
    * guesses through (#2429)
    */
  case ColumnImpliedRowFilters extends Optimization("column_implied_row_filters")

  /**
    * A Parquet row group decoded in parallel (`parallel_column_decode`) builds the Strings of its
    * PLAIN string columns by row ranges, as tasks of their own after the columns are decoded. TPC-H
    * q2's supplier scan built the 100K Strings of `s_comment` on one thread while the others
    * waited. Scans that keep the bytes (`plain_string_bytes`, the default) build no Strings here
    */
  case ParallelStringDecode extends Optimization("parallel_string_decode")

  /**
    * A row-count sample of an unfiltered scan of a Parquet file or generated table draws its
    * positions from the row counts of the scan's parts, and reads only the parts (row groups)
    * holding one of them, instead of the whole table. Returns the same rows either way
    */
  case SampleScanParts extends Optimization("sample_scan_parts")

  /**
    * Scans of keyed (OLTP) tables also get the filter directly over them, on their key and indexed
    * columns ([[wvlet.lang.engine.catalog.TableSource.takesKeyRanges]]), and read only the key
    * range, keys, or index lookup it implies, also when the filter reaches the scan only through
    * the engine's pushdown (a filter above a join, a table scanned twice). Needs
    * `push_scan_filters`
    */
  case KeyRangeScans extends Optimization("key_range_scans")

  /**
    * A wide scan of an OLTP table that its connector mirrors into L-Store reads the mirror's
    * columnar files and the rows changed after them
    * ([[wvlet.lang.engine.catalog.lstore.FreshTable]], `Oltp/FreshRead.lean`), at the statement's
    * version. Scans of few keys, and all reads of a transaction block, stay on the row store. Off,
    * every scan reads the row store
    */
  case OltpMirrorScans extends Optimization("oltp_mirror_scans")

  // --- Physical: joins -------------------------------------------------------------------------

  /**
    * Skip Parquet row groups on the probe side of a hash join by the [min, max] range of its build
    * keys, once the build is done
    */
  case RuntimeJoinFilters extends Optimization("runtime_join_filters")

  /**
    * Also drop probe rows whose key is not a build key, per row in the probe scan: a bitmap over
    * dense integer keys or a Bloom filter ([[wvlet.lang.engine.exec.RowKeyFilter]]), paused when it
    * keeps most rows. Needs `runtime_join_filters`
    */
  case RowJoinFilters extends Optimization("row_join_filters")

  /**
    * Runtime join filters also reach the scans of the preserved build input of a LEFT, RIGHT, semi,
    * or anti join below the probe side, not only its probe input: dropping a build row there only
    * drops output rows whose key has no match above. Such a filter is set before the scan reads
    * when the join above builds first (an outer join in a UNION ALL input, TPC-DS q05's
    * `web_returns`); a scan that starts earlier reads without it. Needs `runtime_join_filters`. Not
    * used in the tasks of a cluster, which must all see the same row groups
    */
  case BuildSideJoinFilters extends Optimization("build_side_join_filters")

  /**
    * Runtime join filters also reach probe scans of sources that read fewer rows by the build keys
    * ([[wvlet.lang.engine.catalog.TableSource.takesKeyFilters]]): the remote parts of a federated
    * statement add `in (<keys>)` or a key range to their SQL. Only when the build is estimated at
    * most [[wvlet.lang.engine.catalog.KeyFilter.MaxKeys]] rows and the probe at least
    * [[wvlet.lang.engine.runtime.Lowering.RemoteKeyFilterRatio]] times as many, since the probe's
    * query then waits for the build. Needs `runtime_join_filters`
    */
  case RemoteKeyFilters extends Optimization("remote_key_filters")

  /**
    * Like `remote_key_filters`, for string join keys: a small build's distinct keys (at most
    * [[wvlet.lang.engine.catalog.KeyFilter.MaxKeys]] within
    * [[wvlet.lang.engine.catalog.KeyFilter.MaxStringBytes]]) reach remote probe scans of string
    * columns ([[wvlet.lang.engine.catalog.TableSource.takesStringKeys]]), which list them in `in
    * ('...')`. Needs `runtime_join_filters`
    */
  case RemoteStringKeyFilters extends Optimization("remote_string_key_filters")

  /**
    * Runtime join filters also reach probe scans of keyed (OLTP) tables
    * ([[wvlet.lang.engine.catalog.TableSource.takesKeyRanges]]) over their key and indexed columns,
    * which then read only the keys, key ranges, or index entries of the build's distinct keys. Not
    * bound to estimates, unlike `remote_key_filters`: the scan reads in this process, after the
    * build either way, and picks how to read from the number of keys. An `int` column joined with a
    * `bigint` one takes the keys too. Needs `runtime_join_filters`, and `row_join_filters` for more
    * than the range of integer keys
    */
  case KeyedJoinFilters extends Optimization("keyed_join_filters")

  /**
    * A glob of Parquet files on S3, or an Iceberg table on https or S3, is read by the row groups
    * of its files in parallel, as a local folder or table is, instead of as one stream through
    * uni's dataset reader. Each data file is pinned to one version for the query; a table's files
    * that its manifests skip are never requested. Off, such a dataset is one stream again
    */
  case RemoteFileScans extends Optimization("remote_file_scans")

  /**
    * With `parallelize`, a LIMIT over a scan pipeline, also with an unnest, an ASOF join, or a
    * table function between them, reads the first parts (row groups) that hold as many rows, then
    * twice as many at a time until it has its rows, instead of as many as fit in the window:
    * `limit 10` of a remote file reads one row group
    */
  case LimitFirstParts extends Optimization("limit_first_parts")

  /**
    * Per-row runtime join filters expected to keep few rows of a single-file Parquet probe scan go
    * into its row filter as `In` conjuncts, so that uni decodes the other columns only for the rows
    * they accept, instead of decoding every row and dropping them after. Needs `row_join_filters`
    */
  case ScanJoinRowFilters extends Optimization("scan_join_row_filters")

  /**
    * With `scan_join_row_filters`, the per-row join filters go ahead of a scan's own row filter
    * conjuncts when they are expected to keep fewer rows: uni tests the conjuncts in order, each
    * decoding its column for the rows the ones before it kept. TPC-H q19's `l_partkey` filter keeps
    * far fewer lineitem rows than its `l_shipmode` and `l_shipinstruct` conjuncts
    */
  case JoinRowFiltersFirst extends Optimization("join_row_filters_first")

  /**
    * A LEFT hash join under a filter that tests one of its build key columns for NULL emits only
    * its unmatched probe rows, in probe order, with NULL build columns: a matched row's build key
    * equals a non-NULL probe key, so the filter drops every matched pair. The join skips the match
    * pairs, the matched marks and the reordering of unmatched rows after the matched ones, and the
    * columns gathered above read the probe rows in order. TPC-DS q78 keeps the sales rows without a
    * return this way (`where sr_ticket_number is null`)
    */
  case UnmatchedLeftProbe extends Optimization("unmatched_left_probe")

  /**
    * Anti joins and `unmatched_left_probe` LEFT joins, whose probes mostly find no match, give a
    * large flat hash table (at least `LongJoinTable.MinMissFilterBytes` of entries) a Bloom filter
    * of its keys, about 8 bits per key, that each probe checks before the entries: a rejected key
    * reads a cached word instead of an entry out of cache. TPC-DS q78 probes the store_sales rows
    * of one year against the entries of every store_returns row, and most of them miss
    */
  case ProbeMissFilter extends Optimization("probe_miss_filter")

  /**
    * An aggregation whose output LEFT joins probe, under a filter that drops the rows none of those
    * joins matched, filters its input rows by their builds first: a group whose key no build has is
    * dropped anyway. TPC-DS q78 keeps the (year, item, customer) groups of store_sales that web or
    * catalog sales have (`coalesce(ws_qty, 0) > 0 or coalesce(cs_qty, 0) > 0`), ~6K of its ~5M
    * input rows at SF10, so the aggregation and the joins see ~6K rows. The filter turns itself off
    * once it has seen 64K rows and kept more than half of them
    */
  case LeftMatchPrefilter extends Optimization("left_match_prefilter")

  /**
    * The one-Long entries of a flat join hash table, `(key - min) << rowBits | row`, give the row
    * only the bits the build rows need instead of 32, so keys spanning up to 64 - rowBits bits
    * still take one Long instead of two. TPC-DS q78's LEFT joins on (year, item, customer) pack
    * their keys into about 39 bits, which took 16-byte entries
    */
  case NarrowJoinEntries extends Optimization("narrow_join_entries")

  /**
    * A hash join over a single integer key whose build values span a dense range indexes its build
    * rows by `key - min` instead of hashing (DuckDB's perfect hash join)
    */
  case JoinDirectIndex extends Optimization("join_direct_index")

  /**
    * A large hash join build concatenates its input, finds its non-NULL keys and key ranges, and
    * fills its direct index in parallel tasks instead of on the calling thread, while the probe
    * pipeline waits for it
    */
  case ParallelJoinBuild extends Optimization("parallel_join_build")

  /**
    * With `parallelize`, the hash join builds a pipeline waits for run at the same time, each on a
    * coordinator thread outside the task pool, instead of one after another on the calling thread
    */
  case ConcurrentJoinBuilds extends Optimization("concurrent_join_builds")

  /**
    * Hash-join builds encode their string columns over their distinct values, so the probe outputs
    * carry codes that identify values across batches ([[wvlet.lang.engine.vector.StrVec.dict]]).
    * Aggregations whose string keys all carry such codes group rows by the packed codes (with the
    * other keys) in a table kept across batches, and hash and compare the strings once per group
    * (TPC-DS q47's item and store names)
    */
  case JoinBuildStringCodes extends Optimization("join_build_string_codes")

  /**
    * With `parallelize`, INTERSECT / EXCEPT (without ALL) run as semi / anti hash joins of the left
    * input's distinct rows with the right input on every column, NULLs equal, so that the probe
    * runs as morsels, as DuckDB plans them. Otherwise one set operation buffers the right input and
    * walks the left one on the calling thread
    */
  case SetOpJoins extends Optimization("set_op_joins")

  /**
    * A right / full join's unmatched build rows, emitted after every probe part, are emitted by
    * tasks over disjoint ranges of the build rows, each through its own copy of the operators above
    * the join, instead of in one run on the calling thread. Only when the pipeline has one right /
    * full join and the build has at least [[wvlet.lang.engine.exec.MorselOp.MinTailSplitRows]] rows
    */
  case ParallelOuterTail extends Optimization("parallel_outer_tail")

  /**
    * A NOT EXISTS and an EXISTS over the same table on the same key, decorrelated into an anti and
    * a semi join that both build on the outer rows, probe the table once: one RIGHT SEMI join marks
    * each build row matched by the EXISTS's rows and excluded by the NOT EXISTS's, and emits the
    * matched rows not excluded ([[wvlet.lang.engine.runtime.SemiAntiProbe]]). TPC-H q21 read
    * lineitem three times, once per join and once for its outer rows
    */
  case SemiAntiOneProbe extends Optimization("semi_anti_one_probe")

  /**
    * A semi or anti join that builds on its outer rows and has no further condition marks the build
    * rows of a key once, however many probe rows have it. Walking them for every probe row made
    * `where k in (select k from t)` quadratic when few values repeat on both sides
    */
  case MarkJoinKeysOnce extends Optimization("mark_join_keys_once")

  /**
    * A join build's string columns give up their codes (`join_build_string_codes`) once their first
    * rows look nearly unique, and once one column gives up, the others aren't encoded. TPC-H q2's
    * supplier build hashed 10K rows of each of its four unique string columns on one thread before
    * keeping none of their codes
    */
  case StringCodeProbe extends Optimization("string_code_probe")

  /**
    * A large hash join build (`parallel_join_build`) also takes its key ranges, packs its
    * multi-column keys, hashes and partitions its flat table's rows, and finds the flat table's key
    * range and fills its empty entries in tasks instead of on the calling thread. TPC-DS q97's FULL
    * join over 2.9M (customer, item) keys ran these steps on one thread while the others waited
    */
  case ParallelJoinKeys extends Optimization("parallel_join_keys")

  /**
    * A pipeline whose stream is one in-memory batch (an aggregation's output or a CTE result) runs
    * as tasks over row ranges of the batch when its hash joins probe large builds, instead of on
    * the calling thread. TPC-DS q65 probed the 2.3M-row (store, item) revenue result with its 102
    * per-store averages on one thread, emitting every revenue row, while the workers waited
    */
  case SliceSingleBatchProbes extends Optimization("slice_single_batch_probes")

  /**
    * An equi-join whose inputs both come sorted on their first integer or date key (scans of
    * Parquet data whose writer recorded `sorting_columns`, under filters and projections) runs as a
    * merge join ([[wvlet.lang.engine.exec.MergeJoinOp]]) when its hash build is estimated at least
    * [[wvlet.lang.engine.exec.MergeJoinOp.MinBuildRows]] rows: neither input is hashed or held, so
    * a build too large to hash streams instead of spilling
    */
  case MergeJoin extends Optimization("merge_join")

  /**
    * A merge join merges on any key pair that both inputs are sorted on, not only the first: TPC-DS
    * joins sales to returns on (item, ticket), stored in ticket order
    */
  case MergeJoinAnyKey extends Optimization("merge_join_any_key")

  /**
    * A merge join over scans runs as tasks over ranges of its first key, cut at the row groups' key
    * ranges ([[wvlet.lang.engine.exec.ParallelMergeJoinOp]]): each task reads both inputs' row
    * groups that overlap its range and merges the rows in it, instead of one merge reading every
    * row on the calling thread
    */
  case ParallelMergeJoin extends Optimization("parallel_merge_join")

  /**
    * A [[ParallelMergeJoin]] range's task buffers at most its share of a quarter of the spill
    * threshold of output, counted in the query's memory, and stops while the query is past the
    * threshold, instead of holding its whole output, uncounted, until the caller reads it
    */
  case BoundedMergeJoinOutput extends Optimization("bounded_merge_join_output")

  /**
    * With `ClusterOptions.mergeJoins`, a partitioned distributed join whose inputs are sorted
    * sources and whose build is estimated at least `OptimizerOptions.mergeJoinMinBuildRows` rows
    * runs as a merge join: each producer stream of the exchanges comes sorted by the key, and each
    * consumer task reads its streams merged in key order
    * ([[wvlet.lang.engine.distributed.ExchangeSource]]), so no task hashes its build
    */
  case DistributedMergeJoin extends Optimization("distributed_merge_join")

  /**
    * A partitioned distributed join whose build is estimated at least `CutOptions.sortMergeRows`
    * rows runs as a merge join over unsorted inputs too: each producer task sorts its rows by the
    * key (spilling sorted runs) before its exchange sink
    */
  case DistributedSortMergeJoin extends Optimization("distributed_sort_merge_join")

  /**
    * A distributed join whose inputs are scans of Iceberg tables bucketed alike on a join key
    * (`bucket[N]` partitions of the key columns with the same N) runs without an exchange: each
    * task reads the files of the same buckets of both tables
    * ([[wvlet.lang.engine.catalog.BucketedSource]])
    */
  case DistributedBucketJoin extends Optimization("distributed_bucket_join")

  /**
    * With `distributed_bucket_join`, a join input is also read by bucket when its key column comes
    * from a bucketed scan through joins whose other input is broadcast or read by bucket alike, so
    * a chain of joins on one bucket key runs without an exchange
    */
  case DistributedBucketJoinChains extends Optimization("distributed_bucket_join_chains")

  /**
    * A distributed join on keys that builds on its left input, whose output is per right row
    * (inner, right, right semi, right anti), broadcasts that input when it is estimated small, as a
    * join per left row broadcasts its right input, so the right input stays in its stage
    */
  case DistributedBroadcastLeft extends Optimization("distributed_broadcast_left")

  // --- Physical: aggregation -------------------------------------------------------------------

  /**
    * Pre-size the group tables and aggregate state of hash aggregations from estimated group
    * counts, so they grow less often
    */
  case PresizeAggregates extends Optimization("presize_aggregates")

  /**
    * With `parallelize`, partitioned aggregations route their input rows to key partitions as
    * tasks, each hashing a run of input batches, instead of on the calling thread
    */
  case ParallelAggPartitioning extends Optimization("parallel_agg_partitioning")

  /**
    * Two-phase aggregation computes identical partial aggregates once: `avg(x)` (a sum and a count)
    * reuses the partials of `sum(x)` and `count(x)` in the same aggregation
    */
  case SharedAggPartials extends Optimization("shared_agg_partials")

  /**
    * The partial aggregates of a two-phase aggregation stop grouping once they keep nearly every
    * row as its own group, and pass the rows to the final aggregate as one-row partial results. The
    * unmatched rows of a right / full join decide apart from the joined ones
    */
  case AdaptivePartialAggs extends Optimization("adaptive_partial_aggs")

  /**
    * Partitioned aggregations by several integer or date keys group each partition by one packed
    * Int64 key, from the key ranges of the partition's rows
    */
  case PackAggKeys extends Optimization("pack_agg_keys")

  /**
    * Streaming aggregations and DISTINCTs by several integer, date, or decimal keys group by one
    * packed Int64 key, from the key ranges seen so far, repacking their groups when a key falls
    * outside them
    */
  case StreamPackAggKeys extends Optimization("stream_pack_agg_keys")

  /**
    * Decimal grouping keys are hashed and compared as their unscaled Long values instead of boxed
    * BigDecimals, and decimals of precision up to 18 can be packed with other keys
    */
  case LongDecimalKeys extends Optimization("long_decimal_keys")

  /**
    * Parquet scans keep the dictionary codes of the strings they decode from a dictionary page
    * ([[wvlet.lang.engine.vector.StrVec.codes]]), and aggregations whose keys all carry codes look
    * up each code combination once per batch instead of hashing and comparing every row's strings
    * (DuckDB's dictionary aggregation)
    */
  case DictionaryGroupKeys extends Optimization("dictionary_group_keys")

  /**
    * Hash aggregations fold their counts and decimal sums in one pass over each batch's rows, so
    * that the per-group updates of different aggregates overlap instead of each aggregate waiting
    * on its previous row's store (TPC-H q1 has nine such partial aggregates over four groups)
    */
  case FusedAccumulators extends Optimization("fused_accumulators")

  /**
    * An aggregate (sum, count, min, max, avg) of a CASE of one WHEN without ELSE aggregates its
    * THEN value with the condition as its FILTER, so the rows the condition drops aren't folded
    * (TPC-DS q02, q59, q43: `sum(case when d_day_name = '...' then sales_price else null end)`)
    */
  case CaseAggFilters extends Optimization("case_agg_filters")

  /**
    * Aggregate FILTER conditions over one string column run once per dictionary entry. When the
    * column holds a hash-join build's codes (`join_build_string_codes`), the results over that
    * build's dictionary are kept across batches, and each row takes its code's result (TPC-DS q59
    * and q43's seven `filter (where d_day_name = '...')` over the date_dim build), instead of
    * comparing each row's string ([[wvlet.lang.engine.expr.PerSharedDictEntry]])
    */
  case DictionaryAggFilters extends Optimization("dictionary_agg_filters")

  /**
    * Several aggregate FILTERs over one string column holding a hash-join build's codes, which no
    * code passes twice (`dictionary_agg_filters`), route each row to the aggregate its code passes
    * in one pass over the codes, instead of each FILTER making its own mask, count and gather
    * (TPC-DS q59, q43 and q02's seven `filter (where d_day_name = '...')`,
    * [[wvlet.lang.engine.exec.RoutedAggFilters]])
    */
  case RoutedAggFilters extends Optimization("routed_agg_filters")

  /**
    * Partial aggregates that stop grouping ([[AdaptivePartialAggs]]) emit each row's partial
    * results from the aggregates' arguments (a sum's value, a count's 0 or 1) instead of folding
    * every passed-through batch into new accumulators with one group per row (TPC-DS q78, q97)
    */
  case OneRowPartials extends Optimization("one_row_partials")

  /**
    * Hash aggregations read the deferred columns of a filter's or join probe's output at their
    * selected positions instead of gathering them first: aggregates over a column (sum, min, max,
    * count of Int64, Double, and Long-backed decimals), `+` / `-` arguments over such columns (one
    * output array), and packed group keys ([[wvlet.lang.engine.exec.SelectedInputs]]). TPC-DS
    * q04/q11 spent about 11% of their CPU gathering sales columns for `sum(a - b)` and its keys
    */
  case AggregateSelectedRows extends Optimization("aggregate_selected_rows")

  /**
    * Hash aggregations over dense selected rows ([[DenseSelectedRows]]) compute fused decimal
    * products into Long arrays reused from batch to batch, and look the group ids of one or two
    * string keys up from their dictionary codes in one pass into a reused id array
    * ([[wvlet.lang.engine.expr.LongScratch]], [[wvlet.lang.engine.exec.DictionaryIdsAt]]). TPC-H q1
    * spent about 2% of its CPU zeroing fresh product arrays and 5% combining the codes of its two
    * keys column by column
    */
  case AggScratchBuffers extends Optimization("agg_scratch_buffers")

  /**
    * Hash aggregations group a single Int64 key, such as the packed key of several integer keys,
    * through a table of 4-byte group-id slots, half a GroupTable slot, comparing keys from the
    * groups' key array ([[wvlet.lang.engine.exec.LongGroupTable]]). The final stages of TPC-DS
    * q97's near-unique (customer, item) groups spent about 5% of their CPU assigning group ids
    */
  case LongGroupTables extends Optimization("long_group_tables")

  /**
    * Hash aggregations over one Int64-backed key group runs of equal keys without hashing them
    * while the keys come in non-decreasing order, falling back to hashing at the first key out of
    * order ([[wvlet.lang.engine.exec.LongGroupTable]]). Partial aggregations over a scan sorted by
    * the key (TPC-H lineitem by `l_orderkey`) and their final partitions, which get the partials in
    * part order, then assign group ids with one comparison per row
    */
  case SortedGroupRuns extends Optimization("sorted_group_runs")

  /**
    * Partitioned aggregations whose input comes in non-decreasing order of an integer grouping key
    * split it at key changes into contiguous runs, aggregated in parallel as the partitions,
    * instead of hashing and scattering every row ([[wvlet.lang.engine.exec.SortedAggSplits]]). The
    * partials of a scan sorted by the key (TPC-H lineitem by `l_orderkey`) come in part order, so
    * only the parts' boundary keys repeat
    */
  case SortedAggSplits extends Optimization("sorted_agg_splits")

  /**
    * UNION (distinct) runs one two-phase distinct over the union of its inputs' pipelines, with a
    * partial distinct per scan part and one final distinct partitioned by key, as DuckDB does,
    * instead of a full distinct of each input before the final one. Nested UNION (distinct) inputs
    * join the outer union, as `distinct(a ∪ distinct(b ∪ c)) = distinct(a ∪ b ∪ c)`. TPC-DS q75's
    * store and web sales rows were reduced to their distinct rows three times
    */
  case UnionDistinctOnce extends Optimization("union_distinct_once")

  /**
    * A global aggregation with DISTINCT aggregates over the same arguments runs as an aggregation
    * grouped by those arguments, in parallel, then one over its distinct rows, instead of on one
    * thread. Each DISTINCT call's FILTER becomes a count of its rows per distinct value, and the
    * other aggregates run in two phases across both. TPC-DS q16, q28, q94, q95
    */
  case ParallelDistinctAggs extends Optimization("parallel_distinct_aggs")

  /**
    * The fused fold of `fused_accumulators` adds one sum at a time over the batch, into four
    * partial sums per group that consecutive rows rotate over, with one overflow check per group
    * when the values' magnitudes bound the batch's sum, instead of updating every accumulator per
    * row with a per-row overflow check (TPC-H q1's five decimal sums over four groups)
    */
  case ColumnMajorFusedSums extends Optimization("column_major_fused_sums")

  /**
    * Partitioned aggregations whose keys pack into one Int64
    * ([[wvlet.lang.engine.exec.AggKeyPacking]]) pack them while routing rows to the key partitions,
    * from the keys' ranges over the whole input, and copy only the packed key and the aggregates'
    * columns into the partitions. Copying every column of the partitions' rows was ~2% of TPC-DS
    * q97's and q78's CPU at SF10, and each partition packed its keys again from its own ranges
    */
  case PackedAggRouting extends Optimization("packed_agg_routing")

  /**
    * MIN, MAX, and any_value over strings held as ASCII bytes and over binary values held as bytes
    * compare each row's bytes with its group's value in place, and build a String or Blob only for
    * the rows that become a group's value ([[wvlet.lang.engine.exec.ByteMinMax]]). A max over a
    * computed `to_utf8` column (s2) spent about two thirds of its CPU building a Blob per row and
    * comparing it; q4h's string min and max, about 9% building and comparing Strings
    */
  case ByteMinMax extends Optimization("byte_min_max")

  /**
    * Partial aggregates that saw no key twice, and expect few enough groups for a scan part to
    * repeat them, see as many rows as groups before they stop grouping (`adaptive_partial_aggs`).
    * Rows sorted by the key repeat none at first, so a short part stopped every part (TPC-DS q22)
    */
  case PatientPartialAggs extends Optimization("patient_partial_aggs")

  // --- Physical: windows -----------------------------------------------------------------------

  /**
    * A filter bounding a row_number() or rank() by a constant (`rk <= 100`) over a window of only
    * such calls keeps the top rows of each partition with a bounded heap instead of sorting the
    * whole partition
    */
  case WindowTopN extends Optimization("window_top_n")

  /**
    * With `window_top_n`, the window keeps the top rows of each partition within every chunk of
    * input batches as it reads them, in parallel tasks, instead of materializing its whole input
    * first; only the chunks' top rows are concatenated and ranked
    */
  case WindowTopNStream extends Optimization("window_top_n_stream")

  /**
    * Running window counts, sums, mins, and maxes (frames from the partition start) over primitive
    * columns are folded in primitive values, instead of through an accumulator and a result vector
    * per row
    */
  case RunningWindowKernels extends Optimization("running_window_kernels")

  /**
    * Window partitions ordered by one integer or date key are sorted as packed (key, position)
    * longs instead of through a row comparator
    */
  case WindowSortKernels extends Optimization("window_sort_kernels")

  /**
    * Window calls with the same PARTITION BY and ORDER BY are partitioned and sorted once, and
    * every call reads the same sorted partitions
    */
  case WindowSharePartitions extends Optimization("window_share_partitions")

  /**
    * `window_top_n` also applies to a bound on a dense_rank(), and to windows with other calls
    * whose values read only the rows up to the current row and its peers (running aggregates, lag,
    * ...), so that the rows a rank bound drops can't change the kept rows' values
    * ([[wvlet.lang.engine.exec.WindowTopN.prefixCall]])
    */
  case WindowTopNPrefix extends Optimization("window_top_n_prefix")

  // --- Physical: expressions and deferred columns ----------------------------------------------

  /**
    * Filters and hash joins defer their output columns (row positions over their input columns)
    * instead of copying every column: each column is gathered once, by the operator that reads it
    */
  case LateGather extends Optimization("late_gather")

  /**
    * A non-trivial subexpression repeated across the expressions of a projection, filter,
    * aggregation, or window is computed once, in a projection below it
    * ([[wvlet.lang.engine.runtime.CommonSubexpressions]]), as DuckDB's and DataFusion's common
    * subexpression elimination do
    */
  case CommonSubexpressions extends Optimization("common_subexpressions")

  /**
    * Row-independent subexpressions are evaluated once when lowering, and integral constants added
    * to or subtracted from decimals become decimals at the result scale
    * ([[wvlet.lang.engine.runtime.FoldConstants]])
    */
  case FoldConstants extends Optimization("fold_constants")

  /**
    * A CASE of one WHEN without ELSE (or ELSE NULL) is its THEN vector with NULL where the
    * condition isn't true, sharing the THEN values, instead of a per-row branch choice that copies
    * them (TPC-DS q02's seven `sum(case when d_day_name = '...' then sales_price end)` inputs)
    */
  case MaskedCaseWhen extends Optimization("masked_case_when")

  /**
    * A CASE of one WHEN whose THEN and ELSE are non-NULL constants picks one of the two per row
    * from the condition, instead of the per-row branch choice (TPC-DS q97's `sum(case when c then 1
    * else 0 end)`)
    */
  case ConstCaseSelect extends Optimization("const_case_select")

  /**
    * Projections and hash aggregations over the deferred columns of a filter that keeps most rows
    * compute over the filter's input rows instead of gathering the kept ones: column references
    * pass through deferred, decimal and double `+` / `-` / `*` compute over every source row when
    * at least half are kept, the fused accumulators read their arguments at the kept positions, and
    * string group keys look up their dictionary codes there
    * ([[wvlet.lang.engine.exec.DenseSelectedRows]]). TPC-H q1 spent about 14% of its CPU gathering
    * the 98% of lineitem rows its date filter keeps
    */
  case DenseSelectedRows extends Optimization("dense_selected_rows")

  /**
    * Decimal `x * (c ± y)` for a constant c computes `c ± y` and the product per row in one loop
    * over unscaled Longs, with an overflow check that divides only for operands outside the Int
    * range, instead of an intermediate array and a Long division per row (TPC-H q1's
    * `l_extendedprice * (1 - l_discount) * (1 + l_tax)`, q3/q5/q10's revenue)
    */
  case FusedDecimalArith extends Optimization("fused_decimal_arith")

  /**
    * A tree of INTEGER, BIGINT, and DOUBLE arithmetic, negation, and casts among them, with at
    * least two operators, evaluates in one pass per batch over chunk-sized registers instead of a
    * vector per operator ([[wvlet.lang.engine.expr.FusedArith]]). A per-row hex-digit query ran
    * ~400 vector operations per row
    */
  case FusedArith extends Optimization("fused_arith")

  /**
    * Common subexpression elimination counts subexpressions by a structural hash computed once per
    * node, bottom-up (`cse_hashed_keys`), instead of hashing each subtree again at every ancestor.
    * TPC-DS q41's filter, an OR of eight ANDs, spent ~20% of its planning hashing them
    */
  case CseHashedKeys extends Optimization("cse_hashed_keys")

  /**
    * Common subexpression elimination matches calls of the same function made apart, such as the
    * calls of an inlined `def` repeated in an expression, by their function reference instead of
    * their closure (`cse_function_ids`). A `sha256` reached through helper `def`s was evaluated
    * once per inlined copy, hundreds of times per row
    */
  case CseFunctionIds extends Optimization("cse_function_ids")

  /**
    * `substring(s, start, len)` with constant `start` and `len >= 0` computes over the whole string
    * vector, cutting strings without surrogate chars by char index instead of counting code points
    * per row, and returning cached strings for one-char results
    * ([[wvlet.lang.engine.expr.SubstringKernel]])
    */
  case VectorSubstring extends Optimization("vector_substring")

  /**
    * A CASE of three or more WHENs that all test one string or integer operand for equality with
    * constants (`case c when '0' then 0 when '1' then 1 ...`) evaluates the operand once and looks
    * each row's branch up in a table, instead of one comparison pass per WHEN over the rows no
    * earlier WHEN took. A 17-branch hex-digit CASE spent about 28% of a per-row benchmark's CPU in
    * those passes
    */
  case CaseLookup extends Optimization("case_lookup")

  /**
    * `to_utf8(s)` and `encode(s)` compute over the whole string vector without boxing each row, and
    * over `i::string` of an INTEGER or BIGINT write the digits as bytes without building the String
    * ([[wvlet.lang.engine.expr.Utf8Kernel]]). The cast and the per-row call cost about 0.8 s more
    * than DuckDB over 40M keys. A `sha256` or `md5` (as bytes) of such a call digests each row in
    * the same pass ([[wvlet.lang.engine.expr.Utf8Digest]]): computed apart, the batch of encoded
    * rows cost about 2 CPU-s more over 4M keys than the per-row call it replaced
    */
  case VectorUtf8 extends Optimization("vector_utf8")

  /**
    * An INTEGER or BIGINT cast to a string writes its digits into one byte array with offsets
    * ([[wvlet.lang.engine.expr.IntegerTextBytes]]) instead of one String per row. Readers of the
    * bytes (`to_utf8`, equality with a constant, and group and join keys with `string_key_bytes`)
    * never build the Strings; other readers build them once per vector
    */
  case IntegerTextBytes extends Optimization("integer_text_bytes")

  /**
    * Aggregations, DISTINCTs, and hash joins hash, compare, and keep string keys held as ASCII
    * bytes (`integer_text_bytes`) as their bytes ([[wvlet.lang.engine.exec.GroupTable.StrStore]]),
    * without building a String per row. Byte keys hash as their Strings do, so tables with and
    * without it agree
    */
  case StringKeyBytes extends Optimization("string_key_bytes")

  /**
    * `length`, `strlen`, the `sha256`, `md5` and `sha1` digests, and IN lists over a string held as
    * ASCII bytes (`integer_text_bytes`) read the bytes
    * ([[wvlet.lang.engine.expr.AsciiByteReaders]]) instead of building a String per row
    */
  case AsciiByteReaders extends Optimization("ascii_byte_readers")

  /**
    * The Parquet and Iceberg writers write string columns held as ASCII bytes
    * (`integer_text_bytes`) as their bytes, without building a String per row
    * ([[wvlet.lang.engine.TableWriter]])
    */
  case StringWriteBytes extends Optimization("string_write_bytes")

  /**
    * A concatenation (`||`, `concat`, Wvlet's `+` and string interpolation) whose string arguments
    * are held as ASCII bytes (`integer_text_bytes`) or are ASCII constants writes its result as
    * ASCII bytes ([[wvlet.lang.engine.expr.AsciiBytesKernel]]) instead of one String per row
    */
  case ConcatBytes extends Optimization("concat_bytes")

  /**
    * A `substring` with constant bounds (`vector_substring`) over a string held as ASCII bytes cuts
    * the bytes into an ASCII bytes vector ([[wvlet.lang.engine.expr.SubstringKernel]])
    */
  case SubstringBytes extends Optimization("substring_bytes")

  /**
    * The range check of arithmetic and casts in TINYINT, SMALLINT, and the unsigned types scans the
    * integers of a batch and keeps their vector ([[wvlet.lang.engine.expr.IntegerRangeKernel]])
    * instead of boxing each row
    */
  case VectorIntegerRange extends Optimization("vector_integer_range")

  /**
    * `lower` and `upper` over a string held as ASCII bytes map the bytes into an ASCII bytes vector
    * ([[wvlet.lang.engine.expr.AsciiBytesKernel]])
    */
  case CaseMapBytes extends Optimization("case_map_bytes")

  /**
    * Scalar expressions of projections, filters, aggregate and window inputs, and join and sort
    * keys with at least two operators the compiler covers (arithmetic and casts among INTEGER,
    * BIGINT, and DOUBLE; comparisons; AND / OR / NOT; IS NULL; COALESCE; CASE; date parts of DATE
    * and TIMESTAMP values; and over strings and binary values as their bytes, casts to and from
    * text, substring, concatenation, equality, IN, digests, `to_utf8`, `from_big_endian_64`,
    * `length`, `lower` / `upper`, trims, `starts_with`, LIKE, and `replace`) evaluate as one
    * program of loops over chunk-sized registers with a NULL mask each
    * ([[wvlet.lang.engine.expr.CompiledExpr]]), instead of a vector per operator. It takes the
    * trees `fused_arith` takes, which then applies only with this off; a CASE it compiles looks its
    * branches up in its own table instead of `case_lookup`'s; and the string kernels of
    * `vector_substring`, `substring_bytes`, `vector_utf8`, `integer_text_bytes`,
    * `ascii_byte_readers`, `concat_bytes`, and `case_map_bytes` apply only outside the trees it
    * compiles
    */
  case CompiledExprs extends Optimization("compiled_exprs")

  // --- Physical: parallel execution ------------------------------------------------------------

  /** Parallel scan pipelines and two-phase / partitioned aggregation */
  case Parallelize extends Optimization("parallelize")

  /**
    * With `parallelize`, read the output of a grouped aggregation as a source split by batch, so
    * that the filters, projections, join probes, and partial aggregations above it run as morsels
    * instead of on the calling thread
    */
  case ParallelAboveBreakers extends Optimization("parallel_above_breakers")

  /**
    * Run the plan subtrees that the engine's [[wvlet.lang.engine.runtime.PlanAccelerator]] (e.g. a
    * GPU) supports on it. Without an accelerator, nothing changes
    */
  case GpuOffload extends Optimization("gpu_offload")

  /**
    * With `parallelize`, a UNION ALL of scan pipelines is one pipeline: the parts of every input,
    * in input order, run through the operators above the union (hash join probes over one shared
    * build, partial aggregates) as morsels. Otherwise those operators run on the calling thread
    * over the union's rows (TPC-DS q02, q05, q76, q77, q80)
    */
  case UnionAllPipelines extends Optimization("union_all_pipelines")

  /**
    * A partition of a partitioned aggregation whose group estimate reached
    * [[wvlet.lang.engine.exec.GroupTable.MaxPresizeGroups]] sizes its group table and aggregate
    * state for its row count (an upper bound on its groups, up to that cap), instead of an even
    * share of the capped estimate. TPC-DS q97's and q78's final partitions hold ~50K groups each at
    * SF10 but were sized for 4096, and their rehashes and state growth were ~30% of the final
    * stage's CPU
    */
  case SizePartitionsByRows extends Optimization("size_partitions_by_rows")

  /**
    * With `parallelize`, read the output of a window in row ranges, so that the filters,
    * projections, join probes, and partial aggregations above it run as morsels, as
    * `parallel_above_breakers` does over grouped aggregations. A window that spilled still streams
    * its output on the calling thread. TPC-DS q51 joins two windows and filters a third
    */
  case ParallelAboveWindows extends Optimization("parallel_above_windows")

  // --- Execution: resource accounting ---------------------------------------------------------

  /**
    * Count the bytes of each query's large in-memory structures (join builds, buffered results)
    * against its [[wvlet.lang.engine.exec.MemoryContext]] and the engine's
    * [[wvlet.lang.engine.exec.MemoryPool]], failing a query past its limit with RESOURCE_EXHAUSTED.
    * Off, nothing is counted and no limit applies
    */
  case MemoryAccounting extends Optimization("memory_accounting")

  /**
    * Each query's pool tasks form a [[wvlet.lang.engine.exec.TaskGroup]], and the engine's thread
    * pool picks tasks across queries by a multilevel feedback queue on their run time
    * ([[wvlet.lang.engine.exec.FairTaskQueue]]) instead of one FIFO queue, so a short query running
    * next to a long one isn't queued behind the long query's morsels. Changes no plan
    */
  case FairTaskScheduling extends Optimization("fair_task_scheduling")

  /**
    * With `fair_task_scheduling`, a query's coordinator tasks run on a second pool that picks them
    * fairly across queries by their own run time, instead of one FIFO queue. With or without it, a
    * query computing its shared CTE results at plan time computes those no coordinator has started
    * on its own thread instead of waiting for a coordinator. Changes no plan
    */
  case FairCoordinators extends Optimization("fair_coordinators")

  /**
    * With `fair_task_scheduling`, a pool thread whose task waits for a remote read (Parquet on S3
    * or https) lets another thread run a queued task meanwhile, so that more requests are in flight
    * than the engine has threads, and a scan of remote row groups submits more of them ahead.
    * Changes no plan, and nothing for local files
    */
  case LendRemoteWaits extends Optimization("lend_remote_waits")

  /**
    * A partitioned aggregation whose input would take the query past its spill threshold
    * (`WvletEngine.withSpillThreshold`, by default half the JVM's max heap) splits the input by key
    * hash into spill files and aggregates them in waves that fit, instead of holding it all
    * ([[wvlet.lang.engine.exec.AggSpill]]). Changes no plan, and nothing when the input fits
    */
  case SpillAggregation extends Optimization("spill_aggregation")

  /**
    * A partitioned aggregation routing its input to partitions in memory reserves the routed copy
    * first; when the copy would take the query past its spill threshold, the input spills instead
    * (inside a spill wave, the copy is reserved outright). Each input batch is dropped once routed.
    * A spilling aggregation also reserves its routing chunks for their copies and encoded blocks,
    * and counts the key Strings of its spilled partitions' groups as their own. Changes no plan,
    * and nothing when the input and its copy fit
    */
  case CountAggRouting extends Optimization("count_agg_routing")

  /**
    * A partitioned aggregation gathers an input batch as it buffers it when the batch's deferred
    * columns take their rows from a source of more than twice as many rows (a selective join's
    * output in a distributed task, whose pipeline runs on one thread), so the buffer holds and
    * counts only the rows. Changes no plan
    */
  case CompactBufferedAggInput extends Optimization("compact_buffered_agg_input")

  /**
    * A hash join build whose input would take the query past its spill threshold splits its rows by
    * key hash into partitions, keeps those that fit, and writes the rest to spill files; probe rows
    * of the written partitions go to files too, and each written partition is joined on its own
    * after the probe input ends (grace hash join, [[wvlet.lang.engine.exec.JoinSpill]]). Changes no
    * plan, and nothing when the build fits
    */
  case SpillJoin extends Optimization("spill_join")

  /**
    * With `memory_accounting`, a shared CTE result (or grouping-set input) drops its batches and
    * returns its reservation once every scan that reads it in the planned query has finished,
    * instead of when the query ends, so a query holds only the results still being read. Counted
    * from the final operator tree; a reader that stops early (a limit) keeps the result. Changes no
    * plan
    */
  case ReleaseCTEResults extends Optimization("release_cte_results")

  /**
    * The default spill threshold (no `WvletEngine.withSpillThreshold`) leaves room for the memory
    * the engine doesn't track, which grows with the worker threads: half the JVM's max heap less 16
    * MB per thread, at least an eighth of the heap ([[wvlet.lang.engine.exec.SpillThreshold]]).
    * Without it, half the max heap. Changes no plan
    */
  case SpillHeadroom extends Optimization("spill_headroom")

  /**
    * A shared CTE result (or grouping-set input) that would take the query past its spill threshold
    * goes to one spill file, which its readers read back block by block, instead of the heap
    * ([[wvlet.lang.engine.exec.SharedRows]]); the file is deleted once its last reader finishes, or
    * with the query. Changes no plan, and nothing when the result fits
    */
  case SpillCTEResults extends Optimization("spill_cte_results")

  /**
    * With `spill_cte_results`, a shared result's spill blocks are encoded by tasks, in order,
    * instead of by the thread that drains it ([[wvlet.lang.engine.exec.SpillBlockWriter]]). Changes
    * no plan
    */
  case ParallelSharedSpill extends Optimization("parallel_shared_spill")

  /**
    * Spill files hold a column's strings as Latin-1 bytes when every one of them reads back from
    * those bytes unchanged, instead of as UTF-16 chars ([[wvlet.lang.engine.exec.SpillStrings]]).
    * Changes no plan, and nothing when nothing spills
    */
  case Latin1SpillStrings extends Optimization("latin1_spill_strings")

  /**
    * A sort whose input would take the query past its spill threshold sorts what fits, writes it as
    * a sorted run file, and merges the runs as it emits its rows (external merge sort,
    * [[wvlet.lang.engine.exec.SortSpill]]); with a limit, a full buffer is first cut to its top
    * rows instead. Changes no plan, and nothing when the input fits
    */
  case SpillSort extends Optimization("spill_sort")

  /**
    * A window whose input would take the query past its spill threshold routes its rows by the
    * PARTITION BY keys every call shares into spill files, and evaluates one file at a time
    * ([[wvlet.lang.engine.exec.WindowSpill]]). Streamed top-N windows stay in memory. Changes no
    * plan, and nothing when the input fits
    */
  case SpillWindow extends Optimization("spill_window")

  /**
    * A morsel pipeline submits its next Parquet row-group part only while the estimated decode
    * bytes of the parts running in the process (compressed chunks, decompressed pages, decoded
    * vectors) stay within [[wvlet.lang.engine.exec.ScanDecodeBudget]] (by default the larger of an
    * eighth of the JVM's max heap and all but 1 GB of it), instead of up to twice the parallelism
    * of parts. At -Xmx768m, TPC-H SF10 q1 and q6 ran out of heap decoding ~20 lineitem row groups
    * at once. Changes no plan, and nothing when the parts fit
    */
  case BoundScanDecode extends Optimization("bound_scan_decode")

  /**
    * With `concurrent_join_builds`, a pipeline's join builds whose inputs hold a grouped
    * aggregation, a sort, or a window over at least a quarter of the query's spill threshold of
    * scanned values (estimated table rows × columns read × 8 bytes) run first, and its other builds
    * run together once they are built, so that a plain build's table isn't held while the breaker's
    * input, partitions, and groups are. At SF100 with -Xmx8g, TPC-H q18's 1.2 GB customer build was
    * held during its lineitem aggregation, and GC took 45% of the query. Smaller breakers keep
    * building with the others (TPC-H q20 at SF10 lost 1.2x when serialized). Changes no plan
    */
  case BreakerBuildsFirst extends Optimization("breaker_builds_first")

  /**
    * A hash join build with more than [[wvlet.lang.engine.exec.RowKeyFilter.MaxKeys]] rows still
    * gives its probe scans a per-row bitmap filter when its key range spans at most
    * [[wvlet.lang.engine.exec.RowKeyFilter.MaxLargeBitmapBits]] values (16 MB), instead of the
    * range alone. TPC-H q9 at SF100: the 4.3M-row build of green parts' partsupp rows spans 20M
    * part keys, so its range kept every lineitem row, all 600M of which the orders join then
    * spilled past. Changes no plan
    */
  case LargeBuildRowFilter extends Optimization("large_build_row_filter")

  /**
    * A hash join build with more than [[wvlet.lang.engine.exec.RowKeyFilter.MaxKeys]] rows whose
    * key range fits no bitmap (`large_build_row_filter`) gives its probe scans a Bloom filter of
    * its keys, filled in tasks and counted in the query's memory, instead of the range alone. In
    * TPC-H q4 at SF100, the 5.7M orders of a quarter span every order key, so their range kept
    * every lineitem row. Changes no plan, and nothing on one thread or where bits can't be set
    * atomically (Scala.js and Native). No effect without `large_build_row_filter`
    */
  case LargeBuildBloomFilter extends Optimization("large_build_bloom_filter")

  /**
    * A spilled hash join build (`spill_join`) keeps a Bloom filter of the keys of every row it
    * routes; a probe row whose partition was written out but whose key the filter rules out goes to
    * the in-memory table, which can't match it (inner and semi joins drop it, left and anti joins
    * emit it unmatched), instead of to the partition's probe file. TPC-DS q78 at SF100 with -Xmx8g
    * wrote ~34M probe rows per spilled join, nearly all unmatched; now 0.2M. Changes no plan, and
    * nothing when the build fits
    */
  case SpillJoinProbeBloom extends Optimization("spill_join_probe_bloom")

  /**
    * The Bloom filter of `spill_join_probe_bloom` is filled by tasks, one per routed batch, instead
    * of by the thread that reads the build ([[wvlet.lang.engine.exec.BloomFill]]). TPC-H q9 at
    * SF100 with a 12 GB heap spent 2.7 of 7.9 s filling it from 150M order keys. Changes no plan,
    * and nothing when the build fits, on one thread, or where bits can't be set atomically
    * (Scala.js and Native)
    */
  case SpillBloomParallelFill extends Optimization("spill_bloom_parallel_fill")

  /**
    * A spill tail split into one task per spilled partition builds each partition's join on its
    * task's thread, instead of in tasks of the same runner (`parallel_join_build`): every worker
    * holds a tail task then, so the build's tasks queued behind them would never run. TPC-H q9 at
    * SF10 with a 1536m heap hung so until its timeout. Changes no plan, and nothing when no build
    * spills
    */
  case SpillTailLocalBuilds extends Optimization("spill_tail_local_builds")

  /**
    * A flat join table whose entries take one Long may hold 2^29 slots (4 GB) instead of 2^28, or
    * fill its regions up to 60% instead of half when that halves the table, so builds of 134M to
    * about 320M rows keep it instead of falling back to per-partition hash tables. Its size is
    * reserved before it is allocated. TPC-H q9 at SF100 builds on 150M orders. Changes no plan, and
    * nothing for balanced builds below 107M rows
    */
  case LargeFlatTables extends Optimization("large_flat_tables")

  /**
    * Emit a nested-loop join's pairs once about
    * [[wvlet.lang.engine.exec.NestedLoopProbe.OutputRows]] have matched, instead of holding all the
    * pairs of a probe batch: a range join of 100K rows with 100K rows ran out of a 12 GB heap
    */
  case BoundNestedLoops extends Optimization("bound_nested_loops")

  /**
    * A nested-loop join whose condition has an inequality between its inputs (`ts >= lo and ts <
    * hi`) sorts its build rows by one bound, keeps the largest value of a second one per subtree
    * ([[wvlet.lang.engine.exec.RangeJoinIndex]]), and tests only the pairs a search of both finds,
    * instead of every pair: 0.6M instead of 10 billion for 100K events in 100K intervals
    */
  case RangeJoinIndex extends Optimization("range_join_index")

  /**
    * The bounds of `range_join_index` may be expressions that can throw (`ts < start + 300`, `ts <
    * start + interval '5' minute`): each input's side is computed for all of its rows before a pair
    * is tested, and the join doesn't search by one that throws. An inner join then emits the pairs
    * found to a filter with the whole condition. No effect without `range_join_index`
    */
  case RangeJoinExpressions extends Optimization("range_join_expressions")

  /**
    * An aggregated range join (`range_join_index`) whose probe input has few parts, such as a
    * Parquet file of one row group, reads that input first and joins it in row ranges on every
    * thread, instead of on one thread per part. Up to about a million probe rows, and only when
    * they form many pairs with the build rows
    */
  case SliceRangeJoinProbes extends Optimization("slice_range_join_probes")

  /**
    * A spilled hash join build (`spill_join`) with more than
    * [[wvlet.lang.engine.exec.RowKeyFilter.MaxKeys]] rows gives its probe scans the bitmap filter
    * that `large_build_row_filter` gives an in-memory one, filled while the build routes its rows,
    * instead of the range alone. TPC-H q9 at SF100 with -Xmx12g: when the 4.3M-row build of green
    * parts' partsupp rows spilled, 413M instead of 22M lineitem rows went on to the orders join.
    * Changes no plan, and nothing when the build fits. No effect without `large_build_row_filter`
    */
  case SpilledBuildRowFilter extends Optimization("spilled_build_row_filter")

  /**
    * A hash join build that was refused memory while it read its input, but wrote no partition out
    * in the end, is an in-memory build again instead of a spilled one (`spill_join`). Builds read
    * at the same time, so a small one can be refused in the few ms in which a large one fills the
    * spill threshold, before that one spills and returns its memory; marked spilled, it lost its
    * exact filters. TPC-H q9 at SF100 took 32-50 s instead of 8 s in about half of its runs with
    * -Xmx10g to 16g. Changes no plan
    */
  case UnspillUnevictedBuild extends Optimization("unspill_unevicted_build")

  /**
    * A hash join build that is refused memory returns what its buffered rows reserve before it
    * makes its spilled state, whose Bloom filter takes 64 MB at heaps from about 10 GB. Until then
    * the query is over its spill threshold, and a build read at the same time is refused and writes
    * out its partitions while it holds nothing to give up. In TPC-H q9 at SF100 with 10 to 14 GB
    * heaps, the small partsupp build was in about 4% of the runs. Changes no plan
    */
  case ReleaseInputBeforeSpill extends Optimization("release_input_before_spill")

  /**
    * The spill tail of a pipeline over several spilled join builds (`spill_join`) and no right /
    * full join runs in stages, one per spilled build from the lowest join up, each as one task per
    * evicted partition, instead of joining every partition of every build on one thread. TPC-DS q78
    * at SF100 with -Xmx8g joins the 128 partitions of its two spilled builds so. Changes no plan.
    * No effect without `spill_tail_local_builds`
    */
  case ParallelSpillStages extends Optimization("parallel_spill_stages")

  /**
    * An aggregation's spilled partition that runs alone (`spill_aggregation`) is routed to its
    * in-memory partitions by another hash than the one that chose its file. By the same one, 64
    * in-memory partitions (the count at 20 threads) take the same leading bits as the 64 files, so
    * one task got every row. Only keys routed unpacked (strings, mostly) share that hash. Changes
    * no plan
    */
  case SpilledRoutingRemix extends Optimization("spilled_routing_remix")

  /**
    * A spilling aggregation (`spill_aggregation`) merges the rows of a chunk that share their keys
    * before writing it, when its input holds sums, minimums, and maximums that merge into
    * themselves (as partial aggregates do) and at most half of the chunk's rows have distinct keys.
    * Changes no plan
    */
  case MergeSpilledPartials extends Optimization("merge_spilled_partials")

  /**
    * A spilled aggregation (`spill_aggregation`) drops the groups that the filter directly above it
    * drops as it aggregates each file. The pipeline above holds the aggregation's whole output
    * (`parallel_above_breakers`), which nothing counts: without declared keys, TPC-DS q23 at SF100
    * held 7.3 GB of groups and ran out of an 8 GB heap. Changes no plan
    */
  case FilterSpilledGroups extends Optimization("filter_spilled_groups")

  /**
    * Emit a hash join's pairs once a probe batch has made
    * [[wvlet.lang.engine.exec.HashJoinProbe.OutputRows]] of them (or as many as it has rows, if
    * more), instead of holding all its pairs: with the filters above it not pushed down, TPC-DS q72
    * joins every sale with every inventory row of its item and ran out of a 12 GB heap. Changes
    * nothing for probe batches that make fewer pairs
    */
  case BoundHashJoins extends Optimization("bound_hash_joins")

  /**
    * A morsel part's output, queued until read (up to twice the parallelism of parts), counts in
    * the query's memory, and what passes the query's spill threshold goes to a spill file. Without
    * it, a wide join of TPC-DS SF0.1 (catalog_sales with inventory, every column) ran out of a 2 GB
    * heap with 22 MB tracked. Changes no plan
    */
  case SpillPartOutput extends Optimization("spill_part_output")

  /**
    * In a distributed query ([[wvlet.lang.engine.distributed.StageCutter]]), an inner, left, semi,
    * anti, or cross join whose right input is estimated small reads that input broadcast to every
    * task, and its left input stays in its stage, instead of hashing both inputs by the keys
    */
  case DistributedBroadcastJoins extends Optimization("distributed_broadcast_joins")

  /**
    * In a distributed query, an aggregation whose calls decompose (count, sum, min, max, bool_and,
    * bool_or, any_value) and a DISTINCT also run in the producer tasks, so that the exchange
    * carries one row per group and task instead of every input row
    */
  case DistributedPartialAggregation extends Optimization("distributed_partial_aggregation")

  /** In a distributed query, a LIMIT and a top-N also run in the producer tasks before gathering */
  case DistributedPartialLimits extends Optimization("distributed_partial_limits")

  /**
    * In a distributed query, `nearest` over an L-Store table with a vector index gives each task
    * whole files, whose index it searches ([[NearestVectorIndex]]). Off, or without
    * [[DistributedPartialLimits]], the tasks compare all rows
    */
  case DistributedNearestIndex extends Optimization("distributed_nearest_vector_index")

  /**
    * In a distributed query, a partitioned join that could broadcast its build side, whose build is
    * estimated small enough to be a candidate, holds its probe stage until the build commits; when
    * the build's actual rows are few, every join task reads the build whole and the probe stage
    * merges into the join's stage, so probe rows are not hashed
    * ([[wvlet.lang.engine.distributed.Replanner.broadcastSwitch]])
    */
  case DistributedAdaptiveBroadcast extends Optimization("distributed_adaptive_broadcast")

  /**
    * In a distributed query, a stage that reads hashed inputs whose producers end in an aggregation
    * or a sort (so it can't read a row before they finish) is planned when they commit: its buckets
    * map to tasks from their measured bytes, coalescing small buckets and splitting a hot bucket of
    * a join's probe side by producer task ([[wvlet.lang.engine.distributed.Replanner.reads]])
    */
  case DistributedAdaptiveBuckets extends Optimization("distributed_adaptive_buckets")

  /**
    * In a distributed query, the plan is pruned again after shared CTEs are inlined, with union
    * inputs and join outputs narrowed to the columns read above them, so that every exchange
    * carries only the columns its consumer reads ([[wvlet.lang.engine.distributed.StageCutter]])
    */
  case DistributedExchangeColumnPruning extends Optimization("distributed_exchange_column_pruning")

  /**
    * In a distributed query, the broadcast choice reads a join's right input estimated after its
    * filters and joins ([[wvlet.lang.engine.runtime.Stats.buildRows]]), not its source's rows, and
    * also broadcasts an input whose estimated bytes, times the tasks that each read it whole, fit
    * the cut's broadcast byte limit
    */
  case DistributedFilteredBroadcast extends Optimization("distributed_filtered_broadcast")

  /**
    * In a distributed query, a shared CTE or grouping-set partials read more than once, whose body
    * does more than read scans, is computed once as a stage that every reader reads, instead of
    * once per reader (TPC-DS q18 joined `catalog_sales` once per ROLLUP level)
    */
  case DistributedSharedStages extends Optimization("distributed_shared_stages")

  /**
    * In a distributed query, a partitioned join that drops unmatched probe rows, whose probe stage
    * reads scans and whose build is estimated small, holds the probe stage until the build commits;
    * the probe stage then reads only rows whose integer or date key is in the build keys' range, or
    * among them when few, and skips row groups outside the range
    * ([[wvlet.lang.engine.distributed.JoinFilters]])
    */
  case DistributedJoinFilters extends Optimization("distributed_join_filters")

  /**
    * In a distributed query, each worker keeps its exchange pages within its share of memory: pages
    * beyond it spill to the worker's local spool (also under durability `none`), finished attempts'
    * pages spill first, and each task's operators spill past the worker's share of the engine's
    * threshold split over its slots ([[wvlet.lang.engine.distributed.ExchangeMemory]])
    */
  case DistributedExchangeSpill extends Optimization("distributed_exchange_spill")

  /**
    * A cluster's task slots, tasks per stage, and hash buckets come from its size when not set: a
    * slot per 2 of a worker's threads, a task per slot of the cluster, and 4 buckets per task
    * ([[wvlet.lang.engine.distributed.ClusterOptions.resolved]]); otherwise 2 slots, 4 tasks, and
    * 16 buckets
    */
  case DistributedSizedTasks extends Optimization("distributed_sized_tasks")

  /**
    * A distributed task whose input stages had all committed when it was leased reads each exchange
    * input's producer tasks in parallel, one part per producer task, so that the operators above
    * the exchange run on the morsel engine's threads, which must not wait for producers
    * ([[wvlet.lang.engine.distributed.ExchangeSource]])
    */
  case DistributedParallelExchangeReads extends Optimization("distributed_parallel_exchange_reads")

  /**
    * A cluster runs a query only when its pruned input is large enough for the cluster to finish it
    * sooner than the local engine ([[wvlet.lang.engine.distributed.ModeSelector]]), and picks the
    * query's exchange durability from its expected run time. Without it, every query a cluster is
    * given runs there
    */
  case DistributedModeSelection extends Optimization("distributed_mode_selection")

  /**
    * With `distributed_mode_selection`, a query that ran before goes where its past runs were
    * faster, and not where the last one ran out of memory or time
    * ([[wvlet.lang.engine.dispatch.DispatchPolicy]])
    */
  case DistributedLearnedModes extends Optimization("distributed_learned_modes")

  /**
    * With `distributed_mode_selection`, a query whose local and cluster estimates are close runs on
    * both at once; the first to finish returns its rows and the other is cancelled
    * ([[wvlet.lang.engine.distributed.RaceOp]])
    */
  case DistributedRaceLocal extends Optimization("distributed_race_local")

  /**
    * With `distributed_adaptive_buckets`, a hot bucket may split on either side of a join that
    * allows it (the right side of an inner join too, such as a probe on the right of a left-built
    * join), on the input whose bucket is hottest
    * ([[wvlet.lang.engine.distributed.Replanner.splitInputs]])
    */
  case DistributedSkewJoin extends Optimization("distributed_skew_join")

  /**
    * In a distributed query with `distributed_adaptive_broadcast`, a join's build that only its
    * filtered estimate makes small enough to broadcast (past `broadcastRows`) is cut partitioned as
    * a broadcast candidate instead: the coordinator switches it to broadcast once its committed
    * size fits each worker's limit, and keeps it partitioned otherwise
    */
  case DistributedVerifiedBroadcast extends Optimization("distributed_verified_broadcast")

  /**
    * With `distributed_verified_broadcast` and `distributed_broadcast_left`, the left input of a
    * join per right row that builds on it, broadcastable only by its filtered estimate, is a
    * verified candidate too: the coordinator switches it to broadcast once its committed size fits
    * each worker's limit. Without it, such an input broadcasts only within `broadcastRows`
    */
  case DistributedVerifiedBroadcastLeft extends Optimization("distributed_verified_broadcast_left")

  /**
    * A distributed worker opens the Parquet source of each descriptor once and shares it with every
    * task that reads it ([[wvlet.lang.engine.distributed.SharedSources]]), as a catalog shares a
    * source across queries: a folder's files are listed and their footers read once per worker, not
    * once per task. Without it, each task opens its sources anew
    */
  case DistributedSharedTaskSources extends Optimization("distributed_shared_task_sources")

  /**
    * A distributed producer task's [[wvlet.lang.engine.distributed.ExchangeSink]] copies rows into
    * their buckets' pages a column at a time across buckets, reading each column once in row order,
    * instead of a bucket at a time, which reads every column once per bucket
    */
  case DistributedExchangeScatter extends Optimization("distributed_exchange_scatter")

  /**
    * A distributed join's build is a verified broadcast candidate when its estimated copies on one
    * worker (one per slot) fit the byte limit, instead of its copies in every task of the cluster,
    * so adding workers doesn't turn its broadcast into an exchange of the probe side
    */
  case DistributedWorkerSizedBroadcast extends Optimization("distributed_worker_sized_broadcast")

  /**
    * With `distributed_verified_broadcast`, a join's build of fixed-width columns that only filters
    * and projects a table broadcasts at the cut, without waiting for the check of its size, when
    * its copies on one worker would fit the byte limit even if the filters kept every row
    */
  case DistributedSmallSourceBroadcast extends Optimization("distributed_small_source_broadcast")

  /**
    * Partition a distributed join whose build reads a large shared CTE, instead of broadcasting the
    * build on a guess of the CTE's rows: at SF1000, each task of TPC-DS q04 read 3.4 GB of builds.
    * The coordinator can still broadcast one that turns out small
    * (`distributed_adaptive_broadcast`)
    */
  case DistributedPartitionedCTEBuilds extends Optimization("distributed_partitioned_cte_builds")

  /**
    * A worker reads spilled exchange pages from its local spool at their offsets of one shared file
    * channel, so many consumers' fetches read at once, instead of taking turns on one file
    */
  case DistributedConcurrentSpoolReads extends Optimization("distributed_concurrent_spool_reads")

  /**
    * With `distributed_shared_task_sources`, a folder of plain Parquet files that a worker's tasks
    * of one query share selects each scan's row groups once (by its filters), reading the files'
    * footers in parallel, as do its planning statistics, instead of every task reading every footer
    * in turn before taking its share of the row groups (TPC-H q1's 500 lineitem files)
    */
  case DistributedSharedScanSplits extends Optimization("distributed_shared_scan_splits")

  /**
    * In a distributed query, a partitioned join that drops unmatched probe rows, whose probe stage
    * reads scans estimated at least 4 times its build's rows (bounded by its producers'), holds the
    * probe stage until the build commits (also without `ClusterOptions.joinFilters`), and the probe
    * stage reads only rows whose integer key is in a Bloom filter of the build's keys, when the
    * build has too many keys for a list and too wide a range (TPC-H q9's green parts under
    * lineitem)
    */
  case DistributedBloomJoinFilters extends Optimization("distributed_bloom_join_filters")

  /**
    * With `distributed_bloom_join_filters`, a build's Bloom filter may take up to 128 MB instead of
    * 16 MB, at no fewer than 6 bits per key, so that builds of tens of millions of keys (TPC-H q3's
    * and q5's orders under lineitem) filter their probes too
    */
  case DistributedLargeJoinBlooms extends Optimization("distributed_large_join_blooms")

  /**
    * A distributed query's coordinator leases the queued tasks of its lowest stage first, instead
    * of those queued first, so that a stage queued late (after a broadcast switch or a join filter)
    * doesn't wait behind later independent scans (TPC-H q21's filtered lineitem join behind two
    * plain lineitem scans)
    */
  case DistributedStageOrderLeases extends Optimization("distributed_stage_order_leases")

  /**
    * A distributed query's fragments name a Bloom join filter of 512 KB or more by an id, and each
    * worker fetches it from the coordinator and decodes it once for the query's tasks, instead of
    * every lease carrying it and every task decoding its own copy (up to 128 MB each)
    */
  case DistributedWorkerSharedBlooms extends Optimization("distributed_worker_shared_blooms")

  /**
    * With an accelerator that runs a query on a cluster, an uncorrelated scalar subquery over a
    * global aggregate (TPC-H q15's `max(total_revenue)`) joins its one-row result instead of being
    * computed on the coordinator at plan time, before the cluster starts
    */
  case DistributedScalarSubqueryJoins extends Optimization("distributed_scalar_subquery_joins")

  /**
    * With `distributed_shared_stages`, equal subplans of a distributed query that do more than read
    * scans are computed once as a shared stage that each reads: TPC-H q15 aggregates the same
    * quarter of lineitem for its join and for its scalar subquery
    */
  case DistributedSharedSubplans extends Optimization("distributed_shared_subplans")

  /**
    * With `distributed_shared_stages`, plan the body of a shared stage for its readers, as the
    * local engine plans a shared CTE: keep only the rows that every reader's filter agrees on
    * (TPC-DS q75's `d_year in (2001, 2002)`), and only distinct rows where no reader counts
    * duplicates (q95's self join of web_sales)
    */
  case DistributedCTEReaderFilters extends Optimization("distributed_cte_reader_filters")

  /**
    * With `distributed_stage_order_leases`, a distributed query's coordinator leases probe stages
    * held for a join filter and their builds before its other stages, those of the largest probe
    * first, and never defers the builds, so that the largest probe starts as soon as its filter is
    * known (TPC-H q20's part build waited behind partsupp, holding the lineitem scan)
    */
  case DistributedBuildFirstLeases extends Optimization("distributed_build_first_leases")

  /**
    * A cluster gives a free slot to the query that runs the fewest tasks, instead of to the one
    * that queued its tasks first, so that a short query doesn't wait for all of a long one's tasks
    */
  case DistributedFairLeases extends Optimization("distributed_fair_leases")

  /**
    * With `distributed_bloom_join_filters`, a probe stage also waits for a build stage that ends in
    * a HAVING filter over its aggregation, whose output no estimate bounds: TPC-H q18's orders then
    * read only the orders whose lineitem quantity passes `> 300`
    */
  case DistributedHavingBuildFilters extends Optimization("distributed_having_build_filters")

  /**
    * A worker process of an HTTP cluster reads the pages of its own producer attempts from their
    * buffers and spools in process, instead of over HTTP to itself, which copies every page into a
    * reply and back
    */
  case DistributedLocalPageReads extends Optimization("distributed_local_page_reads")

  /**
    * Each thread of a worker process that reads another worker's pages reads them from the socket
    * itself, instead of waiting for the one thread that reads all answers of the JDK's HTTP client
    */
  case DistributedBlockingPageReads extends Optimization("distributed_blocking_page_reads")

  /**
    * A distributed probe stage whose Bloom join filter build is bounded only by its producer
    * stages' estimates waits until those producers commit, then waits for the build when their
    * committed rows bound it to the probe's share, and otherwise runs unfiltered
    */
  case DistributedProvisionalJoinFilters
      extends Optimization("distributed_provisional_join_filters")

  /**
    * A distributed probe stage that waits to learn whether its join's build is broadcast reads only
    * the build's join keys when the build stays partitioned (`distributed_bloom_join_filters`)
    */
  case DistributedCandidateJoinFilters extends Optimization("distributed_candidate_join_filters")

  /**
    * Cluster workers read L-Store tables, from the list of files of the version the query was
    * planned with. Without it, a query over one runs where it was planned
    */
  case DistributedLStoreTables extends Optimization("distributed_lstore_tables")

  /**
    * Cluster workers read Parquet files and Iceberg tables on https and S3, at the versions the
    * query was planned with. Without it, a query over one runs where it was planned
    */
  case DistributedRemoteFiles extends Optimization("distributed_remote_files")

  /**
    * A query planned for a cluster reads each file, Parquet folder or glob, or Iceberg table on a
    * local or shared file system at the version it had when planning started (each file's size and
    * modification time), in every process, or fails. Without it, each worker reads what it finds
    */
  case DistributedLocalVersions extends Optimization("distributed_local_versions")

  /**
    * Cluster workers read the tables of an Iceberg warehouse on a folder that they share with the
    * server, at the snapshot the query was planned with (`distributed_local_versions`). Without it,
    * a query over one runs where it was planned
    */
  case DistributedWarehouseTables extends Optimization("distributed_warehouse_tables")

  /**
    * The tasks of a query that runs on a cluster write the files of `save to` and `append to` a
    * folder of Parquet files, and the coordinator publishes them in one commit. Without it, the
    * statement runs on the coordinator's engine
    */
  case DistributedWrites extends Optimization("distributed_writes")

  /**
    * A worker process of an HTTP cluster writes large requests to the coordinator, such as a task's
    * Bloom filter of join keys, in pieces of 64 KB instead of 16 KB, which a Linux host's receive
    * queue drops now and then, stalling the task for 200 ms
    */
  case DistributedLargeRequestWrites extends Optimization("distributed_large_request_writes")

  /**
    * A worker process of an HTTP cluster reports a task's Bloom filter of join keys in a third to a
    * half of the bytes: the positions of the few bits set in each word, instead of whole words
    */
  case DistributedPackedBlooms extends Optimization("distributed_packed_blooms")

  /**
    * A distributed build task that finds few join keys reports them without making the Bloom filter
    * sized for all rows the build may have, and the coordinator merges the tasks' filters only when
    * a probe reads by them
    */
  case DistributedSparseBlooms extends Optimization("distributed_sparse_blooms")

  /**
    * In a distributed query, an aggregation without keys whose DISTINCT calls share their arguments
    * first aggregates by those arguments in every task, instead of reading all rows in one task
    */
  case DistributedDistinctAggs extends Optimization("distributed_distinct_aggs")

  /**
    * A distributed query's join reads the output of a join on the same key without exchanging it
    * again: the two run in one stage
    */
  case DistributedCopartitionedJoins extends Optimization("distributed_copartitioned_joins")

  /**
    * A distributed query's coordinator keeps a join partitioned, though its build fits as a
    * broadcast, when the tasks' copies of the build cost far more than exchanging the probe side
    */
  case DistributedBroadcastProbeCheck extends Optimization("distributed_broadcast_probe_check")

  /**
    * A distributed query's coordinator maps a stage's buckets to more tasks than planned when each
    * would read a large input, so that the tasks at work at once spill less
    */
  case DistributedLargeTaskInputs extends Optimization("distributed_large_task_inputs")

end Optimization

object Optimization:
  def fromName(name: String): Option[Optimization] = values.find(_.name == name)

/**
  * Which planner optimizations run. `validatePlans` checks every runtime plan with
  * [[wvlet.lang.engine.runtime.PlanValidator]] (for tests and debugging)
  */
case class OptimizerOptions(
    disabled: Set[Optimization] = Set.empty,
    validatePlans: Boolean = false,
    // The estimated hash build rows from which `merge_join` merges sorted inputs instead
    mergeJoinMinBuildRows: Double = wvlet.lang.engine.exec.MergeJoinOp.MinBuildRows
):
  def isEnabled(o: Optimization): Boolean = !disabled.contains(o)

  def withMergeJoinMinBuildRows(rows: Double): OptimizerOptions = copy(mergeJoinMinBuildRows = rows)

  def withDisabled(o: Optimization*): OptimizerOptions = copy(disabled = disabled ++ o)
  def withEnabled(o: Optimization*): OptimizerOptions  = copy(disabled = disabled -- o)
  def noDisabled(): OptimizerOptions                   = copy(disabled = Set.empty)
  def withValidatePlans(b: Boolean): OptimizerOptions  = copy(validatePlans = b)

object OptimizerOptions:
  val PropertyName: String = "wvlet.engine.optimizer.disabled"
  val EnvName: String      = "WVLET_ENGINE_OPTIMIZER_DISABLED"

  /** Parse comma-separated optimization names. Unknown names are an error */
  def parse(names: String): OptimizerOptions =
    val disabled = names
      .split(",")
      .map(_.trim)
      .filter(_.nonEmpty)
      .map { n =>
        Optimization
          .fromName(n)
          .getOrElse {
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Unknown optimization in ${PropertyName}: ${n} (available: ${Optimization
                    .values
                    .map(_.name)
                    .mkString(", ")})"
              )
          }
      }
    OptimizerOptions(disabled.toSet)

  /**
    * The options set by the wvlet.engine.optimizer.disabled system property or the
    * WVLET_ENGINE_OPTIMIZER_DISABLED environment variable (every optimization runs when neither is
    * set)
    */
  def fromSystem(): OptimizerOptions = sys
    .props
    .get(PropertyName)
    .orElse(SkillEnv.get(EnvName))
    .map(parse)
    .getOrElse(OptimizerOptions())

end OptimizerOptions
