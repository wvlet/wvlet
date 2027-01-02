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
package wvlet.lang.engine

import wvlet.lang.compiler.Context
import wvlet.lang.engine.catalog.BenchmarkKeys
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/**
  * Turning off any one planner optimization may change plans but never results: spec/basic and
  * TPC-H, with each optimization disabled in turn, must still return the rows DuckDB returns (as
  * they do with every optimization on, see [[EngineBasicSpecTest]] and [[EngineTPCHTest]]). This
  * catches a query whose correct result secretly depends on an optimization.
  *
  * The queries are compiled, and their DuckDB rows computed, once for all optimizations: only the
  * engine runs again for each one.
  *
  * Only the queries whose plan changes without the optimization run again: the same plan gives the
  * rows the other tests check. No plan shows an optimization of how operators execute
  * ([[executionOnly]]): these, and the rest of [[noPlanChange]], are off in groups of about ten,
  * which every query runs. With `WVLET_ENGINE_VERIFY=all` ([[VerificationMode.runAll]]), every
  * query runs without each one
  */
class EngineOptimizerToggleTest extends UniTest:

  /** One spec folder's queries, compiled once. `skip` names the files left out */
  private class ToggleSuite(open: => EngineConformance, skip: Set[String]):
    private var opened = false
    private lazy val c =
      val conformance = open
      opened = true
      conformance

    private class Query(
        val name: String,
        val fileName: String,
        val relation: Relation,
        val ctx: Context
    ):
      private var known: Option[c.Reference] = None

      /** What DuckDB returns, asked once. An error is asked again, as it may not last */
      def reference: c.Reference = known.getOrElse {
        val r = c.referenceOf(relation)(using ctx)
        if r.rows.isRight then
          known = Some(r)
        r
      }

    private lazy val queries: Seq[Query] = c
      .units
      .filterNot(u => skip.contains(u.sourceFile.fileName))
      .flatMap { u =>
        c.queries(u)((name, q) => Query(name, u.sourceFile.fileName, q, summon[Context]))
      }

    private def plansOf(options: OptimizerOptions): Seq[String] =
      val engine = c.engine.withOptimizer(options)
      queries.map(q => EngineConformance.explain(engine, q.relation)(using q.ctx))

    private lazy val basePlans = plansOf(OptimizerOptions())

    private def changed(options: OptimizerOptions): Seq[Query] = queries
      .zip(basePlans)
      .zip(plansOf(options))
      .collect {
        // An error of EXPLAIN doesn't show the plan
        case ((q, base), plan) if base != plan || plan.startsWith("error: ") =>
          q
      }

    /** How many queries' plans change with `options` */
    def numChanged(options: OptimizerOptions): Int = changed(options).size

    /**
      * Fail unless the queries whose plans change with `options` return DuckDB's rows, skipping the
      * files in `tooSlow`
      */
    def checkChanged(options: OptimizerOptions, tooSlow: Set[String]): Unit = check(
      options,
      changed(options).filterNot(q => tooSlow.contains(q.fileName))
    )

    /** Fail unless every query returns DuckDB's rows with `options` */
    def checkAll(options: OptimizerOptions, tooSlow: Set[String]): Unit = check(
      options,
      queries.filterNot(q => tooSlow.contains(q.fileName))
    )

    private def check(options: OptimizerOptions, run: Seq[Query]): Unit =
      val engine   = c.engine.withOptimizer(options)
      val failures = run
        .map { q =>
          given Context = q.ctx
          // Not `compare`, which would also run each query in every verification mode
          c.compareTo(q.reference, q.name)(engine.execute(q.relation))
        }
        .filterNot(r => r.matched || r.skipped)
      if failures.nonEmpty then
        fail(failures.map(r => s"${r.name}: ${r.message}").mkString("\n"))

    def close(): Unit =
      if opened then
        c.close()

  end ToggleSuite

  private val basic = ToggleSuite(
    EngineConformance("spec/basic", Nil, _ => ()),
    EngineBasicSpecTest.knownGaps
  )

  private val tpch =
    val tables = EngineTPCHBench.tables
    ToggleSuite(
      EngineConformance(
        "spec/tpch",
        tables.map(t => s"create view ${t} as select * from 'spec/tpch/data/${t}.parquet'"),
        engine =>
          tables.foreach(t =>
            engine.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet", BenchmarkKeys.tpch(t))
          )
      ),
      Set.empty
    )

  /**
    * The TPC-H and TPC-DS queries, compiled once for all optimizations, and their plans per base
    * settings, planned once
    */
  private object plans:
    private var opened      = Seq.empty[EnginePlanGolden.CompiledSuite]
    private lazy val suites =
      opened = EnginePlanGolden.suites.map(_.compile())
      opened

    private val basePlans = scala
      .collection
      .mutable
      .Map
      .empty[(OptimizerOptions, Int), Map[String, String]]

    /** True if some plan with `options` isn't the one with `base`. Stops at the first such plan */
    def differ(base: OptimizerOptions, options: OptimizerOptions): Boolean = suites
      .iterator
      .zipWithIndex
      .exists { (suite, i) =>
        val expected = basePlans.getOrElseUpdate((base, i), suite.plans(base).toMap)
        suite
          .plans(options)
          .exists { (file, plan) =>
            // An error isn't another plan
            plan
              .linesIterator
              .find(_.startsWith("error: "))
              .foreach(e => fail(s"${file} can't be planned: ${e}"))
            expected(file) != plan
          }
      }

    def close(): Unit = opened.foreach(_.close())

  end plans

  /**
    * Queries too slow to run without an optimization: without OR factoring, q19's join has no
    * equality key and becomes a cross join of lineitem and part
    */
  private val tpchTooSlow: Map[Optimization, Set[String]] = Map(
    Optimization.FactorOr -> Set("q19.wv")
  )

  /**
    * Optimizations whose TPC-H and TPC-DS plans `count_in_subqueries` replaces: the shared CTEs
    * they re-plan or rewrite are read by IN subqueries that it computes at plan time (TPC-DS q14,
    * q95). They are compared with it disabled on both sides
    */
  private val withoutCountIn: Set[Optimization] = Set(
    Optimization.ReplanSemiJoinBuilds,
    Optimization.ReplanSharedInputs,
    Optimization.SelfJoinAggregate,
    // TPC-H q20's aggregation is in an IN subquery computed at plan time
    Optimization.LeftGroupKeySemiJoins
  )

  /**
    * Optimizations that change no TPC-H or TPC-DS plan, with the reason. The comments name the
    * tests that check that they take effect
    */
  private val noPlanChange: Map[Optimization, String] = Map(
    Optimization.FuseAllAggregates ->
      "Every TPC-H and TPC-DS subquery aggregate skips NULLs (FuseAggregatesConformanceTest)",
    // EngineWindowRewritesTest checks the five window rewrites' plans and rows
    Optimization.CollapseWindowFrames -> "No TPC-H or TPC-DS window has such a frame or partition",
    Optimization.WindowPartitionFilters -> "No TPC-H or TPC-DS window has such a filter above it",
    Optimization.WindowSemiJoins  -> "No TPC-H or TPC-DS window has such a semi join above it",
    Optimization.ReduceWindowKeys -> "No TPC-H or TPC-DS window has such keys",
    Optimization.WindowTopNPrefix -> "No TPC-H or TPC-DS window has such a rank bound",
    // EngineCountJoinDuplicatesTest checks the plans and rows
    Optimization.CountJoinDuplicates ->
      "TPC-DS q23's items repeat too few times at the golden scale",
    // EnginePruneColumnsTest checks the plans and rows
    Optimization.PruneAggregates -> "Every TPC-H and TPC-DS aggregate is read",
    // EnginePlanningMemoTest checks that a subquery's correlation is checked once
    Optimization.PlanningMemo ->
      "Changes how often planning checks a subquery's correlation, not the plan",
    // EngineSampleRowsTest checks the parts read and that the rows stay the same
    Optimization.SampleScanParts -> "Changes row-count samples, which the benchmark queries lack",
    // CommonSubexpressionsTest checks that both ways share the same subexpressions
    Optimization.CseHashedKeys ->
      "Changes how common subexpressions are counted, not which ones are shared",
    // EngineEagerAggregationTest checks the rewrite; it needs join orders of about the same cost
    Optimization.EagerJoinOrder ->
      "Fires only when two join orders cost about the same, as TPC-H q10's do at SF100",
    // EngineLateColumnsTest checks the rewrite and its rows; it needs 64x the limit's rows at the
    // sort, which the golden scales don't reach (TPC-H q10 sorts at most 150 customers)
    Optimization.LateColumns ->
      "Fires only above 64 rows per kept row at the sort, beyond the golden plans' scales",
    // The subqueries become the same constants either way, one query per group or per subquery
    Optimization.PrefetchScalarSubqueries ->
      "Changes how scalar subqueries are evaluated while planning, not the plan",
    // EnginePresizeAggregatesTest checks that the flag sets the aggregations' group estimates
    Optimization.PresizeAggregates ->
      "Changes the initial size of aggregation tables, not the plan",
    // EngineMaterializedCTEStatsTest checks that the flag changes the plan
    Optimization.ReplanCTEBodies -> "No TPC-H or TPC-DS shared CTE body reads another shared CTE",
    // StatsTest checks that both ways count the same distinct values
    Optimization.PrimitiveResultDistinct ->
      "Changes how a computed CTE's distinct values are counted, not the counts",
    // ParallelResultStatsTest checks that both ways count the same values and rows
    Optimization.ParallelResultStats ->
      "Changes which threads compute a computed CTE's statistics, not the plans",
    // PartitionedAggOpTest checks that both ways give the same partitions
    Optimization.ParallelAggPartitioning ->
      "Changes how aggregation input is routed to partitions, not the plan",
    // DeferredNullChecksTest checks that both ways give the same null checks
    Optimization.DeferredNullChecks ->
      "Changes how IS NULL reads a column not gathered yet, not the plan",
    // EnginePlanAcceleratorTest checks that the flag offers plans to an accelerator
    Optimization.GpuOffload ->
      "Changes plans only with a PlanAccelerator, which these engines don't have",
    // EngineConcurrentSharedCTEsTest checks that the flag starts the results concurrently
    Optimization.ConcurrentSharedCTEs ->
      "Changes when shared CTE results are computed, not the plan",
    // EngineConcurrentJoinBuildsTest checks that the flag runs a pipeline's builds as one step
    Optimization.ConcurrentJoinBuilds ->
      "Changes when the hash join builds of a pipeline run, not the plan",
    // EngineWindowTopNTest checks that the flag reaches the window operators, and WindowOpTest that
    // both folds give the same values
    Optimization.RunningWindowKernels ->
      "Changes how running window aggregates are folded, not the plan",
    // EngineRuntimeJoinFiltersTest and EngineScanRowFiltersTest check that the flag puts per-row
    // join filters into the probe scans' row filters, with the same rows
    Optimization.ScanJoinRowFilters ->
      "Changes where probe scans test per-row join filters, not the plan",
    // EngineScanRowFiltersTest checks the order of the probe scans' row filters, and
    // EngineToggleWiringTest that the flag sets it
    Optimization.JoinRowFiltersFirst ->
      "Changes the order of a probe scan's row filter conjuncts, not the plan",
    // EngineScanRowFiltersTest checks that the flag orders a sparse key's filter after a dense one
    Optimization.SparseKeyPassRates ->
      "Changes the estimated pass rates that order a probe scan's row filters, not the plan",
    // JoinBuildKeyStepsTest checks that the parallel key steps find the same rows
    Optimization.ParallelJoinKeys ->
      "Changes which threads compute a join build's keys and table, not the plan",
    // LongJoinTableTest checks that both entry layouts find the same rows
    Optimization.NarrowJoinEntries ->
      "Changes how a flat join table lays out its entries, not the plan",
    // LongJoinTableTest checks the size limit with and without the flag
    Optimization.LargeFlatTables ->
      "Changes how many slots a flat join table may take, not the plan",
    // EngineScanRowFiltersTest checks that the flag skips the row groups holding no build key
    Optimization.KeySetRowGroups ->
      "Changes which row groups a probe scan reads by its join filters' keys, not the plan",
    // ParquetFolderTest checks that a folder reads the same rows as its files, split and with stats
    Optimization.FolderFileScans -> "Changes how a folder of Parquet files is read, not the plan",
    // IcebergFilesTest and ParquetFolderTest check that Iceberg tables and schema-evolved folders
    // read the same rows file by file; the golden plans read single files
    Optimization.DatasetFileScans ->
      "Changes how an Iceberg table or schema-evolved folder is read, not the plan",
    // ParquetFolderTest checks that a partitioned folder's row filters return the same rows
    Optimization.PartitionRowFilters ->
      "Changes which partitioned folders take row filters, which the golden sources aren't",
    // JoinEnumeratorTest and ParquetFolderTest check that the credit reorders the joins over
    // partitions holding one key value each, which the generated golden sources have none of
    Optimization.PartitionProbeScanCost ->
      "Changes join order only over Parquet parts holding one key value each",
    // IcebergFilesTest checks that an Iceberg table of plain files splits into row groups
    Optimization.IcebergRowGroups -> "Changes how an Iceberg table's files are read, not the plan",
    // EngineParallelColumnDecodeTest checks that the flag decodes a single row group's columns as
    // tasks, with the same rows
    Optimization.ParallelColumnDecode ->
      "Changes how a single row group's columns are decoded, not the plan",
    // EngineParallelColumnDecodeTest checks that PLAIN strings are built by row ranges, with the
    // same rows, and EngineToggleWiringTest that the flag sets it
    Optimization.ParallelStringDecode ->
      "Changes how a parallel decode builds its strings, not the plan",
    // MorselOpTest and EngineSliceSingleBatchProbesTest check that a run over one batch slices,
    // with the same rows
    Optimization.SliceSingleBatchProbes ->
      "Changes how a pipeline over one batch is split into tasks, not the plan",
    // EngineMergeJoinTest checks plans over Parquet data written with sorting_columns
    Optimization.MergeJoin ->
      "Picks merge joins only over sources that record their sort order; the TPC data records none",
    Optimization.MergeJoinAnyKey ->
      "Picks merge joins only over sources that record their sort order; the TPC data records none",
    Optimization.ParallelMergeJoin ->
      "Splits only merge joins, which the TPC data records no sort order for",
    Optimization.BoundedMergeJoinOutput ->
      "Bounds only parallel merge joins' buffered output, not the plan",
    // LocalClusterMergeJoinTest checks the rows with them on and off
    Optimization.DistributedMergeJoin ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedSortMergeJoin ->
      "Only a distributed query's coordinator reads it, not the local plan",
    // LocalClusterBucketJoinTest checks the rows with it on and off
    Optimization.DistributedBucketJoin ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedBucketJoinChains ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedBroadcastLeft ->
      "Only a distributed query's coordinator reads it, not the local plan",
    // EngineSharedScansTest checks that TPC-H q22's subquery reads the shared customer scan
    Optimization.MatchCopiedSubqueryScans ->
      "Changes which scan a plan-time subquery reads, which the root plan doesn't show",
    // GroupTableTest checks that nearly unique columns give up their codes after a few rows
    Optimization.StringCodeProbe ->
      "Changes when a join build gives up its string codes, not the plan",
    // EngineWindowTopNTest checks that the flag reaches the window operators, and WindowOpTest that
    // shared partitions give the same values
    Optimization.WindowSharePartitions ->
      "Changes how often window partitions are sorted, not the plan",
    // EngineWindowTopNTest checks that the flag reaches the window operators, and
    // WindowSortKernelTest that both sorts give the same row order
    Optimization.WindowSortKernels -> "Changes how window partitions are sorted, not the plan",
    // EngineAdaptivePartialAggsTest checks that the flag reaches the partial aggregates, and
    // PartialAggSkipTest that passing rows through gives the same final groups
    Optimization.AdaptivePartialAggs ->
      "Changes when partial aggregates stop grouping, not the plan",
    // EngineAdaptivePartialAggsTest checks that the flag reaches the partitioned aggregations, and
    // AggKeyPackingTest that packed keys give the same groups
    Optimization.PackAggKeys -> "Changes how partitioned aggregations compare keys, not the plan",
    // EngineAdaptivePartialAggsTest checks that the flags reach the aggregations, and
    // PackedGroupTableTest that packed and unscaled keys give the same groups
    Optimization.StreamPackAggKeys -> "Changes how aggregations compare keys, not the plan",
    Optimization.LongDecimalKeys   -> "Changes how aggregations compare keys, not the plan",
    // EngineJoinBuildStringCodesTest checks that the flag reaches the joins, and GroupTableTest the
    // grouping
    Optimization.JoinBuildStringCodes ->
      "Changes how join builds hold strings and aggregations compare them, not the plan",
    // EngineDictionaryGroupKeysTest checks that the flag reaches the scans, and GroupTableTest that
    // grouping by dictionary codes gives the same groups
    Optimization.DictionaryGroupKeys ->
      "Changes how scans decode strings and aggregations compare them, not the plan",
    // EngineDictionaryEntryScansTest checks that the flag reaches the scans and that reading
    // dictionary entries only gives the same strings
    Optimization.DictionaryEntryScans ->
      "Changes how scans copy dictionary-encoded strings, not the plan",
    // EnginePlainStringBytesTest checks that the flag reaches the scans and that the results
    // match String vectors
    Optimization.PlainStringBytes -> "Changes how scans hold PLAIN strings, not the plan",
    // EngineVectorDistanceTest checks that the flag reaches the scans and that the results match
    // boxed lists
    Optimization.FlatFloatLists -> "Changes how scans hold lists of floats, not the plan",
    // EngineScanRowFiltersTest checks the plans and the results
    Optimization.ListScanRowFilters -> "TPC-H and TPC-DS tables have no list columns",
    // EngineLazyDictionaryStringsTest checks that the flag reaches the scans and that the
    // entries-backed vectors give the same strings
    Optimization.LazyDictionaryStrings ->
      "Changes how scans hold dictionary-encoded strings, not the plan",
    // EngineAdaptivePartialAggsTest checks that the flag reaches the hash aggregations, and
    // FusedAccumulatorsTest that the fused loop gives the same counts and sums
    Optimization.FusedAccumulators ->
      "Changes how hash aggregations fold their aggregates, not the plan",
    // FusedDecimalMulTest checks that the fused products equal Arith's, and that the flag reaches
    // the projections
    Optimization.FusedDecimalArith ->
      "Changes how decimal products of a constant sum evaluate; they print as before",
    // FusedArithTest checks that fused trees equal their kernels' values and errors, and
    // EngineFusedArithTest that the flag reaches projections and filters
    Optimization.FusedArith -> "Changes how numeric operator trees evaluate; they print as before",
    // CompiledExprTest checks that compiled trees equal their kernels' values and errors, and
    // EngineCompiledExprsTest that the flag reaches projections and filters
    Optimization.CompiledExprs -> "Changes how scalar expressions evaluate; they print as before",
    // EngineAdaptivePartialAggsTest checks that the flag reaches the hash aggregations, and
    // FusedAccumulatorsTest that the column-major fold gives the same counts and sums
    Optimization.ColumnMajorFusedSums ->
      "Changes the order in which fused hash aggregations fold their sums, not the plan",
    // EngineAdaptivePartialAggsTest checks that the flag reaches the partial aggregates
    Optimization.PatientPartialAggs ->
      "Changes when partial aggregates stop grouping, not the plan",
    // EngineAdaptivePartialAggsTest checks that the flag reaches the partial aggregates, and
    // PartialAggSkipTest that one-row partial results give the same groups
    Optimization.OneRowPartials ->
      "Changes how partial aggregates build their one-row results, not the plan",
    // EngineAdaptivePartialAggsTest checks that the flag reaches the hash aggregations, and
    // SelectedInputsTest that reading deferred columns in place gives the same groups
    Optimization.AggregateSelectedRows ->
      "Changes how hash aggregations read deferred input columns, not the plan",
    // EngineAdaptivePartialAggsTest checks that the flag reaches the projections and hash
    // aggregations, and DenseSelectedRowsTest that computing over the source rows gives the same
    // results
    Optimization.DenseSelectedRows ->
      "Changes how projections and aggregations read a filter's deferred columns",
    // EngineAdaptivePartialAggsTest checks that the flag reaches the hash aggregations, and
    // AggScratchBuffersTest that reused arrays give the same results
    Optimization.AggScratchBuffers ->
      "Changes which arrays hash aggregations compute into, not the plan",
    // EngineAdaptivePartialAggsTest checks that the flag reaches the hash aggregations, and
    // LongGroupTableTest that the table gives the same groups as a GroupTable
    Optimization.LongGroupTables ->
      "Changes how hash aggregations look up single Int64 keys, not the plan",
    // EngineAdaptivePartialAggsTest checks that the flag reaches the hash aggregations, and
    // LongGroupTableTest that grouping runs gives the same groups as hashing
    Optimization.SortedGroupRuns ->
      "Changes how hash aggregations assign ids to sorted single Int64 keys, not the plan",
    // EngineAdaptivePartialAggsTest checks that the flag reaches the partitioned aggregations, and
    // SortedAggSplitsTest that splitting sorted input gives the same groups as hash routing
    Optimization.SortedAggSplits ->
      "Changes how partitioned aggregations split sorted input, not the plan",
    // EngineAdaptivePartialAggsTest checks that the flag reaches the partitioned aggregations, and
    // PartitionedAggOpTest that routing by the packed key gives the same groups
    Optimization.PackedAggRouting ->
      "Changes how partitioned aggregations route rows to partitions, not the plan",
    // EngineByteMinMaxTest checks that the flag reaches the aggregate calls, and ByteMinMaxTest
    // that byte comparison gives the same values as Strings and Blobs
    Optimization.ByteMinMax -> "Changes how MIN and MAX compare rows held as bytes, not the plan",
    // EngineAdaptivePartialAggsTest checks that the flag reaches the partitioned aggregations, and
    // PartitionedAggOpTest that sizing by rows gives the same groups
    Optimization.SizePartitionsByRows ->
      "Changes how partitioned aggregations size their group tables, not the plan",
    // EngineDictionaryFiltersTest checks that the flag reaches the filters and that per-entry
    // evaluation keeps the same rows
    Optimization.DictionaryFilters ->
      "Changes how filters evaluate dictionary-coded strings, not the plan",
    // EngineDictionaryFiltersTest checks that the flag reaches the filters, and SelectionTest that
    // per-entry selection keeps the same rows
    Optimization.DictionarySelection ->
      "Changes how filters select rows of dictionary-coded strings, not the plan",
    // MemoryAccountingTest checks that the flag turns reservations and limits off
    Optimization.MemoryAccounting ->
      "Changes whether queries count their memory against a limit, not the plan",
    // ParquetFooterCacheTest checks that the flag reuses parsed footers
    Optimization.ParquetFooterCache -> "Changes how often Parquet footers are parsed, not the plan",
    // CsvSourceTest checks that a file reads the same rows with the flag off
    Optimization.ParallelTextScans ->
      "Changes how a CSV or JSON Lines file is read, not the plan of the golden queries",
    // JsonSourceTest checks the rows with and without it
    Optimization.JsonFromBytes -> "Changes how the parts of a JSON Lines file are parsed",
    // Folder scans and estimates read the same footers, only on more threads
    Optimization.ParallelFolderFooters ->
      "Changes how many threads parse a folder's footers, not the plan",
    // ParquetFooterCacheTest checks the limits with and without the flag
    Optimization.ParquetFooterCacheChunks ->
      "Changes how many parsed Parquet footers are kept, not the plan",
    // RemoteDatasetScanTest checks the limits, and the requests of a glob of more than 256 files
    Optimization.RemoteFooterCacheChunks ->
      "Changes how many footers of remote files are kept, not the plan",
    // ParquetFooterCacheTest checks that a folder's schema is kept until a file changes
    Optimization.ParquetDatasetSchemaCache ->
      "Changes how often a folder's footers are parsed for its schema, not the plan",
    Optimization.ParallelColumnSamples ->
      "Changes how many threads compute a column's statistics, not the plan",
    // RemoteDatasetScanTest counts the requests of a second query, and when they are read again
    Optimization.SharedRemoteStatistics ->
      "Changes how often a remote folder's statistics are computed, not the plan",
    // ParquetFooterReaderTest compares the decoded footers with uni's
    Optimization.ParquetDirectFooter -> "Changes how a Parquet footer is decoded, not the plan",
    // FolderFileFooterCacheTest checks that a folder's files open through the cache with the flag
    Optimization.FolderFileFooterCache ->
      "Changes whether a folder's files parse their footers again, not the plan",
    // LogCatalogPruningTest checks the pruned files, plans, and conflicts of L-Store tables
    Optimization.LogCatalogPruning -> "No TPC-H or TPC-DS table is an L-Store table",
    // LogCatalogRootsTest checks that writes compact only with the flag, and the same reads
    Optimization.LogCatalogCompaction ->
      "Changes when L-Store writes compact the catalog, not plans",
    // LogCatalogExpiryTest checks that writes expire only with the flag
    Optimization.LogCatalogExpiry -> "Changes when L-Store writes delete expired files, not plans",
    // LogFileRewriteTest checks that writes merge small files only with the flag
    Optimization.LogFileRewrite -> "Changes when L-Store writes merge small files, not plans",
    // LogIcebergExportTest checks that writes refresh a following export, which is the default
    Optimization.LogIcebergExportRefresh ->
      "Changes when L-Store writes refresh Iceberg exports, not plans",
    // TextIndexesTest checks that writes build a text index only with the flag
    Optimization.LogTextIndexBuild -> "Changes when L-Store writes build text indexes, not plans",
    // VectorIndexesTest checks that writes build a vector index only with the flag
    Optimization.LogVectorIndexBuild ->
      "Changes when L-Store writes build vector indexes, not plans",
    // LogFooterIndexTest checks that writes keep footers only with the flag
    Optimization.LogFooterIndex -> "Changes which index files L-Store writes put, not plans",
    // LogFooterIndexTest counts the requests of scans with the flag
    Optimization.LogFooterIndexReads ->
      "Changes where the footers of L-Store data files on object stores come from, not plans",
    // LogColumnIdsTest checks that alter commits only the schema with the flag, and rewrites without
    Optimization.LogMetadataSchemaChanges -> "Changes how L-Store alter writes files, not plans",
    // LogDeleteFilesTest and LogCatalogConformanceTest read the same rows with the flag on and off
    Optimization.LStoreDeletePruning ->
      "Changes which delete files an L-Store data file reads, not plans",
    Optimization.WarehouseRowGroupRows -> "it changes the files a write makes, not a plan",
    Optimization.LStoreHiddenRows      ->
      "Changes how scans of L-Store tables with delete files find hidden rows, not plans",
    Optimization.LStoreMergedDeleteKeys ->
      "Changes how scans of L-Store tables with delete files look rows up, not plans",
    Optimization.LStoreDeleteFileScans ->
      "only L-Store tables with delete files have it, not the plans' Parquet files",
    // LogFollowRootsTest checks that a catalog adopts another process's root
    Optimization.LStoreFollowRoots ->
      "Changes which root an open L-Store catalog reads from, not plans",
    // CatalogRootStateTest and LogCatalogConformanceTest read the same with the flag on and off
    Optimization.LStoreLazyWorkspaceChunks ->
      "Changes when an L-Store catalog reads its workspace chunks, not plans",
    // EngineMaskedCaseWhenTest checks that the flag reaches the projections, and CaseWhenTest that
    // masking gives the same values as the branch choice
    Optimization.MaskedCaseWhen -> "Changes how CASE expressions build their output, not the plan",
    // EngineCaseAggFiltersTest checks that the flag reaches the CASE expressions, and CaseWhenTest
    // that picking constants gives the same values as the branch choice
    Optimization.ConstCaseSelect -> "Changes how CASE expressions build their output, not the plan",
    // EngineVectorSubstringTest checks that the flag reaches the substring calls, and
    // SubstringKernelTest that the kernel gives the same values as the row function
    Optimization.VectorSubstring ->
      "Changes how substring calls compute their output, not the plan",
    // EngineCaseLookupTest checks that the flag reaches the projections, and CaseWhenTest that
    // looked-up branches give the same values as the comparison passes
    Optimization.CaseLookup -> "Changes how CASE expressions choose their branches, not the plan",
    // EngineVectorUtf8Test checks that the flag reaches the to_utf8 calls, and Utf8KernelTest that
    // the kernel gives the same bytes as the row function
    Optimization.VectorUtf8 -> "Changes how to_utf8 calls compute their output, not the plan",
    // IntegerRangeKernelTest checks that the kernel gives the values and errors of the row function
    Optimization.VectorIntegerRange -> "Changes how range checks read their input, not the plan",
    // EngineStringBytesTest checks that the flag reaches the casts, and IntegerTextBytesTest that
    // the bytes hold the same text as the Strings
    Optimization.IntegerTextBytes ->
      "Changes how integer casts to string hold their output, not the plan",
    // EngineStringBytesTest checks that the flag reaches the aggregations and joins, and
    // GroupTableByteKeysTest that byte keys group and hash as their Strings
    Optimization.StringKeyBytes -> "Changes how string keys are hashed and kept, not the plan",
    // EngineStringBytesTest checks that the flag reaches the calls and IN lists, and
    // AsciiByteReadersTest that the byte readers give the same values as the Strings
    Optimization.AsciiByteReaders ->
      "Changes how string lengths, digests and IN lists read ASCII bytes, not the plan",
    // EngineStringBytesTest checks that saves write the same file with the flag on and off, and
    // DataFileWriterTest that the bytes are written as the Strings would be
    Optimization.StringWriteBytes -> "Changes how writers encode string columns, not the plan",
    // EngineStringProducersTest checks that each flag reaches its calls and returns the same rows,
    // and AsciiBytesKernelTest that the bytes hold the same text as the Strings
    Optimization.ConcatBytes    -> "Changes how concatenations hold their output, not the plan",
    Optimization.SubstringBytes -> "Changes how substrings hold their output, not the plan",
    Optimization.CaseMapBytes   -> "Changes how lower and upper hold their output, not the plan",
    // EngineDictionaryAggFiltersTest checks that the flag reaches the aggregates, and
    // PerSharedDictEntryTest that per-entry results give the same values as per-row evaluation
    Optimization.DictionaryAggFilters ->
      "Changes how aggregate FILTERs evaluate dictionary-coded strings, not the plan",
    // EngineRoutedAggFiltersTest checks that the flag reaches the aggregates, and
    // RoutedAggFiltersTest that routing gives the same results as each FILTER's own mask
    Optimization.RoutedAggFilters ->
      "Changes how aggregate FILTERs over one dictionary fold their rows, not the plan",
    // EngineSubstringInListsTest checks that the flag reaches the filters, and SubstringInListTest
    // that region lookups give the same rows as built substrings
    Optimization.SubstringInLists -> "Changes how string IN lists test substrings, not the plan",
    // EngineRuntimeJoinFiltersTest checks that the flag sets per-row filters on probe scans
    Optimization.RowJoinFilters -> "Changes which rows the probe scans emit, not the plan",
    // RankFilterRowsTest checks the estimates. TPC-DS q44 already builds on its rankings at SF0.1;
    // the toggle flips its build side at SF10
    Optimization.RankFilterRows ->
      "Changes TPC-DS q44's join order at SF10, not at the golden plans' SF0.1",
    // SampledStringDistinctTest checks the join order; golden plans' string columns all have counts
    Optimization.SampledStringDistinct ->
      "Changes join order only over string keys of files past 1M rows (TPC-DS q85 at SF100)",
    // FairTaskQueueTest and ThreadPoolRunnerFairTest check the scheduling
    Optimization.FairTaskScheduling -> "Changes which query's pool task runs next, not the plan",
    Optimization.FairCoordinators   ->
      "Changes which query's coordinator task runs next, not the plan",
    // RemoteWaitTest checks the threads, and RemoteDatasetScanTest that the flag reaches them
    Optimization.LendRemoteWaits -> "Changes how many remote reads are in flight, not the plan",
    // AggSpillTest checks that the flag keeps a spilling aggregation's input in memory
    Optimization.SpillAggregation ->
      "Changes whether aggregations past the spill threshold spill their input, not the plan",
    // PartitionedAggOpTest checks that a spilled partition's rows reach several partitions
    Optimization.SpilledRoutingRemix ->
      "Changes which partition task aggregates a spilled partition's rows, not the plan",
    // AggSpillTest checks that a spilling aggregation writes fewer rows with it
    Optimization.MergeSpilledPartials ->
      "Changes which rows a spilling aggregation writes, not the plan",
    // SpilledGroupFilterTest checks which groups a spilled aggregation emits
    Optimization.FilterSpilledGroups ->
      "Changes which groups a spilled aggregation emits below a filter, not the plan",
    // AggSpillTest checks that an aggregation whose routed copy doesn't fit spills its input
    Optimization.CountAggRouting ->
      "Changes whether aggregations reserve their routed copy and spill, not the plan",
    // PartitionedAggOpTest checks that a buffered deferred batch is gathered
    Optimization.CompactBufferedAggInput ->
      "Changes when an aggregation gathers its buffered input, not the plan",
    // JoinSpillTest checks that the flag keeps a spilling join's build in memory
    Optimization.SpillJoin ->
      "Changes whether join builds past the spill threshold spill partitions, not the plan",
    // SpillThresholdTest checks the default threshold with and without the flag
    Optimization.SpillHeadroom -> "Changes the default spill threshold, not the plan",
    // SortSpillTest checks that the flag keeps a spilling sort's input in memory
    Optimization.SpillSort ->
      "Changes whether sorts past the spill threshold write sorted runs, not the plan",
    // WindowSpillTest checks that the flag keeps a spilling window's input in memory
    Optimization.SpillWindow ->
      "Changes whether windows past the spill threshold spill their input, not the plan",
    // MemoryAccountingTest checks that shared results return their memory after their last reader
    Optimization.ReleaseCTEResults ->
      "Changes when shared CTE results drop their rows, not the plan",
    // CTESpillTest checks spilled results against in-memory runs
    Optimization.SpillCTEResults ->
      "Changes whether shared CTE results past the spill threshold go to a file, not the plan",
    // SpillBlocksTest and AggSpillTest check the spilled rows and bytes with and without the flag
    Optimization.Latin1SpillStrings -> "Changes how spill files hold strings, not the plan",
    // CTESpillTest checks the encoded rows on one thread and on several
    Optimization.ParallelSharedSpill ->
      "Changes which thread encodes a spilled shared result, not the plan",
    // ScanDecodeBudgetTest checks that the flag lets every part run at once
    Optimization.BoundScanDecode -> "Changes how many scan parts decode at once, not the plan",
    // PartOutputSpillTest checks the rows with and without the flag
    Optimization.SpillPartOutput -> "Changes whether part outputs count and spill, not the plan",
    // EngineConcurrentJoinBuildsTest checks the order of the builds
    Optimization.BreakerBuildsFirst -> "Changes the order in which join builds run, not the plan",
    // RowKeyFilterTest checks the bitmap past MaxKeys
    Optimization.LargeBuildRowFilter ->
      "Changes which per-row filter a large join build sets, not the plan",
    // RowKeyFilterTest and LargeBuildBloomTest check the Bloom filter past MaxKeys
    Optimization.LargeBuildBloomFilter ->
      "Changes which per-row filter a large join build sets, not the plan",
    // JoinSpillTest checks spilled joins with and without the Bloom filter
    Optimization.SpillJoinProbeBloom ->
      "Changes which probe rows of a spilled join go to files, not the plan",
    // BloomFillTest checks the filter's bits against the serial fill's
    Optimization.SpillBloomParallelFill ->
      "Changes which threads fill a spilled build's Bloom filter, not the plan",
    // SpilledBuildTest checks the spilled build's filters
    Optimization.SpilledBuildRowFilter ->
      "Changes which per-row filter a spilled join build sets, not the plan",
    // SpilledBuildTest checks what a second build gets meanwhile
    Optimization.ReleaseInputBeforeSpill ->
      "Changes when a refused join build returns its reservation, not the plan",
    // SpilledBuildTest checks which builds return to memory
    Optimization.UnspillUnevictedBuild ->
      "Changes which join builds count as spilled, not the plan",
    // BoundedHashJoinTest checks the rows and how many are marked
    Optimization.MarkJoinKeysOnce -> "Changes how a semi join marks its build rows, not the plan",
    // JoinSpillTest checks the stages' rows, tasks and order
    Optimization.ParallelSpillStages ->
      "Changes which threads join spilled partitions, not the plan",
    // JoinSpillTest checks that split spill tails build their partitions without hanging
    Optimization.SpillTailLocalBuilds ->
      "Changes which threads build spilled partitions' joins, not the plan",
    // BoundedHashJoinTest checks the output batches with and without the flag
    Optimization.BoundHashJoins -> "Changes the size of hash joins' output batches, not the plan",
    // StageCutterTest checks the stages with and without each of these
    Optimization.DistributedBroadcastJoins ->
      "Only the stage cut of a distributed query reads it, not the local plan",
    Optimization.DistributedPartialAggregation ->
      "Only the stage cut of a distributed query reads it, not the local plan",
    Optimization.DistributedDistinctAggs ->
      "Only the stage cut of a distributed query reads it, not the local plan",
    Optimization.DistributedPartialLimits ->
      "Only the stage cut of a distributed query reads it, not the local plan",
    // VectorIndexClusterTest checks the rows with and without it
    Optimization.DistributedNearestIndex ->
      "Only the stage cut of a distributed query reads it, not the local plan",
    Optimization.DistributedExchangeColumnPruning ->
      "Only the stage cut of a distributed query reads it, not the local plan",
    Optimization.DistributedFilteredBroadcast ->
      "Only the stage cut of a distributed query reads it, not the local plan",
    // LocalClusterReplanTest forces each rewrite and checks the rows with and without it
    Optimization.DistributedAdaptiveBroadcast ->
      "Only a distributed query's stage cut and coordinator read it, not the local plan",
    Optimization.DistributedAdaptiveBuckets ->
      "Only a distributed query's coordinator reads it, not the local plan",
    // StageCutterTest checks the stages, LocalClusterConformanceTest the rows with it off
    Optimization.DistributedSharedStages ->
      "Only the stage cut of a distributed query reads it, not the local plan",
    // LocalClusterConformanceTest checks the rows with it on and off
    Optimization.DistributedJoinFilters ->
      "Only a distributed query's coordinator reads it, not the local plan",
    // LocalClusterSpillTest runs queries with and without it
    Optimization.DistributedExchangeSpill ->
      "Only a distributed query's workers read it, not the local plan",
    // ClusterOptionsTest checks the sizes with and without it
    Optimization.DistributedSizedTasks ->
      "Only a distributed query's coordinator and workers read it, not the local plan",
    // ExchangeSourceTest and LocalClusterTest read exchanges with and without it
    Optimization.DistributedParallelExchangeReads ->
      "Only a distributed query's workers read it, not the local plan",
    // ClusterModeTest runs queries with and without it
    Optimization.DistributedModeSelection ->
      "Only a cluster's accelerator reads it, not the local plan",
    // ClusterModeTest runs a query that failed before with and without it
    Optimization.DistributedLearnedModes ->
      "Only a cluster's accelerator reads it, not the local plan",
    // ClusterRaceTest races queries with and without it
    Optimization.DistributedRaceLocal ->
      "Only a cluster's accelerator reads it, not the local plan",
    // LocalClusterReplanTest splits a hot right-side bucket and checks the rows with it on and off
    Optimization.DistributedSkewJoin ->
      "Only a distributed query's coordinator reads it, not the local plan",
    // LocalClusterReplanTest runs queries with and without it
    Optimization.DistributedVerifiedBroadcast ->
      "Only a distributed query's coordinator reads it, not the local plan",
    // LocalClusterReplanTest switches a left build with it on and off
    Optimization.DistributedVerifiedBroadcastLeft ->
      "Only a distributed query's coordinator reads it, not the local plan",
    // ExchangeBufferTest writes the same pages with it on and off
    Optimization.DistributedExchangeScatter ->
      "Only a distributed query's workers read it, not the local plan",
    // StageCutterTest cuts a left build with it on and off
    Optimization.DistributedWorkerSizedBroadcast ->
      "Only a distributed query's coordinator reads it, not the local plan",
    // StageCutterTest cuts a build of a small table with it on and off
    Optimization.DistributedSmallSourceBroadcast ->
      "Only a distributed query's coordinator reads it, not the local plan",
    // ClusterRemoteFilesTest plans scans of remote files with it on and off
    Optimization.DistributedRemoteFiles ->
      "Only a distributed query's coordinator reads it, not the local plan",
    // ClusterLocalFilesTest runs queries whose files change, with it on and off
    Optimization.DistributedLocalVersions ->
      "Only a distributed query's coordinator reads it, not the local plan",
    // ClusterWarehouseTablesTest plans scans of warehouse tables with it on and off
    Optimization.DistributedWarehouseTables ->
      "Only a distributed query's planner reads it, not the local plan",
    // ClusterFolderWriteTest writes with it on and off
    Optimization.DistributedWrites -> "Only a statement on a cluster reads it, not the local plan",
    // ClusterLogTablesTest plans L-Store scans with it on and off
    Optimization.DistributedLStoreTables ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedSharedTaskSources ->
      "Only a distributed query's workers read it, not the local plan",
    // LocalExchangeSpoolTest reads pages back with it on and off, and from many threads
    Optimization.DistributedConcurrentSpoolReads ->
      "Only a distributed query's workers read it, not the local plan",
    // SharedScanSplitsTest selects a shared folder's row groups once and checks the parts
    Optimization.DistributedSharedScanSplits ->
      "Only a distributed query's workers read it, not the local plan",
    // JoinFiltersTest filters a probe stage by a Bloom filter, and LocalClusterTest runs one
    Optimization.DistributedBloomJoinFilters ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedLargeJoinBlooms ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedStageOrderLeases ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedWorkerSharedBlooms ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedScalarSubqueryJoins ->
      "Only a planner with a cluster accelerator reads it, not the local plan",
    Optimization.DistributedSharedSubplans ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedCTEReaderFilters ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedPartitionedCTEBuilds ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedBuildFirstLeases ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedFairLeases ->
      "Only a cluster's coordinator reads it, not the local plan",
    Optimization.DistributedHavingBuildFilters ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedLocalPageReads ->
      "Only an HTTP cluster's worker processes read it, not the local plan",
    // ClusterHttpDelayTest and ClusterTlsTest read answers with and without it
    Optimization.DistributedBlockingPageReads ->
      "Only an HTTP cluster's worker processes read it, not the local plan",
    Optimization.DistributedBroadcastProbeCheck ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedLargeRequestWrites ->
      "Only an HTTP cluster's worker processes read it, not the local plan",
    Optimization.DistributedCopartitionedJoins ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedLargeTaskInputs ->
      "Only a distributed query's coordinator reads it, not the local plan",
    Optimization.DistributedPackedBlooms ->
      "Only an HTTP cluster's worker processes read it, not the local plan",
    // JoinFiltersTest compares the filters with and without it
    Optimization.DistributedSparseBlooms ->
      "Only a cluster's workers and coordinator read it, not the local plan",
    Optimization.DistributedProvisionalJoinFilters ->
      "Only a distributed query's coordinator reads it, not the local plan",
    // LocalClusterTest filters a broadcast candidate's probe with the flag on and off
    Optimization.DistributedCandidateJoinFilters ->
      "Only a distributed query's coordinator reads it, not the local plan",
    // NestedLoopJoinTest checks the output batches with and without the flag
    Optimization.BoundNestedLoops ->
      "Changes the size of nested-loop joins' output batches, not the plan",
    // RangeJoinIndexTest checks the rows with and without it
    Optimization.RangeJoinIndex -> "No TPC-H or TPC-DS join has only inequalities",
    // RangeJoinIndexTest and EngineRangeJoinTest check the rows with and without it
    Optimization.RangeJoinExpressions -> "No TPC-H or TPC-DS join has only inequalities",
    // SliceRangeJoinProbesTest and EngineRangeJoinTest check the row ranges, with the same rows
    Optimization.SliceRangeJoinProbes ->
      "Changes how a range join's probe input is split into tasks, not the plan",
    // EnginePushScanFiltersTest checks the keyed scan's filter, and OltpSourceQueryTest (runner)
    // the rows read with and without it
    Optimization.KeyRangeScans -> "No TPC-H or TPC-DS table is a keyed (OLTP) table",
    // OltpMirrorQueryTest (runner) checks the rows read with and without it
    Optimization.OltpMirrorScans -> "No TPC-H or TPC-DS table is a keyed (OLTP) table",
    // RemoteKeyFilterTest (runner) checks the rows read with and without it
    Optimization.RemoteKeyFilters ->
      "Only remote parts of federated statements take build keys; no golden plan has one",
    // RemoteKeyFilterTest (runner) checks the rows read with and without it
    Optimization.RemoteStringKeyFilters ->
      "Only remote parts of federated statements take string build keys; no golden plan has one",
    // KeyedJoinFilterTest (runner) checks the rows read with and without it
    Optimization.KeyedJoinFilters -> "No TPC-H or TPC-DS table is a keyed (OLTP) table",
    // RemoteDatasetScanTest checks the scans and rows with and without it
    Optimization.RemoteFileScans ->
      "Only remote globs and Iceberg tables read by row groups; no golden plan has one",
    // SmallReadsTest checks the rows and what is read with and without it
    Optimization.LimitFirstParts -> "Changes how many parts a limit reads at once, not the plan",
    // EngineParallelRowInputsTest checks the plans and the rows with and without it
    Optimization.ParallelRowInputs ->
      "No golden TPC-H or TPC-DS plan has an unnest, an ASOF join, or a table function",
    // SmallReadsTest checks the rows and what is read with and without it
    Optimization.RowCountScans ->
      "No golden TPC-H or TPC-DS plan has a scan that nothing reads a column of",
    // SmallReadsTest checks the rows and what is read with and without it
    Optimization.FooterMinMax ->
      "No golden TPC-H or TPC-DS plan has only the min or max of an unfiltered table",
    // ConnectedComponentsOpTest and ConnectedComponentsQueryTest check both algorithms' rows
    Optimization.UnionFindComponents ->
      "Changes how connected_components computes, not the plan; no TPC-H or TPC-DS query has one",
    // ConnectedComponentsOpTest checks the parallel ids' rows
    Optimization.ParallelConnectedComponents ->
      "Changes how connected_components computes; no TPC-H or TPC-DS query has one",
    // EngineBoundExprSimplifierTest checks its scan filters and rows
    Optimization.UnwrapDateCasts ->
      "The golden-plan TPC-H and TPC-DS queries compare dates with date literals",
    // ReachableQueryTest checks the plan and the rows with and without it
    Optimization.ReachableSeeds ->
      "Changes where reachable applies a filter on origin; no TPC-H or TPC-DS query has one",
    // ReachableOpTest checks the parallel searches' rows
    Optimization.ParallelReachable ->
      "Changes how reachable computes; no TPC-H or TPC-DS query has one",
    // SearchQueryPlanTest checks the rows and scores with and without them
    Optimization.ParallelSearch  -> "Changes how search computes; no TPC-H or TPC-DS query has one",
    Optimization.SearchTextIndex -> "Changes how search computes; no TPC-H or TPC-DS query has one",
    Optimization.SearchTopK      ->
      "Changes what search returns to a sort; no TPC-H or TPC-DS query has one",
    // EngineNearestTest checks the rows of several parts with and without it
    Optimization.ParallelNearest ->
      "Changes how nearest computes; no TPC-H or TPC-DS query has one",
    // VectorIndexesTest checks the rows with and without it
    Optimization.NearestVectorIndex ->
      "Changes how nearest computes; no TPC-H or TPC-DS query has one"
  )

  /**
    * Optimizations of [[noPlanChange]] that do rewrite or order plans, though not the TPC-H or
    * TPC-DS plans of the golden scales: spec/basic has plans that some of them change
    */
  private val changesOtherPlans: Set[Optimization] = Set(
    Optimization.KeyRangeScans,
    Optimization.CountJoinDuplicates,
    Optimization.CollapseWindowFrames,
    Optimization.WindowPartitionFilters,
    Optimization.WindowSemiJoins,
    Optimization.ReduceWindowKeys,
    Optimization.WindowTopNPrefix,
    Optimization.EagerJoinOrder,
    Optimization.LateColumns,
    Optimization.PruneAggregates,
    Optimization.RowCountScans,
    Optimization.FooterMinMax,
    Optimization.ReplanCTEBodies,
    Optimization.RankFilterRows,
    Optimization.SampledStringDistinct,
    Optimization.PartitionProbeScanCost,
    Optimization.RangeJoinIndex,
    Optimization.RangeJoinExpressions
  )

  /** Optimizations of how operators execute, which no plan shows */
  private val executionOnly: Set[Optimization] = noPlanChange.keySet -- changesOtherPlans

  /**
    * The rows and columns of a grid of the optimizations in [[noPlanChange]], also those of
    * [[changesOtherPlans]], which may change no plan of the two suites. Two of them share at most
    * one group, so for any pair there is a group with the first off and the second on
    */
  private val executionGroups: Seq[Set[Optimization]] =
    val all  = Optimization.values.toIndexedSeq.filter(noPlanChange.contains)
    val side = math.ceil(math.sqrt(all.size)).toInt
    val grid = all.zipWithIndex
    grid.groupMap((_, i) => i / side)(_._1).toSeq.sortBy(_._1).map(_._2.toSet) ++
      grid.groupMap((_, i) => i % side)(_._1).toSeq.sortBy(_._1).map(_._2.toSet)

  override def afterAll: Unit =
    basic.close()
    tpch.close()
    plans.close()

  test("find the queries whose plans change") {
    val off = OptimizerOptions().withDisabled(Optimization.PruneColumns)
    (basic.numChanged(off) >= 60) shouldBe true
    (tpch.numChanged(off) >= 20) shouldBe true
  }

  for (group, i) <- executionGroups.zipWithIndex do
    test(
      s"spec/basic and spec/tpch without group ${i}: ${group
          .map(_.name)
          .toSeq
          .sorted
          .mkString(", ")}"
    ) {
      val options = OptimizerOptions().withDisabled(group.toSeq*)
      basic.checkAll(options, Set.empty)
      tpch.checkAll(options, Set.empty)
    }

  test("turn every optimization of no changed plan off, with any other one on") {
    for
      a <- noPlanChange.keySet
      b <- noPlanChange.keySet
      if a != b
    do
      executionGroups.exists(g => g.contains(a) && !g.contains(b)) shouldBe true
  }

  for o <- Optimization.values do
    val options = OptimizerOptions().withDisabled(o)
    val tooSlow = tpchTooSlow.getOrElse(o, Set.empty)

    if VerificationMode.runAll then
      test(s"spec/basic without ${o.name}") {
        basic.checkAll(options, Set.empty)
      }

      test(s"spec/tpch without ${o.name}") {
        tpch.checkAll(options, tooSlow)
      }
    else if !executionOnly.contains(o) then
      test(s"plans of spec/basic that change without ${o.name}") {
        basic.checkChanged(options, Set.empty)
      }

      test(s"plans of spec/tpch that change without ${o.name}") {
        tpch.checkChanged(options, tooSlow)
      }

    test(s"disabling ${o.name} changes some TPC-H or TPC-DS plan") {
      if TaskRunner.default.parallelism <= 1 && o == Optimization.Parallelize then
        ignore("Plans are not parallelized on one processor")
      noPlanChange.get(o).foreach(ignore(_))
      val base =
        if o == Optimization.PrefixLikeSelectivity then
          // Sampled string values estimate the prefix LIKEs of Parquet scans first
          OptimizerOptions().withDisabled(Optimization.StringValueSelectivity)
        else if o == Optimization.NestedGroupEstimates then
          // TPC-DS q65's nested aggregation reads its shared CTE's exact row count otherwise
          OptimizerOptions().withDisabled(Optimization.ShareDuplicateSubqueries)
        else if o == Optimization.LeftGroupKeySemiJoins then
          // TPC-H q20's aggregation is on the right of its join once probe scans are charged
          OptimizerOptions().withDisabled(
            Optimization.CountInSubqueries,
            Optimization.ProbeScanCost
          )
        else if withoutCountIn.contains(o) then
          OptimizerOptions().withDisabled(Optimization.CountInSubqueries)
        else
          OptimizerOptions()
      val checked = base.withValidatePlans(true)
      val changed = plans.differ(checked, checked.withDisabled(o))
      if !changed then
        fail(s"Disabling ${o.name} changed no plan: is the flag wired to the optimization?")
    }

  end for

end EngineOptimizerToggleTest
