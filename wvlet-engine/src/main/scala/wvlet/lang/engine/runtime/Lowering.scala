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
package wvlet.lang.engine.runtime

import wvlet.lang.engine.udf.UserTableFunctionOp
import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.KeyFilter
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.exec.*
import wvlet.lang.engine.plan.JoinOrderOptimizer
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.expr.AndExpr
import wvlet.lang.engine.expr.AsciiBytesKernel
import wvlet.lang.engine.expr.CastExpr
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.expr.DeferredNullChecks
import wvlet.lang.engine.expr.CompiledExpr
import wvlet.lang.engine.expr.FusedArith
import wvlet.lang.engine.expr.SubstringKernel
import wvlet.lang.engine.expr.IntegerTextBytes
import wvlet.lang.engine.expr.AsciiByteReaders
import wvlet.lang.engine.expr.Utf8Kernel
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.Planner
import wvlet.lang.engine.plan.ScanFilters
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.uni.cloud.parquet.ParquetFilter

import scala.collection.mutable

/**
  * Turns a [[RuntimePlan]] into physical operators: column ids become input positions. The physical
  * passes over operators (column pruning, parallelism) run afterwards, as for the recursive
  * planner.
  */
object Lowering:
  import RuntimePlan.*

  /**
    * Lower `p`. With `joinFilters`, hash joins whose unmatched probe rows are dropped give the
    * Parquet scans on their probe side the range of their build keys ([[RuntimeFilter]]), and with
    * `rowJoinFilters` a per-row test of their keys too ([[wvlet.lang.engine.exec.RowKeyFilter]]).
    * With `buildSideJoinFilters`, the filters also reach scans on the build sides of joins below
    * the probe side that keep the rows of that side ([[scanColumns]]). With `remoteKeyFilters`,
    * they also reach scans of sources that take the build keys ([[TableSource.takesKeyFilters]])
    * when the build is small ([[remoteKeys]]); with `remoteStringKeyFilters`, so do string keys, to
    * the string columns such sources take ([[TableSource.takesStringKeys]]). With
    * `keyedJoinFilters`, both reach scans of keyed tables ([[TableSource.takesKeyRanges]]) from a
    * build of any size. With `inSet`, p's consumer reads only its distinct rows
    * ([[ReduceSemiJoins.childContexts]]). With `footerCache`, Parquet scans reuse cached footers
    * ([[wvlet.lang.engine.catalog.ParquetFooterCache]]). With `windowTopN`, a filter bounding the
    * rank of a window keeps only the top rows of each partition ([[WindowOp.topNOf]]). With
    * `windowKernels`, running window aggregates fold primitive values
    * ([[WindowOp.runningPrimitive]]). With `windowSortKernels`, window partitions ordered by one
    * integer or date key sort packed longs ([[WindowOp.sortByPrimitiveKey]]). With
    * `scanRowFilters`, the conjuncts of a filter over a scan that its source evaluates exactly move
    * into the scan's row filter ([[ScanOp.rowFilter]]); with `selectiveRowFilters`, only when they
    * are estimated to keep at most [[ScanFilters.MaxRowFilterSelectivity]] of its rows, or
    * [[ScanFilters.MaxListRowFilterSelectivity]] with `listScanRowFilters` when it reads a list.
    * With `dictionaryCodes`, Parquet strings decoded from a dictionary carry their codes
    * ([[ScanOp.dictionaryCodes]]); with `dictionaryEntries`, such rows are read as their dictionary
    * entries only ([[ScanOp.dictionaryEntries]]); with `lazyStrings`, such vectors hold only their
    * codes and entries ([[ScanOp.lazyStrings]]); with `plainStringBytes`, PLAIN strings are held as
    * their bytes ([[ScanOp.plainStringBytes]]), and with `flatFloatLists`, lists of floats as
    * primitive arrays ([[ScanOp.flatFloatLists]]). With `maskedCaseWhen`, a CASE of one WHEN
    * without ELSE masks its THEN vector ([[MaskCaseWhen]]). With `windowSharePartitions`, window
    * calls with the same PARTITION BY and ORDER BY are partitioned and sorted once
    * ([[WindowOp.callGroups]]). With `constCaseSelect`, a CASE of one WHEN with constant THEN and
    * ELSE picks one per row ([[MaskCaseWhen]]). With `caseLookup`, a CASE whose conditions test one
    * operand for equality with constants looks each row's branch up in a table ([[MaskCaseWhen]]).
    * With `caseAggFilters`, an aggregate of a CASE of one WHEN without ELSE aggregates its THEN
    * value with the condition as FILTER ([[CaseAggFilters]]). With `dictionaryAggFilters`,
    * aggregate FILTERs over one string column run once per dictionary entry
    * ([[AggCall.dictionaryFilter]]); with `routedAggFilters`, several such FILTERs over one column
    * route each row by its code in one pass ([[AggCall.routedFilter]]). With `byteMinMax`, MIN and
    * MAX compare rows held as bytes in place ([[AggCall.byteMinMax]]). With `substringInLists`,
    * `substring(s, k, n) IN (strings)` compares string regions with the values
    * ([[SubstringInLists]]). With `windowTopNStream`, a window under a rank bound keeps each input
    * chunk's top rows as it reads them ([[wvlet.lang.engine.exec.WindowTopN.keepTop]]). With
    * `valueSelectivity`, the row-filter gate estimates string conjuncts from the source's sampled
    * values ([[ScanFilters.valueSelectivity]]). With `columnImpliedRowFilters`, a row filter also
    * takes the per-column filters implied by a multi-column `or` conjunct
    * ([[ScanFilters.columnImplied]]). With `deferredNullChecks`, IS NULL of a column not gathered
    * yet reads the column's positions and source nulls ([[DeferredNullChecks]]). With
    * `fusedDecimalArith`, decimal `x * (c ± y)` computes in one loop ([[FuseDecimalArith]]). With
    * `fusedArith`, numeric operator trees of projections and filters evaluate in one pass per
    * batch, after common subexpressions are shared ([[FusedArith]]). With `compiledExprs`, the
    * expressions of projections and filters compile into programs over chunk-sized registers
    * instead, after common subexpressions are shared ([[CompiledExpr]])
    */
  def apply(
      p: RuntimePlan,
      joinFilters: Boolean = false,
      rowJoinFilters: Boolean = false,
      buildSideJoinFilters: Boolean = false,
      remoteKeyFilters: Boolean = false,
      remoteStringKeyFilters: Boolean = false,
      keyedJoinFilters: Boolean = false,
      presizeAggs: Boolean = false,
      inSet: Boolean = false,
      accelerator: Option[PlanAccelerator] = None,
      estimates: Option[OptimizerOptions] = None,
      footerCache: Boolean = false,
      windowTopN: Boolean = false,
      windowKernels: Boolean = false,
      commonSubexpressions: Boolean = false,
      foldConstants: Boolean = false,
      windowSortKernels: Boolean = false,
      scanRowFilters: Boolean = false,
      dictionaryCodes: Boolean = false,
      dictionaryEntries: Boolean = false,
      lazyStrings: Boolean = false,
      plainStringBytes: Boolean = false,
      flatFloatLists: Boolean = false,
      selectiveRowFilters: Boolean = false,
      listScanRowFilters: Boolean = false,
      maskedCaseWhen: Boolean = false,
      windowSharePartitions: Boolean = false,
      constCaseSelect: Boolean = false,
      caseLookup: Boolean = false,
      caseAggFilters: Boolean = false,
      dictionaryAggFilters: Boolean = false,
      routedAggFilters: Boolean = false,
      byteMinMax: Boolean = false,
      substringInLists: Boolean = false,
      windowTopNStream: Boolean = false,
      windowTopNPrefix: Boolean = false,
      valueSelectivity: Boolean = false,
      columnImpliedRowFilters: Boolean = false,
      deferredNullChecks: Boolean = false,
      fusedDecimalArith: Boolean = false,
      fusedArith: Boolean = false,
      compiledExprs: Boolean = false,
      semiAntiOneProbe: Boolean = false,
      cseHashedKeys: Boolean = false,
      cseFunctionIds: Boolean = false,
      vectorSubstring: Boolean = false,
      vectorUtf8: Boolean = false,
      integerTextBytes: Boolean = false,
      asciiByteReaders: Boolean = false,
      concatBytes: Boolean = false,
      substringBytes: Boolean = false,
      caseMapBytes: Boolean = false,
      mergeJoin: Boolean = false,
      mergeAnyKey: Boolean = false,
      mergeMinBuildRows: Double = MergeJoinOp.MinBuildRows,
      rangeJoins: Boolean = false,
      rangeJoinExpressions: Boolean = false
  ): Operator =
    val l = Lower(
      joinFilters,
      rowJoinFilters,
      buildSideJoinFilters,
      remoteKeyFilters,
      remoteStringKeyFilters,
      keyedJoinFilters,
      presizeAggs,
      accelerator,
      estimates,
      footerCache,
      windowTopN,
      windowKernels,
      commonSubexpressions,
      foldConstants,
      windowSortKernels,
      scanRowFilters,
      dictionaryCodes,
      dictionaryEntries,
      lazyStrings,
      plainStringBytes,
      flatFloatLists,
      selectiveRowFilters,
      listScanRowFilters,
      maskedCaseWhen,
      windowSharePartitions,
      constCaseSelect,
      caseLookup,
      caseAggFilters,
      dictionaryAggFilters,
      routedAggFilters,
      byteMinMax,
      substringInLists,
      windowTopNStream,
      windowTopNPrefix,
      valueSelectivity,
      columnImpliedRowFilters,
      deferredNullChecks,
      fusedDecimalArith,
      fusedArith,
      compiledExprs,
      semiAntiOneProbe,
      cseHashedKeys,
      cseFunctionIds,
      vectorSubstring,
      vectorUtf8,
      integerTextBytes,
      asciiByteReaders,
      concatBytes,
      substringBytes,
      caseMapBytes,
      mergeJoin,
      mergeAnyKey,
      mergeMinBuildRows,
      rangeJoins,
      rangeJoinExpressions
    )
    if inSet then
      l.markInSet(p)
    l.lower(p)

  end apply

  /**
    * The group table size of an aggregation of p by `keys`, from [[Stats.groups]]: 0 when unknown
    */
  def expectedGroups(p: RuntimePlan, keys: Seq[BExpr]): Int =
    if keys.isEmpty then
      0
    else
      Stats
        .groups(p, keys.map(_.expr))
        .map(g => math.min(g, GroupTable.MaxPresizeGroups.toDouble).toInt)
        .getOrElse(0)

  private class Lower(
      joinFilters: Boolean,
      rowJoinFilters: Boolean,
      buildSideJoinFilters: Boolean,
      remoteKeyFilters: Boolean,
      remoteStringKeyFilters: Boolean,
      keyedJoinFilters: Boolean,
      presizeAggs: Boolean,
      accelerator: Option[PlanAccelerator],
      // Set for a profiled query: record the expected rows of each operator
      estimates: Option[OptimizerOptions],
      footerCache: Boolean,
      windowTopN: Boolean,
      windowKernels: Boolean,
      commonSubexpressions: Boolean,
      foldConstants: Boolean,
      windowSortKernels: Boolean,
      scanRowFilters: Boolean,
      dictionaryCodes: Boolean,
      dictionaryEntries: Boolean,
      lazyStrings: Boolean,
      plainStringBytes: Boolean,
      flatFloatLists: Boolean,
      selectiveRowFilters: Boolean,
      listScanRowFilters: Boolean,
      maskedCaseWhen: Boolean,
      windowSharePartitions: Boolean,
      constCaseSelect: Boolean,
      caseLookup: Boolean,
      caseAggFilters: Boolean,
      dictionaryAggFilters: Boolean,
      routedAggFilters: Boolean,
      byteMinMax: Boolean,
      substringInLists: Boolean,
      windowTopNStream: Boolean,
      windowTopNPrefix: Boolean,
      valueSelectivity: Boolean,
      columnImpliedRowFilters: Boolean,
      deferredNullChecks: Boolean,
      fusedDecimalArith: Boolean,
      fusedArith: Boolean,
      compiledExprs: Boolean,
      semiAntiOneProbe: Boolean,
      cseHashedKeys: Boolean,
      cseFunctionIds: Boolean,
      vectorSubstring: Boolean,
      vectorUtf8: Boolean,
      integerTextBytes: Boolean,
      asciiByteReaders: Boolean,
      concatBytes: Boolean,
      substringBytes: Boolean,
      caseMapBytes: Boolean,
      mergeJoin: Boolean,
      mergeAnyKey: Boolean,
      mergeMinBuildRows: Double,
      rangeJoins: Boolean,
      rangeJoinExpressions: Boolean
  ):
    // Filters for the scans not lowered yet, by the id of the column they filter
    private val pending = mutable.Map.empty[Int, List[RuntimeFilter]]
    // The nodes not lowered yet that are in a duplicate-insensitive context, set by their parent
    // ([[ReduceSemiJoins.childContexts]]), so that shared CTE readers report it
    private val setNodes = java.util.IdentityHashMap[RuntimePlan, Boolean]()
    // Windows under a rank bound: lowered without shared subexpressions, which would wrap the
    // WindowOp that takes the bound in a projection
    private val topNWindows = java.util.IdentityHashMap[RuntimePlan, Boolean]()
    // The searches below a sort by their score, and the sort's limit
    private val searchTops = java.util.IdentityHashMap[RuntimePlan, java.lang.Long]()

    /** Lower p as read only for its distinct rows */
    def markInSet(p: RuntimePlan): Unit = setNodes.put(p, true)

    def lower(p: RuntimePlan): Operator =
      val inSet = setNodes.getOrDefault(p, false)
      val kids  = p.children
      if kids.nonEmpty then
        val contexts = ReduceSemiJoins.childContexts(p, inSet)
        kids
          .indices
          .foreach { i =>
            // A node read twice is in such a context only if both reads are
            val c = contexts(i) && setNodes.getOrDefault(kids(i), true)
            setNodes.put(kids(i), c)
          }
      // An accelerator takes the whole subtree, or none of it; its CPU fallback lowers p alone
      accelerator.flatMap(
        _.accelerate(
          p,
          q =>
            Lowering(
              q,
              presizeAggs = presizeAggs,
              inSet = inSet,
              footerCache = footerCache,
              commonSubexpressions = commonSubexpressions,
              cseHashedKeys = cseHashedKeys,
              cseFunctionIds = cseFunctionIds,
              foldConstants = foldConstants,
              scanRowFilters = scanRowFilters,
              dictionaryCodes = dictionaryCodes,
              dictionaryEntries = dictionaryEntries,
              lazyStrings = lazyStrings,
              plainStringBytes = plainStringBytes,
              flatFloatLists = flatFloatLists,
              selectiveRowFilters = selectiveRowFilters,
              listScanRowFilters = listScanRowFilters,
              maskedCaseWhen = maskedCaseWhen,
              constCaseSelect = constCaseSelect,
              caseLookup = caseLookup,
              caseAggFilters = caseAggFilters,
              dictionaryAggFilters = dictionaryAggFilters,
              routedAggFilters = routedAggFilters,
              byteMinMax = byteMinMax,
              substringInLists = substringInLists,
              vectorSubstring = vectorSubstring,
              vectorUtf8 = vectorUtf8,
              integerTextBytes = integerTextBytes,
              asciiByteReaders = asciiByteReaders,
              concatBytes = concatBytes,
              substringBytes = substringBytes,
              caseMapBytes = caseMapBytes,
              valueSelectivity = valueSelectivity,
              columnImpliedRowFilters = columnImpliedRowFilters,
              deferredNullChecks = deferredNullChecks
            )
        )
      ) match
        case Some(op) =>
          op
        case None =>
          val op = lowerNode(p, inSet)
          estimates.foreach { options =>
            if op.stats != null then
              QueryProfile
                .current
                .estimate(Stats.expectedRows(p, options))
                .foreach(op.stats.estimatedRows = _)
          }
          op
      end match

    end lower

    /**
      * A bound expression over an input whose column of id `i` is at `pos(i)`, folded if enabled.
      * `compiled`: a projection's, filter's, aggregate's, or window's, whose operator trees
      * `compiledExprs` compiles without the special kernels' rewrites
      * ([[CompiledExpr.outsideCompiled]])
      */
    private def expr(e: BExpr, pos: Array[Int], compiled: Boolean = false): VExpr =
      val x      = e.lower(pos)
      val folded =
        if foldConstants then
          FoldConstants(x)
        else
          x
      val fused =
        if fusedDecimalArith then
          FuseDecimalArith(folded)
        else
          folded
      val masked = MaskCaseWhen(
        fused,
        mask = maskedCaseWhen,
        consts = constCaseSelect,
        lookup = caseLookup
      )
      val regions =
        if substringInLists then
          SubstringInLists(masked)
        else
          masked
      val producers =
        if compiled && compiledExprs then
          CompiledExpr.outsideCompiled(regions, specialKernels)
        else
          specialKernels(regions)
      if deferredNullChecks then
        DeferredNullChecks(producers)
      else
        producers

    end expr

    /** A sort or join key, its operator trees compiled with `compiledExprs` ([[CompiledExpr]]) */
    private def keyExpr(e: BExpr, pos: Array[Int]): VExpr =
      val x = e.lower(pos)
      if compiledExprs then
        CompiledExpr.rewrite(x)
      else
        x

    /** Calls evaluated by the special string and binary kernels, where enabled */
    private def specialKernels(e: VExpr): VExpr =
      val substrings =
        if vectorSubstring then
          SubstringKernel.rewrite(e, bytes = substringBytes)
        else
          e
      val kernels =
        if vectorUtf8 then
          Utf8Kernel.rewrite(substrings)
        else
          substrings
      val texts =
        if integerTextBytes then
          IntegerTextBytes.rewrite(kernels)
        else
          kernels
      val readers =
        if asciiByteReaders then
          AsciiByteReaders.rewrite(texts)
        else
          texts
      AsciiBytesKernel.rewrite(readers, concat = concatBytes, caseMap = caseMapBytes)

    /**
      * The input with the common subexpressions of `exprs` appended ([[CommonSubexpressions]]), and
      * the expressions over it. With `fuse`, they compile with `compiledExprs` ([[CompiledExpr]]),
      * below the top-level ANDs and ORs of a `condition`; else their numeric operator trees are
      * fused with `fusedArith` ([[FusedArith]]). With `conditions` (an aggregate's or window's
      * inputs, true for a FILTER), they compile with `compiledExprs` only, a FILTER as a
      * `condition`, and the shared ones in programs ([[CompiledLayer]])
      */
    private def shared(
        input: Operator,
        exprs: IndexedSeq[VExpr],
        fuse: Boolean = false,
        condition: Boolean = false,
        conditions: IndexedSeq[Boolean] = null
    ): (Operator, IndexedSeq[VExpr]) =
      if conditions != null then
        if !compiledExprs then
          shared(input, exprs)
        else
          val (in, es) =
            if commonSubexpressions then
              CommonSubexpressions.share(
                input,
                exprs,
                cseHashedKeys,
                cseFunctionIds,
                CompiledExpr.rewrite,
                Some(identity),
                programs = true
              )
            else
              (input, exprs)
          (
            in,
            es.indices
              .map(i =>
                if conditions(i) then
                  CompiledExpr.rewriteCondition(es(i))
                else
                  CompiledExpr.rewrite(es(i))
              )
          )
      else
        sharedExprs(input, exprs, fuse, condition)

    private def sharedExprs(
        input: Operator,
        exprs: IndexedSeq[VExpr],
        fuse: Boolean,
        condition: Boolean
    ): (Operator, IndexedSeq[VExpr]) =
      val finish: VExpr => VExpr =
        if fuse && compiledExprs then
          CompiledExpr.rewrite
        else if fuse && fusedArith then
          FusedArith.rewrite
        else
          identity
      // Shared columns are computed by a projection; only the condition's own top-level ANDs and
      // ORs are left to Selection
      val finishRoot =
        Option.when(fuse && compiledExprs && condition)(CompiledExpr.rewriteCondition)
      if commonSubexpressions then
        CommonSubexpressions.share(
          input,
          exprs,
          cseHashedKeys,
          cseFunctionIds,
          finish,
          finishRoot,
          programs = fuse && compiledExprs,
          rootsInPrograms = fuse && compiledExprs && !condition,
          condition = condition
        )
      else
        (input, exprs.map(finishRoot.getOrElse(finish)))

    end sharedExprs

    /** Rows of `in` for which `cond` is true, with its common subexpressions computed once */
    private def filterOver(in: Operator, cond: VExpr): Operator =
      val (input, conds) = shared(in, IndexedSeq(cond), fuse = true, condition = true)
      if input eq in then
        FilterOp(in, conds.head)
      else
        // Without the shared columns
        FilterOp(input, conds.head, Array.range(0, in.schema.size))

    private def lowerNode(p: RuntimePlan, inSet: Boolean): Operator =
      p match
        case Scan(source, _, read, filter) =>
          ScanOp(source, p.schema, read, filter, scanFilters(p.output), footerCache)
            .withDictionaryCodes(dictionaryCodes)
            .withDictionaryEntries(dictionaryEntries)
            .withLazyStrings(lazyStrings)
            .withPlainStringBytes(plainStringBytes)
            .withFlatFloatLists(flatFloatLists)
        case Values(columns, rows) if columns.isEmpty && rows.size == 1 =>
          // One row without columns (a query without FROM), as the planner plans it
          SingleRowOp()
        case Values(_, rows) =>
          BatchesOp(p.schema, Seq(rows), "Values")
        case Filter(ref @ CTERef(cte, columns), cond, counts) =>
          // The reader reports its condition over the body's columns, which share positions
          val e      = cte.overBody(columns, cond.expr)
          val filter = JoinCondition(BExpr(e), PushDownFilters.remapCounts(cond.expr, e, counts))
          FilterOp(
            cte.reader(ref.schema, Some(filter), setNodes.getOrDefault(ref, false)),
            cond.lower(positions(ref))
          )
        case Filter(w: Window, cond, _) if windowTopN =>
          val filter = cond.lower(positions(w))
          topNWindows.put(w, true)
          val window =
            lower(w) match
              case op: WindowOp =>
                WindowOp(
                  op.child,
                  op.calls,
                  op.schema,
                  topN = WindowOp.topNOf(
                    op.calls,
                    op.child.schema.size,
                    filter,
                    prefix = windowTopNPrefix
                  ),
                  runningKernels = op.runningKernels,
                  sortKernels = op.sortKernels,
                  sharePartitions = op.sharePartitions,
                  streamTopN = windowTopNStream
                )
              case other =>
                other
          FilterOp(window, filter)
        case Filter(s: Scan, cond, _) if scanRowFilters && s.source.supportsRowFilter =>
          lower(s) match
            case scan: ScanOp =>
              val conds = ScanFilters.conjuncts(expr(cond, positions(s), compiled = true))
              val name  = (i: Int) => Some(scan.sourceColumnName(i)).filter(s.source.canRowFilterOn)
              val lists =
                listScanRowFilters && scan.schema.fields.exists(_.ptype.isInstanceOf[PType.ListT])
              val real =
                (i: Int) =>
                  Some(scan.sourceColumnName(i)).filter(c => lists && s.source.canCompareRealsOn(c))
              val (exactMoved, exactKept) = conds.partitionMap(c =>
                ScanFilters.exact(c, name, real).map(f => (c, f)).toLeft(c)
              )
              // A multi-column `or` stays in the engine when it implies per-column row filters
              val implied =
                if columnImpliedRowFilters then
                  conds.map(c => c -> ScanFilters.columnImplied(c)).filter(_._2.nonEmpty).toMap
                else
                  Map.empty[VExpr, List[VExpr]]
              val moved =
                exactMoved.filterNot((c, _) => implied.contains(c)) ++
                  implied
                    .values
                    .flatten
                    .flatMap(c => ScanFilters.exact(c, name, real).map(f => (c, f)))
              val kept = exactKept ++ exactMoved.map(_._1).filter(implied.contains)
              // Filter-first decode pays per row for the row filter and the selective gathers, and
              // saves only on the rows it drops: filters keeping many rows stay in the engine
              lazy val passRate = ScanFilters.estimatedSelectivity(
                moved.map(_._1),
                s.source,
                scan.sourceColumnName,
                valueSelectivity,
                ofLists = lists
              )
              val selective =
                !selectiveRowFilters || moved.isEmpty ||
                  passRate <= (
                    if lists then
                      ScanFilters.MaxListRowFilterSelectivity
                    else
                      ScanFilters.MaxRowFilterSelectivity
                  )
              if !selective then
                filterOver(scan, expr(cond, positions(s), compiled = true))
              else
                val in =
                  if moved.isEmpty then
                    scan
                  else
                    scan.withRowFilter(
                      ScanFilters.ordered(
                        moved,
                        s.source,
                        scan.sourceColumnName,
                        valueSelectivity,
                        ofLists = lists
                      ),
                      passRate
                    )
                kept.reduceOption(AndExpr(_, _)).map(filterOver(in, _)).getOrElse(in)
            case other =>
              filterOver(other, expr(cond, positions(s), compiled = true))
        case Filter(j @ Join(left, _, JoinKind.Cross, _, _, None, _), cond, _) if rangeJoins =>
          // The join planner makes an inner join on inequalities a filter over a cross join. The
          // join takes the conjuncts its index searches by, and the filter keeps the others
          val pos      = positions(j)
          val conds    = ScanFilters.conjuncts(cond.expr)
          val searched = RangeJoinIndex.searchedBy(
            conds.map(BExpr(_).lower(pos)),
            left.schema.size,
            rangeJoinExpressions
          )
          def allOf(es: List[VExpr]): Option[BExpr] = es.reduceOption(AndExpr(_, _)).map(BExpr(_))
          lower(j) match
            case x: NestedLoopJoinOp if x.cond.isEmpty && searched.positions.nonEmpty =>
              val (in, rest) = conds.zipWithIndex.partition((_, i) => searched.positions(i))
              val join       = NestedLoopJoinOp(
                x.left,
                x.right,
                allOf(in.map(_._1)).map(_.lower(pos)),
                JoinKind.Inner,
                x.schema
              ).withSearchOnly(searched.canThrow)
              if searched.canThrow then
                filterOver(join, expr(cond, pos, compiled = true))
              else
                allOf(rest.map(_._1)).fold(join)(c =>
                  filterOver(join, expr(c, pos, compiled = true))
                )
            case other =>
              filterOver(other, expr(cond, pos, compiled = true))
        case Filter(child, cond, _) =>
          filterOver(lower(child), expr(cond, positions(child), compiled = true))
        case Project(child, exprs, _) =>
          val pos         = positions(child)
          val (input, es) = shared(
            lower(child),
            exprs.map(expr(_, pos, compiled = true)),
            fuse = true
          )
          ProjectOp(input, es, p.schema)
        case Sort(child, keys, limit) =>
          val pos = positions(child)
          limit.foreach(k => topScores(child, keys).foreach(searchTops.put(_, k)))
          SortOp(lower(child), keys.map(k => k.lower(pos).copy(expr = keyExpr(k.expr, pos))), limit)
        case Limit(child, limit, offset) =>
          LimitOp(lower(child), limit, offset)
        case j: Join if semiAntiOneProbe && SemiAntiProbe.of(j).isDefined =>
          lowerFused(SemiAntiProbe.of(j).get)
        case j @ Join(left, right, kind, lk, rk, residual, _)
            if mergeJoin && MergeJoins.key(j, mergeAnyKey, mergeMinBuildRows).isDefined =>
          val k = MergeJoins.key(j, mergeAnyKey, mergeMinBuildRows).get
          // The merged pair first
          def merged(keys: IndexedSeq[BExpr], pos: Array[Int]) = (keys(k) +: keys.patch(k, Nil, 1))
            .map(keyExpr(_, pos))
          MergeJoinOp(
            lower(left),
            lower(right),
            merged(lk, positions(left)),
            merged(rk, positions(right)),
            kind,
            residual.map(_.lower(positions(j.inputs))),
            p.schema
          )
        case j @ Join(left, right, kind, lk, rk, residual, buildLeft) =>
          val lpos = positions(left)
          val rpos = positions(right)
          // Before lowering the probe side, whose scans take the filters
          val filters =
            if joinFilters then
              runtimeFilters(j)
            else
              Nil
          JoinOrderOptimizer.joinOp(
            lower(left),
            lower(right),
            kind,
            lk.map(keyExpr(_, lpos)),
            rk.map(keyExpr(_, rpos)),
            residual.map(_.lower(positions(j.inputs))),
            buildLeft,
            p.schema,
            filters
          )
        case AsOfJoin(left, right, kind, lk, rk, lv, rv, op) =>
          val lpos = positions(left)
          val rpos = positions(right)
          AsOfJoinOp(
            lower(left),
            lower(right),
            lk.map(keyExpr(_, lpos)),
            rk.map(keyExpr(_, rpos)),
            lv.lower(lpos),
            rv.lower(rpos),
            op,
            kind,
            p.schema
          )
        case Aggregate(child, keys, calls, _) =>
          val pos = positions(child)
          val ks  = keys.map(expr(_, pos, compiled = true))
          val cs  = calls.map { c =>
            val l = c
              .lower(pos)
              .copy(
                args = c.args.map(expr(_, pos, compiled = true)),
                filter = c.filter.map(expr(_, pos, compiled = true))
              )
            val c2 =
              if caseAggFilters then
                CaseAggFilters(l)
              else
                l
            c2.copy(
              dictionaryFilter = dictionaryAggFilters && c2.filter.nonEmpty,
              routedFilter = routedAggFilters && c2.filter.nonEmpty,
              byteMinMax = byteMinMax
            )
          }
          // Keys, then each call's arguments and filter
          val (input, es) = shared(
            lower(child),
            ks ++ cs.flatMap(c => c.args ++ c.filter),
            conditions =
              ks.map(_ => false) ++
                cs.flatMap(c => c.args.map(_ => false) ++ c.filter.map(_ => true))
          )
          val it     = es.iterator.drop(ks.size)
          val calls2 = cs.map { c =>
            val args = c.args.map(_ => it.next())
            c.copy(args = args, filter = c.filter.map(_ => it.next()))
          }
          HashAggOp(
            input,
            es.take(ks.size),
            calls2,
            p.schema,
            if presizeAggs then
              expectedGroups(child, keys)
            else
              0
          )
        case _: InnerJoins =>
          throw StatusCode
            .UNEXPECTED_STATE
            .newException(
              s"InnerJoins must be ordered by ReorderJoins before lowering:\n${p.explain}"
            )
        case Union(inputs, _) =>
          UnionAllOp(inputs.map(lower), p.schema)
        case SetOp(left, right, intersect, all, _) =>
          SetOpOp(lower(left), lower(right), intersect, all, p.schema)
        case Distinct(child) =>
          DistinctOp(lower(child))
        case Sample(child, SampleSize.Percentage(p, seed)) =>
          PercentageSampleOp(lower(child), p, seed)
        case Sample(child, SampleSize.Rows(n, seed)) =>
          SampleOp(lower(child), n, seed)
        case Components(child, src, dst, unionFind, parallel, _) =>
          val pos = positions(child)
          ConnectedComponentsOp(
            lower(child),
            expr(src, pos),
            expr(dst, pos),
            unionFind,
            p.schema,
            parallel
          )
        case Reach(child, src, dst, seed, maxDepth, parallel, columns) =>
          val pos = positions(child)
          ReachableOp(
            lower(child),
            expr(src, pos),
            expr(dst, pos),
            seed.map(s => expr(s, positions(columns.take(1)))),
            maxDepth,
            p.schema,
            parallel
          )
        case Window(child, calls, _) =>
          val pos = positions(child)
          val ws  = calls.map { c =>
            c.lower(pos)
              .copy(
                args = c.args.map(expr(_, pos, compiled = true)),
                partitionBy = c.partitionBy.map(expr(_, pos, compiled = true)),
                orderBy = c
                  .orderBy
                  .map(k => k.lower(pos).copy(expr = expr(k.expr, pos, compiled = true)))
              )
          }
          // Each call's arguments, partition keys, and sort keys
          val in          = lower(child)
          val exprs       = ws.flatMap(w => w.args ++ w.partitionBy ++ w.orderBy.map(_.expr))
          val (input, es) =
            if topNWindows.containsKey(p) then
              (
                in,
                if compiledExprs then
                  exprs.map(CompiledExpr.rewrite)
                else
                  exprs
              )
            else
              shared(in, exprs, conditions = exprs.map(_ => false))
          val it     = es.iterator
          val calls2 = ws.map { w =>
            w.copy(
              args = w.args.map(_ => it.next()),
              partitionBy = w.partitionBy.map(_ => it.next()),
              orderBy = w.orderBy.map(_.copy(expr = it.next()))
            )
          }
          if input eq in then
            WindowOp(
              in,
              calls2,
              p.schema,
              runningKernels = windowKernels,
              sortKernels = windowSortKernels,
              sharePartitions = windowSharePartitions
            )
          else
            // The window appends its results to its input: drop the shared columns after it
            val width  = in.schema.size
            val extra  = input.schema.size - width
            val result = p.schema.fields.drop(width)
            val w      = WindowOp(
              input,
              calls2,
              Schema(input.schema.fields ++ result),
              runningKernels = windowKernels,
              sortKernels = windowSortKernels,
              sharePartitions = windowSharePartitions
            )
            ProjectOp(
              w,
              p.schema
                .fields
                .indices
                .map { i =>
                  val j =
                    if i < width then
                      i
                    else
                      i + extra
                  ColRef(j, p.schema(i).ptype, p.schema(i).name)
                },
              p.schema
            )
          end if
        case Unnest(child, lists, keepInput, outer, _) =>
          val pos = positions(child)
          UnnestOp(lower(child), lists.map(_.lower(pos)), keepInput, p.schema, outer)
        case CTERef(cte, _) =>
          cte.reader(p.schema, None, inSet)
        case TableFunction(child, fn, args, _) =>
          val pos = positions(child)
          UserTableFunctionOp(lower(child), fn, args.map(expr(_, pos)), p.schema)
        case SearchText(child, spec, texts, _, parallel, _, index) =>
          val pos     = positions(child)
          val columns = texts.map(expr(_, pos))
          val top     = Option(searchTops.get(p)).map(_.longValue)
          val input   = lower(child)
          val indexed =
            if index then
              SearchIndexOp.of(input, spec, columns, p.schema, parallel, top)
            else
              None
          indexed.getOrElse {
            val statistics = SearchStatisticsSum(spec)
            val matches    = SearchMatchOp(
              input,
              spec,
              columns,
              statistics,
              child.output.indices.toArray,
              parallel
            )
            SearchScoreOp(matches, spec, statistics, p.schema, top)
          }
        case n @ Nearest(child, spec, _, distance, _, _) =>
          val rows = nearestByIndex(n).getOrElse(exactNearest(n, lower(child)))
          val key  = ColRef(rows.schema.size - 1, PType.Float64, distance.name)
          SortOp(rows, Seq(SortKey(key, ascending = true, nullsFirst = false)), Some(spec.k))

    private def exactNearest(n: Nearest, input: Operator): NearestOp = NearestOp(
      input,
      n.spec,
      expr(n.vector, positions(n.child)),
      n.child.output.indices.toArray,
      n.parallel,
      n.distance.toField
    )

    /** `n` over a scan, or a filter of one, of an L-Store table with a vector index */
    private def nearestByIndex(n: Nearest): Option[Operator] =
      // `p` over other files of the same table
      def over(p: RuntimePlan, source: TableSource): RuntimePlan =
        p match
          case s: Scan =>
            s.copy(source = source)
          case f: Filter =>
            f.copy(child = over(f.child, source))
          case x: Project =>
            x.copy(child = over(x.child, source))
          case other =>
            other
      if !n.index then
        None
      else
        for
          (s, cond, idOf) <- IndexedNearest.trace(n.child)
          if s.source.isInstanceOf[WarehouseTable]
          pos = positions(s)
          ids = n.child.output.map(_.id.value)
          case vector: ColRef <- Some(n.vector.expr)
          id <- idOf(vector.index)
          columns = ids.flatMap(idOf(_)).map(pos(_))
          if columns.size == ids.size
          case scan: ScanOp <- Some(lower(s))
          op <-
            NearestIndexOp.of(
              scan,
              cond.map(expr(_, pos, compiled = true)),
              pos(id),
              columns.toArray,
              n.spec,
              n.distance.toField
            )(source => exactNearest(n, lower(over(n.child, source))))
        yield op

    end nearestByIndex

    /** The search with `topK` whose score decides first in the sort, highest first */
    private def topScores(child: RuntimePlan, keys: Seq[OrderKey]): Option[SearchText] =
      @scala.annotation.tailrec
      def trace(p: RuntimePlan, e: VExpr): Option[SearchText] =
        (p, e) match
          case (s: SearchText, c: ColRef) if s.topK && c.index == s.score.id.value =>
            Some(s)
          case (Project(child, exprs, columns), c: ColRef) =>
            columns.indexWhere(_.id.value == c.index) match
              case -1 =>
                None
              case i =>
                trace(child, exprs(i).expr)
          case _ =>
            None
      keys.headOption.filter(!_.ascending).flatMap(k => trace(child, k.expr.expr))

    /** One RIGHT SEMI join probing T once for an EXISTS and a NOT EXISTS ([[SemiAntiProbe]]) */
    private def lowerFused(f: SemiAntiProbe.Fused): Operator =
      val j      = f.semiJoin
      val inputs = positions(j.inputs)
      // Before lowering the probe side, whose scan takes the filters
      val filters =
        if joinFilters then
          runtimeFilters(j)
        else
          Nil
      JoinOrderOptimizer.semiJoinOp(
        lower(f.build),
        lower(f.probe),
        f.buildKeys.map(keyExpr(_, positions(f.build))),
        f.probeKeys.map(keyExpr(_, positions(f.probe))),
        JoinKind.Semi,
        f.matches.map(_.lower(inputs)),
        buildLeft = true,
        filters,
        exclude = Some(f.exclude.lower(inputs))
      )

    private def scanFilters(columns: IndexedSeq[Column]): Seq[RuntimeFilter] =
      if pending.isEmpty then
        Nil
      else
        columns.flatMap(c => pending.remove(c.id.value).getOrElse(Nil))

    /**
      * A filter for each key of `j` whose probe key is a column read from a Parquet scan, given to
      * that scan once lowered. Only for joins that drop unmatched probe rows: inner, semi, and
      * right joins, and left / anti joins building on the left (a right join / right anti join over
      * swapped inputs)
      */
    private def runtimeFilters(j: Join): Seq[RuntimeFilter] = filteredProbe(j.kind, j.buildLeft)
      .toSeq
      .flatMap { left =>
        val (probe, probeKeys, buildKeys) =
          if left then
            (j.left, j.leftKeys, j.rightKeys)
          else
            (j.right, j.rightKeys, j.leftKeys)
        val build =
          if left then
            j.right
          else
            j.left
        lazy val small = remoteKeys(build, probe)
        // Whether a source that takes build keys gets those of this join
        def takes(remote: Boolean)(source: TableSource): Boolean =
          if source.takesKeyRanges then
            keyedJoinFilters
          else
            remote && small
        // A row's value fits the build's wider type, so no range filter or cast of the keys
        def ofNarrowerColumn(k: Int, id: Int): Seq[RuntimeFilter] = scanColumns(
          probe,
          id,
          buildSideJoinFilters,
          s => s.takesKeyRanges && keyedJoinFilters,
          sourceKeysOnly = true
        ).map { (id, column) =>
          val f = RuntimeFilter(k, column, (_, _) => None, rows = rowJoinFilters)
          pending(id) = f :: pending.getOrElse(id, Nil)
          f
        }
        probeKeys
          .indices
          .flatMap { k =>
            probeKeys(k).expr match
              case c: ColRef if c.ptype == buildKeys(k).ptype && rangeType(c.ptype) =>
                scanColumns(probe, c.index, buildSideJoinFilters, takes(remoteKeyFilters)).map {
                  (id, column) =>
                    val f = RuntimeFilter(
                      k,
                      column,
                      rangeFilter(column, c.ptype),
                      rows = rowJoinFilters
                    )
                    pending(id) = f :: pending.getOrElse(id, Nil)
                    f
                }
              case CastExpr(c: ColRef, PType.Int64, _, _, _)
                  if c.ptype == PType.Int32 && buildKeys(k).ptype == PType.Int64 =>
                ofNarrowerColumn(k, c.index)
              case c: ColRef if c.ptype == PType.Str && buildKeys(k).ptype == PType.Str =>
                // Only sources that take build keys take strings: no row-group filter or row test
                scanColumns(
                  probe,
                  c.index,
                  buildSideJoinFilters,
                  takes(remoteStringKeyFilters),
                  sourceKeysOnly = true,
                  strings = true
                ).map { (id, column) =>
                  val f = RuntimeFilter(k, column, (_, _) => None)
                  pending(id) = f :: pending.getOrElse(id, Nil)
                  f
                }
              case _ =>
                Nil
          }
      }

    end runtimeFilters

  end Lower

  /**
    * Whether the probe input of a join of `kind` (building on the left input when `buildLeft`) is
    * its left input (Some(true)) or its right one (Some(false)), when the join drops unmatched
    * probe rows, so that a scan on the probe side may drop rows whose key is no build key; None
    * otherwise. Inner, semi, and right joins over the left input; left / anti joins building on the
    * left (a right join / right anti join over swapped inputs). The formal model
    * `JoinKeyFilter.Probe` proves these sides sound, and `JoinKeyFilterConformanceTest` replays it
    */
  private[engine] def filteredProbe(kind: JoinKind, buildLeft: Boolean): Option[Boolean] =
    (kind, buildLeft) match
      case (JoinKind.Inner | JoinKind.Semi, buildLeft) =>
        Some(!buildLeft)
      case (JoinKind.Right, false) =>
        Some(true)
      case (JoinKind.Left | JoinKind.Anti, true) =>
        Some(false)
      case _ =>
        None

  /**
    * Whether a range of build keys of type `t` translates to a row-group filter. Join keys are cast
    * to a common type, so the build key has the probe column's type when the probe key is a column
    */
  private def rangeType(t: PType): Boolean =
    t match
      case PType.Int32 | PType.Int64 | PType.Date | PType.Timestamp | PType.TimestampTz =>
        true
      case _ =>
        false

  /** The scan filter for a [min, max] range of build key values over a column of type t */
  private def rangeFilter(column: String, t: PType): (Long, Long) => Option[ParquetFilter] =
    t match
      case PType.Int32 | PType.Date =>
        (lo, hi) => ScanFilters.range(column, t, lo.toInt, hi.toInt)
      case _ =>
        (lo, hi) => ScanFilters.range(column, t, lo, hi)

  /**
    * Whether a join building on `build` gives its keys to remote probe scans
    * (`remote_key_filters`): such a scan's query waits for the build instead of starting with it,
    * so only when the build is estimated at most [[KeyFilter.MaxKeys]] rows, and the probe at least
    * [[RemoteKeyFilterRatio]] times as many (an unknown source counts as 1M rows)
    */
  private def remoteKeys(build: RuntimePlan, probe: RuntimePlan): Boolean =
    val b = Stats.rows(build)
    b <= KeyFilter.MaxKeys && Stats.rows(probe) >= RemoteKeyFilterRatio * b

  /** How many times the build's rows a remote probe's must be estimated at to take its keys */
  val RemoteKeyFilterRatio: Double = 10.0

  /**
    * The Parquet columns of the scans that column `id` of `p` reads, with the id of each scan's
    * column, when each row of `p` holds the value of the scan row it comes from, so that dropping
    * scan rows by that column only drops rows of `p` with those values: through filters, plain
    * projections, the inputs of UNION ALL, and the probe sides of joins that preserve their rows.
    * With `buildSides`, also the preserved build sides of joins that keep unmatched build rows or
    * drop them by their matches (the left input of LEFT, semi, and anti joins building on it, the
    * right input of RIGHT joins building on it): a row of `p` from a build row comes with that
    * row's value too. Inner joins' builds are left out: a morsel pipeline mostly prepares them
    * before the build above, so the filter came too late and only cost time (TPC-DS q04, q76). With
    * `takes`, also the columns of the sources it accepts among those taking key filters; with
    * `sourceKeysOnly`, only those, and with `strings` their string columns
    * ([[TableSource.takesStringKeys]])
    */
  private def scanColumns(
      p: RuntimePlan,
      id: Int,
      buildSides: Boolean,
      takes: TableSource => Boolean,
      sourceKeysOnly: Boolean = false,
      strings: Boolean = false
  ): Seq[(Int, String)] =
    p match
      case s @ Scan(source, columns, _, _) if source.supportsFilter && !sourceKeysOnly =>
        columns.indexWhere(_.id.value == id) match
          case -1 =>
            Nil
          case i =>
            Seq(s.sourceColumnName(i)).filter(source.canFilterOn).map(id -> _)
      case s @ Scan(source, columns, _, _) if source.takesKeyFilters && takes(source) =>
        columns.indexWhere(_.id.value == id) match
          case -1 =>
            Nil
          case i =>
            Seq(s.sourceColumnName(i))
              .filter(
                if strings then
                  source.takesStringKeys
                else
                  source.canRowFilterOn
              )
              .map(id -> _)
      case Filter(child, _, _) =>
        scanColumns(child, id, buildSides, takes, sourceKeysOnly, strings)
      case Project(child, exprs, columns) =>
        columns.indexWhere(_.id.value == id) match
          case -1 =>
            Nil
          case i =>
            exprs(i).expr match
              case c: ColRef =>
                scanColumns(child, c.index, buildSides, takes, sourceKeysOnly, strings)
              case _ =>
                Nil
      // Each output row is a row of one input. An input column cast to a wider type is skipped
      case Union(inputs, columns) =>
        columns.indexWhere(_.id.value == id) match
          case -1 =>
            Nil
          case i =>
            inputs.flatMap { in =>
              val c = in.output(i)
              if c.ptype == columns(i).ptype then
                scanColumns(in, c.id.value, buildSides, takes, sourceKeysOnly, strings)
              else
                Nil
            }
      case Join(left, right, kind, _, _, _, buildLeft) =>
        val fromLeft = left.output.exists(_.id.value == id)
        val input    =
          if fromLeft then
            left
          else
            right
        if passesFilter(kind, buildLeft, fromLeft, buildSides) then
          scanColumns(input, id, buildSides, takes, sourceKeysOnly, strings)
        else
          Nil
      case _ =>
        Nil

  /**
    * Whether a runtime filter over a column of the left (`fromLeft`) or right input of a join below
    * the probe side may go into that input ([[scanColumns]]): the join's probe input when the join
    * drops unmatched probe rows, and with `buildSides` (`build_side_join_filters`) also the
    * preserved build input of a LEFT, semi, or anti join building on the left or a RIGHT join
    * building on the right. Never a NULL-padded input. `JoinKeyFilter/Probe.lean` proves these
    * inputs sound (`through_left`, `through_right_inner`, `through_right_of_right`) and the padded
    * ones unsound
    */
  private[engine] def passesFilter(
      kind: JoinKind,
      buildLeft: Boolean,
      fromLeft: Boolean,
      buildSides: Boolean
  ): Boolean =
    if fromLeft then
      kind match
        case JoinKind.Inner =>
          !buildLeft
        case JoinKind.Semi | JoinKind.Anti | JoinKind.Left =>
          !buildLeft || buildSides
        case _ =>
          false
    else
      kind match
        case JoinKind.Inner =>
          buildLeft
        case JoinKind.Right =>
          buildLeft || buildSides
        case _ =>
          false

  /** Column id -> position in the output of `p` (-1 for ids it doesn't output) */
  private[engine] def positions(p: RuntimePlan): Array[Int] = positions(p.output)

  /** Column id -> position in `out` (-1 for ids it doesn't have) */
  private[engine] def positions(out: IndexedSeq[Column]): Array[Int] =
    val pos = Array.fill(out.map(_.id.value).maxOption.getOrElse(-1) + 1)(-1)
    out.indices.foreach(i => pos(out(i).id.value) = i)
    pos

end Lowering
