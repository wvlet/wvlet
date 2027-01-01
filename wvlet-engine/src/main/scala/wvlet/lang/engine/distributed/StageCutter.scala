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
package wvlet.lang.engine.distributed

import wvlet.lang.api.StatusCode

import wvlet.lang.engine.catalog.BucketedSource
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.Aggregates
import wvlet.lang.engine.exec.JoinBuild
import wvlet.lang.engine.exec.JoinKind
import wvlet.lang.engine.exec.MergeJoinOp
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.runtime.RuntimePlan.*
import wvlet.lang.engine.vector.PType

import scala.collection.mutable

import StageCutter.*

/**
  * How [[StageCutter]] cuts plans: `tasks` tasks per stage that reads scans or hashed inputs,
  * `buckets` hash buckets per exchange (a power of two, at least `tasks`), and the optional
  * choices, each an [[wvlet.lang.engine.plan.Optimization]] toggle of the coordinator's engine.
  * With `adaptiveBroadcast`, the build stage of a partitioned join that could broadcast it, whose
  * build is estimated at most `adaptiveBroadcastRows` rows, is marked
  * [[QueryStage.broadcastCandidate]], for the coordinator to decide from its actual size.
  *
  * A join input to broadcast is estimated after its filters and joins ([[Stats.buildRows]]) with
  * `filteredEstimates` (the optimizer options to estimate with; `distributed_filtered_broadcast`),
  * and from its source's rows ([[Stats.rows]]) without. With them, it is also broadcast when its
  * estimated bytes times `tasks` (every task reads it whole) are at most `broadcastBytes`. With
  * `verifiedBroadcast`, such a build estimated past `broadcastRows` is cut partitioned instead, as
  * a [[QueryStage.verifyBroadcast]] candidate, for the coordinator to check its actual size; with
  * `verifiedBroadcastLeft` too, so is the left input of a join per right row that builds on it.
  * With `workerSizedBroadcast` and `workerCopies`, a build is such a candidate when its estimated
  * copies on one worker (one per slot, with the join's index per row, as the coordinator's run-time
  * check counts them) are at most `broadcastBytes`, instead of its copies in every task: the
  * candidates stay the same as workers are added. A candidate the coordinator can't switch still
  * broadcasts at the cut only within `broadcastBytes` over every task. With `smallSourceBroadcast`,
  * a build that fits even when its filters keep all of its table's rows broadcasts at the cut,
  * unchecked. With `partitionUnknownBuilds`, a build read from a large shared CTE is partitioned,
  * however few rows its filters are guessed to keep.
  *
  * With `splitDistinct`, an aggregation without keys whose DISTINCT calls share their arguments
  * first aggregates by those arguments in the tasks, instead of reading every row in one task.
  *
  * With `readerFilters` (the optimizer options to plan with; `distributed_cte_reader_filters`), the
  * body of a shared stage is planned for its readers.
  *
  * With `mergeJoins`, a partitioned join whose inputs are sorted sources and whose build is
  * estimated at least `mergeMinBuildRows` rows runs as a merge join: each producer stream is sorted
  * by the key, and each consumer task merges its streams. With `sortMergeJoins`, so does one whose
  * build is estimated at least `sortMergeRows` rows, its producers sorting their rows first
  */
final case class CutOptions(
    tasks: Int = 4,
    buckets: Int = 16,
    broadcastJoins: Boolean = true,
    broadcastRows: Double = 100_000,
    partialAggregation: Boolean = true,
    partialLimits: Boolean = true,
    adaptiveBroadcast: Boolean = false,
    verifiedBroadcast: Boolean = false,
    verifiedBroadcastLeft: Boolean = false,
    adaptiveBroadcastRows: Double = 10_000_000,
    columnPruning: Boolean = true,
    aggregatePruning: Boolean = true,
    rowCountScans: Boolean = true,
    filteredEstimates: Option[OptimizerOptions] = Some(OptimizerOptions()),
    broadcastBytes: Long = 1L << 30,
    sharedStages: Boolean = false,
    sharedSubplans: Boolean = false,
    readerFilters: Option[OptimizerOptions] = None,
    mergeJoins: Boolean = false,
    mergeAnyKey: Boolean = true,
    mergeMinBuildRows: Double = MergeJoinOp.MinBuildRows,
    sortMergeJoins: Boolean = false,
    sortMergeRows: Double = Double.PositiveInfinity,
    bucketJoins: Boolean = true,
    bucketJoinChains: Boolean = true,
    broadcastLeft: Boolean = true,
    workerSizedBroadcast: Boolean = false,
    workerCopies: Option[Int] = None,
    smallSourceBroadcast: Boolean = false,
    partitionUnknownBuilds: Boolean = false,
    splitDistinct: Boolean = false,
    nearestIndex: Boolean = true
):
  require(tasks > 0, s"tasks must be positive: ${tasks}")

  /** The hash buckets of an exchange: a power of two, at least [[tasks]] */
  def hashBuckets: Int =
    val n = math.max(buckets, tasks)
    Integer.highestOneBit(n - 1) << 1 match
      case b if b >= n =>
        b
      case _ =>
        n

  def withTasks(n: Int): CutOptions                          = copy(tasks = n)
  def withBuckets(n: Int): CutOptions                        = copy(buckets = n)
  def withBroadcastJoins(b: Boolean): CutOptions             = copy(broadcastJoins = b)
  def withBroadcastRows(rows: Double): CutOptions            = copy(broadcastRows = rows)
  def withPartialAggregation(b: Boolean): CutOptions         = copy(partialAggregation = b)
  def withPartialLimits(b: Boolean): CutOptions              = copy(partialLimits = b)
  def withAdaptiveBroadcast(b: Boolean): CutOptions          = copy(adaptiveBroadcast = b)
  def withAdaptiveBroadcastRows(rows: Double): CutOptions    = copy(adaptiveBroadcastRows = rows)
  def withFilteredEstimates(o: OptimizerOptions): CutOptions = copy(filteredEstimates = Some(o))
  def noFilteredEstimates(): CutOptions                      = copy(filteredEstimates = None)
  def withBroadcastBytes(n: Long): CutOptions                = copy(broadcastBytes = n)
  def withColumnPruning(b: Boolean): CutOptions              = copy(columnPruning = b)
  def withAggregatePruning(b: Boolean): CutOptions           = copy(aggregatePruning = b)
  def withRowCountScans(b: Boolean): CutOptions              = copy(rowCountScans = b)
  def withSharedStages(b: Boolean): CutOptions               = copy(sharedStages = b)
  def withSharedSubplans(b: Boolean): CutOptions             = copy(sharedSubplans = b)
  def withReaderFilters(o: OptimizerOptions): CutOptions     = copy(readerFilters = Some(o))
  def noReaderFilters(): CutOptions                          = copy(readerFilters = None)
  def withMergeJoins(b: Boolean): CutOptions                 = copy(mergeJoins = b)
  def withMergeMinBuildRows(rows: Double): CutOptions        = copy(mergeMinBuildRows = rows)
  def withSortMergeJoins(b: Boolean): CutOptions             = copy(sortMergeJoins = b)
  def withSortMergeRows(rows: Double): CutOptions            = copy(sortMergeRows = rows)
  def withBucketJoins(b: Boolean): CutOptions                = copy(bucketJoins = b)
  def withBucketJoinChains(b: Boolean): CutOptions           = copy(bucketJoinChains = b)
  def withBroadcastLeft(b: Boolean): CutOptions              = copy(broadcastLeft = b)
  def withVerifiedBroadcast(b: Boolean): CutOptions          = copy(verifiedBroadcast = b)
  def withVerifiedBroadcastLeft(b: Boolean): CutOptions      = copy(verifiedBroadcastLeft = b)
  def withWorkerSizedBroadcast(b: Boolean): CutOptions       = copy(workerSizedBroadcast = b)
  def withWorkerCopies(n: Int): CutOptions                   = copy(workerCopies = Some(n))
  def withSmallSourceBroadcast(b: Boolean): CutOptions       = copy(smallSourceBroadcast = b)
  def withPartitionUnknownBuilds(b: Boolean): CutOptions     = copy(partitionUnknownBuilds = b)
  def withSplitDistinct(b: Boolean): CutOptions              = copy(splitDistinct = b)
  def withNearestIndex(b: Boolean): CutOptions               = copy(nearestIndex = b)

end CutOptions

object CutOptions:
  /** The cut choices of an engine's optimizer toggles, with the default task and bucket counts */
  def of(o: OptimizerOptions): CutOptions = CutOptions(
    broadcastJoins = o.isEnabled(Optimization.DistributedBroadcastJoins),
    partialAggregation = o.isEnabled(Optimization.DistributedPartialAggregation),
    partialLimits = o.isEnabled(Optimization.DistributedPartialLimits),
    adaptiveBroadcast = o.isEnabled(Optimization.DistributedAdaptiveBroadcast),
    verifiedBroadcast =
      o.isEnabled(Optimization.DistributedAdaptiveBroadcast) &&
        o.isEnabled(Optimization.DistributedVerifiedBroadcast),
    verifiedBroadcastLeft =
      o.isEnabled(Optimization.DistributedAdaptiveBroadcast) &&
        o.isEnabled(Optimization.DistributedVerifiedBroadcast) &&
        o.isEnabled(Optimization.DistributedVerifiedBroadcastLeft),
    workerSizedBroadcast = o.isEnabled(Optimization.DistributedWorkerSizedBroadcast),
    smallSourceBroadcast = o.isEnabled(Optimization.DistributedSmallSourceBroadcast),
    partitionUnknownBuilds = o.isEnabled(Optimization.DistributedPartitionedCTEBuilds),
    splitDistinct = o.isEnabled(Optimization.DistributedDistinctAggs),
    nearestIndex = o.isEnabled(Optimization.DistributedNearestIndex),
    columnPruning =
      o.isEnabled(Optimization.DistributedExchangeColumnPruning) &&
        o.isEnabled(Optimization.PruneColumns),
    aggregatePruning = o.isEnabled(Optimization.PruneAggregates),
    rowCountScans = o.isEnabled(Optimization.RowCountScans),
    filteredEstimates = Option.when(o.isEnabled(Optimization.DistributedFilteredBroadcast))(o),
    sharedStages = o.isEnabled(Optimization.DistributedSharedStages),
    sharedSubplans = o.isEnabled(Optimization.DistributedSharedSubplans),
    readerFilters = Option.when(o.isEnabled(Optimization.DistributedCTEReaderFilters))(o),
    // A consumer task merges only when its engine merges joins
    mergeJoins =
      o.isEnabled(Optimization.DistributedMergeJoin) && o.isEnabled(Optimization.MergeJoin),
    mergeAnyKey = o.isEnabled(Optimization.MergeJoinAnyKey),
    mergeMinBuildRows = o.mergeJoinMinBuildRows,
    sortMergeJoins =
      o.isEnabled(Optimization.DistributedSortMergeJoin) && o.isEnabled(Optimization.MergeJoin),
    bucketJoins = o.isEnabled(Optimization.DistributedBucketJoin),
    bucketJoinChains = o.isEnabled(Optimization.DistributedBucketJoinChains),
    broadcastLeft = o.isEnabled(Optimization.DistributedBroadcastLeft)
  )

end CutOptions

/**
  * Cuts a runtime plan into the stages of a distributed query at exchange points
  * (`design/distributed.md`, Plan fragments):
  *
  *   - Rows are hashed by key below aggregations, DISTINCT, partitioned windows, set operations,
  *     and hash and ASOF joins, so that a task sees every row of its keys. With
  *     `partialAggregation`, an aggregation of decomposable calls (count, sum, min, max, ...) and a
  *     DISTINCT first run in the producer tasks.
  *   - A join whose output is per left row (inner, left, semi, anti, cross) broadcasts its right
  *     input when it is estimated small (`broadcastJoins`), and the left input stays in its stage.
  *     With `broadcastLeft`, a join per right row (inner, right, right semi, right anti) that
  *     builds on its left input broadcasts that input when it is estimated small, and the right
  *     stays.
  *   - Sorts, limits, samples, windows without a common partition key, aggregations without keys,
  *     graph operators, and other joins gather their input into one task; with `partialLimits`, a
  *     limit and a top-N also run in the producer tasks first.
  *
  * A shared CTE (or grouping-set partials) read more than once, whose body does more than scan, is
  * one stage that every reader reads, with `sharedStages`; other shared CTEs are read as their
  * bodies, inlined per reader; with `columnPruning`, the plan and each shared body are pruned again
  * ([[PruneColumns]]), so each exchange carries only the columns its consumer reads. A stage's
  * leaves are scans, which a task reads a slice of, VALUES, which task 0 reads, and
  * [[ExchangeInput]]s; a stage reads each producer stage once.
  */
class StageCutter(options: CutOptions, broadcastAtCut: Set[Int] = Set.empty):
  // Where the rows of a fragment are, which decides how a stage reads it
  private enum Dist:
    // Spread over the stage's tasks: valid in a stage of any task count
    case Spread
    // All in task 0, the other tasks reading none: valid in a stage of any task count
    case Task0
    // Valid only in a stage of one task: an aggregation without keys emits a row over no rows
    case Single

  private val stages = mutable.ArrayBuffer.empty[QueryStage]
  private var nextId = 0

  // Verified broadcasts (`verifiedBroadcast`), numbered in cut order, which is the same in every
  // cut of a plan: each one's candidate stage, and those the coordinator couldn't switch back
  private var verifySeq  = 0
  private val candidates = mutable.Map.empty[Int, Int]
  private val stuck      = mutable.Set.empty[Int]

  // The stage of each shared CTE computed once, and the reads of it whose exchange may read that
  // stage directly (by identity: readers of one CTE are equal plans)
  private val sharedStages = java.util.IdentityHashMap[SharedCTE, SharedStage]()
  // A shared read: its stage, and the stage's column of each of its columns
  private val sharedReads = java.util.IdentityHashMap[RuntimePlan, (SharedStage, IndexedSeq[Int])]()
  // The positions of each computed-once CTE's output that its readers read, while `recording`
  private val sharedNeeds = java.util.IdentityHashMap[SharedCTE, mutable.BitSet]()
  private var recording   = true
  private var cteReads    = Map.empty[SharedCTE, Int]
  // The bodies of the computed-once CTEs planned for their readers ([[planSharedBodies]])
  private val sharedBodies = java.util.IdentityHashMap[SharedCTE, RuntimePlan]()

  /**
    * The stage of a shared CTE: hashed by `keys` (positions) when its rows are spread over tasks,
    * gathered otherwise. Keys are all columns until a reader hashes by others: the first such
    * reader reads the stage directly, and fixes them
    */
  private class SharedStage(
      val id: Int,
      val hashed: Boolean,
      val positions: IndexedSeq[Int],
      var keysFixed: Boolean = false
  )

  /** The stages of `plan` */
  def cut(input: RuntimePlan): StagePlan =
    val plan =
      if options.sharedStages && options.sharedSubplans then
        EqualSubplans.share(input)
      else
        input
    if options.sharedStages then
      cteReads = countCTEReads(plan)
    nextId = maxColumnId(plan) + 1
    val prepared = prepare(plan)
    // Every reader's columns are known before a shared body is cut: readers in bodies too
    options.readerFilters match
      case Some(o) =>
        planSharedBodies(plan, prepared, o)
      case None =>
        cteReads.keys.filter(computedOnce).foreach(c => prepare(c.body))
    recording = false
    val (fragment, dist) = cutNode(prepared)
    close(fragment, dist, ExchangePartitioning.Gather)
    val out = StagePlan(stages.toIndexedSeq)
    // A candidate is switched only through its probe stage ([[Replanner.broadcastSwitch]]): cut
    // the joins of the others again as broadcasts, as without the check
    candidates.foreach((n, s) =>
      if Replanner.probeStage(out, s).isEmpty then
        stuck += n
    )
    if stuck.isEmpty then
      out
    else
      StageCutter(options, broadcastAtCut ++ stuck).cut(input)

  end cut

  private def newId(): ColumnId =
    val id = ColumnId(nextId)
    nextId += 1
    id

  private def newColumn(name: String, ptype: PType): Column = Column(newId(), name, ptype)

  private def cutNode(p: RuntimePlan): (RuntimePlan, Dist) =
    p match
      case s: Scan =>
        (s, Dist.Spread)
      case v: Values =>
        (v, Dist.Task0)
      case r: CTERef if computedOnce(r.cte) =>
        readShared(r)
      case r: CTERef =>
        cutNode(inlineCTE(r))
      case f: Filter =>
        val (c, d) = cutNode(f.child)
        (f.copy(child = c), d)
      case x: Project =>
        val (c, d) = cutNode(x.child)
        (x.copy(child = c), d)
      case u: Unnest =>
        val (c, d) = cutNode(u.child)
        (u.copy(child = c), d)
      case s: Sort =>
        val (c, d) = cutNode(s.child)
        if d == Dist.Spread then
          val below =
            s.limit match
              case Some(_) if options.partialLimits =>
                s.copy(child = c)
              case _ =>
                c
          (s.copy(child = gather(below, d)), Dist.Task0)
        else
          (s.copy(child = c), d)
      case l: Limit =>
        val (c, d) = cutNode(l.child)
        if d == Dist.Spread then
          val below =
            if options.partialLimits && l.limit <= Long.MaxValue - l.offset then
              Limit(c, l.limit + l.offset, 0)
            else
              c
          (l.copy(child = gather(below, d)), Dist.Task0)
        else
          (l.copy(child = c), d)
      case s: Sample =>
        allInOne(s)
      case a: Aggregate if a.keys.isEmpty =>
        val (c, d) = cutNode(a.child)
        if d == Dist.Spread then
          partialAggregate(a, c, d)
            .orElse(splitDistinct(a, c, d))
            .map(_ -> Dist.Single)
            .getOrElse((a.copy(child = gather(c, d)), Dist.Single))
        else
          (a.copy(child = c), Dist.Single)
      case a: Aggregate =>
        val (c, d) = cutNode(a.child)
        if d == Dist.Spread then
          partialAggregate(a, c, d)
            .map(_ -> Dist.Spread)
            .getOrElse((a.copy(child = hash(c, d, a.keys)), Dist.Spread))
        else
          (a.copy(child = c), d)
      case x: Distinct =>
        val (c, d) = cutNode(x.child)
        if d == Dist.Spread then
          val below =
            if options.partialAggregation then
              Distinct(c)
            else
              c
          (Distinct(hash(below, d, refs(c.output))), Dist.Spread)
        else
          (Distinct(c), d)
      case w: Window =>
        val common = w
          .calls
          .map(_.partitionBy.toSet)
          .reduceOption(_ intersect _)
          .getOrElse(Set.empty)
        val keys   = w.calls.head.partitionBy.filter(common.contains).toIndexedSeq
        val (c, d) = cutNode(w.child)
        if d != Dist.Spread then
          (w.copy(child = c), d)
        else if keys.isEmpty then
          (w.copy(child = gather(c, d)), Dist.Task0)
        else
          (w.copy(child = hash(c, d, keys)), Dist.Spread)
      case s: SetOp =>
        val (l, ld) = cutNode(s.left)
        val (r, rd) = cutNode(s.right)
        if ld != Dist.Spread && rd != Dist.Spread then
          (s.copy(left = l, right = r), worse(ld, rd))
        else if l.output.map(_.ptype) == r.output.map(_.ptype) then
          (
            s.copy(left = hash(l, ld, refs(l.output)), right = hash(r, rd, refs(r.output))),
            Dist.Spread
          )
        else
          (s.copy(left = gather(l, ld), right = gather(r, rd)), Dist.Task0)
      case j: Join =>
        cutJoin(j)
      case j: AsOfJoin =>
        val (l, ld) = cutNode(j.left)
        val (r, rd) = cutNode(j.right)
        if ld != Dist.Spread && rd != Dist.Spread then
          (j.copy(left = l, right = r), worse(ld, rd))
        else if j.leftKeys.nonEmpty && sameTypes(j.leftKeys, j.rightKeys) then
          (j.copy(left = hash(l, ld, j.leftKeys), right = hash(r, rd, j.rightKeys)), Dist.Spread)
        else if perLeftRow(j.kind) && ld != Dist.Single then
          (j.copy(left = l, right = broadcast(r, rd)), ld)
        else
          (j.copy(left = gather(l, ld), right = gather(r, rd)), Dist.Task0)
      case u: Union =>
        val cs = u.inputs.map(cutNode)
        if cs.exists(_._2 == Dist.Spread) then
          // An input valid only in one task becomes task 0's rows
          val inputs = cs.map { (c, d) =>
            if d == Dist.Single then
              gather(c, d)
            else
              c
          }
          (u.copy(inputs = inputs), Dist.Spread)
        else
          (u.copy(inputs = cs.map(_._1)), cs.map(_._2).reduce(worse))
      case j: InnerJoins =>
        val cs = j.inputs.map(cutNode)
        (
          j.copy(inputs = cs.map((c, d) => gatherIfSpread(c, d))),
          cs.map((_, d) =>
              if d == Dist.Spread then
                Dist.Task0
              else
                d
            )
            .fold(Dist.Task0)(worse)
        )
      case c: Components =>
        allInOne(c)
      case r: Reach =>
        allInOne(r)
      case t: TableFunction =>
        allInOne(t)
      case s: SearchText =>
        // A score depends on all rows
        allInOne(s)
      case indexed: Nearest =>
        // Segments number the rows of whole files, which TaskBinder gives the tasks then
        val byIndex =
          indexed.index && options.nearestIndex && options.partialLimits &&
            IndexedNearest.hasIndex(indexed)
        val n: Nearest = Nearest(
          indexed.child,
          indexed.spec,
          indexed.vector,
          indexed.distance,
          indexed.parallel,
          index = false
        ).asInstanceOf[Nearest]
        val (c, d) = cutNode(n.child)
        if d == Dist.Spread then
          if options.partialLimits then
            // Every task keeps its nearest rows, and the nearest of those are the nearest of all
            val key = OrderKey(BExpr.ref(n.distance), ascending = true, nullsFirst = false)
            (
              Sort(gather(n.copy(child = c, index = byIndex), d), IndexedSeq(key), Some(n.spec.k)),
              Dist.Task0
            )
          else
            (n.copy(child = gather(c, d)), Dist.Task0)
        else
          (n.copy(child = c), d)

  private def cutJoin(j: Join): (RuntimePlan, Dist) =
    val (l, ld)       = cutNode(j.left)
    val (r, rd)       = cutNode(j.right)
    val keyed         = j.leftKeys.nonEmpty
    lazy val rows     = inputRows(j.right)
    lazy val leftRows = inputRows(j.left)
    // This join's number among the verified broadcasts of its right and of its left input, or -1.
    // Both are numbered whenever verifiable, so every cut of a plan numbers the same joins
    val checkRight = verifiable(j, ld, rows)
    val verify     =
      if checkRight then
        verifyNumber()
      else
        -1
    val checkLeft  = !checkRight && verifiableLeft(j, rd, leftRows)
    val verifyLeft =
      if checkLeft then
        verifyNumber()
      else
        -1
    // With verified broadcasts, a left input past `broadcastRows` broadcasts at the cut only when
    // its check can't be switched
    def broadcastableLeft =
      if options.verifiedBroadcast && options.adaptiveBroadcast then
        leftRows <= options.broadcastRows || smallLeft(j) ||
        checkLeft && verifyLeft < 0 && broadcastable(j.left, leftRows)
      else
        broadcastable(j.left, leftRows)
    def broadcastsLeft = broadcastableLeft && !unknownBuild(j, j.left)
    lazy val bucketed  =
      if keyed && options.bucketJoins && ld == Dist.Spread && rd == Dist.Spread &&
        !sharedReads.containsKey(l) && !sharedReads.containsKey(r)
      then
        bucketJoin(j, l, r)
      else
        None
    if ld != Dist.Spread && rd != Dist.Spread then
      (j.copy(left = l, right = r), worse(ld, rd))
    else if bucketed.isDefined then
      // Each task reads the same buckets of both inputs, so every key meets its matches there
      (bucketed.get, Dist.Spread)
    else if perLeftRow(j.kind) && ld != Dist.Single && (
        !keyed ||
          options.broadcastJoins && verify < 0 &&
          (broadcastable(j.right, rows) || smallRight(j)) && !unknownBuild(j, j.right)
      )
    then
      // Each left row meets every right row in the task that reads it
      (j.copy(left = l, right = broadcast(r, rd)), ld)
    else if keyed && options.broadcastLeft && options.broadcastJoins && j.buildLeft &&
      perRightRow(j.kind) && rd != Dist.Single && broadcastsLeft
    then
      // Each right row meets every left row (the build) in the task that reads it
      (j.copy(left = broadcast(l, ld), right = r), rd)
    else if keyed && sameTypes(j.leftKeys, j.rightKeys) then
      // A shared stage read directly is read as written, unsorted
      val merge = mergeKey(j).filter(_ =>
        !sharedReads.containsKey(l) && !sharedReads.containsKey(r)
      )
      val beforeLeft = stages.size
      val left       = hash(l, ld, j.leftKeys, merge)
      val before     = stages.size
      val right      = hash(r, rd, j.rightKeys, merge)
      // A shared stage read directly is no candidate: its other readers read it as written
      if verifyLeft >= 0 && before > beforeLeft then
        // The left's own stage comes last, after the copies of shared stages that it reads twice
        stages(before - 1) = stages(before - 1).copy(
          broadcastCandidate = true,
          verifyBroadcast = true
        )
        candidates(verifyLeft) = stages(before - 1).id
      else if verifyLeft >= 0 then
        stuck += verifyLeft
      if options.adaptiveBroadcast && verifyLeft < 0 && merge.isEmpty && stages.size > before &&
        perLeftRow(j.kind) && ld != Dist.Single &&
        (rows <= options.adaptiveBroadcastRows || verify >= 0)
      then
        stages(stages.size - 1) = stages
          .last
          .copy(broadcastCandidate = true, verifyBroadcast = verify >= 0)
        if verify >= 0 then
          candidates(verify) = stages.last.id
      else if verify >= 0 then
        stuck += verify
      (j.copy(left = left, right = right), Dist.Spread)
    else
      (j.copy(left = gather(l, ld), right = gather(r, rd)), Dist.Task0)
    end if

  end cutJoin

  /**
    * `j` over `l` and `r` with the scans of a key pair read by bucket, when both key columns are of
    * the same type and their tables have `bucket[N]` partitions of them with the same N. With
    * `bucketJoinChains`, a key may come from a scan below other joins ([[bucketScan]]); a scan read
    * by bucket already must be by the same column and N
    */
  private def bucketJoin(j: Join, l: RuntimePlan, r: RuntimePlan): Option[RuntimePlan] = j
    .leftKeys
    .indices
    .iterator
    .filter(i => j.leftKeys(i).ptype == j.rightKeys(i).ptype)
    .flatMap { i =>
      for
        (ls, lc) <- bucketScan(l, j.leftKeys(i))
        (rs, rc) <- bucketScan(r, j.rightKeys(i))
        n        <- ls.source.bucketCount(lc)
        if rs.source.bucketCount(rc).contains(n) && readsBuckets(ls, lc, n) &&
          readsBuckets(rs, rc, n)
      yield j.copy(left = byBucket(l, ls, lc, n), right = byBucket(r, rs, rc, n))
    }
    .nextOption()

  // Whether `scan` can be read by the `n` buckets of `column`: it isn't, or already is
  private def readsBuckets(scan: Scan, column: String, n: Int): Boolean =
    scan.source match
      case b: BucketedSource =>
        b.column == column && b.buckets == n
      case _ =>
        true

  private def byBucket(p: RuntimePlan, scan: Scan, column: String, n: Int): RuntimePlan =
    scan.source match
      case _: BucketedSource =>
        p
      case s =>
        withSource(p, scan, BucketedSource(s, column, n))

  /**
    * The scan and source column that `key` reads in the cut fragment `p`, under filters and
    * projections that keep it, and with `bucketJoinChains` under joins whose other input is
    * broadcast (to the left input of a join per left row, or the right input of one per right row)
    * or read by bucket: each row of `p` is then in the task that reads the bucket of its key's scan
    * row
    */
  private def bucketScan(p: RuntimePlan, key: BExpr): Option[(Scan, String)] =
    if !options.bucketJoinChains then
      MergeJoins.scanColumn(p, key)
    else
      MergeJoins.scanColumn(
        p,
        key,
        (p, id, trace) =>
          p match
            case j: Join if j.left.output.exists(_.id == id) =>
              if colocated(j.right, broadcast = perLeftRow(j.kind)) then
                trace(j.left, id)
              else
                None
            case j: Join if colocated(j.left, broadcast = perRightRow(j.kind)) =>
              trace(j.right, id)
            case _ =>
              None
      )

  /**
    * Whether every row of the other join input `p` meets the rows of its key in any task: its
    * leaves are scans read by bucket (the join is a bucket join) and broadcast inputs, with at
    * least one such scan unless `broadcast`
    */
  private def colocated(p: RuntimePlan, broadcast: Boolean): Boolean =
    def leaves(p: RuntimePlan): Iterator[RuntimePlan] =
      if p.children.isEmpty then
        Iterator(p)
      else
        p.children.iterator.flatMap(leaves)
    val ls = leaves(p).toSeq
    ls.forall {
      case Scan(_: BucketedSource, _, _, _) =>
        true
      case Scan(e: ExchangeInput, _, _, _) =>
        e.mode == ExchangeMode.Broadcast
      case _ =>
        false
    } && (broadcast || ls.exists(isBucketed))

  private def withSource(p: RuntimePlan, scan: Scan, source: TableSource): RuntimePlan =
    if p eq scan then
      scan.copy(source = source)
    else
      p.withChildren(p.children.map(withSource(_, scan, source)))

  /**
    * The key pair that a partitioned join merges on, as both inputs come sorted by it
    * (`mergeJoins`) or the producers sort them (`sortMergeJoins`); None for a hash join
    */
  private def mergeKey(j: Join): Option[Int] =
    if !MergeJoinOp.supports(j.kind) then
      None
    else
      def sorted =
        Option
          .when(options.mergeJoins)(
            MergeJoins.key(j, options.mergeAnyKey, options.mergeMinBuildRows)
          )
          .flatten
      def sorting =
        Option
          .when(
            options.sortMergeJoins &&
              inputRows(
                if j.buildLeft then
                  j.left
                else
                  j.right
              ) >= options.sortMergeRows
          )(
            (
              if options.mergeAnyKey then
                j.leftKeys.indices
              else
                j.leftKeys.indices.take(1)
            ).find { i =>
              val (l, r) = (j.leftKeys(i), j.rightKeys(i))
              // A computed key is computed again over the exchange, losing its order
              l.expr.isInstanceOf[ColRef] && r.expr.isInstanceOf[ColRef] &&
              MergeJoinOp.supportsKey(l.ptype) && l.ptype == r.ptype
            }
          )
          .flatten
      sorted.orElse(sorting)

  /**
    * Whether a keyed join, broadcastable only by the byte limit (its build estimated past
    * `broadcastRows`), is cut partitioned for the coordinator to check the build's actual size
    */
  private def verifiable(j: Join, ld: Dist, rows: => Double): Boolean =
    options.verifiedBroadcast && options.adaptiveBroadcast && options.broadcastJoins &&
      perLeftRow(j.kind) && ld != Dist.Single && j.leftKeys.nonEmpty &&
      sameTypes(j.leftKeys, j.rightKeys) && mergeKey(j).isEmpty && rows > options.broadcastRows &&
      verifiableSize(j.right, rows) && !smallRight(j)

  // The estimated rows of a join input
  private def inputRows(input: RuntimePlan): Double = options
    .filteredEstimates
    .map(Stats.buildRows(input, _))
    .getOrElse(Stats.rows(input))

  // Whether a join input of about `rows` rows is small enough to broadcast
  private def broadcastable(input: RuntimePlan, rows: Double): Boolean =
    rows <= options.broadcastRows ||
      options.filteredEstimates.nonEmpty &&
      rows * input.output.map(c => MemoryContext.valueBytes(c.ptype)).sum * options.tasks <=
      options.broadcastBytes

  /**
    * Whether a keyed join per right row that builds on its left input, broadcastable only by the
    * byte limit, is cut partitioned for the coordinator to check the left input's actual size
    */
  private def verifiableLeft(j: Join, rd: Dist, rows: => Double): Boolean =
    options.verifiedBroadcastLeft && options.verifiedBroadcast && options.adaptiveBroadcast &&
      options.broadcastLeft && options.broadcastJoins && j.buildLeft && perRightRow(j.kind) &&
      rd != Dist.Single && j.leftKeys.nonEmpty && sameTypes(j.leftKeys, j.rightKeys) &&
      mergeKey(j).isEmpty &&
      (rows > options.broadcastRows || unknownBuild(j, j.left)) && verifiableSize(j.left, rows) &&
      !smallLeft(j)

  // Whether the build of a keyed join, its right input, is a `smallSource`
  private def smallRight(j: Join): Boolean =
    !j.buildLeft && mergeKey(j).isEmpty && smallSource(j.right)

  // Whether the left input of a join that builds on it is a `smallSource`
  private def smallLeft(j: Join): Boolean =
    options.verifiedBroadcastLeft && j.buildLeft && mergeKey(j).isEmpty && smallSource(j.left)

  /**
    * Whether a build is fixed-width columns of no more rows than a table whose copies on one
    * worker, with the hash index, fit the byte limit: neither its filters' estimate nor the length
    * of its values can make it too large
    */
  private def smallSource(input: RuntimePlan): Boolean =
    options.smallSourceBroadcast && options.verifiedBroadcast && options.adaptiveBroadcast &&
      options.filteredEstimates.nonEmpty && input.output.forall(c => fixedWidth(c.ptype)) &&
      tableRows(input).exists(n =>
        workerBytes(input, n, options.workerCopies.getOrElse(options.tasks)) <=
          options.broadcastBytes
      )

  // Whether to partition a keyed join, not knowing the rows of its build input
  private def unknownBuild(j: Join, build: RuntimePlan): Boolean =
    options.partitionUnknownBuilds && sameTypes(j.leftKeys, j.rightKeys) && unknownRows(build)

  /**
    * Whether the estimated rows of `p` rest on a shared CTE computed once, whose rows
    * [[Stats.rows]] can only guess before it is computed, and which is estimated too large to
    * broadcast from its body
    */
  private def unknownRows(p: RuntimePlan): Boolean =
    p match
      case r: CTERef =>
        r.cte.rows.isEmpty && computedOnce(r.cte) && {
          val body = sharedBodies.getOrDefault(r.cte, r.cte.body)
          inputRows(body) > options.broadcastRows || unknownRows(body)
        }
      case a: Aggregate if a.keys.isEmpty =>
        false
      case l: Limit if l.limit <= options.broadcastRows =>
        false
      case s: Sort if s.limit.exists(_ <= options.broadcastRows) =>
        false
      case j: Join if j.kind == JoinKind.Semi || j.kind == JoinKind.Anti =>
        unknownRows(j.left)
      case j: Join if j.kind == JoinKind.RightSemi || j.kind == JoinKind.RightAnti =>
        unknownRows(j.right)
      case _ =>
        p.children.exists(unknownRows)

  // Whether a type's values take the bytes [[MemoryContext.valueBytes]] estimates
  private def fixedWidth(t: PType): Boolean =
    t match
      case PType.Bool | PType.Int32 | PType.Int64 | PType.Float64 | PType.Date | PType.Timestamp =>
        true
      case _ =>
        false

  // The rows of the table that `p` only filters and projects
  private def tableRows(p: RuntimePlan): Option[Double] =
    p match
      case f: Filter =>
        tableRows(f.child)
      case x: Project =>
        tableRows(x.child)
      case s: Scan =>
        s.source.estimatedRows.map(_.toDouble)
      case _ =>
        None

  // The bytes of `copies` tables built from `rows` rows of a join input, with the index per row
  private def workerBytes(input: RuntimePlan, rows: Double, copies: Int): Double =
    rows *
      (input.output.map(c => MemoryContext.valueBytes(c.ptype)).sum + JoinBuild.IndexBytesPerRow) *
      copies

  // Whether a build input of about `rows` rows is small enough to check at run time
  private def verifiableSize(input: RuntimePlan, rows: Double): Boolean =
    options.workerCopies match
      case Some(copies) if options.workerSizedBroadcast =>
        options.filteredEstimates.nonEmpty &&
        workerBytes(input, rows, copies) <= options.broadcastBytes
      case _ =>
        broadcastable(input, rows)

  // The next verified broadcast's number, or -1 when an earlier cut found it can't be switched
  private def verifyNumber(): Int =
    verifySeq += 1
    if broadcastAtCut.contains(verifySeq) then
      -1
    else
      verifySeq

  // A node whose input must be in one task, and whose output is as its input's
  private def allInOne(p: RuntimePlan): (RuntimePlan, Dist) =
    val (c, d) = cutNode(p.children.head)
    (
      p.withChildren(Seq(gatherIfSpread(c, d))),
      if d == Dist.Single then
        d
      else
        Dist.Task0
    )

  private def gatherIfSpread(c: RuntimePlan, d: Dist): RuntimePlan =
    if d == Dist.Spread then
      gather(c, d)
    else
      c

  /**
    * An aggregation `a` over `c` (its child cut) as calls in the producer tasks and calls merging
    * their results in the consumer, if partial aggregation is on and every call decomposes. An avg
    * is a sum and a count, divided above the merge
    */
  private def partialAggregate(a: Aggregate, c: RuntimePlan, d: Dist): Option[RuntimePlan] =
    val pieces = a.calls.map(pieceOf)
    Option.when(options.partialAggregation && pieces.forall(_.nonEmpty)) {
      val ps       = pieces.map(_.get)
      val k        = a.keys.size
      val keyCols  = a.keys.indices.map(i => newColumn(s"k${i}", a.keys(i).ptype))
      val partials = ps.flatMap(_.partial)
      val partCols = partials.indices.map(i => newColumn(s"p${i}", partials(i).ptype))
      val partial  = Aggregate(c, a.keys, partials, keyCols ++ partCols)
      val input    =
        if a.keys.isEmpty then
          gather(partial, d)
        else
          hash(partial, d, refs(keyCols))
      val mergeCalls = ps
        .flatMap(_.merge)
        .zip(partCols)
        .map { case ((fn, ptype), col) =>
          AggregateCall(fn, Seq(BExpr.ref(col)), false, None, ptype)
        }
      if ps.forall(_.finish.isEmpty) then
        Aggregate(input, refs(keyCols), mergeCalls, a.columns)
      else
        val mergedCols = mergeCalls.indices.map(i => newColumn(s"m${i}", mergeCalls(i).ptype))
        val keyOut     = a.columns.take(k)
        val merged     = Aggregate(input, refs(keyCols), mergeCalls, keyOut ++ mergedCols)
        val starts     = ps.scanLeft(0)(_ + _.merge.size)
        val exprs      = ps
          .indices
          .map { i =>
            val cols = mergedCols.slice(starts(i), starts(i + 1)).map(BExpr.ref(_).expr)
            BExpr(ps(i).finish.map(_(cols)).getOrElse(cols.head))
          }
        Project(merged, refs(keyOut) ++ exprs, a.columns)
    }

  end partialAggregate

  /**
    * An aggregation `a` without keys over `c` (its child cut) as one grouped by the arguments its
    * DISTINCT calls share, and one over those groups, each with partial aggregation: the cut of
    * [[wvlet.lang.engine.plan.DistinctAggSplit]]. A DISTINCT call's FILTER becomes a count of its
    * rows per group. None when the DISTINCT calls differ in arguments or another call doesn't
    * decompose
    */
  private def splitDistinct(a: Aggregate, c: RuntimePlan, d: Dist): Option[RuntimePlan] =
    val args   = a.calls.find(_.distinct).map(_.args.toIndexedSeq).getOrElse(IndexedSeq.empty)
    val pieces = a.calls.filterNot(_.distinct).map(x => x -> pieceOf(x)).toMap
    val splits =
      options.splitDistinct && options.partialAggregation && args.nonEmpty &&
        a.calls.filter(_.distinct).forall(x => x.args == args && x.order.isEmpty) &&
        pieces.values.forall(_.nonEmpty)
    Option
      .when(splits) {
        def rowsOf(filter: BExpr) = AggregateCall("count_if", Seq(filter), false, None, PType.Int64)
        // Each different partial call once: the count of an avg is often a call of its own
        val partials = (
          a.calls.filter(_.distinct).flatMap(_.filter).map(rowsOf) ++
            a.calls.filterNot(_.distinct).flatMap(pieces(_).get.partial)
        ).distinct.toIndexedSeq
        val argCols  = args.zipWithIndex.map((x, i) => newColumn(s"d${i}", x.ptype))
        val partCols = partials.zipWithIndex.map((x, i) => newColumn(s"p${i}", x.ptype))
        def partCol(x: AggregateCall): BExpr = BExpr.ref(partCols(partials.indexOf(x)))
        val groups                           = new Aggregate(c, args, partials, argCols ++ partCols)
        partialAggregate(groups, c, d).map { grouped =>
          val calls = a
            .calls
            .map { x =>
              if x.distinct then
                Seq(
                  x.copy(
                    args = refs(argCols),
                    distinct = false,
                    filter = x
                      .filter
                      .map(f =>
                        BExpr(Compare(CmpOp.Gt, partCol(rowsOf(f)).expr, Const(0L, PType.Int64)))
                      )
                  )
                )
              else
                val p = pieces(x).get
                p.partial
                  .zip(p.merge)
                  .map { case (part, (fn, ptype)) =>
                    AggregateCall(fn, Seq(partCol(part)), false, None, ptype)
                  }
            }
          // Calls that share a partial merge it once
          val merges  = calls.flatten.distinct.toIndexedSeq
          val outCols = merges.zipWithIndex.map((x, i) => newColumn(s"o${i}", x.ptype))
          val over    = new Aggregate(grouped, IndexedSeq.empty, merges, outCols)
          val one     = partialAggregate(over, grouped, Dist.Spread).getOrElse(
            over.copy(child = gather(grouped, Dist.Spread))
          )
          val exprs = a
            .calls
            .zip(calls)
            .map { (x, cs) =>
              val vs    = cs.map(m => BExpr.ref(outCols(merges.indexOf(m))).expr)
              val piece = pieces.get(x).flatten
              val v     = piece.flatMap(_.finish).map(_(vs)).getOrElse(vs.head)
              // No groups have no counts to add: 0, not NULL
              if piece.exists(_.count) then
                BExpr(Coalesce(Seq(v, Const(0L, x.ptype)), x.ptype))
              else
                BExpr(v)
            }
          Project(one, exprs.toIndexedSeq, a.columns)
        }
      }
      .flatten

  end splitDistinct

  /**
    * A call as partial calls in the producer tasks, the aggregates (with their types) that merge
    * each partial result in the consumer, and how to finish the call from the merged values. A
    * `count` is 0 rather than NULL over no rows
    */
  private case class Piece(
      partial: Seq[AggregateCall],
      merge: Seq[(String, PType)],
      finish: Option[Seq[VExpr] => VExpr],
      count: Boolean = false
  )

  private def pieceOf(c: AggregateCall): Option[Piece] =
    def same(fn: String) = Some(Piece(Seq(c), Seq(fn -> c.ptype), None))
    if c.distinct || c.order.nonEmpty then
      None
    else
      c.name.toLowerCase match
        case "count" | "count_star" | "count_if" | "countif" =>
          same("sum").map(_.copy(count = true))
        case "sum" | "sum_if" =>
          same("sum")
        case n @ ("min" | "max" | "bool_and" | "bool_or" | "any_value") =>
          same(n)
        case "every" =>
          same("bool_and")
        case "avg" | "mean"
            if c.ptype == PType.Float64 && c.args.size == 1 &&
              !Set[PType](
                PType.IntervalT,
                PType.Date,
                PType.Timestamp,
                PType.TimestampTz,
                PType.Str
              ).contains(c.args.head.ptype) =>
          // Integers sum as doubles, as a local avg does: their sum may overflow
          val sumType =
            c.args.head.ptype match
              case d: PType.Decimal =>
                Aggregates.resultType("sum", Seq(d))
              case _ =>
                PType.Float64
          Some(
            Piece(
              Seq(
                c.copy(name = "sum", ptype = sumType),
                c.copy(name = "count", ptype = PType.Int64)
              ),
              Seq("sum" -> sumType, "sum" -> PType.Int64),
              Some(xs =>
                Arith(
                  ArithOp.Div,
                  CastExpr(xs(0), PType.Float64),
                  CastExpr(xs(1), PType.Float64),
                  PType.Float64
                )
              )
            )
          )
        case _ =>
          None
    end if

  end pieceOf

  private def sameTypes(l: IndexedSeq[BExpr], r: IndexedSeq[BExpr]): Boolean =
    l.map(_.ptype) == r.map(_.ptype)

  private def worse(a: Dist, b: Dist): Dist =
    if a == Dist.Single || b == Dist.Single then
      Dist.Single
    else if a == Dist.Spread || b == Dist.Spread then
      Dist.Spread
    else
      Dist.Task0

  private def refs(cs: IndexedSeq[Column]): IndexedSeq[BExpr] = cs.map(BExpr.ref)

  private def gather(c: RuntimePlan, d: Dist): RuntimePlan = exchange(
    c,
    d,
    ExchangeMode.Gather,
    IndexedSeq.empty,
    _ => ExchangePartitioning.Gather
  )

  private def broadcast(c: RuntimePlan, d: Dist): RuntimePlan = exchange(
    c,
    d,
    ExchangeMode.Broadcast,
    IndexedSeq.empty,
    _ => ExchangePartitioning.Broadcast
  )

  /**
    * Hash `c` by `keys`; with `merge`, each producer stream comes sorted by key `merge` (sorted
    * first unless `c` already is), for the consumer to read its streams merged
    */
  private def hash(
      c: RuntimePlan,
      d: Dist,
      keys: IndexedSeq[BExpr],
      merge: Option[Int] = None
  ): RuntimePlan = exchange(
    c,
    d,
    ExchangeMode.Hash,
    keys,
    positions => ExchangePartitioning.Hash(positions, options.hashBuckets),
    merge
  )

  /**
    * Close the stage of fragment `c` with an output partitioned by `keys` (key columns that `c`
    * doesn't output are computed in the stage), and return the input that reads it, with the
    * columns of `c`
    */
  private def exchange(
      c: RuntimePlan,
      d: Dist,
      mode: ExchangeMode,
      keys: IndexedSeq[BExpr],
      partitioning: IndexedSeq[Int] => ExchangePartitioning,
      merge: Option[Int] = None
  ): RuntimePlan = Option(sharedReads.get(c))
    .flatMap((s, positions) => directRead(s, positions, c, mode, keys))
    .getOrElse(exchangeStage(c, d, mode, keys, partitioning, merge))

  private def exchangeStage(
      c: RuntimePlan,
      d: Dist,
      mode: ExchangeMode,
      keys: IndexedSeq[BExpr],
      partitioning: IndexedSeq[Int] => ExchangePartitioning,
      merge: Option[Int]
  ): RuntimePlan =
    val out      = c.output
    val position = out.map(_.id).zipWithIndex.toMap
    val extra    = mutable.ArrayBuffer.empty[(BExpr, Column)]
    val keyPos   = keys.map {
      case BExpr(r: ColRef) if position.contains(ColumnId(r.index)) =>
        position(ColumnId(r.index))
      case k =>
        extra += k -> newColumn(s"key${extra.size}", k.ptype)
        out.size + extra.size - 1
    }
    val fragment =
      if extra.isEmpty then
        c
      else
        Project(c, refs(out) ++ extra.map(_._1), out ++ extra.map(_._2))
    // Each producer task's rows sorted by the merge key: its buckets' streams then are too
    val sorted = merge.map { k =>
      val key = BExpr.ref(fragment.output(keyPos(k)))
      if MergeJoins.sortedOn(fragment, key) then
        fragment
      else
        Sort(fragment, IndexedSeq(OrderKey(key, true, true)), None)
    }
    val stage  = close(sorted.getOrElse(fragment), d, partitioning(keyPos))
    val source = ExchangeInput(stage.id, mode, fragment.output.map(_.ptype))
    val input  = Scan(merge.fold(source)(k => source.withMergeKey(keyPos(k))), fragment.output)
    if extra.isEmpty then
      input
    else
      Project(input, refs(out), out)

  end exchangeStage

  private def close(plan: RuntimePlan, d: Dist, output: ExchangePartitioning): QueryStage =
    val fragment                     = readEachOnce(plan)
    val inputs                       = mutable.ArrayBuffer.empty[StageInput]
    var spread                       = false
    def leaves(p: RuntimePlan): Unit =
      p match
        case Scan(e: ExchangeInput, _, _, _) =>
          inputs += StageInput(e.stage, e.mode)
          if e.mode == ExchangeMode.Hash then
            spread = true
        case _: Scan =>
          spread = true
        case other =>
          other.children.foreach(leaves)
    leaves(fragment)
    val tasks =
      if d == Dist.Spread && spread then
        options.tasks
      else
        1
    val stage = QueryStage(
      stages.size,
      fragment,
      output,
      tasks,
      inputs.toIndexedSeq,
      replayable(fragment)
    )
    stages += stage
    stage

  end close

  /**
    * `p` with the shared CTEs that aren't computed once inlined, pruned to the `needed` columns of
    * its output with `columnPruning` (union inputs and join outputs narrowed)
    */
  private def prepare(p: RuntimePlan, needed: Option[Set[ColumnId]] = None): RuntimePlan =
    val inlined = inlineCTEs(p)
    if options.columnPruning then
      PruneColumns.prune(
        inlined,
        needed.getOrElse(inlined.output.map(_.id).toSet),
        OptimizerContext(pruneOptions),
        narrow = true,
        onCTE = record
      )
    else
      inlined

  /** `p` with the shared CTEs that aren't computed once inlined */
  private def inlineCTEs(p: RuntimePlan): RuntimePlan =
    p match
      case r: CTERef if !computedOnce(r.cte) =>
        inlineCTEs(inlineCTE(r))
      case r: CTERef =>
        r
      case other =>
        other.withChildren(other.children.map(inlineCTEs))

  private lazy val pruneOptions: OptimizerOptions =
    val off =
      Option.when(!options.aggregatePruning)(Optimization.PruneAggregates) ++
        Option.when(!options.rowCountScans)(Optimization.RowCountScans)
    OptimizerOptions().withDisabled(off.toSeq*)

  // Record that reader `r` reads its `needed` columns (at least one, which carries the row count)
  private def record(r: CTERef, needed: Set[ColumnId]): Unit =
    if recording then
      val positions = r.columns.indices.filter(i => needed.contains(r.columns(i).id))
      val set       = sharedNeeds.computeIfAbsent(r.cte, _ => mutable.BitSet())
      set ++= (
        if positions.isEmpty then
          Seq(0)
        else
          positions
      )

  /**
    * Plan the body of each shared CTE computed once for its readers, as the local engine does when
    * it lowers one ([[SharedResults]]): keep the rows that the readers' filters agree on, and only
    * the distinct rows where no reader counts duplicates. A body is planned after every body that
    * reads it, whose own readers' filters may reach the filters above that read
    */
  private def planSharedBodies(
      plan: RuntimePlan,
      prepared: RuntimePlan,
      o: OptimizerOptions
  ): Unit =
    val optimizer = Optimizer.default(o, newColumnId = Some(() => newColumn("", PType.Int64).id))
    val filters = java.util.IdentityHashMap[SharedCTE, mutable.ArrayBuffer[Option[JoinCondition]]]()
    val counted = mutable.Set.empty[SharedCTE]
    def read(cte: SharedCTE, filter: Option[JoinCondition], inSet: Boolean): Unit =
      filters.computeIfAbsent(cte, _ => mutable.ArrayBuffer.empty) += filter
      if !inSet then
        counted += cte
    def readers(p: RuntimePlan, inSet: Boolean): Unit =
      p match
        case Filter(CTERef(cte, columns), cond, counts) =>
          val e = cte.overBody(columns, cond.expr)
          read(
            cte,
            Some(JoinCondition(BExpr(e), PushDownFilters.remapCounts(cond.expr, e, counts))),
            ReduceSemiJoins.childContexts(p, inSet).head
          )
        case CTERef(cte, _) =>
          read(cte, None, inSet)
        case _ =>
          p.children.zip(ReduceSemiJoins.childContexts(p, inSet)).foreach(readers(_, _))

    readers(prepared, inSet = false)
    readersFirst(plan)
      .filter(computedOnce)
      .foreach { cte =>
        // A body may only read another CTE (`distributed_shared_subplans`), planned through it
        val body        = inlineCTEs(cte.body)
        val readFilters = Option(filters.get(cte)).map(_.toSeq).getOrElse(Nil)
        val agreed      =
          if readFilters.nonEmpty && readFilters.forall(_.nonEmpty) &&
            o.isEnabled(Optimization.PushDownFilters) &&
            o.isEnabled(Optimization.PushDownCTEFilters)
          then
            PushDownFilters.shared(readFilters.flatten)
          else
            Nil
        val filtered =
          if agreed.isEmpty then
            body
          else
            optimizer.pushFilters(body, agreed)
        val needed = Option(sharedNeeds.get(cte))
          .map(_.toSet[Int].map(body.output(_).id))
          .getOrElse(body.output.map(_.id).toSet)
        val inSet =
          readFilters.nonEmpty && !counted.contains(cte) &&
            o.isEnabled(Optimization.ReduceSemiJoins)
        val reduced =
          if inSet then
            optimizer.reduceSemiJoins(optimizer.pruneColumns(filtered, needed), needed)
          else
            filtered
        val planned = optimizer.pushScanFilters(
          if agreed.isEmpty then
            reduced
          else
            optimizer.afterReaderFilters(reduced)
        )
        sharedBodies.put(cte, planned)
        readers(prepare(planned, Some(needed)), inSet)
      }

  end planSharedBodies

  /**
    * The shared CTEs read in `plan` and in their bodies, each after the ones whose bodies read it
    */
  private def readersFirst(plan: RuntimePlan): Seq[SharedCTE] =
    val visited                    = java.util.IdentityHashMap[SharedCTE, Unit]()
    var order                      = List.empty[SharedCTE]
    def walk(p: RuntimePlan): Unit =
      p match
        case CTERef(cte, _) =>
          if !visited.containsKey(cte) then
            visited.put(cte, ())
            walk(cte.body)
            order = cte :: order
        case other =>
          other.children.foreach(walk)
    walk(plan)
    order

  /**
    * A read of a shared CTE as the CTE's body, which this reader computes again, with column ids of
    * its own: a runtime filter of one reader's scan must not find the scan of another
    */
  private def inlineCTE(r: CTERef): RuntimePlan =
    val (body, _) = RenewColumnIds(r.cte.body, () => newId())
    // A reader reads the first columns of the body: the body may carry more (CTEJoinKeys)
    Project(body, r.columns.indices.map(i => BExpr.ref(body.output(i))), r.columns)

  // How many times each shared CTE is read, in the plan and in the bodies of CTEs it reads
  private def countCTEReads(plan: RuntimePlan): Map[SharedCTE, Int] =
    val counts                     = java.util.IdentityHashMap[SharedCTE, Int]()
    def walk(p: RuntimePlan): Unit =
      p match
        case CTERef(cte, _) =>
          val n = counts.getOrDefault(cte, 0)
          counts.put(cte, n + 1)
          if n == 0 then
            walk(cte.body)
        case other =>
          other.children.foreach(walk)
    walk(plan)
    import scala.jdk.CollectionConverters.*
    counts.asScala.toMap

  /**
    * Whether a shared CTE is one stage that its readers read: when several read it and its body
    * does more than read scans, which costs less to repeat than to exchange, or calls a volatile
    * function, whose values must be the same for each reader
    */
  private def computedOnce(cte: SharedCTE): Boolean =
    options.sharedStages && cteReads.getOrElse(cte, 0) > 1 &&
      (!StageCutter.onlyScans(cte.body, throughCTEs = false) || callsVolatile(cte.body))

  // A read of `r.cte`'s stage, cut once: hashed reads spread over tasks, gathered ones in task 0
  private def readShared(r: CTERef): (RuntimePlan, Dist) =
    val s = Option(sharedStages.get(r.cte)).getOrElse {
      val body      = sharedBodies.getOrDefault(r.cte, r.cte.body)
      val positions = Option(sharedNeeds.get(r.cte))
        .map(_.toIndexedSeq)
        .getOrElse(r.cte.body.output.indices)
      // A body planned for its readers may output only the columns they read
      val wanted   = positions.map(r.cte.body.output(_))
      val pruned   = prepare(body, Some(wanted.map(_.id).toSet))
      val narrowed =
        if pruned.output.map(_.id) == wanted.map(_.id) then
          pruned
        else
          Project(pruned, wanted.map(BExpr.ref), wanted)
      val (fragment, d) = cutNode(narrowed)
      val hashed        = d == Dist.Spread
      val out           =
        if hashed then
          ExchangePartitioning.Hash(fragment.output.indices, options.hashBuckets)
        else
          ExchangePartitioning.Gather
      val stage = SharedStage(close(fragment, d, out).id, hashed, positions)
      sharedStages.put(r.cte, stage)
      stage
    }
    val mode =
      if s.hashed then
        ExchangeMode.Hash
      else
        ExchangeMode.Gather
    // The reader's columns that a reader reads: the others are read by no node above it
    val kept      = r.columns.indices.filter(s.positions.contains)
    val positions = kept.map(s.positions.indexOf)
    val read      = sharedInput(s, mode, kept.map(r.columns), positions)
    sharedReads.put(read, (s, positions))
    (
      read,
      if s.hashed then
        Dist.Spread
      else
        Dist.Task0
    )

  end readShared

  // The rows of shared stage `s` read by `mode`, as `columns`: its columns at `positions`
  private def sharedInput(
      s: SharedStage,
      mode: ExchangeMode,
      columns: IndexedSeq[Column],
      positions: IndexedSeq[Int]
  ) =
    val types = stages(s.id).plan.output.map(_.ptype)
    val cols  = types.indices.map(i => newColumn(s"c${i}", types(i)))
    Project(Scan(ExchangeInput(s.id, mode, types), cols), refs(positions.map(cols)), columns)

  /**
    * Read shared stage `s` by `mode` in place of an exchange of `c`, its read, if the stage is
    * written as `mode` needs: a broadcast or gather reads every bucket, and a hash read needs the
    * stage hashed by its keys, which the first such read fixes
    */
  private def directRead(
      s: SharedStage,
      positions: IndexedSeq[Int],
      c: RuntimePlan,
      mode: ExchangeMode,
      keys: IndexedSeq[BExpr]
  ): Option[RuntimePlan] =
    mode match
      case ExchangeMode.Broadcast | ExchangeMode.Gather =>
        Some(sharedInput(s, mode, c.output, positions))
      case ExchangeMode.Hash if s.hashed =>
        val position = c.output.map(_.id).zipWithIndex.toMap
        val keyPos   = keys.collect {
          case BExpr(r: ColRef) if position.contains(ColumnId(r.index)) =>
            positions(position(ColumnId(r.index)))
        }
        val stage  = stages(s.id)
        val hashed = ExchangePartitioning.Hash(keyPos, options.hashBuckets)
        if keyPos.size != keys.size || keyPos.isEmpty || s.keysFixed && stage.output != hashed then
          None
        else
          s.keysFixed = true
          stages(s.id) = stage.copy(output = hashed)
          Some(sharedInput(s, mode, c.output, positions))
      case _ =>
        None

  /**
    * `p` reading each producer stage once: a second read of a stage reads a copy of it, written as
    * the stage is, so that each consumer task of a stage reads a producer's bucket once
    */
  private def readEachOnce(p: RuntimePlan): RuntimePlan =
    val seen                              = mutable.Set.empty[Int]
    def walk(x: RuntimePlan): RuntimePlan =
      x match
        case s @ Scan(e: ExchangeInput, cols, _, _) =>
          if seen.add(e.stage) then
            s
          else
            s.copy(source = ExchangeInput(copyOf(e.stage), e.mode, cols.map(_.ptype)))
        case other if other.children.isEmpty =>
          other
        case other =>
          other.withChildren(other.children.map(walk))
    val reads = exchangeReads(p)
    if reads.distinct.size == reads.size then
      p
    else
      walk(p)

  private def exchangeReads(p: RuntimePlan): Seq[Int] =
    p match
      case Scan(e: ExchangeInput, _, _, _) =>
        Seq(e.stage)
      case other =>
        other.children.flatMap(exchangeReads)

  // A stage that passes stage `id`'s rows on, written the same way
  private def copyOf(id: Int): Int =
    val s     = stages(id)
    val types = s.plan.output.map(_.ptype)
    val cols  = types.indices.map(i => newColumn(s"c${i}", types(i)))
    s.output match
      case h: ExchangePartitioning.Hash =>
        close(Scan(ExchangeInput(id, ExchangeMode.Hash, types), cols), Dist.Spread, h).id
      case other =>
        close(Scan(ExchangeInput(id, ExchangeMode.Gather, types), cols), Dist.Task0, other).id

  private def maxColumnId(plan: RuntimePlan): Int =
    // Each body once, however often it is read
    val seen                       = java.util.IdentityHashMap[SharedCTE, Unit]()
    var max                        = 0
    def walk(p: RuntimePlan): Unit =
      p.output.foreach(c => max = math.max(max, c.id.value))
      p match
        case CTERef(cte, _) if !seen.containsKey(cte) =>
          seen.put(cte, ())
          walk(cte.body)
        case _ =>
          p.children.foreach(walk)
    walk(plan)
    max

end StageCutter

object StageCutter:

  /**
    * Whether `p` only reads scans (with filters, projections and unnests over them), which costs
    * less to repeat than to exchange; with `throughCTEs`, also through the bodies of CTEs it reads
    */
  private[distributed] def onlyScans(p: RuntimePlan, throughCTEs: Boolean): Boolean =
    p match
      case CTERef(cte, _) if throughCTEs =>
        onlyScans(cte.body, throughCTEs)
      case _: Scan | _: Values | _: Filter | _: Project | _: Unnest =>
        p.children.forall(onlyScans(_, throughCTEs))
      case _ =>
        false

  /** Whether `p` is a scan read by bucket ([[BucketedSource]]), as a bucket join reads them */
  def isBucketed(p: RuntimePlan): Boolean =
    p match
      case Scan(_: BucketedSource, _, _, _) =>
        true
      case _ =>
        false

  /** Whether a join's output is per left row: its right input may be read whole by every task */
  def perLeftRow(kind: JoinKind): Boolean =
    kind match
      case JoinKind.Inner | JoinKind.Left | JoinKind.Semi | JoinKind.Anti | JoinKind.Cross =>
        true
      case _ =>
        false

  /** Whether a join's output is per right row: its left input may be read whole by every task */
  def perRightRow(kind: JoinKind): Boolean =
    kind match
      case JoinKind.Inner | JoinKind.Right | JoinKind.RightSemi | JoinKind.RightAnti | JoinKind
            .Cross =>
        true
      case _ =>
        false

  /**
    * Whether every attempt of a task of `p` makes the same rows in the same order: only row-local
    * nodes over scans and exchange inputs (both read in a fixed order), without volatile functions
    */
  def replayable(p: RuntimePlan): Boolean =
    val nodeOk =
      p match
        case _: Scan | _: Values | _: Union =>
          true
        case f: Filter =>
          !volatile(f.cond.expr)
        case x: Project =>
          !x.exprs.exists(e => volatile(e.expr))
        case u: Unnest =>
          !u.lists.exists(e => volatile(e.expr))
        case _ =>
          false
    nodeOk && p.children.forall(replayable)

  private def volatile(e: VExpr): Boolean = RowFn.callsVolatile(e)

  // Of a body that only reads scans ([[StageCutter.onlyScans]])
  private def callsVolatile(p: RuntimePlan): Boolean =
    val exprs =
      p match
        case f: Filter =>
          Seq(f.cond)
        case x: Project =>
          x.exprs
        case u: Unnest =>
          u.lists
        case _ =>
          Nil
    exprs.exists(e => volatile(e.expr)) || p.children.exists(callsVolatile)

end StageCutter
