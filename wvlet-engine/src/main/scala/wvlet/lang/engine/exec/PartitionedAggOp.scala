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
package wvlet.lang.engine.exec

import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*

import scala.collection.mutable

/**
  * Hash aggregation by grouping keys in parallel: input rows are split into partitions by the hash
  * of their key, so that every group falls in one partition, and each partition is aggregated as a
  * task of `runner`. Output: the groups of partition 0, then of partition 1, and so on.
  *
  * Inputs of fewer than `minParallelRows` rows are aggregated on the calling thread, in the input's
  * group order, as [[HashAggOp]] does. `expectedGroups` (0 when unknown) pre-sizes the group
  * tables, split across the partitions.
  *
  * With `parallelPartitioning`, input rows are routed to partitions as tasks too: each task hashes
  * and scatters a contiguous run of input batches, and each partition joins the tasks' rows in
  * input order, so its rows (and its groups' first-seen order) are the same as routing them on the
  * calling thread.
  *
  * With `sortedSplits` (`sorted_agg_splits`), input that comes in non-decreasing order of an
  * integer grouping key is instead cut at key changes into contiguous runs ([[SortedAggSplits]]),
  * each aggregated as a partition without hashing or scattering its rows; the output is then in key
  * order.
  *
  * With `sizeByRows`, a partition of an aggregation whose estimate reached
  * [[GroupTable.MaxPresizeGroups]] sizes its tables for its row count, up to that cap.
  *
  * With `packKeys`, each partition whose key columns are integers or dates that fit in one Int64
  * groups by the packed key ([[AggKeyPacking]], from the ranges of the partition's rows) and
  * unpacks the key columns of its groups.
  *
  * With `spill` (`spill_aggregation`), an input that would take the query past its spill threshold
  * ([[MemoryContext.tryReserve]]) is split by key hash into [[AggSpill.Partitions]] spill files
  * instead, buffered rows first, and the files are aggregated in waves that fit ([[AggSpill]]).
  *
  * With `countRouting` (`count_agg_routing`), routing rows to the partitions in memory first
  * reserves the copy it makes. When the copy would take the query past its spill threshold, the
  * buffered input spills instead, and each input batch is dropped once routed.
  */
class PartitionedAggOp(
    val child: Operator,
    val keys: IndexedSeq[VExpr],
    val aggs: IndexedSeq[AggCall],
    val schema: Schema,
    runner: TaskRunner,
    minParallelRows: Int = PartitionedAggOp.MinParallelRows,
    val expectedGroups: Int = 0,
    parallelPartitioning: Boolean = true,
    val packKeys: Boolean = false
) extends Operator:
  require(keys.nonEmpty, "PartitionedAggOp needs grouping keys")

  override def name: String            = s"PartitionedAgg[parallelism=${runner.parallelism}]"
  override def children: Seq[Operator] = Seq(child)
  override protected def details       =
    s"(keys=[${keys.map(_.display).mkString(", ")}], aggs=[${aggs.map(_.display).mkString(", ")}])"

  private var result: Iterator[Batch] = null
  // The partitions being aggregated, which a reader may leave before the last one
  private var partitions: TaskRunner.Results[Seq[Batch]] = TaskRunner.Results.empty

  /** Whether decimal keys are grouped and packed as their unscaled Long values */
  var longDecimalKeys: Boolean = true

  /** Set [[longDecimalKeys]] */
  def withLongDecimalKeys(enabled: Boolean): this.type =
    longDecimalKeys = enabled
    this

  /** Whether the partitions' hash aggregations fuse their accumulators (`fused_accumulators`) */
  var fuseAccumulators: Boolean = true

  /** Set [[fuseAccumulators]] */
  def withFusedAccumulators(enabled: Boolean): this.type =
    fuseAccumulators = enabled
    this

  /** Whether the partitions' fused folds are column-major (`column_major_fused_sums`) */
  var columnMajorSums: Boolean = true

  /** Set [[columnMajorSums]] */
  def withColumnMajorSums(enabled: Boolean): this.type =
    columnMajorSums = enabled
    this

  /** Whether the partitions group a single Int64 key through a [[LongGroupTable]] */
  var longGroupTables: Boolean = true

  /** Set [[longGroupTables]] */
  def withLongGroupTables(enabled: Boolean): this.type =
    longGroupTables = enabled
    this

  /**
    * Whether string keys held as ASCII bytes are grouped by their bytes (`string_key_bytes`,
    * [[GroupTable.StrStore]])
    */
  var stringKeyBytes: Boolean = true

  /** Set [[stringKeyBytes]] */
  def withStringKeyBytes(enabled: Boolean): this.type =
    stringKeyBytes = enabled
    this

  /**
    * Whether the partitions group runs of non-decreasing single Int64 keys without hashing them
    * (`sorted_group_runs`). Partials of a scan sorted by the key arrive in part order, so each
    * partition's rows keep the order
    */
  var sortedGroupRuns: Boolean = true

  /** Set [[sortedGroupRuns]] */
  def withSortedGroupRuns(enabled: Boolean): this.type =
    sortedGroupRuns = enabled
    this

  /**
    * Whether input sorted by an integer grouping key is split at key changes into contiguous runs
    * aggregated as the partitions, instead of hashing and scattering its rows (`sorted_agg_splits`,
    * [[SortedAggSplits]])
    */
  var sortedSplits: Boolean = true

  /** Set [[sortedSplits]] */
  def withSortedSplits(enabled: Boolean): this.type =
    sortedSplits = enabled
    this

  /**
    * Whether hash-routed input with packable keys is routed by one packed key
    * (`packed_agg_routing`): the routing tasks pack the keys from their ranges over the whole input
    * and copy only the packed key and the aggregates' columns into the partitions, which group by
    * the packed key without packing their rows again. Otherwise every column of the partitions'
    * rows is copied, and each partition packs its keys from its own ranges
    */
  var packedRouting: Boolean = true

  /** Set [[packedRouting]] */
  def withPackedRouting(enabled: Boolean): this.type =
    packedRouting = enabled
    this

  /**
    * Whether a partition sizes its group table and aggregate state for its exact row count (at most
    * [[GroupTable.MaxPresizeGroups]]), when the aggregation's group estimate reached that cap
    * (`size_partitions_by_rows`). A partition has at most one group per row, and a capped estimate
    * split over the partitions sized each for a fraction of its groups (4096 of ~50K for TPC-DS q97
    * and q78 at SF10), so the table rehashed and the state grew several times
    */
  var sizeByRows: Boolean = true

  /** Set [[sizeByRows]] */
  def withSizeByRows(enabled: Boolean): this.type =
    sizeByRows = enabled
    this

  /** Whether an input past the query's spill threshold spills to files (`spill_aggregation`) */
  var spill: Boolean = true

  /** Set [[spill]] */
  def withSpill(enabled: Boolean): this.type =
    spill = enabled
    this

  /**
    * Whether routing rows to partitions in memory reserves its copy, spilling the input when the
    * copy doesn't fit (`count_agg_routing`)
    */
  var countRouting: Boolean = true

  /** Set [[countRouting]] */
  def withCountRouting(enabled: Boolean): this.type =
    countRouting = enabled
    this

  /**
    * Whether a buffered input batch whose deferred columns take a few rows of larger sources is
    * gathered as it is buffered (`compact_buffered_agg_input`), so that it holds and counts only
    * its rows: buffered as is, it keeps the whole sources alive while counting only its positions
    */
  var compactInput: Boolean = true

  /** Set [[compactInput]] */
  def withCompactInput(enabled: Boolean): this.type =
    compactInput = enabled
    this

  /**
    * Whether a spilled partition's rows are routed to its in-memory partitions by another hash than
    * the one that chose its file (`spilled_routing_remix`)
    */
  var remixSpilledRouting: Boolean = true

  /** Set [[remixSpilledRouting]] */
  def withRemixSpilledRouting(enabled: Boolean): this.type =
    remixSpilledRouting = enabled
    this

  /**
    * Whether the rows of a spilled chunk that share their keys are merged before they are written
    * (`merge_spilled_partials`, [[SpilledPartials]])
    */
  var mergeSpilledPartials: Boolean = true

  /** Set [[mergeSpilledPartials]] */
  def withMergeSpilledPartials(enabled: Boolean): this.type =
    mergeSpilledPartials = enabled
    this

  private def withKernelOptions(op: HashAggOp): HashAggOp = op
    .withFusedAccumulators(fuseAccumulators)
    .withColumnMajorSums(columnMajorSums)
    .withLongGroupTables(longGroupTables)
    .withSortedGroupRuns(sortedGroupRuns)
    .withStringKeyBytes(stringKeyBytes)

  private def spilledPartials: Option[SpilledPartials] =
    if mergeSpilledPartials then
      SpilledPartials.of(
        child.schema,
        keys,
        aggs,
        op => withKernelOptions(op.withKeyOptions(pack = packKeys, longDecimals = longDecimalKeys))
      )
    else
      None

  /**
    * The condition of the filter above, over this aggregation's output, that a spilled input's
    * groups are tested by as each file is aggregated (`filter_spilled_groups`,
    * [[SpilledGroupFilter]]); null for none
    */
  var groupFilter: VExpr = null

  /** Set [[groupFilter]] */
  def withGroupFilter(cond: VExpr): this.type =
    groupFilter = cond
    this

  // Routes the input to spill files past the threshold, or null while it fits in memory
  private var spilled: AggSpillRouter = null

  /**
    * Runs each time the reservation of the groups returned so far returns, which is before the last
    * group when they come from spill files: a reader that keeps the groups counts them then
    */
  private[exec] var onGroupsReleased: () => Unit = () => ()

  /** Whether the last aggregation routed its rows by a packed key (for tests) */
  private[engine] var usedPackedRouting: Boolean = false

  /** Whether the last aggregation split its input at sorted key changes (for tests) */
  private[engine] var usedSortedSplits: Boolean = false

  // The query's memory budget, captured where the aggregation is planned
  private val memory = MemoryContext.current.child()

  // The buffered input's reservation, released when the input spills
  private val inputMemory = memory.child()

  protected def nextBatch(): Batch =
    if result == null then
      result = aggregate()
    if result.hasNext then
      result.next()
    else
      // Done: the buffer is dropped, so its reservation returns before the query ends
      result = Iterator.empty
      memory.release()
      null

  override def close(): Unit =
    partitions.stop()
    super.close()

  private def aggregate(): Iterator[Batch] =
    // Deferred columns are gathered by the tasks that route the batches
    val input = readInput()
    if spilled != null then
      aggregateSpilled()
    else
      aggregateInput(input, memory, expectedGroups, parallel = true, top = true)

  // Whether this aggregation's input can go to spill files
  private def canSpillInput: Boolean =
    spill && memory.canSpill && SpillBlocks.spillable(child.schema)

  /**
    * Hand the buffered batches to a new spill router, dropping each once handed over; the router
    * reserves them again until they are routed
    */
  private def spillBuffered(buffered: mutable.IndexedSeq[Batch], count: Int): Unit =
    spilled = AggSpillRouter(
      child.schema,
      keys,
      longDecimalKeys,
      memory,
      runner,
      countCopies = countRouting,
      partials = spilledPartials
    )
    inputMemory.release()
    var i = 0
    while i < count do
      spilled.add(buffered(i))
      buffered(i) = null
      i += 1

  /** The groups of the spilled input, partition by partition ([[AggSpill]]) */
  private def aggregateSpilled(): Iterator[Batch] =
    val files = spilled.finish()
    spilled = null
    // A file that does not fit alone is split again with another seed
    def split(f: SpillFile): IndexedSeq[SpillFile] =
      val sub = AggSpillRouter(
        child.schema,
        keys,
        longDecimalKeys,
        memory,
        runner,
        seed = 1,
        countCopies = countRouting,
        partials = spilledPartials
      )
      try
        f.read().foreach(sub.add)
      catch
        case e: Throwable =>
          sub.abort()
          throw e
      val parts = sub.finish()
      f.delete()
      parts
    val groups = expectedGroups / AggSpill.Partitions
    AggSpill.aggregate(
      files,
      memory,
      runner,
      0,
      split,
      (bs, ctx, parallel) =>
        val all = aggregateInput(bs.toArray, ctx, groups, parallel, top = false).toSeq
        val out =
          if groupFilter == null then
            all
          else
            SpilledGroupFilter.keep(groupFilter, all)
        if countRouting then
          out.map(PartitionedAggOp.ownStrings(_, ctx))
        else
          out
      ,
      () => onGroupsReleased()
    )

  end aggregateSpilled

  /**
    * The groups of `input` (in memory), reserving the partitions' groups in `ctx`. Without
    * `parallel`, on the calling thread (a task of `runner` must not wait for its tasks). With
    * [[countRouting]], the routed copy is reserved first, and `top` (the aggregation's own input)
    * spills the input instead when the copy doesn't fit
    */
  private def aggregateInput(
      input: Array[Batch],
      ctx: MemoryContext,
      expectedGroups: Int,
      parallel: Boolean,
      top: Boolean
  ): Iterator[Batch] =
    val total = input.map(_.size.toLong).sum
    // The packed key column appended to the input columns
    val packedIn = Schema(child.schema.fields :+ Field("__packed_key", PType.Int64))
    val packedAt = ColRef(child.schema.size, PType.Int64, "__packed_key")
    // A partition has at most one group per row. With `routed`, the batches hold the packed key of
    // that packing as one more column
    def aggregateAll(
        batches: Seq[Batch],
        groups: Int,
        routed: Option[AggKeyPacking] = None
    ): Seq[Batch] =
      val rows = batches.map(_.size).sum
      // A capped estimate gives no upper bound below the rows. The cap bounds the zero-filled
      // memory of an overestimate per partition, as it does for one table
      val presize =
        if sizeByRows && expectedGroups >= GroupTable.MaxPresizeGroups then
          math.min(rows, GroupTable.MaxPresizeGroups)
        else
          math.min(groups, rows)
      def run(in: Schema, bs: Seq[Batch], ks: IndexedSeq[VExpr], out: Schema): Seq[Batch] =
        // Built on a task's thread: the partition's groups count in this aggregation's query
        val op = MemoryContext
          .withCurrent(ctx)(HashAggOp(BatchesOp(in, bs), ks, aggs, out, presize))
          // The keys are packed here from the partition's exact ranges, when they can be
          .withKeyOptions(pack = false, longDecimals = longDecimalKeys)
        withKernelOptions(op)
        // The partition's table returns its groups once drained; its output counts here
        try ctx.drain(op)
        finally op.close()
      val keyVecs =
        if routed.isEmpty && packKeys && AggKeyPacking.packable(keys.map(_.ptype), longDecimalKeys)
        then
          batches.map(b => (keys.map(_.eval(b)).toArray, b.size))
        else
          Nil
      val packing =
        if routed.isDefined then
          routed
        else if keyVecs.isEmpty then
          None
        else
          AggKeyPacking.of(keys.map(_.ptype), keyVecs, longDecimalKeys)
      packing match
        case Some(packing) =>
          // The packed key as one more input column, whose groups unpack into the key columns
          val packed =
            if routed.isDefined then
              batches
            else
              batches
                .zip(keyVecs)
                .map((b, kv) => Batch(b.columns :+ packing.pack(kv._1, b.size), b.size))
          val out = Schema(Field("__packed_key", PType.Int64) +: schema.fields.drop(keys.size))
          run(packedIn, packed, IndexedSeq(packedAt), out).map { b =>
            val k = packing.unpack(b.columns(0).asInstanceOf[LongVec], b.size)
            Batch(k ++ b.columns.drop(1), b.size)
          }
        case None =>
          run(child.schema, batches, keys, schema)
    end aggregateAll
    if total < minParallelRows || runner.parallelism <= 1 || !parallel then
      return aggregateAll(input.map(_.compact()).toIndexedSeq, expectedGroups).iterator
    val parts  = GroupTable.partitionCount(runner.parallelism)
    val splits =
      if sortedSplits then
        SortedAggSplits.of(input.toIndexedSeq, keys, parts)
      else
        None
    splits match
      case Some(runs) =>
        // Each run holds every row of its groups, and the runs come in key order
        usedSortedSplits = true
        val handles = runs.map { r =>
          val rows   = r.iterator.map(input(_).size.toLong).sum
          val groups = (expectedGroups.toLong * rows / math.max(1L, total)).toInt
          runner.submit(() => aggregateAll(r.map(i => input(i).compact()), groups))
        }
        partitions = TaskRunner.Results(handles)
        return partitions.flatten
      case None =>
    val parallelRuns = parallelPartitioning && input.size > 1
    // Contiguous runs of input batch positions, about two per thread, routed as tasks
    val runs: IndexedSeq[Range] =
      if parallelRuns then
        val n    = math.min(input.size, runner.parallelism * 2)
        val step = (input.size + n - 1) / n
        (0 until input.size by step).map(i => i until math.min(input.size, i + step))
      else
        IndexedSeq(0 until input.size)
    def eachRun[A](f: Range => A): IndexedSeq[A] =
      if parallelRuns then
        TaskRunner.runAll(runner, runs.size)(i => f(runs(i)))
      else
        runs.map(f)
    val types = keys.map(_.ptype)
    // The packing of the keys over the whole input, for routing by the packed key. Only column
    // keys: they read the same values in both passes, without evaluating an expression twice
    val packing: Option[AggKeyPacking] =
      if packedRouting && packKeys && keys.forall(_.isInstanceOf[ColRef]) &&
        AggKeyPacking.packable(types, longDecimalKeys)
      then
        val ranges = eachRun { run =>
          AggKeyPacking.ranges(
            types,
            run.map { i =>
              val b = input(i)
              (keys.map(_.eval(b.compact())).toArray, b.size)
            },
            longDecimalKeys
          )
        }
        if ranges.forall(_.isDefined) then
          AggKeyPacking.ofRanges(types, ranges.flatten)
        else
          None
      else
        None
    usedPackedRouting = packing.isDefined
    // The columns a partition reads when grouping by the packed key: the aggregates' and the key
    val routedColumns = (PartitionedAggOp.columnRefs(aggs) + packedAt.index).toArray.sorted
    // The routed copy, reserved until the partitions are aggregated
    val routing = ctx.child()
    if countRouting then
      val bytes = PartitionedAggOp.routedBytes(input, routedColumns, packing.isDefined)
      if !top || !canSpillInput then
        // A spill wave's partition (admitted by its wave), or nowhere to spill to: the copy counts
        // toward the query's limit. Grouping a wave's partition on one thread instead made no
        // difference to TPC-DS at SF10 under a 256 MB threshold
        routing.reserve(bytes)
      else if !routing.tryReserve(bytes) then
        try
          spillBuffered(mutable.ArraySeq.make(input), input.length)
        catch
          case e: Throwable =>
            // No routing task may write after the query's spill files close
            if spilled != null then
              spilled.abort()
            throw e
        return aggregateSpilled()
    // The rows of each input batch in each partition
    def route(run: Range): Array[mutable.ArrayBuffer[Batch]] =
      val hasher =
        if packing.isDefined then
          GroupTable(IndexedSeq(PType.Int64), 0, false)
        else
          GroupTable(types, 0, longDecimalKeys, byteKeys = stringKeyBytes)
      val out = Array.fill(parts)(mutable.ArrayBuffer.empty[Batch])
      run.foreach { i =>
        // Copying each partition's rows from compact columns is cheaper than composing every
        // partition's positions over the deferred columns' sources, and than reading them in place
        // at the positions
        val b = input(i).compact()
        // Routed: the input no longer holds the rows the partitions don't reference
        if countRouting then
          input(i) = null
        packing match
          case Some(pk) =>
            val key  = pk.pack(keys.map(_.eval(b)).toArray, b.size)
            val idx  = GroupTable.partitionRows(hasher.keyHashes(Array(key), b.size), b.size, parts)
            val wide = Batch(b.columns :+ key, b.size)
            var p    = 0
            while p < parts do
              if idx(p).nonEmpty then
                // The columns no aggregate reads stay deferred, never read. The partition task that
                // reads t starts after this routing task finished
                val t = wide.take(idx(p), idx(p).length)
                routedColumns.foreach(t.column)
                out(p) += t
              p += 1
          case None =>
            val h = hasher.keyHashes(keys.map(_.eval(b)).toArray, b.size)
            // A spill file's rows share the leading bits of this hash (or, in a split file, of the
            // file it was split from), which would pick one partition for all of them
            if remixSpilledRouting && !top then
              AggSpillRouter.reseed(h, b.size, PartitionedAggOp.InMemorySeed)
            val idx = GroupTable.partitionRows(h, b.size, parts)
            var p   = 0
            while p < parts do
              if idx(p).nonEmpty then
                out(p) += b.gather(idx(p), idx(p).length)
              p += 1
      }
      out
    end route
    val routed = eachRun(route)
    if !top then
      PartitionedAggOp.spilledRoutings.incrementAndGet()
      PartitionedAggOp
        .spilledRoutedPartitions
        .addAndGet((0 until parts).count(p => routed.exists(_(p).nonEmpty)))
    val handles = (0 until parts).map { p =>
      val ps = routed.flatMap(_(p))
      runner.submit(() => aggregateAll(ps, expectedGroups / parts, packing))
    }
    partitions = TaskRunner.Results(handles)
    val groups = partitions.flatten
    // Every partition finished once its groups are taken: the routed rows are dropped
    new Iterator[Batch]:
      def hasNext: Boolean =
        val more = groups.hasNext
        if !more then
          routing.release()
        more
      def next(): Batch = groups.next()

  end aggregateInput

  /**
    * Every input batch, in order, with deferred columns left deferred (see [[Batch.take]]) unless
    * they take few rows of larger sources ([[compactInput]]). Past the spill threshold, the rows go
    * to [[spilled]] instead, and the result is empty
    */
  private def readInput(): Array[Batch] =
    val canSpill = canSpillInput
    val b        = mutable.ArrayBuffer.empty[Batch]
    try
      var x = child.next()
      while x != null do
        if compactInput && PartitionedAggOp.holdsLargerSources(x) then
          x = x.compact()
        if spilled != null then
          spilled.add(x)
        else if !canSpill then
          // Deferred columns left deferred count without being gathered here
          inputMemory.reserve(x)
          b += x
        else if inputMemory.tryReserve(MemoryContext.estimatedBytes(x)) then
          b += x
        else
          spillBuffered(b, b.size)
          b.clear()
          spilled.add(x)
        x = child.next()
    catch
      case e: Throwable =>
        // No routing task may write after the query's spill files close
        if spilled != null then
          spilled.abort()
        throw e
    end try
    b.toArray

  end readInput

end PartitionedAggOp

object PartitionedAggOp:
  /**
    * Whether a deferred column of `b` takes its rows from a source of more than twice as many rows:
    * holding `b` would keep the source's other rows alive, uncounted
    */
  private[exec] def holdsLargerSources(b: Batch): Boolean =
    b.isDeferred && {
      var i     = 0
      var found = false
      while !found && i < b.numColumns do
        val src = b.deferredSource(i)
        found = src != null && src.size > 2L * b.size
        i += 1
      found
    }

  // The seed of a spilled partition's in-memory routing: not AggSpill's 0 (first files) or 1 (split)
  private[exec] final val InMemorySeed = 2

  /** Spilled partitions routed to in-memory partitions, and those that got rows (for tests) */
  private[engine] val spilledRoutings         = java.util.concurrent.atomic.AtomicLong(0L)
  private[engine] val spilledRoutedPartitions = java.util.concurrent.atomic.AtomicLong(0L)

  /** Whether most of the first non-null rows of `s` hold distinct String instances */
  private[exec] def ownsStrings(s: StrVec): Boolean =
    val n     = math.min(s.size, 4096)
    val seen  = java.util.IdentityHashMap[String, java.lang.Boolean](2 * n)
    val v     = s.values
    var count = 0
    var i     = 0
    while i < n do
      val x = v(i)
      if x != null then
        seen.put(x, java.lang.Boolean.TRUE)
        count += 1
      i += 1
    count > 0 && 2 * seen.size >= count

  /**
    * `b` with its group keys' Strings counted as its own, reserving the difference in `ctx`: the
    * keys of a spilled partition's groups reference Strings decoded from its file, which nothing
    * else holds once the file's rows are dropped, but are marked as shared (counted as references).
    * Only columns whose sampled rows mostly hold distinct String instances: few-valued keys share
    * their Strings across groups (one per block they were decoded from)
    */
  private[exec] def ownStrings(b: Batch, ctx: MemoryContext): Batch =
    val cols  = b.columns
    var owned = cols
    var i     = 0
    while i < cols.length do
      cols(i) match
        case s: StrVec
            if s.sharesStrings && !s.hasCodes && s.dict == null &&
              PartitionedAggOp.ownsStrings(s) =>
          if owned eq cols then
            owned = cols.clone()
          val o = StrVec(s.values, s.nulls)
          ctx.reserve(MemoryContext.estimatedBytes(o) - MemoryContext.estimatedBytes(s))
          owned(i) = o
        case _ =>
      i += 1
    if owned eq cols then
      b
    else
      Batch(owned, b.size)

  /**
    * The estimated bytes of routing `input` to partitions in memory: every column gathered, or,
    * with `packed`, the packed key, the `routed` columns (the packed key's position last, not in
    * the input), and the positions the other columns stay deferred at
    */
  private[exec] def routedBytes(input: Array[Batch], routed: Array[Int], packed: Boolean): Long =
    var total = 0L
    var i     = 0
    while i < input.length do
      val b = input(i)
      if !packed then
        total += MemoryContext.estimatedBytes(b)
      else
        total += 12L * b.size
        routed.foreach { c =>
          if c < b.numColumns then
            val src = b.deferredSource(c)
            total += (
              if src != null then
                b.size.toLong * (4 + MemoryContext.valueBytes(src.ptype))
              else
                MemoryContext.estimatedBytes(b.column(c))
            )
        }
      i += 1
    total

  /** The input columns that the arguments and FILTERs of `aggs` reference */
  private[exec] def columnRefs(aggs: IndexedSeq[AggCall]): Set[Int] =
    val refs                  = Set.newBuilder[Int]
    def visit(e: VExpr): Unit =
      e match
        case c: ColRef =>
          refs += c.index
        case _ =>
          e.children.foreach(visit)
    aggs.foreach(a => (a.args ++ a.filter).foreach(visit))
    refs.result()

  /**
    * Below this many input rows, partitioning costs more than it saves. The
    * wvlet.engine.partitionedAggMinRows system property overrides it (tests use it to exercise the
    * parallel path on small data)
    */
  def MinParallelRows: Int = sys
    .props
    .get("wvlet.engine.partitionedAggMinRows")
    .flatMap(_.toIntOption)
    .getOrElse(65536)

end PartitionedAggOp
