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

import wvlet.lang.engine.catalog.*
import wvlet.lang.engine.vector.*

import scala.collection.mutable

/**
  * Morsel-driven execution of a scan pipeline: the scan is cut into parts (e.g. Parquet row
  * groups), and each part runs through its own copy of the operators above the scan (`pipeline`:
  * filters, projections, hash join probes) as a task of `runner`. Up to twice the runner's
  * parallelism of parts are in flight; results are emitted in part order, so the output equals the
  * sequential one. `prepare` runs on the calling thread before any part starts (hash join builds,
  * so that tasks never wait for other tasks; one step may run several builds on coordinator
  * threads, see [[TaskRunner.runTogether]]), and `release` when the operator closes.
  *
  * With several `segments` (the inputs of a UNION ALL, `union_all_pipelines`), the parts of every
  * segment run through that segment's pipeline, in segment order and then part order, as the union
  * emits them. A segment's scan is split when its parts are first needed, on the calling thread; a
  * segment whose source has a single part runs on the calling thread, after the parts before it.
  *
  * With `tails` (right / full joins), one more run over an empty input of its scan follows the
  * parts, on the calling thread, to emit the build rows no part matched. A splittable tail
  * (`parallel_outer_tail`) of a large build instead runs as tasks over disjoint ranges of the build
  * rows, and several tails (the inputs of a UNION ALL) run as tasks, emitted in tail and range
  * order.
  *
  * Falls back to running the pipeline over the whole scan when a single segment's source has a
  * single part. With `buildRows` (`slice_single_batch_probes`), a single part held in memory as one
  * batch runs as tasks over row ranges of it instead when the pipeline's builds have at least
  * [[MorselOp.SliceBuildRows]] rows, as their probes may emit many rows per input row.
  *
  * A segment whose range join tests its rows against [[Segment.rangeRows]] rows
  * (`slice_range_join_probes`) and whose scan has few parts reads them first, and then runs as
  * tasks over row ranges of what was read (see [[MorselOp.probeSlices]]).
  *
  * Each part's pipeline gets an [[IteratorOp]] that carries the part's row count when the source
  * knows it, so that operators can size their state per part (see [[PartialGroupSizer]]).
  *
  * With `spillTails` (`spill_join`), when some hash join build of the pipeline spilled (`spilled`,
  * checked after `prepare`), those runs replace `tails`: one streamed run per tail on the calling
  * thread, whose joins join their spilled partitions once their input ends, and whose right / full
  * joins emit every unmatched build row. A single `splittable` spill tail over one spilled build
  * runs instead as one task per spilled partition, at most the runner's parallelism at once. Over
  * several spilled builds, a splittable one with `stages` (`parallel_spill_stages`) runs one stage
  * per spilled build, from the lowest join up, each as one task per evicted partition. A stage
  * starts once every task of the one before has finished: those write the probe rows that it joins.
  */
class MorselOp(
    val segments: Seq[MorselOp.Segment],
    val schema: Schema,
    runner: TaskRunner,
    prepare: List[() => Unit],
    release: List[() => Unit],
    tails: Seq[MorselOp.Tail],
    buildRows: Option[() => Long],
    done: List[() => Unit],
    spillTails: Seq[MorselOp.Tail],
    spilled: List[() => Boolean]
) extends Operator:
  import MorselOp.*

  /** A pipeline over one scan */
  def this(
      scan: ScanOp,
      pipeline: Operator => Operator,
      schema: Schema,
      runner: TaskRunner,
      prepare: List[() => Unit] = Nil,
      release: List[() => Unit] = Nil,
      tail: Option[MorselOp.Tail] = None
  ) = this(
    Seq(MorselOp.Segment(scan, pipeline)),
    schema,
    runner,
    prepare,
    release,
    tail.toSeq,
    None,
    Nil,
    Nil,
    Nil
  )

  require(segments.nonEmpty, "MorselOp needs a segment")

  // The query's context, checked per part: a query the low-memory killer chose stops at its next
  // part even when its pipeline reserves nothing more
  private val queryMemory = MemoryContext.current

  /** The scan of the first segment */
  def scan: ScanOp = segments.head.scan

  override def name: String            = s"Morsel[parallelism=${runner.parallelism}]"
  override def children: Seq[Operator] = segments.map(s => s.pipeline(s.scan))
  private def localWindow: Int         = math.max(2, runner.parallelism * 2)
  private var started                  = false
  private var sequential: Operator     = null
  // Parts in output order: a task, or a segment run on the calling thread
  private val inFlight = mutable.Queue.empty[Item]
  private var running  = 0
  // The next segment to open, and the parts left of the one opened last
  private var nextSegment              = 0
  private var openSegment: Segment     = null
  private var splits: ScanSplits       = null
  private var nextPart                 = 0
  private val opened                   = mutable.ArrayBuffer.empty[ScanSplits]
  private var current: Iterator[Batch] = Iterator.empty
  private var streaming: Operator      = null
  // How many parts are in flight: more of them while the open segment's wait for remote reads
  private var window   = localWindow
  private var tailDone = false
  // With a row goal, the parts of the current round and how many of them aren't submitted yet
  private var round     = 0
  private var roundLeft = Int.MaxValue
  // Whether a build of the pipeline spilled, so `spillTails` replace `tails`
  private var spilling = false
  // The runs of a spill tail split by spilled partition, not submitted yet
  private var pendingTails: Iterator[() => MorselOp.PartOutput] = Iterator.empty
  // The stages of a spill tail over several spilled builds, not started yet
  private var pendingStages: Iterator[MorselOp.Stage] = Iterator.empty
  // Whether the spill tail runs in stages
  private var staged = false

  // The process's scan decode budget (`bound_scan_decode`); null to submit parts up to the window
  private var decodeBudget: ScanDecodeBudget = ScanDecodeBudget.process

  /**
    * Submit a part only while the estimated bytes of the parts in flight stay within `budget`
    * ([[ScanSplits.bytes]]); null for no bound
    */
  def withDecodeBudget(budget: ScanDecodeBudget): this.type =
    decodeBudget = budget
    this

  // The rows a LIMIT above reads; -1 for all
  private var rowGoal = -1L

  /**
    * The operator above stops after `rows` rows (`limit_first_parts`): read the first parts that
    * hold as many rows, or one when their row counts aren't known, then, since a filter may leave
    * fewer, twice as many each time all of them are read, until a round fills the window
    */
  def withRowGoal(rows: Long): this.type =
    rowGoal = rows
    this

  private def startRound(parts: Int): Unit =
    round = parts
    roundLeft =
      if parts >= window then
        Int.MaxValue
      else
        parts

  /** The number of the first parts of `s` that hold the row goal */
  private def goalParts(s: ScanSplits): Int =
    val before = s.rows.iterator.scanLeft(0L)(_ + _)
    math.max(1, before.takeWhile(_ < rowGoal).size)

  // Whether part outputs past the query's spill threshold go to a file (`spill_part_output`)
  private var spillOutput = true

  /**
    * Keep every part's output in memory, uncounted, instead of counting it and spilling what passes
    * the query's spill threshold
    */
  def withoutSpilledOutput(): this.type =
    spillOutput = false
    this

  /** Whether part outputs count and spill past the threshold (for tests) */
  def spillsOutput: Boolean = spillOutput

  /** How many part outputs went to a spill file (for tests) */
  def spilledOutputs: Int        = spilledOutputCount.get()
  private val spilledOutputCount = java.util.concurrent.atomic.AtomicInteger()

  /** The decode budget its parts are submitted within; null for none */
  def decodeBudgetOrNull: ScanDecodeBudget = decodeBudget

  /** How many times a part waited for the decode budget (for tests) */
  def budgetWaits: Int        = budgetWaitCount
  private var budgetWaitCount = 0

  /** The estimated bytes of part k of s; 0 when unknown */
  private def partBytes(s: ScanSplits, k: Int): Long =
    if decodeBudget != null && k < s.bytes.size then
      s.bytes(k)
    else
      0L

  /** Whether part bytes may be submitted now, acquiring them from the decode budget */
  private def acquire(bytes: Long): Boolean =
    if bytes <= 0 then
      true
    else if decodeBudget.tryAcquire(bytes, force = running == 0) then
      queryMemory.addScanBytes(bytes)
      true
    else
      budgetWaitCount += 1
      false

  /** The number of steps run before the parts start (for tests) */
  def prepareSteps: Int = prepare.size

  /** The number of tasks the tails ran as (for tests); 0 when they ran on the calling thread */
  def tailTasks: Int        = tailTaskCount
  private var tailTaskCount = 0

  /** The tail pipeline over an empty input, for the unmatched build rows in [from, until) */
  private def runTail(t: Tail, from: Int, until: Int): MorselOp.PartOutput =
    val op = tailOp(t, from, until)
    try drainPart(op)
    finally op.close()

  /** The copy of tail t's operators for the build rows (or spilled partitions) in [from, until) */
  private def tailOp(t: Tail, from: Int, until: Int): Operator =
    val sc  = t.scan.getOrElse(scan)
    val all =
      if spilling then
        spillTails
      else
        tails
    PipelineStream.withCurrent(PipelineStream.tail(all.indexWhere(_ eq t), from, spilling)) {
      t.run(from, until)(IteratorOp(sc.schema, () => Iterator.empty, sc.name))
    }

  /**
    * Run the tails after every part: as tasks over ranges of the build rows when a tail splits and
    * its build is large, queued in tail and range order; one run of a single tail on the calling
    * thread
    */
  private def startTails(): Unit =
    if spilling then
      spillTails match
        case Seq(t) if t.splittable && runner.parallelism > 1 && spilled.count(_()) == 1 =>
          // One task per spilled partition, at most `parallelism` in flight (see fill)
          tailTaskCount = JoinSpill.Partitions
          JoinSpill.splitTails.incrementAndGet()
          pendingTails = (0 until JoinSpill.Partitions)
            .iterator
            .map(p => () => runTail(t, p, p + 1))
          return
        case Seq(t) if runner.parallelism > 1 && spilled.count(_()) > 1 && hasStages(t) =>
          JoinSpill.stagedTails.incrementAndGet()
          staged = true
          pendingStages = t.stages.iterator
          startStages()
          return
        case _ =>
      // Streamed: the joins of spilled partitions emit about as many rows as the parts
      spillTails.foreach { t =>
        inFlight.enqueue(Item.Stream(() => tailOp(t, 0, Int.MaxValue)))
      }
      return
    val runs = tails.flatMap(t => MorselOp.tailRanges(t, runner.parallelism).map((t, _)))
    if runs.size <= 1 then
      current = runs.iterator.flatMap((t, r) => take(runTail(t, r._1, r._2)))
    else
      tailTaskCount = runs.size
      runs.foreach { case (t, (from, until)) =>
        inFlight.enqueue(Item.Task(runner.submit(() => runTail(t, from, until)), null, null))
        running += 1
      }

  end startTails

  /**
    * Whether every spilled build of the pipeline has a stage: nothing else would join the
    * partitions of one without, so the whole tail then runs on the calling thread
    */
  private def hasStages(t: Tail): Boolean = spilled
    .zipWithIndex
    .forall((isSpilled, i) => !isSpilled() || t.stages.exists(_.index == i))

  /**
    * Queue the tasks of the next stage that has any: one per evicted partition of its build, at
    * most `parallelism` in flight (see fill). Called with nothing in flight
    */
  private def startStages(): Unit =
    while !pendingTails.hasNext && pendingStages.hasNext do
      val stage = pendingStages.next()
      val parts = stage.partitions()
      // Every stage numbers its partitions apart (the streams of percentage samples)
      val first = JoinSpill.Partitions * stage.index
      tailTaskCount += parts.size
      pendingTails = parts
        .iterator
        .map { p => () =>
          val op =
            PipelineStream.withCurrent(PipelineStream.tail(0, first + p, spilling)) {
              stage.run(p)
            }
          try drainPart(op)
          finally op.close()
        }

  private def segmentIndex(seg: Segment): Int = segments.indexWhere(_ eq seg)

  private def runPart(
      seg: Segment,
      s: ScanSplits,
      k: Int,
      isReadAhead: Boolean
  ): MorselOp.PartOutput =
    queryMemory.checkKilled()
    val rows =
      if k < s.rows.size then
        s.rows(k)
      else
        -1L
    val src = s.parts(k)
    val sc  = seg.scan
    // Rows that were read ahead have counted then
    def batches =
      if isReadAhead then
        src()
      else
        sc.metered(src())
    val part = IteratorOp(sc.schema, () => batches.map(sc.narrow), sc.name, rows).withStatsOf(sc)
    // A part's partial tables count while the part runs (20 parts hold one each), and return once
    // it is drained, also on the calling thread. Its output counts until read (see drainPart)
    val memory = queryMemory.child()
    val op     =
      PipelineStream.withCurrent(PipelineStream.part(segmentIndex(seg), k)) {
        MemoryContext.withCurrent(memory)(seg.pipeline(part))
      }
    try
      drainPart(op)
    finally
      op.close()
      memory.release()

  end runPart

  /**
    * [[Operator.drain]], failing at the next batch once the query has failed elsewhere
    * ([[MemoryContext.abandon]]) or was killed: a part probing a large join can run for seconds,
    * and the failed query's close waits for it
    */
  private def drainPart(op: Operator): MorselOp.PartOutput =
    if !spillOutput then
      val b = Seq.newBuilder[Batch]
      var x = op.next()
      while x != null do
        b += x.compact()
        queryMemory.checkKilled()
        x = op.next()
      MorselOp.PartOutput(b.result(), null, null)
    else
      drainCounted(op)

  /**
    * The output of a part, reserved in a context of its own until read: up to 2 * parallelism parts
    * queue theirs. Once the query passes its spill threshold, the rest goes to a spill file in
    * blocks; without spilling, reserving fails at the query's limit
    */
  private def drainCounted(op: Operator): MorselOp.PartOutput =
    val memory                 = queryMemory.child()
    val head                   = Seq.newBuilder[Batch]
    var file: SpillFile | Null = null
    val pending                = mutable.ArrayBuffer.empty[Batch]
    var pendingBytes           = 0L
    def flush(): Unit          =
      if pending.nonEmpty then
        file.nn.append(Batch.concat(op.schema, pending.toSeq))
        pending.clear()
        pendingBytes = 0L
    var headBytes = 0L
    try
      var x = op.next()
      while x != null do
        val c     = x.compact()
        val bytes = MemoryContext.estimatedBytes(c)
        if file == null && headBytes + bytes <= outputShare then
          // Its share of the threshold stays in memory, so the window of parts holds at most about
          // the threshold, and small outputs don't go to disk once a spilled build fills the query
          memory.reserve(bytes)
          head += c
          headBytes += bytes
        else if file == null && memory.tryReserve(bytes) then
          head += c
          headBytes += bytes
        else
          if file == null then
            file = queryMemory.spillSpace.newFile(op.schema)
            spilledOutputCount.incrementAndGet()
          pending += c
          pendingBytes += bytes
          if pendingBytes >= MorselOp.SpillBlockBytes then
            flush()
        queryMemory.checkKilled()
        x = op.next()
      flush()
      if file != null then
        file.nn.finish()
      MorselOp.PartOutput(head.result(), file, memory)
    catch
      case e: Throwable =>
        memory.release()
        if file != null then
          file.nn.delete()
        throw e
    end try

  end drainCounted

  // The bytes of a part's output kept in memory even past the query's spill threshold
  private def outputShare: Long =
    if queryMemory.canSpill then
      queryMemory.spillThresholdBytes / window
    else
      Long.MaxValue

  // The part output being read; released once read, or on close
  private var taken: MorselOp.PartOutput = null

  /** The batches of a part's output, released once the last is read */
  private def take(out: MorselOp.PartOutput): Iterator[Batch] =
    taken = out
    out.iterator ++
      Iterator.unfold(()) { _ =>
        out.release()
        None
      }

  /** Starts submitting the parts of seg */
  private def openParts(seg: Segment, s: ScanSplits): Unit =
    window =
      if s.remote && TaskGroup.lendsRemoteWaits then
        math.max(localWindow, runner.remoteWindow)
      else
        localWindow
    if rowGoal >= 0 && round == 0 then
      startRound(goalParts(s))
    opened += s
    openSegment = seg
    splits = s
    nextPart = 0

  /** Opens the next segment: its parts, or one run of it on the calling thread */
  private def openNext(): Boolean =
    if nextSegment >= segments.size then
      false
    else
      val seg = segments(nextSegment)
      nextSegment += 1
      partsOf(seg) match
        case Some(s) =>
          openParts(seg, s)
        case None =>
          seg.scan.withDecodeRunner(runner)
          inFlight.enqueue(Item.OnCaller(seg))
      true

  private def fill(): Unit =
    // Every part of the round was read, and the limit wants more rows
    if roundLeft == 0 && running == 0 then
      startRound(round * 2)
    var more = true
    while more && running < window do
      if splits != null && nextPart < splits.parts.size then
        val (seg, s, k) = (openSegment, splits, nextPart)
        val bytes       = partBytes(s, k)
        if roundLeft == 0 || !acquire(bytes) then
          // The round is submitted, or this part is past the decode budget: wait until a part of
          // this operator is taken
          more = false
        else
          // The segment's last part closes its splits once its batches are taken
          val last =
            if k == s.parts.size - 1 then
              s
            else
              null
          if countsParts then
            seg.scan.countPart(s, k)
          val isAhead = partsAreReadAhead
          val grant   = Grant(bytes, decodeBudget, queryMemory)
          val h       =
            try
              runner.submit { () =>
                try runPart(seg, s, k, isAhead)
                finally grant.release()
              }
            catch
              case e: Throwable =>
                grant.release()
                throw e
          inFlight.enqueue(Item.Task(h, last, grant))
          running += 1
          nextPart += 1
          if roundLeft != Int.MaxValue then
            roundLeft -= 1
        end if
      else if pendingTails.hasNext then
        if running < runner.parallelism then
          inFlight.enqueue(Item.Task(runner.submit(pendingTails.next()), null, null))
          running += 1
        else
          more = false
      else
        splits = null
        more = openNext()
    end while

  end fill

  /** Whether a run over one in-memory batch may run over row ranges of it (for tests) */
  def slicesOneBatch: Boolean = buildRows.isDefined

  /** The row ranges that runs over one in-memory batch ran as (for tests); 0 when none did */
  def slicedParts: Int        = slicedPartCount
  private var slicedPartCount = 0

  /** Row ranges of a scan of one in-memory batch, when the pipeline's builds are large */
  private def slices(scan: ScanOp): Option[ScanSplits] =
    val s = buildRows
      .filter(_() >= SliceBuildRows)
      .flatMap(_ => scan.source.sliceSplits(scan.spec, runner.parallelism))
    s.foreach(x => slicedPartCount += x.parts.size)
    s

  // Whether the parts of the open segment add to the query's input when they are submitted
  private var countsParts = false

  // Whether the parts of the open segment hold rows that were read ahead ([[probeSlices]])
  private var partsAreReadAhead = false

  /** The parts of a segment that run as tasks; None to run it as one part on the calling thread */
  private def partsOf(seg: Segment): Option[ScanSplits] =
    val s = seg.scan.charge(seg.scan.source.scanSplits(seg.scan.spec)).orElse(slices(seg.scan))
    val r =
      seg.rangeRows match
        case Some(rows) if rowGoal < 0 && slicesProbes(seg.scan, s, rows()) =>
          probeSlices(seg.scan, s)
        case _ =>
          s
    // Slices of rows that were read ahead aren't input again
    partsAreReadAhead = r ne s
    countsParts = !partsAreReadAhead
    // Parts of unknown sizes count together, unless a limit may leave some out
    if countsParts && rowGoal < 0 && s.exists(_.rows.isEmpty) then
      countsParts = false
      s.foreach(seg.scan.countAll)
    // An aggregation above merges what the parts return, and needs one state also without rows
    r.map { sp =>
      if sp.parts.isEmpty then
        ScanSplits(IndexedSeq(() => Iterator.empty), sp.close, IndexedSeq(0L))
      else
        sp
    }

  /** Whether `scan` has too few parts for the runner, few enough rows to hold, and many pairs */
  private def slicesProbes(scan: ScanOp, s: Option[ScanSplits], rangeRows: Long): Boolean =
    s.fold(1)(_.parts.size) * 2 <= runner.parallelism &&
      scan
        .source
        .estimatedRows
        .exists(n => n > 1 && n <= MaxProbeRows && n * rangeRows >= MinProbePairs)

  /**
    * The rows of `scan`, read now, as parts of row ranges that keep their order; `s` itself when
    * the decode budget or the query has no room for reading every part at once. Batches after the
    * one that fills the query's memory aren't read ahead: they stream through their part
    */
  private def probeSlices(scan: ScanOp, s: Option[ScanSplits]): Option[ScanSplits] =
    val bytes = s.fold(0L)(sp => sp.parts.indices.map(partBytes(sp, _)).sum)
    if !acquireAhead(bytes) then
      s
    else
      val grant           = Grant(bytes, decodeBudget, queryMemory)
      val memory          = queryMemory.child()
      def release(): Unit =
        memory.release()
        s.foreach(_.close())
      try
        val read = scan.charge {
          s match
            case Some(sp) =>
              scan.countAll(sp)
              TaskRunner.inParallel(runner, sp.parts.size)(k =>
                readAhead(scan.metered(sp.parts(k)()), memory)
              )
            case None =>
              scan.withDecodeRunner(runner)
              scan.countInput()
              IndexedSeq(readAhead(scan.metered(scan.source.scan(scan.spec)), memory))
        }
        val total = read.iterator.flatMap(_._1).map(_.size.toLong).sum
        val parts = read.flatMap { (batches, rest) =>
          if rest.hasNext then
            IndexedSeq(ScanSplits(IndexedSeq(() => batches.iterator ++ rest), () => ()))
          else
            batches.map { b =>
              val n = math.max(1L, runner.parallelism * ProbeSlicesPerTask * b.size / total).toInt
              ScanSplits
                .slices(b, n)
                .getOrElse(
                  ScanSplits(
                    IndexedSeq(() => Iterator.single(b)),
                    () => (),
                    IndexedSeq(b.size.toLong)
                  )
                )
            }
        }
        slicedPartCount += parts.map(_.parts.size).sum
        // Known unless a part streams the rest of its rows
        val rows =
          if parts.forall(_.rows.nonEmpty) then
            parts.flatMap(_.rows)
          else
            IndexedSeq.empty
        Some(ScanSplits(parts.flatMap(_.parts), () => release(), rows))
      catch
        case e: Throwable =>
          release()
          throw e
      finally
        grant.release()
      end try
    end if

  end probeSlices

  /**
    * Acquire the bytes of every part of a segment at once, when the decode budget has them free and
    * the query keeps [[ProbeHeadroom]] times as much for what the join emits
    */
  private def acquireAhead(bytes: Long): Boolean =
    bytes == 0 || {
      val free =
        bytes <= decodeBudget.capacityBytes && bytes <= queryMemory.room / ProbeHeadroom &&
          decodeBudget.tryAcquire(bytes, force = false)
      if free then
        queryMemory.addScanBytes(bytes)
      free
    }

  /** The batches read, reserved in `memory`, while the query has room for them, and the rest */
  private def readAhead(
      batches: Iterator[Batch],
      memory: MemoryContext
  ): (Vector[Batch], Iterator[Batch]) =
    val rows = batches.filter(_.size > 0)
    val read = Vector.newBuilder[Batch]
    var room = true
    while room && rows.hasNext do
      val b = rows.next()
      room =
        memory.reserveIfRoom(MemoryContext.estimatedBytes(b)) &&
          memory.reservedBytes <= queryMemory.room / ProbeHeadroom
      read += b
    (read.result(), rows)

  protected def nextBatch(): Batch =
    if !started then
      started = true
      // e.g. hash join builds, which parts share and must not wait for inside pool threads
      prepare.foreach(_())
      spilling = spillTails.nonEmpty && spilled.exists(_())
      if segments.size == 1 then
        val s = segments.head
        nextSegment = 1
        partsOf(s) match
          case Some(sp) =>
            openParts(s, sp)
          case None =>
            // The run's scan may still decode its columns in parallel
            s.scan.withDecodeRunner(runner)
            // A single run is both the only part and the tail
            sequential =
              if spilling then
                spillTails.head.run(0, Int.MaxValue)(s.scan)
              else
                tails.headOption.map(_.run(0, Int.MaxValue)).getOrElse(s.pipeline)(s.scan)
    if sequential != null then
      val b = sequential.next()
      if b == null then
        finish()
      return b
    while !current.hasNext do
      if streaming != null then
        val b = streaming.next()
        if b != null then
          return b
        streaming.close()
        streaming = null
      fill()
      if inFlight.isEmpty then
        if tailDone && pendingStages.hasNext then
          // The tasks of the stage before have finished: the probe files of this one are complete
          startStages()
        else if (tails.isEmpty && !spilling) || tailDone then
          finish()
          return null
        else
          tailDone = true
          startTails()
      else
        inFlight.head match
          case Item.Task(h, last, grant) =>
            // Taken once it has ended: when the wait is interrupted, `close` waits for it too,
            // before it drops what the task reads
            current = take(h.get())
            inFlight.dequeue()
            running -= 1
            if grant != null then
              grant.release()
            if last != null then
              // Every part of its segment has finished: release what the splits hold
              last.close()
              opened -= last
          case Item.OnCaller(seg) =>
            inFlight.dequeue()
            streaming =
              PipelineStream.withCurrent(PipelineStream.part(segmentIndex(seg), 0)) {
                seg.pipeline(seg.scan)
              }
          case Item.Stream(run) =>
            inFlight.dequeue()
            streaming = run()
      end if
    end while
    current.next()

  end nextBatch

  private var finished = false

  /**
    * Every part and tail has run: `done` frees what only they read (join build tables), so their
    * memory returns before the query ends
    */
  private def finish(): Unit =
    if !finished then
      finished = true
      done.foreach(_())

  override def close(): Unit =
    if sequential != null then
      sequential.close()
    if streaming != null then
      streaming.close()
      streaming = null
    // Parts that haven't started are dropped; running ones finish before the sources close
    val tasks = inFlight.collect { case t: Item.Task =>
      t
    }
    tasks.foreach(_.handle.cancel())
    tasks.foreach { t =>
      try
        t.handle.get().release()
      catch
        case _: Throwable =>
      finally
        if t.grant != null then
          t.grant.release()
    }
    inFlight.clear()
    if taken != null then
      taken.release()
      taken = null
    opened.foreach(_.close())
    opened.clear()
    splits = null
    pendingTails = Iterator.empty
    pendingStages = Iterator.empty
    // Every task has ended: what the stages not run would have joined isn't read any more
    if staged then
      spillTails.foreach(_.stages.foreach(_.discard()))
      finish()
    release.foreach(_())

  end close

end MorselOp

object MorselOp:
  /**
    * The build rows from which a pipeline over one in-memory batch runs over row ranges of it
    * (`slice_single_batch_probes`): its probes may emit up to that many rows, while a task per
    * range costs about as much as probing a few thousand rows
    */
  val SliceBuildRows: Long = 65536

  /**
    * The most rows of a range join's probe input read before joining them
    * (`slice_range_join_probes`)
    */
  val MaxProbeRows: Long = 1L << 20

  /**
    * The pairs of rows (probe times build) from which a range join's probe input is read first: a
    * search finds between none and all of the build rows
    */
  val MinProbePairs: Long = 1L << 24

  /** The memory left free while reading a probe input first, as a multiple of what it holds */
  private val ProbeHeadroom = 3L

  /** Row ranges per thread, as the rows a range join finds may be in few of them */
  private val ProbeSlicesPerTask = 4L

  /**
    * A scan and the pipeline that each of its parts runs through. `rangeRows`: the build rows of
    * its range joins, known once built, when its scan may be read before them
    */
  case class Segment(
      scan: ScanOp,
      pipeline: Operator => Operator,
      rangeRows: Option[() => Long] = None
  )

  /**
    * The run after every part that emits a right / full join's unmatched build rows. `run(from,
    * until)` makes the copy of the operators that emits those of the build rows at [from, until).
    * With `splittable` (one right / full join, `parallel_outer_tail`), several runs over disjoint
    * ranges together emit every unmatched row once; `buildRows` is the build's size once the parts
    * have run. `scan`: the scan whose empty input the tail reads, when not the first segment's (an
    * input of a UNION ALL). `stages`: the stages of a spill tail over several spilled builds, from
    * the lowest join up; empty when it can't run so
    */
  case class Tail(
      run: (Int, Int) => Operator => Operator,
      buildRows: () => Int = () => 0,
      splittable: Boolean = false,
      scan: Option[ScanOp] = None,
      stages: Vector[Stage] = Vector.empty
  ):
    /** The same tail with f over its output */
    def map(f: Operator => Operator): Tail = copy(
      run = (from, until) => x => f(run(from, until)(x)),
      stages = stages.map(_.map(f))
    )

  /**
    * The part of a spill tail that joins one spilled build's partitions: `run(p)` makes the copy of
    * the operators from that join up, joining partition `p`, whose rows probe the joins above (and
    * go to those joins' probe files where their partitions are evicted)
    *
    * @param index
    *   its join's place among the pipeline's spillable joins
    * @param partitions
    *   the partitions to join, known once the build is (none when it fits)
    * @param discard
    *   drops the build's spill files and Bloom filter, after the tail or an early close
    */
  case class Stage(
      index: Int,
      partitions: () => Seq[Int],
      run: Int => Operator,
      discard: () => Unit
  ):
    def map(f: Operator => Operator): Stage = copy(run = p => f(run(p)))

  object Tail:
    /** A tail that runs once, over every build row */
    def whole(run: Operator => Operator): Tail = Tail((_, _) => run)

  /** Build rows below which a tail runs once on the calling thread */
  val MinTailSplitRows: Int = 1 << 16

  /**
    * Ranges [from, until) of the build rows that the tail's runs cover, one when it doesn't split
    */
  private[exec] def tailRanges(t: Tail, parallelism: Int): Seq[(Int, Int)] =
    val n =
      if t.splittable && parallelism > 1 then
        t.buildRows()
      else
        0
    if n < MinTailSplitRows then
      Seq((0, Int.MaxValue))
    else
      val count = math.min(parallelism * 2, (n + MinTailSplitRows / 2 - 1) / (MinTailSplitRows / 2))
      val step  = (n + count - 1) / count
      (0 until count).map(k =>
        (
          k * step,
          if k == count - 1 then
            Int.MaxValue
          else
            (k + 1) * step
        )
      )

  /**
    * A part's bytes acquired from the decode budget, returned once: by the part's task when it
    * finishes (its decode buffers are garbage then), or when the part is taken or dropped
    */
  private final class Grant(bytes: Long, budget: ScanDecodeBudget, memory: MemoryContext):
    private val done = java.util.concurrent.atomic.AtomicBoolean(bytes <= 0)

    def release(): Unit =
      if done.compareAndSet(false, true) then
        // The reverse of acquiring, so that a query never counts more than the budget holds
        memory.addScanBytes(-bytes)
        budget.release(bytes)

  // The bytes of a part output's spill block, as SpooledResult's
  private val SpillBlockBytes = 4L << 20

  /**
    * A part's output: the batches kept in memory (reserved in `memory`), then those of `file`.
    * [[release]] returns the reservation and deletes the file
    */
  final class PartOutput(head: Seq[Batch], file: SpillFile | Null, memory: MemoryContext | Null):
    private val released = java.util.concurrent.atomic.AtomicBoolean(false)

    /** The batches in order; the file's decoded one block at a time */
    def iterator: Iterator[Batch] =
      val spilled =
        if file == null then
          Iterator.empty
        else
          Iterator(()).flatMap(_ => file.nn.read())
      head.iterator ++ spilled

    /** Idempotent */
    def release(): Unit =
      if released.compareAndSet(false, true) then
        if memory != null then
          memory.nn.release()
        if file != null then
          file.nn.delete()

  end PartOutput

  private enum Item:
    /**
      * A part; `last`, when it is its segment's last part, the segment's splits; `grant`, its bytes
      * acquired from the decode budget (null for tails)
      */
    case Task(handle: TaskRunner.Handle[PartOutput], last: ScanSplits, grant: Grant)
    case OnCaller(segment: Segment)

    /** A spill tail run, streamed on the calling thread */
    case Stream(run: () => Operator)

end MorselOp
