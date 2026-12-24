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

import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.JoinKind
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.ColumnId
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.runtime.RuntimePlan.*
import wvlet.lang.engine.runtime.Stats
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema

import StageCutter.perLeftRow
import StageCutter.perRightRow

/**
  * What a producer stage's committed tasks wrote: `rows(t)(b)` and `bytes(t)(b)` for producer task
  * t and bucket b
  */
final case class StageOutputStats(
    rows: IndexedSeq[IndexedSeq[Long]],
    bytes: IndexedSeq[IndexedSeq[Long]]
):
  def totalRows: Long  = rows.iterator.flatMap(_.iterator).sum
  def totalBytes: Long = bytes.iterator.flatMap(_.iterator).sum

  /** `bucketBytes(b)(t)`: bucket b's bytes from producer task t */
  def bucketBytes: IndexedSeq[IndexedSeq[Long]] =
    if bytes.isEmpty then
      IndexedSeq.empty
    else
      bytes.head.indices.map(b => bytes.map(_(b)))

/**
  * The rewrites the coordinator makes at natural barriers (`design/distributed.md`, Re-planning),
  * as functions of the stage plan and committed statistics, independent of how tasks run:
  *
  *   - [[broadcastSwitch]]: a partitioned join whose build turned out small reads it whole in every
  *     task, and its probe side's producer stage merges into the join's stage, which saves hashing
  *     the probe rows.
  *   - [[reads]]: a consumer stage's hashed buckets map to consumer tasks from measured bytes:
  *     small buckets coalesce, and a hot bucket of a join's probe side is split by producer task,
  *     its build side read by each consumer of the split ([[splitInput]]).
  *   - [[copartitioned]]: a join that reads another join's rows by the key they are partitioned by
  *     runs in that join's stage, which saves exchanging them again.
  */
object Replanner:

  /**
    * The plan with stage `build`'s consumer reading it as a broadcast, if that consumer is a
    * partitioned inner, left, semi, anti, or cross join of a hashed probe stage and `build` (or a
    * join per right row that builds on `build` as its left input, of `build` and a probe stage),
    * reached from the consumer's root through filters, projections, unnests, and probe sides of
    * joins whose build sides are broadcast. The probe stage then merges into the consumer: the
    * consumer runs the probe stage's fragment below the join, as many tasks as it had, and the
    * probe stage keeps no task. The build stage's tasks may have run already, since its output is
    * read as is.
    */
  def broadcastSwitch(plan: StagePlan, build: Int): Option[StagePlan] = plan
    .consumerOf(build)
    .collect { case (c, ExchangeMode.Hash) =>
      c
    }
    .flatMap { c =>
      probeOf(plan, c, build).map { probe =>
        val l      = plan.stages(probe)
        val merged = mergeInto(c.plan, l, build)
        val inputs =
          l.inputs ++
            c.inputs
              .filterNot(_.stage == probe)
              .map { in =>
                if in.stage == build then
                  in.copy(mode = ExchangeMode.Broadcast)
                else
                  in
              }
        val stages = plan
          .stages
          .updated(probe, l.copy(tasks = 0, inputs = IndexedSeq.empty))
          .updated(
            c.id,
            c.copy(
              plan = merged,
              tasks = l.tasks,
              inputs = inputs,
              replayable = StageCutter.replayable(merged)
            )
          )
        StagePlan(stages)
      }
    }

  /**
    * The estimated bytes stage `stage` writes, its producers' rows as they committed them
    * (`committed`) instead of guessed. None while one hasn't committed, or when the plan has no
    * estimate of its rows
    */
  def outputBytes(
      plan: StagePlan,
      stage: Int,
      committed: Int => Option[Double],
      options: OptimizerOptions
  ): Option[Double] =
    val s    = plan.stages(stage)
    val rows = s.inputs.map(i => i.stage -> committed(i.stage)).toMap
    if rows.values.exists(_.isEmpty) then
      None
    else
      def known(p: RuntimePlan): RuntimePlan =
        p match
          case x @ Scan(e: ExchangeInput, _, _, _) =>
            x.copy(source = CommittedInput(e, plan.stages(e.stage), rows(e.stage).get))
          case other =>
            other.withChildren(other.children.map(known))
      Stats
        .expectedRows(known(s.plan), options)
        .map(_ * s.plan.output.map(c => MemoryContext.valueBytes(c.ptype)).sum)

  /**
    * How many times the estimated bytes of a probe a broadcast may cost instead of exchanging it:
    * an estimate that assumes a join's rows unique on one side may be several times too low
    */
  val ProbeEstimateMargin: Double = 8.0

  /**
    * Whether `tasks` tasks reading a build of `buildBytes` whole cost far more than hashing the
    * build and a probe of about `probeBytes` once
    */
  def copiesOutweighProbe(buildBytes: Double, tasks: Int, probeBytes: Double): Boolean =
    buildBytes * tasks > buildBytes + ProbeEstimateMargin * probeBytes

  /**
    * Statistics of what `producer` committed, for estimates only. A key keeps its rows per value:
    * with all the distinct values of its unfiltered table, a join with the build whose keys
    * filtered it would count that filter twice
    */
  private class CommittedInput(input: ExchangeInput, producer: QueryStage, rows: Double)
      extends TableSource:
    def name: String                                               = input.name
    def schema: Schema                                             = input.schema
    def scan(spec: ScanSpec): Iterator[Batch]                      = input.scan(spec)
    override def estimatedRows: Option[Long]                       = Some(rows.toLong)
    override def estimatedDistinct(column: String): Option[Double] =
      val i = schema.names.indexOf(column)
      Option
        .when(i >= 0)(producer.plan.output(i).id)
        .flatMap(Stats.distinct(producer.plan, _))
        .map(_ * math.min(1.0, rows / math.max(1.0, Stats.rows(producer.plan))))

  /**
    * The probe stage and the consumer stage of the join that reads stage `build` by hash, when
    * [[broadcastSwitch]] can switch it
    */
  def probeStage(plan: StagePlan, build: Int): Option[(Int, Int)] = plan
    .consumerOf(build)
    .collect { case (c, ExchangeMode.Hash) =>
      c
    }
    .flatMap(c => probeOf(plan, c, build).map(_ -> c.id))

  /**
    * Whether `stage` emits a row only after reading all its input: its fragment ends in an
    * aggregation or a sort (under projections and filters), so its consumer reads nothing from it
    * before it finishes, and waiting for its statistics costs no overlap
    */
  def endsInBarrier(stage: QueryStage): Boolean =
    def walk(p: RuntimePlan): Boolean =
      p match
        case x: Project =>
          walk(x.child)
        case f: Filter =>
          walk(f.child)
        case _: Aggregate | _: Sort =>
          true
        case _ =>
          false
    walk(stage.plan)

  /**
    * The stage whose hashed buckets may be split by producer task in `stage`: the input on the
    * probe side of every join from the root down to it (through filters, projections, unnests, and
    * the partial aggregations, DISTINCTs, and limits the cut puts above a join), where each join's
    * output is per probe row and its build side reads only hashed and broadcast inputs, which each
    * consumer of a split reads whole
    */
  def splitInput(stage: QueryStage): Option[Int] = splitInputs(stage, bothSides = false).headOption

  /**
    * The stages whose hashed buckets may be split by producer task in `stage`, as [[splitInput]],
    * also through the right side of a join when `bothSides`, on the sides [[splitsSide]] allows
    */
  def splitInputs(stage: QueryStage, bothSides: Boolean): IndexedSeq[Int] =
    def walk(p: RuntimePlan): IndexedSeq[Int] =
      p match
        case Scan(e: ExchangeInput, _, _, _) if e.mode == ExchangeMode.Hash =>
          IndexedSeq(e.stage)
        case f: Filter =>
          walk(f.child)
        case x: Project =>
          walk(x.child)
        case u: Unnest =>
          walk(u.child)
        case j: Join =>
          val left =
            if splitsSide(j.kind, right = false) && onlyExchanges(j.right) then
              walk(j.left)
            else
              IndexedSeq.empty
          val right =
            if bothSides && splitsSide(j.kind, right = true) && onlyExchanges(j.left) then
              walk(j.right)
            else
              IndexedSeq.empty
          left ++ right
        // A partial aggregation, DISTINCT, or limit above a join: its consumer merges the
        // tasks' results, so any split of its input rows is fine. One directly over a hashed input
        // is the merge itself, which must see every row of its keys
        case a: Aggregate if hashedInput(a.child).isEmpty =>
          walk(a.child)
        case d: Distinct if hashedInput(d.child).isEmpty =>
          walk(d.child)
        case l: Limit if hashedInput(l.child).isEmpty =>
          walk(l.child)
        case s: Sort if s.limit.nonEmpty && hashedInput(s.child).isEmpty =>
          walk(s.child)
        case j: AsOfJoin if perLeftRow(j.kind) && onlyExchanges(j.right) =>
          walk(j.left)
        case _ =>
          IndexedSeq.empty
    walk(stage.plan)

  end splitInputs

  /**
    * Whether a join of `kind` may split a bucket of its right side (else its left side) across
    * consumers that each read the other side whole: the sides `SplitJoin.splitOk` of the Lean model
    * allows, as then no row of the other side is emitted once per consumer
    */
  def splitsSide(kind: JoinKind, right: Boolean): Boolean =
    kind match
      case JoinKind.Inner | JoinKind.Cross =>
        true
      case JoinKind.Left | JoinKind.Semi | JoinKind.Anti =>
        !right
      case JoinKind.Right | JoinKind.RightSemi | JoinKind.RightAnti =>
        right
      case _ =>
        false

  /** The producer stages `stage` reads by hash */
  def hashedInputs(stage: QueryStage): IndexedSeq[Int] = stage
    .inputs
    .filter(_.mode == ExchangeMode.Hash)
    .map(_.stage)

  /**
    * The most consumer tasks to map `stage`'s hashed buckets to: its own number, or as many as keep
    * a task's hashed input at about `maxTaskBytes`, up to one per bucket
    */
  def maxTasks(stage: QueryStage, stats: Int => StageOutputStats, maxTaskBytes: Long): Int =
    val inputs  = hashedInputs(stage).map(stats)
    val bytes   = inputs.map(_.totalBytes).sum
    val buckets = inputs.headOption.map(_.bucketBytes.size).getOrElse(0)
    math.max(stage.tasks, math.min(buckets.toLong, bytes / math.max(1L, maxTaskBytes)).toInt)

  /**
    * An assignment of `stage`'s hashed buckets from its hashed producers' statistics, at most about
    * `maxTasks` consumer tasks of at least `minTaskBytes` each, splitting buckets that are hot for
    * the stage's planned number of tasks, of [[splitInput]] when `split` (of the [[splitInputs]]
    * with the largest bucket, when `bothSides`). None when the stage reads nothing by hash.
    */
  def reads(
      stage: QueryStage,
      stats: Int => StageOutputStats,
      maxTasks: Int,
      minTaskBytes: Long,
      split: Boolean,
      bothSides: Boolean = false
  ): Option[BucketAssignment] =
    val hashed = hashedInputs(stage)
    Option.when(hashed.nonEmpty) {
      val candidates = splitInputs(stage, bothSides).filter(_ => split)
      val splitOn    =
        if candidates.size <= 1 then
          candidates.headOption
        else
          // The bytes a split by producer task can move off a bucket's largest stream
          Some(
            candidates.maxBy(s =>
              stats(s)
                .bucketBytes
                .map(b => b.sum - b.maxOption.getOrElse(0L))
                .maxOption
                .getOrElse(0L)
            )
          )
      // Streams are those of the split input; without one, a bucket's size is its bytes from
      // every hashed input, as one stream
      val bytes =
        splitOn match
          case Some(s) =>
            val other = hashed.filter(_ != s).map(stats(_).bucketBytes.map(_.sum))
            stats(s)
              .bucketBytes
              .zipWithIndex
              .map { (streams, b) =>
                // The copied sides go with the bucket's first stream
                val copied = other.map(_(b)).sum
                streams.updated(0, streams(0) + copied)
              }
          case None =>
            val per = hashed.map(stats(_).bucketBytes.map(_.sum))
            per.head.indices.map(b => IndexedSeq(per.map(_(b)).sum))
      BucketAssignment(
        BucketAssignment.fromBytes(bytes, maxTasks, minTaskBytes, splitOn.nonEmpty, stage.tasks),
        splitOn
      )
    }

  end reads

  /**
    * The (producer task, bucket) streams that task `task` of `stage` reads from each input, under
    * `assignment` for its hashed inputs (None: bucket b % tasks), for query `query`
    */
  def streamsOf(
      plan: StagePlan,
      stage: QueryStage,
      task: Int,
      query: String,
      assignment: Option[BucketAssignment]
  ): Map[Int, IndexedSeq[(ProducerTask, Int)]] =
    val splitOn = assignment.flatMap(_.splitInput)
    stage
      .inputs
      .map { in =>
        val p         = plan.stages(in.stage)
        val producers = IndexedSeq.tabulate(p.tasks)(ProducerTask(query, in.stage, _))
        val streams   =
          (assignment, in.mode) match
            case (Some(a), ExchangeMode.Hash) if splitOn.contains(in.stage) =>
              for
                t <- producers
                b <- 0 until p.output.buckets
                if a.consumer(b, t.task) == task
              yield (t, b)
            case (Some(a), ExchangeMode.Hash) =>
              ExchangeReader.streams(
                producers,
                (0 until p.output.buckets).filter(b => a.readersOf(b).contains(task))
              )
            case _ =>
              ExchangeReader.streams(
                producers,
                in.mode.buckets(task, stage.tasks, p.output.buckets)
              )
        in.stage -> streams
      }
      .toMap

  end streamsOf

  /**
    * The consumer tasks of `consumer` that read each of `buckets` buckets of task `task` of
    * producer stage `producer`, read by `mode`, under `assignment`: one consumer per stream of the
    * split input, and every consumer of a bucket's streams for the other hashed inputs
    */
  def readersOf(
      consumer: QueryStage,
      producer: Int,
      task: Int,
      mode: ExchangeMode,
      buckets: Int,
      assignment: Option[BucketAssignment]
  ): IndexedSeq[Set[Int]] =
    (assignment, mode) match
      case (Some(a), ExchangeMode.Hash) if a.splitInput.contains(producer) =>
        IndexedSeq.tabulate(buckets)(b => Set(a.consumer(b, task)))
      case (Some(a), ExchangeMode.Hash) =>
        IndexedSeq.tabulate(buckets)(a.readersOf)
      case _ =>
        IndexedSeq.tabulate(buckets)(b =>
          (0 until consumer.tasks)
            .filter(t => mode.buckets(t, consumer.tasks, buckets).contains(b))
            .toSet
        )

  /**
    * The first stage that can merge into the stage that reads it, of those `mayMerge(stage,
    * consumer)` allows, and that consumer: a chain of partitioned joins on one key, where the first
    * join writes its probe rows by the key it read them by, into as many buckets
    */
  def copartitioned(plan: StagePlan, mayMerge: (Int, Int) => Boolean): Option[(Int, Int)] = plan
    .stages
    .iterator
    .filter(keepsPartitioning(plan, _))
    .flatMap(p =>
      plan
        .consumerOf(p.id)
        .collect {
          case (c, ExchangeMode.Hash)
              if joinsUnsorted(c.plan, p.id) &&
                p.inputs.forall(in => !c.inputs.exists(_.stage == in.stage)) =>
            p.id -> c.id
        }
    )
    .find(mayMerge.tupled)

  /**
    * The plan with stage `p` merged into its consumer `c` ([[copartitioned]]), which runs the
    * fragment of `p` where it read its output: a row's bucket is the one `p` would write it to, so
    * it still meets every row of its key
    */
  def mergeCopartitioned(plan: StagePlan, p: Int, c: Int): StagePlan =
    val producer = plan.stages(p)
    val consumer = plan.stages(c)
    val merged   = mergeInto(consumer.plan, producer)
    StagePlan(
      plan
        .stages
        .updated(p, producer.copy(tasks = 0, inputs = IndexedSeq.empty))
        .updated(
          c,
          consumer.copy(
            plan = merged,
            inputs = producer.inputs ++ consumer.inputs.filterNot(_.stage == p),
            replayable = StageCutter.replayable(merged)
          )
        )
    )

  // Whether `stage` only joins exchanged rows, and writes each probe row into the bucket it read
  // it from
  private def keepsPartitioning(plan: StagePlan, stage: QueryStage): Boolean =
    stage.output match
      case ExchangePartitioning.Hash(keys, buckets)
          if stage.tasks > 0 && onlyExchanges(stage.plan) =>
        probeKeys(stage.plan, keys.map(stage.plan.output(_).id)).exists { (input, columns) =>
          plan.stages(input).output == ExchangePartitioning.Hash(columns, buckets)
        }
      case _ =>
        false

  // The hashed input whose rows `p` passes through, dropping or repeating them, and its columns
  // that `keys` of `p` are
  private def probeKeys(
      p: RuntimePlan,
      keys: IndexedSeq[ColumnId]
  ): Option[(Int, IndexedSeq[Int])] =
    p match
      case Scan(e: ExchangeInput, columns, _, _) if e.mode == ExchangeMode.Hash =>
        val positions = keys.map(k => columns.indexWhere(_.id == k))
        Option.when(positions.forall(_ >= 0))(e.stage -> positions)
      case f: Filter =>
        probeKeys(f.child, keys)
      case x: Project =>
        // A key of a join's build side is no column here
        val columns = keys
          .map(k => x.columns.indexWhere(_.id == k))
          .filter(_ >= 0)
          .map(x.exprs(_).expr)
          .collect { case c: ColRef =>
            ColumnId(c.index)
          }
        if columns.size == keys.size then
          probeKeys(x.child, columns)
        else
          None
      case j: Join if j.leftKeys.nonEmpty && perLeftRow(j.kind) =>
        probeKeys(j.left, keys)
      case _ =>
        None

  // Whether a join of `p` reads `stage`, unsorted. A final aggregation or DISTINCT that reads it
  // must keep doing so directly, as over a join it would look like a partial one, whose input's hot
  // bucket [[splitInputs]] may split
  private def joinsUnsorted(p: RuntimePlan, stage: Int): Boolean =
    def input(x: RuntimePlan): Boolean =
      x match
        case Scan(e: ExchangeInput, _, _, _) =>
          e.stage == stage && e.mergeKey < 0
        case f: Filter =>
          input(f.child)
        case y: Project =>
          input(y.child)
        case _ =>
          false
    p match
      case j: Join if input(j.left) || input(j.right) =>
        true
      case other =>
        other.children.exists(joinsUnsorted(_, stage))

  // The probe stage of the join in stage `c` that reads `build` by hash, if the join can broadcast
  // it, and the probe stage can merge into `c`: `c` is its only reader, and reads none of its
  // inputs
  // A verified candidate's join may also sit under a partial aggregation, DISTINCT, or limit
  private def probeOf(plan: StagePlan, c: QueryStage, build: Int): Option[Int] = probeOf(
    c.plan,
    build,
    plan.stages(build).verifyBroadcast
  ).filter { probe =>
    plan.consumerOf(probe).exists(_._1.id == c.id) &&
    plan.stages(probe).inputs.forall(in => !c.inputs.exists(_.stage == in.stage))
  }

  private def probeOf(p: RuntimePlan, build: Int, partials: Boolean): Option[Int] =
    p match
      case f: Filter =>
        probeOf(f.child, build, partials)
      case x: Project =>
        probeOf(x.child, build, partials)
      case u: Unnest =>
        probeOf(u.child, build, partials)
      case j: Join if perLeftRow(j.kind) && reads(j.right, build) =>
        hashedInput(j.left)
      // A left build of a join per right row (`distributed_verified_broadcast_left`)
      case j: Join if j.buildLeft && perRightRow(j.kind) && reads(j.left, build) =>
        hashedInput(j.right)
      case j: Join if perLeftRow(j.kind) && onlyBroadcasts(j.right) =>
        probeOf(j.left, build, partials)
      // A partial aggregation, DISTINCT, or limit above the join, as in [[splitInput]]: its
      // consumer merges the tasks' results, so the switch may change which task reads a row
      case a: Aggregate if partials && hashedInput(a.child).isEmpty =>
        probeOf(a.child, build, partials)
      case d: Distinct if partials && hashedInput(d.child).isEmpty =>
        probeOf(d.child, build, partials)
      case l: Limit if partials && hashedInput(l.child).isEmpty =>
        probeOf(l.child, build, partials)
      case s: Sort if partials && s.limit.nonEmpty && hashedInput(s.child).isEmpty =>
        probeOf(s.child, build, partials)
      case _ =>
        None

  // The stage a scan of a hashed input reads, under projections of its columns
  private def hashedInput(p: RuntimePlan): Option[Int] =
    p match
      case Scan(e: ExchangeInput, _, _, _) if e.mode == ExchangeMode.Hash =>
        Some(e.stage)
      case x: Project =>
        hashedInput(x.child)
      case _ =>
        None

  private def reads(p: RuntimePlan, stage: Int): Boolean = hashedInput(p).contains(stage)

  // `p` with the scan of probe stage `l` replaced by its fragment, and the build (if any) read as
  // broadcast
  private def mergeInto(p: RuntimePlan, l: QueryStage, build: Int = -1): RuntimePlan =
    p match
      case Scan(e: ExchangeInput, _, _, _) if e.stage == l.id =>
        // The scan's columns are the fragment's (StageCutter.exchange)
        l.plan
      case s @ Scan(e: ExchangeInput, _, _, _) if e.stage == build =>
        s.copy(source = new ExchangeInput(build, ExchangeMode.Broadcast, e.schema))
      case other =>
        other.withChildren(other.children.map(mergeInto(_, l, build)))

  private def leaves(p: RuntimePlan): Seq[RuntimePlan] =
    if p.children.isEmpty then
      Seq(p)
    else
      p.children.flatMap(leaves)

  private def onlyBroadcasts(p: RuntimePlan): Boolean = leaves(p).forall {
    case Scan(e: ExchangeInput, _, _, _) =>
      e.mode == ExchangeMode.Broadcast
    case _ =>
      false
  }

  private def onlyExchanges(p: RuntimePlan): Boolean = leaves(p).forall {
    case Scan(e: ExchangeInput, _, _, _) =>
      e.mode != ExchangeMode.Gather
    case _ =>
      false
  }

end Replanner
