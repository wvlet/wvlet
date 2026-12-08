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

import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.runtime.RuntimePlan.*

import StageCutter.perLeftRow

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
  */
object Replanner:

  /**
    * The plan with stage `build`'s consumer reading it as a broadcast, if that consumer is a
    * partitioned inner, left, semi, anti, or cross join of a hashed probe stage and `build`,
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
      probeOf(c.plan, build).map { probe =>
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
    * The stage whose hashed buckets may be split by producer task in `stage`: the input on the
    * probe side of every join from the root down to it (through filters, projections, and unnests),
    * where each join's output is per probe row and its build side reads only hashed and broadcast
    * inputs, which each consumer of a split reads whole
    */
  def splitInput(stage: QueryStage): Option[Int] =
    def walk(p: RuntimePlan): Option[Int] =
      p match
        case Scan(e: ExchangeInput, _, _, _) if e.mode == ExchangeMode.Hash =>
          Some(e.stage)
        case f: Filter =>
          walk(f.child)
        case x: Project =>
          walk(x.child)
        case u: Unnest =>
          walk(u.child)
        case j: Join if perLeftRow(j.kind) && onlyExchanges(j.right) =>
          walk(j.left)
        case j: AsOfJoin if perLeftRow(j.kind) && onlyExchanges(j.right) =>
          walk(j.left)
        case _ =>
          None
    walk(stage.plan)

  /** The producer stages `stage` reads by hash */
  def hashedInputs(stage: QueryStage): IndexedSeq[Int] = stage
    .inputs
    .filter(_.mode == ExchangeMode.Hash)
    .map(_.stage)

  /**
    * An assignment of `stage`'s hashed buckets from its hashed producers' statistics, at most about
    * `maxTasks` consumer tasks of at least `minTaskBytes` each, splitting hot buckets of
    * [[splitInput]] when `split`. None when the stage reads nothing by hash.
    */
  def reads(
      stage: QueryStage,
      stats: Int => StageOutputStats,
      maxTasks: Int,
      minTaskBytes: Long,
      split: Boolean
  ): Option[BucketAssignment] =
    val hashed = hashedInputs(stage)
    Option.when(hashed.nonEmpty) {
      val splitOn = splitInput(stage).filter(_ => split)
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
      val assign  = BucketAssignment.fromBytes(bytes, maxTasks, minTaskBytes, splitOn.nonEmpty)
      val streams =
        splitOn match
          case Some(_) =>
            assign
          case None =>
            // One stream per bucket: widen to the producer count of the first hashed input
            val producers = stats(hashed.head).bytes.size
            assign.map(a => IndexedSeq.fill(math.max(producers, 1))(a.head))
      BucketAssignment(streams)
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
    val splitOn = assignment.flatMap(_ => splitInput(stage))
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
    * The consumer tasks of `consumer` that read each bucket of a producer's `buckets`, read by
    * `mode`, under `assignment` (every task of a split bucket reads the producer whole when it
    * isn't the split input)
    */
  def readersOf(
      consumer: QueryStage,
      producer: Int,
      mode: ExchangeMode,
      buckets: Int,
      assignment: Option[BucketAssignment]
  ): IndexedSeq[Set[Int]] =
    (assignment, mode) match
      case (Some(a), ExchangeMode.Hash) =>
        IndexedSeq.tabulate(buckets)(a.readersOf)
      case _ =>
        IndexedSeq.tabulate(buckets)(b =>
          (0 until consumer.tasks)
            .filter(t => mode.buckets(t, consumer.tasks, buckets).contains(b))
            .toSet
        )

  // The probe stage of the join in `p` that reads `build` by hash, if the join can broadcast it
  private def probeOf(p: RuntimePlan, build: Int): Option[Int] =
    p match
      case f: Filter =>
        probeOf(f.child, build)
      case x: Project =>
        probeOf(x.child, build)
      case u: Unnest =>
        probeOf(u.child, build)
      case j: Join if perLeftRow(j.kind) && reads(j.right, build) =>
        hashedInput(j.left)
      case j: Join if perLeftRow(j.kind) && onlyBroadcasts(j.right) =>
        probeOf(j.left, build)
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

  // `p` with the scan of probe stage `l` replaced by its fragment, and the build read as broadcast
  private def mergeInto(p: RuntimePlan, l: QueryStage, build: Int): RuntimePlan =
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
