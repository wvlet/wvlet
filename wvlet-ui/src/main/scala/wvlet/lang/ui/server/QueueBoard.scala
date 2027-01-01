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
package wvlet.lang.ui.server

import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.QueueInfo
import wvlet.lang.api.v1.job.QueueLimitsRequest

import java.time.Instant
import scala.util.matching.Regex

/** Whether the next job of a queue can start */
enum Gate:
  /** A slot is free, or the queue has no limit of its own */
  case Open

  /** Every slot is taken, and no job waits */
  case Full

  /** Jobs wait */
  case Shut

  /** The queue, or one around it, is set to run nothing */
  case Held

  /** The caller sees jobs of the queue, but not its limits */
  case Unknown

/**
  * A queue that jobs go to, with the jobs the caller may see.
  *
  * @param running
  *   the visible running jobs, the longest-running first
  * @param waiting
  *   the visible waiting jobs, the longest-waiting first
  * @param fullAbove
  *   a queue around this one, or the whole server, that has no free slot
  * @param isListed
  *   whether the caller may see the queue's settings
  */
case class QueueLane(
    queue: QueueInfo,
    running: Seq[JobInfo],
    waiting: Seq[JobInfo],
    fullAbove: Option[QueueInfo] = None,
    isListed: Boolean = true
):
  /** Running jobs the caller may not see */
  def otherRunning: Int = (queue.running - running.size).max(0)

  /** Waiting jobs the caller may not see */
  def otherWaiting: Int = (queue.queued - waiting.size).max(0)

  def taken: Int = running.size + otherRunning

  /** Slots a job could take now; None without a limit */
  def free: Option[Int] = queue.maxRunning.map(m => (m - taken).max(0))

  def gate: Gate =
    if (queue +: fullAbove.toSeq).exists(_.maxRunning.contains(0)) then
      Gate.Held
    else if waiting.size + otherWaiting > 0 then
      Gate.Shut
    else if !isListed then
      Gate.Unknown
    else if free.contains(0) || fullAbove.isDefined then
      Gate.Full
    else
      Gate.Open

end QueueLane

/** One line of the Queues view */
enum QueueRow:
  /** A queue that only holds other queues; its limits bound them together */
  case Group(queue: QueueInfo)
  case Lane(lane: QueueLane)

  /** Stands for the queues created for each user or org */
  case Template(queue: QueueInfo)

/** What a slot of a queue holds */
enum Dock:
  case Taken(job: JobInfo)

  /** A job of someone else, which the caller may not see */
  case Other
  case Free

/** How the Queues view arranges queues and jobs */
object QueueBoard:
  /** The most slots drawn one by one; past it, the rest is a count */
  val MaxDocks: Int = 8

  private def isAbove(q: QueueInfo, path: String): Boolean =
    path.nonEmpty && (q.path.isEmpty || path.startsWith(s"${q.path}/"))

  /** Whether the server made this queue to hold the runs of one flow to its `concurrency:` */
  private def isOfFlow(q: QueueInfo): Boolean = q.path.split('/').last.startsWith("flow:")

  /** The jobs that wait in queues: tasks on machines have a line of their own */
  val Kinds: Seq[JobKind] = JobKind.values.toSeq.filter(_ != JobKind.TASK)

  /** The whole server, whose limits hold for all queues together */
  def server(queues: Seq[QueueInfo]): Option[QueueInfo] = queues.find(_.path.isEmpty)

  /** The queues in the order of their tree with their jobs, each group before its queues */
  def rows(all: Seq[QueueInfo], jobs: Seq[JobInfo]): Seq[QueueRow] =
    // Jobs name the queue around it
    val queues                          = all.filterNot(isOfFlow)
    val byQueue                         = jobs.groupBy(_.queue)
    def laneOf(q: QueueInfo): QueueLane =
      val own = byQueue.getOrElse(q.path, Nil)
      QueueLane(
        q,
        own.filter(_.state == JobState.RUNNING).sortBy(j => j.startedAt.getOrElse(j.createdAt)),
        own.filter(_.state == JobState.QUEUED).sortBy(_.createdAt),
        queues.find(a => isAbove(a, q.path) && a.maxRunning.exists(a.running >= _))
      )
    val listed = queues
      .filter(_.path.nonEmpty)
      .map { q =>
        if q.onDemand then
          QueueRow.Template(q)
        else if queues.exists(o => isAbove(q, o.path)) then
          QueueRow.Group(q)
        else
          QueueRow.Lane(laneOf(q))
      }
    // Rules may no longer send a person's jobs to the queue that still holds some
    val lanes =
      listed
        .collect { case QueueRow.Lane(l) =>
          l.queue.path
        }
        .toSet
    val unlisted = byQueue
      .keys
      .filterNot(lanes.contains)
      .toSeq
      .sorted
      .map { p =>
        val lane   = laneOf(QueueInfo(p))
        val reason = lane.waiting.headOption.flatMap(_.waitingReason)
        QueueRow.Lane(lane.copy(queue = lane.queue.copy(waitingReason = reason), isListed = false))
      }
    listed ++ unlisted

  end rows

  /** The slots to draw, and how many taken and free ones are left out */
  def docks(lane: QueueLane): (Seq[Dock], Int, Int) =
    val taken = lane.running.map(Dock.Taken(_)) ++ Seq.fill(lane.otherRunning)(Dock.Other)
    val free  = lane.free.getOrElse(0)
    val drawn = taken.take(MaxDocks)
    if taken.size + free <= MaxDocks then
      (drawn ++ Seq.fill(free)(Dock.Free), 0, 0)
    else
      (drawn, taken.size - drawn.size, free)

  private val quotedPath = "'[^']*/([^'/]+)'".r

  /**
    * What to call a job: its flow, or the first line of its text that isn't a comment, with only
    * the file names of paths, since jobs over one folder begin alike
    */
  def title(j: JobInfo): String = j
    .spec
    .flow
    .orElse(
      j.spec
        .statement
        .flatMap(_.linesIterator.map(_.trim).find(l => l.nonEmpty && !l.startsWith("--")))
        .map(quotedPath.replaceAllIn(_, m => Regex.quoteReplacement(s"'${m.group(1)}'")))
    )
    .getOrElse(j.kind.label.replace('_', ' '))

  /** [[title]] for a narrow box: without the `from` and the quotes that many jobs begin with */
  def shortTitle(j: JobInfo): String = title(j).stripPrefix("from ").replace("'", "")

  /** How long a job waited to start, or waits so far */
  def waitedMillis(j: JobInfo, now: Long): Long =
    val end = j.startedAt.orElse(j.finishedAt).map(_.toEpochMilli).getOrElse(now)
    (end - j.createdAt.toEpochMilli).max(0L)

  /** How long a job ran, or runs so far; 0 for a job that never started */
  def ranMillis(j: JobInfo, now: Long): Long = j
    .startedAt
    .map(s => (j.finishedAt.map(_.toEpochMilli).getOrElse(now) - s.toEpochMilli).max(0L))
    .getOrElse(0L)

  /** The `n` jobs that ended last */
  def justLeft(finished: Seq[JobInfo], n: Int): Seq[JobInfo] = finished
    .filter(_.finishedAt.isDefined)
    .sortBy(_.finishedAt.get)(using Ordering[Instant].reverse)
    .take(n)

  def canRetry(j: JobInfo): Boolean =
    j.state match
      case JobState.FAILED | JobState.CANCELED | JobState.LOST =>
        true
      case _ =>
        false

  /** `6 at once · cluster`, what a queue allows */
  def limitText(q: QueueInfo): String = Seq(
    Some(
      q.maxRunning match
        case Some(0) =>
          "runs nothing"
        case Some(n) =>
          s"${n} at once"
        case None =>
          "no limit of its own"
    ),
    q.target
      .filter(_ != "auto")
      .map(t =>
        if t == "local" then
          "this server"
        else
          t
      ),
    q.pool.map(p => s"flow stages on ${p}")
  ).flatten.mkString(" · ")

  /** The settings typed into the limits form, as text */
  case class LimitFields(maxRunning: String, maxQueued: String, weight: String, priority: String)

  object LimitFields:
    def of(q: QueueInfo): LimitFields = LimitFields(
      q.maxRunning.map(_.toString).getOrElse(""),
      q.maxQueued.map(_.toString).getOrElse(""),
      q.weight.toString,
      q.priority.toString
    )

  /** The change that makes `q` as typed, or what is wrong with the fields */
  def limitChange(q: QueueInfo, typed: LimitFields): Either[String, QueueLimitsRequest] =
    val old = LimitFields.of(q)
    def field(
        name: String,
        before: String,
        text: String,
        min: Option[Int]
    ): Either[String, Option[Int]] =
      val t = text.trim
      if t == before then
        Right(None)
      else if t.isEmpty then
        Left(s"${name} can't be removed here. To go back to no limit, reset the queue.")
      else
        t.toIntOption.filter(n => min.forall(n >= _)) match
          case Some(n) =>
            Right(Some(n))
          case None =>
            Left(
              s"${name} must be a whole number${min.map(m => s" of at least ${m}").getOrElse("")}."
            )
    for
      running  <- field("Running at once", old.maxRunning, typed.maxRunning, Some(0))
      queued   <- field("Waiting at most", old.maxQueued, typed.maxQueued, Some(1))
      weight   <- field("Weight", old.weight, typed.weight, Some(1))
      priority <- field("Priority", old.priority, typed.priority, None)
      change = QueueLimitsRequest(q.path, running, queued, weight, priority)
      _ <-
        if Seq(running, queued, weight, priority).forall(_.isEmpty) then
          Left("Nothing changed.")
        else
          Right(())
    yield change

  end limitChange

end QueueBoard
