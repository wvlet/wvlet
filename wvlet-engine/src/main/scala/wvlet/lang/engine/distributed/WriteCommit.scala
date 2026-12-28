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
import wvlet.lang.engine.catalog.lstore.ColumnStats
import wvlet.lang.engine.exec.RemoteCall
import wvlet.uni.log.LogSupport

import wvlet.uni.cloud.iceberg.IcebergDataFile

import scala.util.control.NonFatal

/**
  * A data file that a write task finished, at `path` in its target. A file of an L-Store table has
  * the statistics and the checksum that its catalog keeps, and the footer index of only this file
  * (`FooterIndex`) when its database keeps one. One of an Iceberg table has what its manifest
  * records
  */
final case class WrittenFile(
    path: String,
    rows: Long,
    bytes: Long,
    stats: Seq[ColumnStats] = Nil,
    checksum: Option[Long] = None,
    iceberg: Option[IcebergDataFile] = None,
    footer: Option[Array[Byte]] = None
)

/** Names of a write's data files: `<write id>-<task>-<attempt>-<part>` and an extension */
object WriteFiles:
  /** What the names of an attempt's files start with. A part number follows */
  def prefix(writeId: String, task: Int, attempt: Int): String = s"${writeId}-${task}-${attempt}-"

  /** The attempt that wrote the file at `path`, if it is one of `writeId`'s */
  def attemptOf(writeId: String, path: String): Option[Int] =
    val name = path.substring(path.lastIndexOf('/') + 1)
    if name.startsWith(s"${writeId}-") then
      name.substring(writeId.length + 1).split('-') match
        case Array(_, attempt, _) =>
          attempt.toIntOption
        case _ =>
          None
    else
      None

/** Whether a durable write is published, which its coordinators decide once */
enum WriteDecision:
  /** Checked against version `base` of the target */
  case Publish(base: Long)
  case Fail

/**
  * Where the coordinators of a durable write decide its outcome: a coordinator that was paused may
  * still work on it after another one took over (`WvletFormal/Exchange/WriteTakeover.lean`)
  */
trait WriteRecord:
  /**
    * Decide `d`, unless something was decided before: returns what holds. Throws if another
    * coordinator took over
    */
  def decide(d: WriteDecision): WriteDecision

/**
  * The coordinator's side of one distributed write (`design/distributed.md`, Distributed writes):
  * which attempt's files are each task's, and the one commit that publishes them. The Lean model is
  * `WvletFormal/Exchange/Write.lean`; change it first.
  *
  * [[start]], [[complete]], [[rerun]], and [[fail]] may be called from any thread. [[begin]],
  * [[publish]], and [[cleanup]] do I/O, and only the thread that runs the query calls them.
  *
  * @param isResumed
  *   whether another coordinator started the write: it may be in the target, or its files may be
  *   named, so none is deleted before [[resume]] gives the record
  */
final class WriteCommit(
    val writeId: String,
    target: WriteTarget,
    tasks: Int,
    isResumed: Boolean = false
) extends LogSupport:
  import WriteCommit.*

  private var current = Phase.Running
  private var planned = tasks
  private var next    = 0
  // Attempts below this number belong to an earlier run of the query
  private var floor     = 0
  private var committed = Map.empty[Int, Committed]
  private var base      = 0L
  // Of a durable write, and whether an earlier coordinator may have sent its commit
  private var record                = Option.empty[WriteRecord]
  private var resumed               = isResumed
  private def awaitsRecord: Boolean = resumed && record.isEmpty

  def phase: Phase = synchronized(current)

  /** The committed attempt of each task that has one, with its files */
  def committedTasks: Map[Int, Committed] = synchronized(committed)

  /**
    * A number for a new attempt of `task`, which no other attempt of this write gets; None when the
    * task has committed or the write no longer runs
    */
  def start(task: Int): Option[Int] = synchronized {
    Option.when(current == Phase.Running && task < planned && !committed.contains(task)) {
      val attempt = next
      next += 1
      attempt
    }
  }

  /** Where it goes ([[WriteTarget.targetId]]) */
  def targetId: String = target.targetId

  /** The number of the next attempt: this write gave all lower ones */
  def nextAttempt: Int = synchronized(next)

  /** The outcome is decided in `r` from now on, until the query starts over */
  def recordedIn(r: WriteRecord): Unit =
    synchronized {
      record = Some(r)
    }
    // Nobody else goes on with the others, which may delete their files after a refusal
    if target.isResumable then
      target.share()

  /**
    * Go on with a write that another coordinator started, whose outcome is decided in `r`. The
    * query's attempts have the numbers from `from` on, and new ones those from `next` on
    */
  def resume(r: WriteRecord, from: Int, next: Int): Unit =
    synchronized {
      record = Some(r)
      resumed = true
      floor = from
      this.next = next
    }
    target.share()

  /**
    * Attempt `attempt` of `task` finished writing `files`. True when they are the task's files: the
    * first attempt to finish wins, and hears so again if it repeats the call
    */
  def complete(task: Int, attempt: Int, files: Seq[WrittenFile]): Boolean = synchronized {
    committed.get(task) match
      case Some(c) =>
        c.attempt == attempt
      case None if current == Phase.Running && attempt >= floor =>
        committed += task -> Committed(attempt, files)
        true
      case None =>
        false
  }

  /**
    * This run of the query has `n` write tasks, known once its last stage is queued, before any of
    * them commits. In the model, a run with fewer tasks than another commits the others without
    * files
    */
  def plan(n: Int): Unit = synchronized {
    if current == Phase.Running && committed.isEmpty then
      planned = n
  }

  /**
    * The query starts over: attempts started before can't commit. False once publishing began, here
    * or by another coordinator of the query, which must not have ended yet
    */
  def rerun(): Boolean = synchronized(
    Option.when(current == Phase.Running && !awaitsRecord)(record)
  ).exists { r =>
    val restarts = r.forall(isGivenUp)
    synchronized {
      if restarts then
        floor = next
        committed = Map.empty
        record = None
        resumed = false
      else
        current = Phase.Unknown
    }
    restarts
  }

  // Whether no coordinator can publish what `r` decides about
  private def isGivenUp(r: WriteRecord): Boolean =
    try
      r.decide(WriteDecision.Fail) == WriteDecision.Fail
    catch
      case NonFatal(e) =>
        warn(s"Write ${writeId} isn't given up here: ${e.getMessage}")
        false

  /** The query failed or was cancelled. False once publishing began, when the target decides */
  def fail(): Boolean =
    val undecided =
      synchronized {
        Option.when(current == Phase.Running) {
          // Until the record says so
          val awaits = awaitsRecord
          current =
            if record.isEmpty && !awaits then
              Phase.Failed
            else
              Phase.Unknown
          Option.when(!awaits)(record)
        }
      }.flatten
    undecided.exists {
      case None =>
        true
      case Some(r) =>
        val failed = isGivenUp(r)
        if failed then
          synchronized {
            current = Phase.Failed
          }
        failed
    }

  /** Another coordinator may go on with the write: this one leaves its files as they are */
  def leave(): Unit = synchronized {
    if current != Phase.Published then
      current = Phase.Unknown
  }

  /** Read the version the commit is checked against. False unless every task has committed */
  def begin(): Boolean =
    val begins = synchronized {
      val ready = current == Phase.Running && (0 until planned).forall(committed.contains)
      if ready then
        current = Phase.Publishing
      ready
    }
    if begins then
      val now =
        try
          target.version()
        catch
          case e: Throwable =>
            // No commit was sent. An earlier coordinator may have sent one
            synchronized {
              current =
                if resumed then
                  Phase.Unknown
                else
                  Phase.Failed
            }
            throw e
      decideToPublish(now)
    begins

  private def decideToPublish(now: Long): Unit =
    val r = synchronized {
      // Until the answer of the record
      if record.isDefined then
        current = Phase.Unknown
      record
    }
    val decided = r.fold(WriteDecision.Publish(now))(_.decide(WriteDecision.Publish(now)))
    synchronized {
      decided match
        case WriteDecision.Publish(b) =>
          base = b
          current =
            if resumed then
              Phase.Unknown
            else
              Phase.Publishing
        case WriteDecision.Fail =>
          current = Phase.Failed
    }
    if decided == WriteDecision.Fail then
      throw StatusCode.QUERY_EXECUTION_FAILURE.newException(s"Write ${writeId} was given up before")

  /**
    * Send the commit after [[begin]], or again while its outcome is unknown: then the target is
    * first asked whether the earlier one landed
    */
  def publish(): PublishResult =
    val before = phase
    if before != Phase.Publishing && before != Phase.Unknown then
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(s"Write ${writeId} can't publish while ${before}")
    // An interrupt or an error from here on may leave the commit in the target
    synchronized {
      current = Phase.Unknown
    }
    val result =
      try
        if before == Phase.Unknown && target.landed() then
          PublishResult.Committed
        else
          target.publish(base, committed.toSeq.sortBy(_._1).flatMap(_._2.files)) match
            // Another coordinator's commit of this write may be what the target has changed by
            case _: (PublishResult.Refused | PublishResult.NotSent)
                if synchronized(record.isDefined) && target.landed() =>
              PublishResult.Committed
            case r =>
              r
      catch
        case NonFatal(e) =>
          warn(s"The commit of write ${writeId} got no answer: ${e}")
          PublishResult.Unknown(e.toString)
    synchronized {
      current =
        result match
          case PublishResult.Committed =>
            Phase.Published
          case _: PublishResult.Refused =>
            Phase.Failed
          case _: PublishResult.NotSent =>
            if record.isDefined then
              Phase.Unknown
            else
              Phase.Failed
          case _: PublishResult.Unknown =>
            Phase.Unknown
    }
    result

  end publish

  /**
    * Publish the committed files once every task has committed, asking the target again while it
    * gives no answer, or throw why they aren't in it. Does nothing if they are in it
    */
  def commit(): Unit =
    if phase != Phase.Published then
      commitNow()

  private def commitNow(): Unit =
    if !begin() then
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(
          s"Write ${writeId} can't commit while ${phase}, with ${committedTasks.size} tasks"
        )
    var tries  = 1
    var result = publish()
    while result.isInstanceOf[PublishResult.Unknown] && tries < PublishTries do
      RemoteCall.pause(PublishRetryMillis * tries)
      tries += 1
      result = publish()
    result match
      case PublishResult.Committed  =>
      case PublishResult.Refused(e) =>
        throw e
      case PublishResult.NotSent(e) =>
        throw e
      case PublishResult.Unknown(reason) =>
        throw StatusCode
          .QUERY_EXECUTION_FAILURE
          .newException(
            s"The write's commit got no answer (${reason}): look at the target before running it again"
          )

  /**
    * Delete the files of this write that its commit doesn't name and can't come to name. It may run
    * again, for the files that late attempts wrote since
    */
  def cleanup(): Unit =
    val (now, from, tasks) = synchronized((current, floor, committed))
    val named              = tasks.valuesIterator.flatMap(_.files).map(_.path).toSet
    val garbage            = target
      .files()
      .filter { f =>
        WriteFiles
          .attemptOf(writeId, f)
          .exists { attempt =>
            now match
              case Phase.Published =>
                !named.contains(f)
              case Phase.Failed =>
                true
              case _ =>
                attempt < from
          }
      }
    if garbage.nonEmpty then
      target.delete(garbage)

  /** The end of the write, whether or not it is in the target: clean up and close the target */
  def finish(): Unit =
    fail()
    // The commit decided already, and a late attempt may still write there
    try
      cleanup()
      if phase != Phase.Unknown then
        target.close()
    catch
      case NonFatal(e) =>
        warn(s"Failed to clean up after write ${writeId}: ${e}")

end WriteCommit

object WriteCommit:
  private final val PublishTries       = 5
  private final val PublishRetryMillis = 200L

  /** A task's committed attempt and the files it wrote */
  final case class Committed(attempt: Int, files: Seq[WrittenFile])

  enum Phase:
    case Running

    /** Every task committed, and no commit was sent yet */
    case Publishing

    /** A commit was sent, and whether it is in the target isn't known */
    case Unknown
    case Published

    /** The target doesn't have the write, and won't */
    case Failed
