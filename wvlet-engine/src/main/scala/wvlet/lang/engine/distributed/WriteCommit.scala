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
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.exec.RemoteCall
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/** A data file that a write task finished, at `path` in its target */
final case class WrittenFile(path: String, rows: Long, bytes: Long)

/** The target's answer to a commit */
enum PublishResult:
  case Committed

  /**
    * The commit isn't in the target and won't be: another writer's commit came first, or the target
    * can't take it. Only for an answer of the target; an error without one is [[Unknown]]
    */
  case Refused(error: WvletLangException)

  /** No answer: the commit may be in the target or not */
  case Unknown(reason: String)

/** Where one distributed write puts its files and commits them (a folder, or a table) */
trait WriteTarget:
  /** The target's version now, which [[publish]] checks its commit against */
  def version(): Long

  /** Make `files` the target's rows, or add them, in one commit that records this write's id */
  def publish(base: Long, files: Seq[WrittenFile]): PublishResult

  /** Whether a commit of this write is in the target */
  def landed(): Boolean

  /**
    * The files of this write, committed or not. It may list other files too, which are left alone
    */
  def files(): Seq[String]

  def delete(paths: Seq[String]): Unit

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

/**
  * The coordinator's side of one distributed write (`design/distributed.md`, Distributed writes):
  * which attempt's files are each task's, and the one commit that publishes them. The Lean model is
  * `WvletFormal/Exchange/Write.lean`; change it first.
  *
  * [[start]], [[complete]], [[rerun]], and [[fail]] may be called from any thread. [[begin]],
  * [[publish]], and [[cleanup]] do I/O, and only the thread that runs the query calls them.
  */
final class WriteCommit(val writeId: String, target: WriteTarget, tasks: Int) extends LogSupport:
  import WriteCommit.*

  private var current = Phase.Running
  private var planned = tasks
  private var next    = 0
  // Attempts below this number belong to an earlier run of the query
  private var floor     = 0
  private var committed = Map.empty[Int, Committed]
  private var base      = 0L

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

  /** The query starts over: attempts started before can't commit. False once publishing began */
  def rerun(): Boolean = synchronized {
    val running = current == Phase.Running
    if running then
      floor = next
      committed = Map.empty
    running
  }

  /** The query failed or was cancelled. False once publishing began, when the target decides */
  def fail(): Boolean = synchronized {
    val running = current == Phase.Running
    if running then
      current = Phase.Failed
    running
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
      try
        base = target.version()
      catch
        case e: Throwable =>
          // No commit was sent
          synchronized {
            current = Phase.Failed
          }
          throw e
    begins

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
          target.publish(base, committed.toSeq.sortBy(_._1).flatMap(_._2.files))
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
          case _: PublishResult.Unknown =>
            Phase.Unknown
    }
    result

  end publish

  /**
    * Publish the committed files once every task has committed, asking the target again while it
    * gives no answer, or throw why they aren't in it
    */
  def commit(): Unit =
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
