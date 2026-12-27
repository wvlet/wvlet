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
package wvlet.lang.server.job

import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.TaskSpec
import wvlet.lang.runner.FlowStageFile
import wvlet.lang.runner.FlowStageLauncher
import wvlet.lang.runner.FlowStageOutcome
import wvlet.lang.runner.FlowStageProgress
import wvlet.lang.runner.FlowStageTask
import wvlet.lang.runner.activity.CommandOrigin
import wvlet.lang.runner.activity.Uninterruptible
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import scala.annotation.tailrec
import scala.util.control.NonFatal

/** Runs the query stages of flow runs on pools */
trait StagePools:
  /**
    * Runs stages on `pool` as tasks of `owner`, the user that the run executes as
    *
    * @param isPermitted
    *   whether a queue of `owner` targets the pool. `owner` needs `run_task` otherwise
    */
  def launcherOf(owner: Principal, pool: QueueTarget.Pool, isPermitted: Boolean): FlowStageLauncher

  /** Stops the tasks that run or wait for `request` */
  def stop(owner: Principal, request: String): Unit

object StagePools:
  /** For a server without machines */
  val none: StagePools =
    new StagePools:
      override def launcherOf(
          owner: Principal,
          pool: QueueTarget.Pool,
          isPermitted: Boolean
      ): FlowStageLauncher =
        throw StatusCode.INVALID_ARGUMENT.newException(s"This server has no pool ${pool.name}")

      override def stop(owner: Principal, request: String): Unit = ()

/**
  * Runs each stage as a task of a pool, whose command is `wvlet flow stage`. The ids of the tasks
  * of a stage follow from its request id, so that a resumed run waits for the task that the one
  * before left, instead of starting another
  */
class MachineStagePools(tasks: MachineTasks) extends StagePools with LogSupport:
  import MachineStagePools.*

  // The first task of `request` that `found` accepts, and its number
  @tailrec
  private def firstTask(request: String, n: Int = 0)(
      accepts: Option[JobInfo] => Boolean
  ): (Int, Option[JobInfo]) =
    val job = tasks.find(taskId(request, n))
    if accepts(job) then
      (n, job)
    else
      firstTask(request, n + 1)(accepts)

  override def stop(owner: Principal, request: String): Unit =
    val (n, left) = firstTask(request)(_.forall(!_.state.isFinished))
    left.foreach(j => tasks.withdraw(j.jobId, owner))
    // No run waits for it, which would delete the file. The last one may have been canceled when
    // the server started
    left
      .orElse(Option.when(n > 0)(taskId(request, n - 1)).flatMap(tasks.find))
      .foreach { j =>
        j.spec.task.flatMap(t => fileIn(t.command)).foreach(f => deleting(j.jobId)(f.delete()))
      }

  private def deleting(id: String)(body: => Unit): Unit =
    try
      body
    catch
      case NonFatal(e) =>
        warn(s"Could not delete the file of task ${id}: ${e.getMessage}")

  override def launcherOf(
      owner: Principal,
      pool: QueueTarget.Pool,
      isPermitted: Boolean
  ): FlowStageLauncher =
    new FlowStageLauncher:
      override def name: String         = s"pool ${pool.name}"
      override def allowsOwner: Boolean = pool.serverFallback
      override def parallelism: Int     = tasks.capacityOf(pool.name).queriers

      override def cancel(request: String): Unit = stop(owner, request)

      override def run(task: FlowStageTask, progress: FlowStageProgress): FlowStageOutcome =
        val request = task.request.getOrElse(ULID.newULIDString)
        runTask(task, request, progress, lost = 0)

      @tailrec
      private def runTask(
          task: FlowStageTask,
          request: String,
          progress: FlowStageProgress,
          lost: Int
      ): FlowStageOutcome =
        // Tasks that ended without rows are those of earlier attempts
        val (n, left) = firstTask(request)(_.forall(j => !j.state.isFinished))
        val id        = taskId(request, n)
        val isOwn     = left.isEmpty
        if isOwn then
          // One that waited when the server stopped left its file
          if n > 0 then
            delete(task, taskId(request, n - 1))
          submit(task, id)
        val job =
          try
            await(id, progress)
          catch
            case e: InterruptedException =>
              if progress.isStopped then
                Uninterruptible(tasks.withdraw(id, owner))
                delete(task, id)
              throw e
        delete(task, id)
        job match
          case Some(j) if j.state == JobState.FINISHED =>
            outcomeOf(id, task)
          // Another run of it adds nothing if the lost one has committed, so it needs no permission
          case Some(j) if j.state == JobState.LOST && lost < MaxLost =>
            warn(s"The querier of stage ${task.stage} was lost (task ${id}); running it again")
            runTask(task, request, progress, lost + 1)
          case Some(_) if !isOwn =>
            runTask(task, request, progress, lost)
          case Some(j) =>
            throw failureOf(j, task)
          case None =>
            throw StatusCode
              .TASK_FAILED
              .newException(s"The history of task ${id} of stage ${task.stage} is gone")

      end runTask

      private def submit(task: FlowStageTask, id: String): Unit = Uninterruptible {
        val file = FlowStageFile.write(task, id)
        try
          val spec = specOf(task, file)
          if isPermitted then
            tasks.submitStage(spec, owner, ULID.fromString(id))
          else
            tasks.submit(spec, owner, ULID.fromString(id))
        catch
          case e: Throwable =>
            delete(task, id)
            throw e
      }

      private def specOf(task: FlowStageTask, file: FlowStageFile): TaskSpec =
        // The stage has the querier for itself
        val size           = tasks.capacityOf(pool.name)
        val (name, labels) = MachineCommands.namesOf(CommandOrigin(task.flowName, task.stage))
        TaskSpec(
          commandOf(file),
          machine = Some(pool.name),
          cpus = size.cpus,
          memoryBytes = size.memoryBytes,
          // The run stops the task at the `timeout` of the stage, if it has one
          timeLimitSeconds = tasks.longestTimeLimitOf(pool.name),
          name = name,
          labels = labels
        )

      private def delete(task: FlowStageTask, id: String): Unit =
        deleting(id)(FlowStageFile.delete(task, id))

      private def outcomeOf(id: String, task: FlowStageTask): FlowStageOutcome =
        try
          FlowStageOutcome.fromJson(tasks.outputOf(id).getOrElse(""))
        catch
          case NonFatal(e) =>
            throw StatusCode
              .TASK_FAILED
              .newException(s"Task ${id} of stage ${task.stage} gave no result: ${e.getMessage}")

      // The reason is in the output, whose last line `wvlet flow stage` writes for this
      private def failureOf(job: JobInfo, task: FlowStageTask): WvletLangException =
        val reason = FlowStageTask
          .errorIn(tasks.logEndOf(job.jobId))
          .orElse(job.error)
          .getOrElse(s"The task is ${job.state}")
        StatusCode
          .TASK_FAILED
          .newException(s"Stage ${task.stage} failed on pool ${pool.name}: ${reason}")

  end launcherOf

  // `MachineTasks.awaitEnd` doesn't tell when the task starts
  @tailrec
  private def await(id: String, progress: FlowStageProgress): Option[JobInfo] =
    val job = tasks.find(id)
    if job.forall(_.state.isFinished) then
      job
    else
      if job.exists(_.state == JobState.RUNNING) then
        progress.isRunning()
      else
        progress.isWaiting()
      Thread.sleep(PollMillis)
      await(id, progress)

end MachineStagePools

object MachineStagePools:
  /** What a querier runs. Its account needs `wvlet` on its path */
  private val Command = "wvlet flow stage"

  private def commandOf(file: FlowStageFile): String =
    s"${Command} '${file.toJson.replace("'", "'\\''")}'"

  /** Whether `command` looks like that of a stage. Anyone may write such a one */
  private[job] def isStageCommand(command: String): Boolean = command.startsWith(s"${Command} '")

  // The file in a text of `commandOf`
  private def fileIn(command: String): Option[FlowStageFile] =
    Option.when(isStageCommand(command))(
      FlowStageFile.fromJson(
        command.stripPrefix(s"${Command} '").stripSuffix("'").replace("'\\''", "'")
      )
    )

  private val PollMillis = 100L

  // How often a stage starts again after its querier was lost, besides its `retries`
  private val MaxLost = 2

  private val TimeLength = 10
  private val Digits     = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

  /** The id of the `n`-th task of a request: the time of the request, and a hash of both */
  private[job] def taskId(request: String, n: Int): String =
    val hash = MessageDigest.getInstance("SHA-256").digest(s"${request}/${n}".getBytes(UTF_8))
    ULID
      .fromString(request.take(TimeLength) + hash.take(16).map(b => Digits(b & 31)).mkString)
      .toString

end MachineStagePools
