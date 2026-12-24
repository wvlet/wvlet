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
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.TaskLabels
import wvlet.lang.api.v1.job.TaskSpec
import wvlet.lang.compiler.transform.ShellNeeds
import wvlet.lang.compiler.transform.ShellStage
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.expr.StringLiteral
import wvlet.lang.model.plan.FlowShell
import wvlet.lang.model.plan.StageDef
import wvlet.lang.runner.activity.ActivityExecutor
import wvlet.lang.runner.activity.ActivityRequest
import wvlet.lang.runner.activity.ActivityResult
import wvlet.lang.runner.activity.CancelAck
import wvlet.lang.runner.activity.CommandOrigin
import wvlet.lang.runner.activity.CommandOutcome
import wvlet.lang.runner.activity.CommandRunner
import wvlet.lang.runner.activity.StageCommand
import wvlet.lang.runner.activity.Uninterruptible
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Runs the commands of `sh"..."` stages as tasks of `owner`. The id of an attempt is the id of its
  * job, so that a resumed run finds the tasks of the one before
  *
  * @param outlivesRun
  *   whether tasks go on when the run is interrupted. Only for runs that nobody interrupts but a
  *   server that stops
  */
class MachineCommands(tasks: MachineTasks, owner: Principal, outlivesRun: Boolean)
    extends CommandRunner
    with LogSupport:

  override def isAllowed(needs: ShellNeeds): Boolean = tasks.mayRun(owner, needs.machine)

  override def outcomeOf(attemptId: String): Option[CommandOutcome] = tasks
    .find(attemptId)
    .map { j =>
      CommandOutcome(
        j.jobId,
        // Before the start it is where the task may run
        machine = j.startedAt.map(_ => j.target),
        exitCode = j.exitCode,
        startedAt = j.startedAt,
        endedAt = j.finishedAt
      )
    }

  override def resultOf(attemptId: String): Option[ActivityResult] = tasks
    .find(attemptId)
    .filter(j => j.state.isFinished || j.cancelRequestedAt.isDefined)
    .map(_ => await(attemptId))

  override def cancel(attemptId: String): Unit = tasks.withdraw(attemptId, owner)

  private def await(id: String): ActivityResult =
    tasks.awaitEnd(id) match
      case None =>
        ActivityResult.Uncertain("The history of the job is gone")
      case Some(j) =>
        def error = j.error.getOrElse(s"The job is ${j.state}")
        j.state match
          case JobState.FINISHED =>
            ActivityResult.Completed(tasks.outputOf(id).map(CommandRunner.OutputKey -> _).toMap)
          case JobState.CANCELED =>
            ActivityResult.Cancelled
          case JobState.LOST =>
            ActivityResult.Uncertain(error)
          case _ =>
            ActivityResult.Failed(error)

  override def executorOf(
      commands: Map[String, StageCommand],
      needs: ShellNeeds
  ): ActivityExecutor =
    new ActivityExecutor:
      // Attempts to cancel, which may not have been submitted yet
      private val canceled = ConcurrentHashMap.newKeySet[String]()

      override def name: String           = FlowShell.Prefix
      override def outlivesBatch: Boolean = outlivesRun

      override def execute(request: ActivityRequest, heartbeat: () => Unit): ActivityResult =
        val id = request.attemptId
        // A task that is stored but not known here would run after a restart, long after its run
        val refusal = Uninterruptible {
          if tasks.find(id).isDefined then
            None
          else if canceled.contains(id) then
            Some(ActivityResult.Cancelled)
          else
            val refused = submit(id, commands(request.input("item").toString))
            if refused.isEmpty && canceled.contains(id) then
              tasks.withdraw(id, owner)
            refused
        }
        refusal.getOrElse(await(id))

      private def submit(id: String, command: StageCommand): Option[ActivityResult] =
        try
          // Quoted in variables, a secret would look harmless
          if CommandSecrets.isIn(command.text) then
            Some(ActivityResult.Failed(MachineTasks.SecretInCommand))
          else
            tasks.submit(MachineCommands.taskOf(command, needs), owner, ULID.fromString(id))
            None
        catch
          case e: WvletLangException =>
            Some(ActivityResult.Failed(e.getMessage))
          case NonFatal(e) =>
            warn(s"Submitting ${id} failed: ${e.getMessage}")
            Some(ActivityResult.Uncertain(s"The command may have started: ${e.getMessage}"))

      override def cancel(attemptId: String): CancelAck =
        canceled.add(attemptId)
        // One that ended otherwise reports its own result
        if tasks.withdraw(attemptId, owner).exists(_.state == JobState.CANCELED) then
          CancelAck.Acknowledged
        else
          CancelAck.Unknown

      override def canResume(attemptId: String): Boolean = tasks.find(attemptId).isDefined

  end executorOf

end MachineCommands

object MachineCommands:
  private def taskOf(command: StageCommand, needs: ShellNeeds): TaskSpec =
    val default        = TaskSpec(command.script)
    val (name, labels) = namesOf(command.origin)
    default.copy(
      folder = needs.folder,
      machine = needs.machine,
      cpus = needs.cpus.getOrElse(default.cpus),
      memoryBytes = needs.memoryBytes.getOrElse(default.memoryBytes),
      // A part of a second doesn't shorten it
      timeLimitSeconds = needs
        .timeoutMillis
        .map(ms => (ms + 999) / 1000)
        .getOrElse(default.timeLimitSeconds),
      exclusive = needs.exclusive,
      name = name,
      labels = labels
    )

  /**
    * The name and labels of a command. Its author didn't write them as such, so what doesn't fit is
    * cut or left out, and never fails the command
    */
  private[job] def namesOf(origin: CommandOrigin): (Option[String], Map[String, String]) =
    // Checked as it will be stored: cutting a text can make it look like a secret
    def fits(name: Option[String], labels: Map[String, String]) =
      TaskLabels.problem(name, labels).isEmpty && !CommandSecrets.isInLabels(name, labels)
    val labels =
      for
        (key, value) <-
          Seq("flow" -> origin.flow, "stage" -> origin.stage) ++ origin.item.map("item" -> _)
        text <- TaskLabels.clean(value, TaskLabels.MaxValueLength)
        if fits(None, Map(key -> text)) && !CommandSecrets.isInLabels(None, Map(key -> value))
      yield key -> text
    val stage = s"${origin.flow}.${origin.stage}"
    val name  = (origin.item.map(i => s"${stage}: ${i}").toSeq :+ stage)
      .filterNot(CommandSecrets.isIn)
      .flatMap(TaskLabels.clean(_, TaskLabels.MaxNameLength))
      .find(n => fits(Some(n), Map.empty))
    (name, labels.toMap)

  /**
    * The machines that the `sh"..."` stages in a source file name, with None for a stage that may
    * run on any of them, and for a file that may have such a stage but doesn't parse
    */
  def machinesOf(source: String): Set[Option[String]] =
    val machines = mutable.Set.empty[Option[String]]
    try
      ParserPhase
        .parseOnly(CompilationUnit.fromWvletString(source))
        .traverse { case s: StageDef =>
          s.body
            .foreach(
              _.traverse { case _: FlowShell =>
                machines +=
                  s.config
                    .find(_.key.unquotedValue == ShellStage.MachineKey)
                    .map(_.value)
                    .collect { case m: StringLiteral =>
                      m.unquotedValue
                    }
              }
            )
        }
    catch
      case NonFatal(_) =>
        if source.contains(s"${FlowShell.Prefix}\"") then
          machines += None
    machines.toSet

end MachineCommands
