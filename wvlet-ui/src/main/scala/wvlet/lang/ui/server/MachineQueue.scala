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
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.MachineInfo
import wvlet.lang.api.v1.monitor.MachineTask
import wvlet.lang.api.v1.monitor.MonitorSource
import wvlet.lang.api.v1.monitor.MonitoredMachines

/**
  * The machines and tasks of the server's own queue (`wvlet job submit`), drawn on the tracks of
  * the Machines view beside what the monitor recorded
  *
  * @param jobs
  *   the tasks that the caller may see
  */
case class MachineQueue(machines: Seq[MachineInfo] = Nil, jobs: Seq[JobInfo] = Nil):
  import MachineQueue.*

  def job(taskId: String): Option[JobInfo] = jobs.find(_.jobId == taskId)

  /**
    * `m` with the machines and tasks of the queue. Its runner holds the machine's lock for a task,
    * which the monitor records as a task too: only the one of the queue is kept, as it knows more
    */
  def addTo(m: MonitoredMachines): MonitoredMachines =
    val tasks   = jobs.map(taskOf)
    val ids     = jobs.map(_.jobId).toSet
    val watched = m.sources.map(_.name).toSet
    val own     = machines
      .filterNot(x => watched.contains(x.name))
      .map(x => sourceOf(x.name, m.nowMillis, Some(x.cpus), Some(x.memoryBytes)))
    val anywhere =
      Option.when(tasks.exists(_.host == AnyMachine))(sourceOf(AnyMachine, m.nowMillis, None, None))
    m.copy(
      sources = m.sources ++ own ++ anywhere,
      tasks = m.tasks.filterNot(t => supervised(t).exists(ids.contains)) ++ tasks
    )

end MachineQueue

object MachineQueue:
  /** The kind of the tasks of the queue, beside those that the monitor records */
  val Kind: String = "queue"

  /** The target of tasks that no machine has yet */
  val AnyMachine: String = "any"

  // `runner.py` starts a process with this and the job's id for each task
  private val Supervisor = """supervise\S*\s+([0-9a-z]{26})$""".r.unanchored

  /** The job whose lock the monitor saw */
  def supervised(t: MachineTask): Option[String] =
    t.command match
      case Supervisor(id) if t.kind == "lock" =>
        Some(id)
      case _ =>
        None

  private def sourceOf(name: String, now: Long, cpus: Option[Int], memory: Option[Long]) =
    MonitorSource(
      name,
      "machine",
      reachable = true,
      checkedAt = Some(now),
      lastSeenAt = Some(now),
      cpus = cpus,
      memoryBytes = memory
    )

  def taskOf(j: JobInfo): MachineTask =
    val spec = j.spec.task
    MachineTask(
      j.jobId,
      j.target,
      Kind,
      j.state match
        case JobState.QUEUED =>
          "waiting"
        case JobState.RUNNING =>
          "running"
        case _ =>
          "ended"
      ,
      if spec.exists(_.exclusive) then
        "exclusive"
      else
        "shared"
      ,
      waitsFor = j.waitingReason,
      command = spec.map(_.command).getOrElse(""),
      folder = spec.flatMap(_.folder),
      result = Option.when(j.state.isFinished)(resultOf(j)),
      queuedAt = Some(j.createdAt.toEpochMilli),
      startedAt = j.startedAt.map(_.toEpochMilli),
      endedAt = j.finishedAt.map(_.toEpochMilli)
    )

  private def resultOf(j: JobInfo): String =
    val state = j.state.toString.toLowerCase
    j.exitCode.filter(_ != 0).map(c => s"${state} with exit code ${c}").getOrElse(state)

end MachineQueue
