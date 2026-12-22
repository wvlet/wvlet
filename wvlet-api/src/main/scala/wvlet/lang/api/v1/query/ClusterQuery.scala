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
package wvlet.lang.api.v1.query

/**
  * Where a stage or a task of a cluster query is. PLANNED stages wait for the ones they read;
  * STOPPED ones hadn't finished when the query ended
  */
enum ClusterTaskStatus:
  case PLANNED,
    QUEUED,
    RUNNING,
    FINISHED,
    STOPPED

/**
  * One task of a stage.
  *
  * @param attempts
  *   How often it was given to a worker; above 1, a worker was lost or the task failed
  * @param worker
  *   The worker that runs it or ran it last
  * @param runMillis
  *   From the start of its last attempt until it finished, or until now
  * @param inputBytes
  *   Bytes read from other stages (0 for a scan, and while a stage it reads is unfinished)
  */
case class ClusterTask(
    task: Int,
    status: ClusterTaskStatus,
    attempts: Int,
    worker: Option[String] = None,
    runMillis: Long = 0,
    inputBytes: Long = 0,
    outputRows: Long = 0,
    outputBytes: Long = 0
):
  /** This task once its query ended */
  def stopped: ClusterTask =
    if status == ClusterTaskStatus.FINISHED then
      this
    else
      copy(status = ClusterTaskStatus.STOPPED)

/**
  * One stage of a cluster query: the same work done by `tasks` tasks on parts of the data. Medians
  * and maxima are over finished tasks; a maximum far above its median is skew.
  *
  * @param inputs
  *   Ids of the stages it reads
  * @param notableTasks
  *   Retried, running, and slowest tasks, at most [[ClusterStage.MaxNotableTasks]]
  */
case class ClusterStage(
    id: Int,
    label: String,
    inputs: Seq[Int],
    status: ClusterTaskStatus,
    tasks: Int,
    queuedTasks: Int,
    runningTasks: Int,
    finishedTasks: Int,
    retries: Int,
    outputRows: Long,
    outputBytes: Long,
    medianTaskMillis: Long,
    maxTaskMillis: Long,
    medianInputBytes: Long,
    maxInputBytes: Long,
    notableTasks: Seq[ClusterTask] = Nil
):
  /** This stage once its query ended */
  def stopped: ClusterStage =
    if status == ClusterTaskStatus.FINISHED then
      this
    else
      copy(
        status = ClusterTaskStatus.STOPPED,
        queuedTasks = 0,
        runningTasks = 0,
        notableTasks = notableTasks.map(_.stopped)
      )

object ClusterStage:
  val MaxNotableTasks: Int = 20

/**
  * A statement, or a part of one, that ran on the server's cluster: as it is now, or as it ended.
  *
  * @param id
  *   The cluster's own id of the query, as in the logs of its workers
  * @param attempt
  *   Above 1 when the whole query started over after losing a worker
  * @param runMillis
  *   The time of this attempt
  * @param earlierIds
  *   The ids of the attempts before this one
  */
case class ClusterQuery(
    id: String,
    attempt: Int,
    running: Boolean,
    runMillis: Long,
    stages: Seq[ClusterStage],
    earlierIds: Seq[String] = Nil
):
  /** This query as it ended: what hadn't finished is STOPPED */
  def stopped: ClusterQuery = copy(running = false, stages = stages.map(_.stopped))

  /** Keep only the first `n` notable tasks of each stage */
  def withNotableTasks(n: Int): ClusterQuery = copy(stages =
    stages.map(s => s.copy(notableTasks = s.notableTasks.take(n)))
  )
