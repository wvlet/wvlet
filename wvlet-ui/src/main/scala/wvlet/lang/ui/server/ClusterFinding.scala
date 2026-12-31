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

import wvlet.lang.api.v1.frontend.ClusterActivity
import wvlet.lang.api.v1.frontend.ClusterWorkerStatus
import wvlet.lang.api.v1.frontend.ClusterTaskSpan
import wvlet.lang.api.v1.frontend.WorkerCluster
import wvlet.lang.api.v1.query.ClusterStage
import wvlet.lang.api.v1.query.ClusterTask
import wvlet.lang.api.v1.query.ClusterTaskStatus
import wvlet.lang.api.v1.query.QueryStatus

/** What holds a cluster query back, or held it back */
enum ClusterFinding:
  /** Its tasks are queued while other queries' tasks fill the slots */
  case WaitingForSlots(queued: Int, busyWithOthers: Int, slots: Int)

  /** Most of its time went by before its first task, while other queries filled the slots */
  case WaitedForSlots(millis: Long)

  /** The tasks of `worker` take `ratio` times as long as the same stages' tasks elsewhere */
  case SlowWorker(clusterQueryIds: Set[String], worker: String, ratio: Double)

  /** One task runs far longer than its stage's median */
  case SlowTask(clusterQueryId: String, stage: ClusterStage, task: ClusterTask)

  /** Whether `s` is what holds the query */
  def isHeldBy(s: ClusterTaskSpan): Boolean =
    this match
      case WaitingForSlots(_, _, _) | WaitedForSlots(_) =>
        false
      case SlowWorker(ids, worker, _) =>
        s.worker == worker && ids.contains(s.clusterQueryId)
      case SlowTask(id, stage, task) =>
        s.clusterQueryId == id && s.stage == stage.id && s.task == task.task &&
        task.worker.contains(s.worker) &&
        !(s.lost && s.status != ClusterTaskStatus.FINISHED)

object ClusterFinding:
  /** A task this many times its stage's median is slow, or reads far more than its peers */
  val TaskRatio: Double = 3.0

  /** A worker is slow when its tasks take this many times as long in total as the others' would */
  val WorkerRatio: Double = 1.5

  /** And its usual task is this much slower, so that one skewed task doesn't blame the machine */
  val WorkerTaskRatio: Double = 1.2

  /** Fewer tasks than this say little about a machine */
  val WorkerMinTasks: Int = 3

  /** Differences below this are not worth a person's time */
  val MinExtraMillis: Long = 1000L

  /** The slowest task of `stage`, if it is far above the median */
  def slowTask(stage: ClusterStage): Option[ClusterTask] =
    if stage.finishedTasks < 2 then
      None
    else
      stage
        .notableTasks
        .filter { t =>
          t.runMillis >= stage.medianTaskMillis * TaskRatio &&
          t.runMillis - stage.medianTaskMillis >= MinExtraMillis
        }
        // A running one holds the stage now
        .maxByOption(t => (t.status == ClusterTaskStatus.RUNNING, t.runMillis))

  /** The slow task, over all `stages`, that costs the most time */
  def slowestStage(stages: Seq[ClusterStage]): Option[(ClusterStage, ClusterTask)] = stages
    .flatMap(s => slowTask(s).map(s -> _))
    .maxByOption((s, t) =>
      (t.status == ClusterTaskStatus.RUNNING, t.runMillis - s.medianTaskMillis)
    )

  /** Whether `task` read far more than its peers, so a faster machine wouldn't help */
  def isSkewed(stage: ClusterStage, task: ClusterTask): Boolean =
    stage.medianInputBytes > 0 && task.inputBytes >= stage.medianInputBytes * TaskRatio

  private def lowerMedian(xs: Seq[Double]): Double = xs.sorted.apply((xs.size - 1) / 2)

  /** A worker whose tasks usually take much longer than the same stage's tasks on others */
  def slowWorker(a: ClusterActivity): Option[ClusterFinding] =
    val ids                              = ClusterTimeline.ownIds(a)
    def millis(s: ClusterTaskSpan): Long = s.endedMillis.getOrElse(a.toMillis) - s.startedMillis
    val spans  = a.spans.filter(s => ids.contains(s.clusterQueryId) && !s.lost)
    val stages = spans.groupBy(s => (s.clusterQueryId, s.stage))
    // Each task's time against the median of its stage's finished tasks on the other workers
    val compared =
      for
        (_, tasks)     <- stages.toSeq
        (worker, mine) <- tasks.groupBy(_.worker).toSeq
        others = tasks.filter(s => s.worker != worker && s.status == ClusterTaskStatus.FINISHED)
        if others.nonEmpty
        usual = lowerMedian(others.map(s => millis(s).toDouble)).max(1.0)
        s <- mine
        // A running task says something only once it is late
        if s.status == ClusterTaskStatus.FINISHED || millis(s) > usual
      yield (worker, millis(s).toDouble, usual)
    compared
      .groupBy(_._1)
      .toSeq
      .filter { (_, ts) =>
        ts.size >= WorkerMinTasks &&
        lowerMedian(ts.map((_, took, usual) => took / usual)) >= WorkerTaskRatio
      }
      .map((w, ts) => (w, ts.map(_._2).sum, ts.map(_._3).sum))
      .filter((_, took, usual) => took >= usual * WorkerRatio && took - usual >= MinExtraMillis)
      .maxByOption((_, took, usual) => took / usual)
      .map((w, took, usual) => SlowWorker(ids, w, took / usual))

  end slowWorker

  private def waiting(a: ClusterActivity): Option[ClusterFinding] =
    val queued = a.parts.filter(_.running).flatMap(_.stages).map(_.queuedTasks).sum
    // Slots of a draining worker are no longer there to wait for
    val active = a
      .cluster
      .map(_.workers.filter(_.status == ClusterWorkerStatus.ACTIVE))
      .getOrElse(Nil)
    val slots         = active.map(_.slots).sum
    val ids           = active.map(_.id).toSet
    val own           = ClusterTimeline.ownIds(a)
    val (mine, other) = a
      .spans
      .filter(s => s.endedMillis.isEmpty && ids.contains(s.worker))
      .partition(s => own.contains(s.clusterQueryId))
    val running = mine.size
    val others  = other.size
    Option.when(queued > 0 && others > running && others + running >= slots)(
      WaitingForSlots(queued, others, slots)
    )

  private def waited(a: ClusterActivity): Option[ClusterFinding] =
    val own           = ClusterTimeline.ownIds(a)
    val (mine, other) = a.spans.partition(s => own.contains(s.clusterQueryId))
    mine
      .map(_.startedMillis)
      .minOption
      .flatMap { first =>
        val wait = first - a.fromMillis
        // The workers of that time, some of which may be gone
        val slots = a
          .cluster
          .map(_.workers.filter(ClusterTimeline.wasThere(_, a.fromMillis, first)).map(_.slots).sum)
          .getOrElse(0)
        val busy =
          other
            .map(s =>
              s.endedMillis.getOrElse(a.toMillis).min(first) - s.startedMillis.max(a.fromMillis)
            )
            .filter(_ > 0)
            .sum
        Option.when(
          wait >= MinExtraMillis && wait * 2 >= a.toMillis - a.fromMillis && slots > 0 &&
            busy >= wait * slots * 0.8
        )(WaitedForSlots(wait))
      }

  /** What to show first: a wait for slots, then a slow machine, then a slow task */
  def of(a: ClusterActivity): Option[ClusterFinding] = waiting(a)
    .orElse(waited(a))
    .orElse(slowWorker(a))
    .orElse {
      val slow =
        for
          p      <- a.parts
          (s, t) <- slowestStage(p.stages)
          // A finished task holds a running query no more
          if !p.running || t.status == ClusterTaskStatus.RUNNING
        yield (p.id, s, t)
      slow.maxByOption(_._3.runMillis).map((id, s, t) => SlowTask(id, s, t))
    }

end ClusterFinding

/** The answer on top of the Cluster view: one sentence, and what follows from it */
case class ClusterStory(headline: String, detail: String)

object ClusterStory:
  import ClusterFinding.*

  private def times(r: Double): String =
    if r >= 10 then
      f"${r}%.0f×"
    else
      f"${r}%.1f×"

  private def plural(n: Int, one: String): String =
    if n == 1 then
      s"1 ${one}"
    else
      s"${n} ${one}s"

  /** Why a slow task is slow, as far as its input tells */
  def reason(stage: ClusterStage, task: ClusterTask): String =
    val usual = s"median ${Fmt.bytes(stage.medianInputBytes)}"
    if stage.inputs.isEmpty then
      "It reads a table, so compare the sizes of the table's files."
    else if isSkewed(stage, task) then
      s"It reads ${Fmt.bytes(task.inputBytes)} (${usual}): a few keys hold most of the rows. " +
        "More workers would not help; spreading the key would."
    else if task.inputBytes > 0 then
      s"It reads ${Fmt.bytes(task.inputBytes)} (${usual}), so its input doesn't explain the time."
    else
      "The size of its input isn't known."

  /** The workers there are and should be, of a server that starts them itself */
  def scaling(c: WorkerCluster): Option[String] = c
    .scaling
    .map { s =>
      val live = c.workers.count(w => w.live && w.status != ClusterWorkerStatus.DRAINING)
      val all  =
        s"Workers: ${s.wanted} wanted, ${live} live, ${s.starting} starting. The server keeps ${s
            .minWorkers} to ${s.maxWorkers}."
      s.failure.fold(all)(why => s"${all} No more can start: ${why}.")
    }

  def of(a: ClusterActivity): ClusterStory =
    val live    = a.cluster.map(_.workers.filter(_.live)).getOrElse(Nil)
    val running = ClusterTimeline.isRunning(a)
    if a.cluster.isEmpty then
      ClusterStory(
        "This server runs every query itself",
        "Start it with --cluster-port and connect workers to run large queries on several machines."
      )
    else if live.isEmpty && a.cluster.exists(_.scaling.isDefined) && (running || a.query.isEmpty)
    then
      val s = a.cluster.flatMap(_.scaling).get
      s.failure match
        case Some(why) =>
          ClusterStory("No worker is connected", s"Queries that need one fail: ${why}.")
        case None if s.wanted > 0 =>
          ClusterStory("A worker is starting", "Queries that need one wait for it.")
        case None =>
          ClusterStory(
            "No worker runs now",
            s"The server starts up to ${s.maxWorkers} when a query needs them."
          )
    else if live.isEmpty && (running || a.query.isEmpty) then
      ClusterStory(
        "No worker is connected",
        "Queries run on the server alone until a worker joins."
      )
    else if a.query.isEmpty then
      ClusterStory(
        s"${plural(live.size, "worker")} ready, ${plural(live.map(_.slots).sum, "slot")}",
        "No query has run on the cluster yet. Small queries run on the server alone."
      )
    else if a.query.exists(_.status == QueryStatus.FAILED) then
      val stages = a.parts.flatMap(_.stages)
      ClusterStory(
        s"This query failed after ${Fmt.duration(a.toMillis - a.fromMillis)} on the cluster",
        s"${a
            .query
            .flatMap(_.errorMessage)
            .getOrElse("The server has no error message for it")}. " +
          s"${stages.map(_.finishedTasks).sum} of ${plural(
              stages.map(_.tasks).sum,
              "task"
            )} had finished."
      )
    else
      ClusterFinding.of(a) match
        case Some(WaitingForSlots(queued, others, slots)) =>
          ClusterStory(
            s"This query waits for slots: ${plural(queued, "task")} queued",
            s"Other queries hold ${others} of ${slots} slots. More workers would help."
          )
        case Some(WaitedForSlots(millis)) =>
          ClusterStory(
            s"This query waited ${Fmt.duration(millis)} for slots",
            s"Other queries held them. It took ${Fmt.duration(
                a.toMillis - a.fromMillis
              )} in all; more workers would help."
          )
        case Some(SlowWorker(_, worker, ratio)) =>
          val verb =
            if running then
              "is"
            else
              "was"
          ClusterStory(
            s"${worker} ${verb} slow: its tasks take ${times(ratio)} as long as on other workers",
            "Its tasks do the same kind of work as the others', so check that machine's load first."
          )
        case Some(SlowTask(_, stage, task)) =>
          val where = task.worker.map(w => s" on ${w}").getOrElse("")
          val time  = Fmt.duration(task.runMillis)
          ClusterStory(
            if task.status == ClusterTaskStatus.RUNNING then
              s"One task holds this query: stage ${stage.id}, task ${task
                  .task} has run for ${time}${where}"
            else
              s"One task held this query: stage ${stage.id}, task ${task.task} took ${time}${where}"
            ,
            s"The median of stage ${stage.id} is ${Fmt.duration(stage.medianTaskMillis)}. " +
              reason(stage, task)
          )
        case None =>
          progress(a, running)
    end if

  end of

  private def progress(a: ClusterActivity, running: Boolean): ClusterStory =
    val stages = a.parts.flatMap(_.stages)
    val done   = stages.map(_.finishedTasks).sum
    val all    = stages.map(_.tasks).sum
    val again  = stages.map(_.retries).sum + a.parts.map(_.earlierIds.size).sum
    val note   =
      if again > 0 then
        " Some work ran again after a worker was lost or a task failed."
      else
        ""
    val time = Fmt.duration(a.toMillis - a.fromMillis)
    if running && a.parts.exists(_.running) then
      ClusterStory(
        s"Nothing is holding this query: ${done} of ${plural(all, "task")} done",
        s"No task or worker is far behind the others.${note}"
      )
    else if running then
      ClusterStory(
        "The cluster's part is done; the server finishes this query",
        s"${plural(all, "task")} ran in ${time}.${note}"
      )
    else
      val status = a.query.map(_.status.toString.toLowerCase).getOrElse("finished")
      ClusterStory(
        s"This query ${
            if status == "finished" then
              "ran evenly"
            else
              s"ended as ${status}"
          }: ${done} of ${plural(all, "task")} done in ${time}",
        s"No task or worker was far behind the others.${note}"
      )

  end progress

end ClusterStory
