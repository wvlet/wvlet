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
import wvlet.lang.api.v1.frontend.ClusterTaskSpan
import wvlet.lang.api.v1.frontend.ClusterWorker
import wvlet.lang.api.v1.frontend.ClusterWorkerStatus
import wvlet.lang.api.v1.query.ClusterStage
import wvlet.lang.api.v1.query.ClusterTaskStatus

import scala.collection.mutable

/** What a bar of the slot timeline stands for */
enum SlotTone:
  case Scan,
    Work,
    Again,
    Holding,
    Lost,
    Other

/** A task drawn in the slot `lane` of its worker */
case class SlotBar(span: ClusterTaskSpan, lane: Int, tone: SlotTone)

/**
  * The slots of one worker over the time shown.
  *
  * @param sinceMillis
  *   When it joined, if that is within the time shown, else the start of it
  * @param endMillis
  *   Its last heartbeat, for a worker that left or was lost
  * @param lost
  *   Whether it stopped answering, instead of leaving after its work was done
  */
case class WorkerRow(
    id: String,
    lanes: Int,
    bars: Seq[SlotBar],
    sinceMillis: Long,
    endMillis: Option[Long],
    lost: Boolean,
    note: String
)

/** Lays the tasks of a [[ClusterActivity]] out on the slots of its workers */
object ClusterTimeline:

  /** Put each span in the first slot that is free when it starts */
  def lanes(spans: Seq[ClusterTaskSpan], until: Long): Seq[(ClusterTaskSpan, Int)] =
    val freeAt = mutable.ArrayBuffer.empty[Long]
    spans
      .sortBy(s => (s.startedMillis, s.stage, s.task))
      .map { s =>
        val end  = s.endedMillis.getOrElse(until)
        val free = freeAt.indexWhere(_ <= s.startedMillis)
        if free >= 0 then
          freeAt(free) = end
          s -> free
        else
          freeAt += end
          s -> (freeAt.size - 1)
      }

  def rows(a: ClusterActivity): Seq[WorkerRow] =
    val finding  = ClusterFinding.of(a)
    val own      = ownIds(a)
    val stages   = stagesById(a)
    val byWorker = a.spans.groupBy(_.worker)
    val known    = a.cluster.map(_.workers).getOrElse(Nil)
    val running  = isRunning(a)
    // All tasks of a query that started over run again
    val restarted = a.parts.filter(_.attempt > 1).map(_.id).toSet

    def tone(s: ClusterTaskSpan): SlotTone =
      if !own.contains(s.clusterQueryId) then
        SlotTone.Other
      else if finding.exists(_.isHeldBy(s)) then
        SlotTone.Holding
      else if s.lost && s.status != ClusterTaskStatus.FINISHED then
        SlotTone.Lost
      else if s.attempt > 1 || restarted.contains(s.clusterQueryId) then
        SlotTone.Again
      else if stages.get((s.clusterQueryId, s.stage)).exists(_.inputs.isEmpty) then
        SlotTone.Scan
      else
        SlotTone.Work

    def row(id: String, worker: Option[ClusterWorker]): WorkerRow =
      val spans  = byWorker.getOrElse(id, Nil)
      val placed = lanes(spans, a.toMillis)
      val used   = placed.map(_._2 + 1).maxOption.getOrElse(0)
      val slots  = worker.map(_.slots).getOrElse(0).max(used).max(1)
      val end  = worker.filterNot(_.live).map(_.lastHeartbeatAt.toEpochMilli).filter(_ < a.toMillis)
      val lost = end.isDefined && worker.exists(_.status == ClusterWorkerStatus.LOST)
      val since = worker.map(_.registeredAt.toEpochMilli).getOrElse(a.fromMillis).max(a.fromMillis)
      val busy  = spans.count(_.endedMillis.isEmpty)
      val note  =
        if lost then
          "✕ lost"
        else if worker.isEmpty || end.isDefined then
          "left the cluster"
        else if running && worker.exists(_.status == ClusterWorkerStatus.DRAINING) then
          s"leaving, ${busy} of ${slots} busy"
        else if running && worker.exists(_.status == ClusterWorkerStatus.SUSPENDED) then
          "▲ suspended"
        else if !running then
          val ran  = spans.map(s => clip(s, a)).sum
          val time = slots * (a.toMillis - since)
          s"${Fmt.percent(ran, time)}% busy"
        else if busy > 0 then
          s"${busy} of ${slots} busy"
        else
          val last = spans.flatMap(_.endedMillis).maxOption.getOrElse(since)
          s"idle ${Fmt.duration(a.toMillis - last)}"
      WorkerRow(
        id,
        slots,
        placed.map((s, lane) => SlotBar(s, lane, tone(s))),
        // A worker that registered again keeps its earlier tasks
        spans.map(_.startedMillis).minOption.fold(since)(_.min(since)).max(a.fromMillis),
        end,
        lost,
        note
      )
    end row

    // Workers that were there in the time shown
    val present = known.filter { w =>
      byWorker.contains(w.id) || (wasThere(w, a.fromMillis, a.toMillis))
    }
    val gone = byWorker.keySet -- known.map(_.id)
    (present.map(w => row(w.id, Some(w))) ++ gone.map(row(_, None))).sortBy(_.id)

  end rows

  /** Whether a worker was registered at some time between the two */
  def wasThere(w: ClusterWorker, fromMillis: Long, toMillis: Long): Boolean =
    w.registeredAt.toEpochMilli <= toMillis &&
      (w.live || w.lastHeartbeatAt.toEpochMilli >= fromMillis)

  /** The time of `s` within the time shown */
  private def clip(s: ClusterTaskSpan, a: ClusterActivity): Long =
    (s.endedMillis.getOrElse(a.toMillis).min(a.toMillis) - s.startedMillis.max(a.fromMillis)).max(
      0L
    )

  def isRunning(a: ClusterActivity): Boolean = a.query.exists(!_.status.isFinished)

  /** Ids of the shown query on the cluster, those of its earlier attempts included */
  def ownIds(a: ClusterActivity): Set[String] = a.parts.flatMap(p => p.id +: p.earlierIds).toSet

  /** The stages of the shown query; its earlier attempts had the same ones */
  def stagesById(a: ClusterActivity): Map[(String, Int), ClusterStage] =
    val stages =
      for
        p  <- a.parts
        id <- p.id +: p.earlierIds
        s  <- p.stages
      yield (id, s.id) -> s
    stages.toMap

  /** Offsets of 3 to 7 axis ticks at round times within `millis` */
  def ticks(millis: Long): Seq[Long] =
    val steps = Seq[Long](
      1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10_000, 20_000, 30_000, 60_000, 120_000,
      300_000, 600_000, 1_200_000, 1_800_000, 3_600_000
    )
    val step = steps.find(s => millis / s <= 6).getOrElse((millis / 6 / 3_600_000 + 1) * 3_600_000)
    0L.to(millis.max(0L), step)

end ClusterTimeline
