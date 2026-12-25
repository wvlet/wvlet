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
package wvlet.lang.cdpbench

import java.lang.management.ManagementFactory
import java.lang.management.MemoryType
import scala.collection.immutable.ArraySeq
import scala.jdk.CollectionConverters.*

/** Nearest-rank percentiles of sorted values */
object CdpPercentile:
  /** The `p`-th percentile (0 < p <= 1) of ascending `sorted`; None when it is empty */
  def of(sorted: IndexedSeq[Double], p: Double): Option[Double] =
    if sorted.isEmpty then
      None
    else
      Some(sorted(math.max(0, math.ceil(p * sorted.size).toInt - 1)))

  val levels: Seq[(String, Double)] = Seq("p50" -> 0.5, "p95" -> 0.95, "p99" -> 0.99)

/**
  * Freshness of one stage (`prep` or `journey`) of one epoch on the replay clock. The epoch is
  * ready at its cutoff and starts at `startSec`, after the previous epoch's journey committed;
  * `commitSec` adds the measured durations of the stages so far. Times are seconds on the dataset's
  * clock, so lags compare with the events' `received_at` and `event_time`.
  *
  * @param pipelineLag
  *   commit − `received_at` of each event the epoch accepted, ascending
  * @param endToEndLag
  *   commit − `event_time` of the same events, ascending
  * @param reaction
  *   journey stage only: commit − the time each of the epoch's intents became due, ascending
  */
case class CdpFreshness(
    strategy: String,
    epoch: Int,
    stage: String,
    prevCutoff: Long,
    cutoff: Long,
    startSec: Double,
    commitSec: Double,
    targetLagSec: Long,
    pipelineLag: IndexedSeq[Double],
    endToEndLag: IndexedSeq[Double],
    reaction: IndexedSeq[Double]
):
  /** Time the ready epoch waited for the previous one: the backlog */
  def queueSec: Double = startSec - cutoff

  /** The staleness of the stage's output just before this commit: it held data up to prevCutoff */
  def maxLagSec: Double = commitSec - prevCutoff

  def targetHit: Boolean = maxLagSec <= targetLagSec

object CdpFreshness:
  /**
    * The freshness of a stage committing at `commitSec`, over the accepted events' (arrival, event)
    * times and the due times of the intents it emitted
    */
  def of(
      strategy: String,
      e: CdpEpoch,
      stage: String,
      startSec: Double,
      commitSec: Double,
      targetLagSec: Long,
      events: Seq[(Long, Long)],
      dueSecs: Seq[Long] = Nil
  ): CdpFreshness = CdpFreshness(
    strategy,
    e.epoch,
    stage,
    e.prevCutoff,
    e.cutoff,
    startSec,
    commitSec,
    targetLagSec,
    // Primitive arrays: a large epoch accepts millions of events
    ArraySeq.from(events.map((arrival, _) => commitSec - arrival).sorted),
    ArraySeq.from(events.map((_, event) => commitSec - event).sorted),
    ArraySeq.from(dueSecs.map(commitSec - _).sorted)
  )

/**
  * What one step did to one output table: `refreshAction` is `reinitialize` (init), `full`
  * (recomputed by the flow), `incremental` (maintained), or `no_data` (maintained in an epoch that
  * sealed nothing). Rows count physically: rows in files the step added, removed, or kept. CPU and
  * peak heap are those of the whole step, which maintains all its tables in one block
  */
case class CdpMaintenance(
    strategy: String,
    epoch: Int,
    step: String,
    application: String,
    table: String,
    refreshAction: String,
    rowsInserted: Long,
    rowsDeleted: Long,
    rowsCarried: Long,
    rowsTotal: Long,
    stateBytes: Long,
    versions: Int,
    cpuSec: Double,
    peakHeapBytes: Long
)

/** The live data files of a table at one version, as file id -> (rows, bytes) */
case class CdpTableState(version: Long, files: Map[String, (Long, Long)]):
  def rows: Long  = files.values.map(_._1).sum
  def bytes: Long = files.values.map(_._2).sum

  /** Rows inserted, deleted, and carried since `before` (no table yet: everything is inserted) */
  def changesSince(before: Option[CdpTableState]): (Long, Long, Long) =
    val prior = before.map(_.files).getOrElse(Map.empty)
    def sum(ids: Iterable[String], m: Map[String, (Long, Long)]): Long = ids.map(m(_)._1).sum
    (
      sum(files.keySet -- prior.keySet, files),
      sum(prior.keySet -- files.keySet, prior),
      sum(files.keySet intersect prior.keySet, files)
    )

/** CPU and peak heap of a block of work in this JVM */
object CdpResources:
  private lazy val os   = ManagementFactory.getOperatingSystemMXBean
  private def heapPools = ManagementFactory
    .getMemoryPoolMXBeans
    .asScala
    .filter(_.getType == MemoryType.HEAP)

  private def processCpuNanos: Long =
    os match
      case o: com.sun.management.OperatingSystemMXBean =>
        o.getProcessCpuTime
      case _ =>
        0L

  /**
    * Run `body` and return its value, the process CPU-seconds it used, and the sum of the heap
    * pools' peaks (an upper bound of the peak heap)
    */
  def measure[A](body: => A): (A, Double, Long) =
    heapPools.foreach(_.resetPeakUsage())
    val cpu0 = processCpuNanos
    val a    = body
    val cpu  = (processCpuNanos - cpu0) / 1e9
    (a, cpu, heapPools.map(_.getPeakUsage.getUsed).sum)

end CdpResources
