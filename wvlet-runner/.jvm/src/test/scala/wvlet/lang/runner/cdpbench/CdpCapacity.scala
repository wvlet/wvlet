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
package wvlet.lang.runner.cdpbench

import java.nio.file.Files
import java.nio.file.Path

/**
  * Capacity of a strategy from its measured epoch costs on the replay clock: the largest speed-up
  * of the stream it sustains, and the change-set fraction where an incremental strategy stops
  * beating the reference
  */
object CdpCapacity:
  /**
    * Queue delays of epochs that take `durations` seconds each and become ready every `period`
    * seconds: epoch b is ready at b × period, starts when it is ready and the previous one has
    * committed, and commits after its duration
    */
  def queueDelays(durations: IndexedSeq[Double], period: Double): IndexedSeq[Double] =
    var commit = Double.MinValue
    durations
      .zipWithIndex
      .map { (d, i) =>
        val ready = (i + 1) * period
        val start = math.max(ready, commit)
        commit = start + d
        start - ready
      }

  /**
    * The stream replayed `k` times faster is sustained when the epochs' p95 duration is at most the
    * shortened interval and the backlog doesn't grow: the last epoch waits less than one interval
    */
  def sustains(durations: IndexedSeq[Double], intervalSec: Double, k: Double): Boolean =
    val period = intervalSec / k
    durations.nonEmpty && CdpPercentile.of(durations.sorted, 0.95).exists(_ <= period) &&
    queueDelays(durations, period).last <= period

  /**
    * The largest speed-up `k*` of the stream that `durations` (seconds per epoch at `intervalSec`)
    * sustain, assuming an epoch's cost depends on its batch, not on when it runs. None without
    * epochs; capped at `maxK` when the epochs cost nothing measurable
    */
  def speedup(
      durations: IndexedSeq[Double],
      intervalSec: Double,
      maxK: Double = 1e6
  ): Option[Double] =
    if durations.isEmpty then
      None
    else
      val p95 = CdpPercentile.of(durations.sorted, 0.95).get
      val hi  =
        if p95 <= 0 then
          maxK
        else
          math.min(maxK, intervalSec / p95)
      if sustains(durations, intervalSec, hi) then
        Some(hi)
      else
        var (lo, up) = (0.0, hi)
        (1 to 50).foreach { _ =>
          val mid = (lo + up) / 2
          if sustains(durations, intervalSec, mid) then
            lo = mid
          else
            up = mid
        }
        Some(lo)

  /**
    * The change-set fraction where the cost ratio to the reference first reaches 1, from (fraction,
    * ratio) points: interpolated on log fraction between the last point below 1 and the first at or
    * above it; `> f` when the strategy wins at every fraction run (f the largest), `<= f` when it
    * wins at none (f the smallest)
    */
  def crossover(points: Seq[(Double, Double)]): Option[String] =
    val ps = points.filter(_._1 > 0).sortBy(_._1)
    if ps.isEmpty then
      None
    else
      ps.indexWhere(_._2 >= 1.0) match
        case -1 =>
          Some(s"> ${percent(ps.last._1)}")
        case 0 =>
          Some(s"<= ${percent(ps.head._1)}")
        case i =>
          val ((f0, r0), (f1, r1)) = (ps(i - 1), ps(i))
          val t                    = (1.0 - r0) / (r1 - r0)
          Some(percent(math.exp(math.log(f0) + t * (math.log(f1) - math.log(f0)))))

  /** A fraction as a percent, with more decimals for smaller fractions */
  def percent(f: Double): String =
    if f >= 0.1 then
      f"${f * 100}%.0f%%"
    else if f >= 0.001 then
      f"${f * 100}%.2f%%"
    else
      f"${f * 100}%.4f%%"

  /** Geometric mean of positive ratios; None when there are none */
  def geometricMean(xs: Seq[Double]): Option[Double] =
    val ps = xs.filter(_ > 0)
    if ps.isEmpty then
      None
    else
      Some(math.exp(ps.map(math.log).sum / ps.size))

end CdpCapacity

/**
  * One row of `sweep.tsv`: the cost of one application (or step total) of one strategy in one cell
  * of a sweep, with the cell's dataset, its change-set fraction (the median over steady epochs of
  * the epoch's accepted events over the events in state), and the strategy's sustainable speed-up
  * `kStar` for this application, with the epoch rate and arrival rate it gives
  */
case class CdpSweepRow(
    fixtureId: String,
    scaleFactor: Double,
    eventsPerDay: Long,
    intervalSec: Long,
    horizonSec: Long,
    epochs: Int,
    strategy: String,
    application: String,
    initMs: Double,
    firstMs: Double,
    steadyMs: Option[Double],
    perHourMs: Double,
    changeFraction: Double,
    kStar: Option[Double],
    arrivalsPerSec: Double
):
  /** Epochs per hour at the sustainable speed-up */
  def maxEpochsPerHour: Option[Double] = kStar.map(_ * 3600.0 / intervalSec)

  /** Arrivals per second at the sustainable speed-up */
  def maxArrivalsPerSec: Option[Double] = kStar.map(_ * arrivalsPerSec)

  def toTsv: String = Seq(
    fixtureId,
    scaleFactor.toString,
    eventsPerDay.toString,
    intervalSec.toString,
    horizonSec.toString,
    epochs.toString,
    strategy,
    application,
    f"${initMs}%.1f",
    f"${firstMs}%.1f",
    steadyMs.map(v => f"${v}%.1f").getOrElse(""),
    f"${perHourMs}%.1f",
    f"${changeFraction}%.6g",
    kStar.map(v => f"${v}%.4g").getOrElse(""),
    f"${arrivalsPerSec}%.6g",
    maxEpochsPerHour.map(v => f"${v}%.4g").getOrElse(""),
    maxArrivalsPerSec.map(v => f"${v}%.4g").getOrElse("")
  ).mkString("\t")

end CdpSweepRow

object CdpSweepRow:
  val header: String = Seq(
    "fixture_id",
    "scale_factor",
    "events_per_day",
    "interval_sec",
    "horizon_sec",
    "epochs",
    "strategy",
    "application",
    "init_ms",
    "first_ms",
    "steady_ms",
    "per_hour_ms",
    "change_fraction",
    "k_star",
    "arrivals_per_sec",
    "max_epochs_per_hour",
    "max_arrivals_per_sec"
  ).mkString("\t")

  private def opt(s: String): Option[Double] =
    if s.isEmpty then
      None
    else
      Some(s.toDouble)

  /** Rows of a `sweep.tsv` written by [[CdpBenchSweep.writeSummary]] */
  def read(path: Path): Seq[CdpSweepRow] =
    val lines = Files.readString(path).linesIterator.filter(_.nonEmpty).toSeq
    require(
      lines.headOption.contains(header),
      s"${path} isn't a sweep.tsv of this version (header ${lines.headOption.getOrElse("")})"
    )
    lines
      .tail
      .map(_.split("\t", -1).toIndexedSeq)
      .map { f =>
        CdpSweepRow(
          f(0),
          f(1).toDouble,
          f(2).toLong,
          f(3).toLong,
          f(4).toLong,
          f(5).toInt,
          f(6),
          f(7),
          f(8).toDouble,
          f(9).toDouble,
          opt(f(10)),
          f(11).toDouble,
          f(12).toDouble,
          opt(f(13)),
          f(14).toDouble
        )
      }

end CdpSweepRow
