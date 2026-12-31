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
import wvlet.lang.api.v1.job.QueueInfo

/**
  * How much time the job history shows at once
  *
  * @param tick
  *   the time between two marks of the axis
  * @param redraw
  *   how often the line of now moves: about one pixel
  */
enum HistoryRange(val label: String, val millis: Long, val tick: Long, val redraw: Long):
  case TenMinutes extends HistoryRange("10 min", 600_000L, 120_000L, 1_000L)
  case Hour       extends HistoryRange("1 hour", 3_600_000L, 600_000L, 3_000L)
  case SixHours   extends HistoryRange("6 hours", 6 * 3_600_000L, 3_600_000L, 20_000L)
  case Day        extends HistoryRange("1 day", 24 * 3_600_000L, 3 * 3_600_000L, 60_000L)

object HistoryRange:
  /** The shortest range, from an hour up, that shows `millis` with some time around it */
  def around(millis: Long): HistoryRange = Seq(Hour, SixHours)
    .find(_.millis >= millis * 3 / 2)
    .getOrElse(Day)

  /** The next shorter range */
  def closer(r: HistoryRange): Option[HistoryRange] =
    Option.when(r.ordinal > 0)(HistoryRange.fromOrdinal(r.ordinal - 1))

/** The time from `from` to `to`, in epoch milliseconds */
case class TimeWindow(from: Long, to: Long):
  def millis: Long = to - from

  /** Where `t` is in the window, from 0 to 1 */
  def at(t: Long): Double = ((t - from).toDouble / millis).max(0.0).min(1.0)

/**
  * One job on the timeline: it waited from `sent` to `began`, and ran from there to `end`. The
  * three are places in the window, from 0 to 1
  */
case class JobBar(job: JobInfo, row: Int, sent: Double, began: Double, end: Double)

/**
  * What a queue did in one step of a busy timeline
  *
  * @param jobs
  *   the jobs that waited or ran in it
  * @param running
  *   how many ran at the moment when most jobs were in the queue
  * @param waiting
  *   how many waited at that moment
  * @param failed
  *   the jobs that failed in it
  */
case class LoadColumn(from: Long, to: Long, jobs: Int, running: Int, waiting: Int, failed: Int)

enum BandContent:
  case Bars(bars: Seq[JobBar], rows: Int)

  /** Too many jobs to draw one by one */
  case Columns(columns: Seq[LoadColumn])

/**
  * The jobs of one queue in the window
  *
  * @param queue
  *   the queue's settings, if the caller may see them and it still exists
  * @param longestWait
  *   the longest wait, in milliseconds, of the jobs that waited in the window
  */
case class QueueBand(
    path: String,
    queue: Option[QueueInfo],
    jobs: Int,
    failed: Int,
    longestWait: Long,
    content: BandContent
)

/** Arranges jobs on a time axis, a band for each queue */
object JobTimeline:

  /**
    * Until when every job has been read, after an answer with the newest `jobs` first. That is when
    * it was asked, as the caller may not see the jobs of others that came since. Without the
    * server's time, it is the newest job that the caller sees
    *
    * @param before
    *   until when jobs had been read before
    */
  def readUntil(askedAt: Option[Long], jobs: Seq[JobInfo], before: Option[Long]): Option[Long] =
    (askedAt.orElse(jobs.headOption.map(_.createdAt.toEpochMilli)) ++ before).maxOption

  val MaxRows: Int     = 10
  val MaxBars: Int     = 300
  val ColumnCount: Int = 96

  // A bar is at least about this wide on screen, and so is the gap after it
  private val MinWidth = 0.004

  def isFailed(j: JobInfo): Boolean = j.state == JobState.FAILED || j.state == JobState.LOST

  private def startOf(j: JobInfo): Long = j.createdAt.toEpochMilli

  private def endOf(j: JobInfo, now: Long): Long = j
    .finishedAt
    .map(_.toEpochMilli)
    .getOrElse(now)
    .max(startOf(j))

  private def beganAt(j: JobInfo, now: Long): Long = j
    .startedAt
    .map(_.toEpochMilli)
    .getOrElse(endOf(j, now))
    .max(startOf(j))

  def isIn(j: JobInfo, w: TimeWindow, now: Long): Boolean =
    startOf(j) < w.to && endOf(j, now) >= w.from

  /** Whether `q` stands for queues such as `path` that exist only while they hold jobs */
  private def isTemplateOf(q: QueueInfo, path: String): Boolean =
    val names = q.path.split('/')
    val own   = path.split('/')
    q.onDemand && names.size == own.size &&
    names.zip(own).forall((n, o) => n == o || n.startsWith("${"))

  /** The queues with jobs in the window, in the order of `queues`, then those no longer known */
  def bands(
      queues: Seq[QueueInfo],
      jobs: Iterable[JobInfo],
      w: TimeWindow,
      now: Long
  ): Seq[QueueBand] =
    val byQueue                    = jobs.filter(isIn(_, w, now)).toSeq.groupBy(_.queue)
    def placeOf(path: String): Int =
      val i =
        queues.indexWhere(isTemplateOf(_, path)) match
          case -1 =>
            queues.indexWhere(_.path == path)
          case t =>
            t
      if i < 0 then
        queues.size
      else
        i
    byQueue
      .keys
      .toSeq
      .sortBy(p => (placeOf(p), p))
      .map { path =>
        val js = byQueue(path).sortBy(j => (startOf(j), j.jobId))
        QueueBand(
          path,
          queues.find(_.path == path).orElse(queues.find(isTemplateOf(_, path))),
          js.size,
          js.count(isFailed),
          js.filter(beganAt(_, now) > w.from)
            .map(QueueBoard.waitedMillis(_, now))
            .maxOption
            .getOrElse(0L),
          Option
            .when(js.size <= MaxBars)(bars(js, w, now))
            .filter(_.rows <= MaxRows)
            .getOrElse(BandContent.Columns(columns(js, w, now)))
        )
      }

  end bands

  /** Each job goes to the first row that is free when it was sent */
  private def bars(js: Seq[JobInfo], w: TimeWindow, now: Long): BandContent.Bars =
    val rowEnds = scala.collection.mutable.ArrayBuffer.empty[Double]
    val out     = js.map { j =>
      val sent = w.at(startOf(j))
      val end  = w.at(endOf(j, now))
      val free = rowEnds.indexWhere(_ <= sent)
      val row  =
        if free >= 0 then
          free
        else
          rowEnds += 0.0
          rowEnds.size - 1
      rowEnds(row) = end.max(sent + MinWidth) + MinWidth
      JobBar(j, row, sent, w.at(beganAt(j, now)), end)
    }
    BandContent.Bars(out, rowEnds.size)

  private def columns(js: Seq[JobInfo], w: TimeWindow, now: Long): Seq[LoadColumn] =
    val step             = (w.millis / ColumnCount).max(1L)
    def indexOf(t: Long) = ((t - w.from) / step).max(0L).min(ColumnCount - 1L).toInt
    val jobs             = Array.fill(ColumnCount)(0)
    val failed           = Array.fill(ColumnCount)(0)
    val peakRunning      = Array.fill(ColumnCount)(0)
    val peakWaiting      = Array.fill(ColumnCount)(0)
    // (time, change of running, change of waiting)
    val changes = js.flatMap { j =>
      val (sent, began, end) = (startOf(j), beganAt(j, now), endOf(j, now))
      (indexOf(sent) to indexOf(end)).foreach(i => jobs(i) += 1)
      if isFailed(j) && end >= w.from && end < w.to then
        failed(indexOf(end)) += 1
      Seq((sent, 0, 1), (began, 1, -1), (end, -1, 0))
    }
    var running           = 0
    var waiting           = 0
    var at                = 0
    def see(i: Int): Unit =
      if running + waiting > peakRunning(i) + peakWaiting(i) then
        peakRunning(i) = running
        peakWaiting(i) = waiting
    changes
      .groupMapReduce(_._1)(c => (c._2, c._3))((a, b) => (a._1 + b._1, a._2 + b._2))
      .toSeq
      .sortBy(_._1)
      .takeWhile(_._1 < w.to)
      .foreach { case (t, (r, q)) =>
        val i = indexOf(t)
        // The jobs in the queue carry over into the columns without a change
        while at < i do
          at += 1
          see(at)
        running += r
        waiting += q
        if t >= w.from then
          see(i)
        else
          peakRunning(0) = running
          peakWaiting(0) = waiting
      }
    while at < indexOf(now.min(w.to - 1)) do
      at += 1
      see(at)
    (0 until ColumnCount).map { i =>
      LoadColumn(
        w.from + i * step,
        w.from + (i + 1) * step,
        jobs(i),
        peakRunning(i),
        peakWaiting(i),
        failed(i)
      )
    }

  end columns

  /**
    * The marks of the axis, at whole ticks of local time
    *
    * @param zoneOffset
    *   what to add to UTC to get local time
    */
  def ticks(w: TimeWindow, tick: Long, zoneOffset: Long): Seq[Long] =
    val first = Math.floorDiv(w.from + zoneOffset + tick - 1, tick) * tick - zoneOffset
    Iterator.iterate(first)(_ + tick).takeWhile(_ < w.to).toSeq

end JobTimeline
