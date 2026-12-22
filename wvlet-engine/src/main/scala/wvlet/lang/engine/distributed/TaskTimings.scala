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

/**
  * A committed task of a finished distributed query: when its committed attempt was leased and
  * committed (`System.nanoTime`), and the exchange bytes it read and wrote
  */
final case class TaskTiming(
    stage: Int,
    task: Int,
    leasedNanos: Long,
    committedNanos: Long,
    inputBytes: Long,
    outputBytes: Long
):
  def nanos: Long = committedNanos - leasedNanos

/**
  * How evenly one stage's tasks ran: the slowest and the median task time (lease to commit), the
  * largest and the median bytes read per task, and the task slots of the cluster left idle while
  * the stage's last task ran alone (from the second-to-last commit to the last; for a one-task
  * stage, the whole task)
  */
final case class StageSkew(
    stage: Int,
    label: String,
    tasks: Int,
    maxMillis: Double,
    medianMillis: Double,
    maxInputBytes: Long,
    medianInputBytes: Long,
    idleSlots: Double
):
  /** The slowest task's time over the median task's */
  def ratio: Double =
    if medianMillis > 0 then
      maxMillis / medianMillis
    else
      1.0

/** The task timings of a finished query, and its stages' labels ([[QueryTimings.label]]) */
final case class QueryTimings(
    labels: IndexedSeq[String],
    tasks: IndexedSeq[TaskTiming],
    slots: Int
):
  /** Each stage's [[StageSkew]], in stage order */
  def skew: IndexedSeq[StageSkew] = tasks
    .groupBy(_.stage)
    .toIndexedSeq
    .sortBy(_._1)
    .map { (stage, ts) =>
      val ends = ts.map(_.committedNanos).sorted
      val tail =
        if ts.size > 1 then
          (ends(ends.size - 2), ends.last)
        else
          (ts.head.leasedNanos, ts.head.committedNanos)
      val span    = tail._2 - tail._1
      val running =
        if span <= 0 then
          slots.toDouble
        else
          tasks
            .map(t =>
              math.max(0L, math.min(t.committedNanos, tail._2) - math.max(t.leasedNanos, tail._1))
            )
            .sum
            .toDouble / span
      StageSkew(
        stage,
        labels.lift(stage).getOrElse(""),
        ts.size,
        ts.map(_.nanos).max / 1e6,
        QueryTimings.median(ts.map(_.nanos)) / 1e6,
        ts.map(_.inputBytes).max,
        QueryTimings.median(ts.map(_.inputBytes)),
        math.max(0.0, slots - running)
      )
    }

  end skew

end QueryTimings

object QueryTimings:
  /** The lower median, so that of two values the larger one still stands out; 0 without values */
  def median(xs: IndexedSeq[Long]): Long =
    if xs.isEmpty then
      0L
    else
      xs.sorted.apply((xs.size - 1) / 2)

  /** A stage's label from its EXPLAIN text: its top operator, and the source its flow starts at */
  def label(explain: String): String =
    def op(line: String): String = line.trim.stripPrefix("↓ ").stripPrefix("↙ ").takeWhile(_ != '(')
    val lines                    = explain.linesIterator.filter(_.trim.nonEmpty).toIndexedSeq
    if lines.isEmpty then
      ""
    else
      s"${op(lines.last)} <- ${op(lines.head).takeWhile(_ != ' ')}"
