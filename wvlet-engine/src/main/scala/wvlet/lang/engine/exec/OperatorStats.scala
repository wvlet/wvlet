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
package wvlet.lang.engine.exec

import wvlet.lang.engine.vector.*

import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*

/**
  * What one operator of a profiled plan did, summed over the copies of it that run on parts of the
  * input ([[Operator.copies]]). Operators have one only while a [[QueryProfile]] is on the query's
  * [[QueryToken]].
  *
  * Times are self times: a batch pulled from an input counts for the input, and waiting for tasks
  * counts for nothing. A pool task counts for the operator that submitted it, except for what the
  * operators it pulls from do. So the self times of a plan's operators add up to the threads' busy
  * time
  */
final class OperatorStats private[exec] (profile: QueryProfile):
  import OperatorStats.*

  /** The rows the planner expected; negative when unknown */
  @volatile
  var estimatedRows: Double = -1

  private val rowCount        = AtomicLong()
  private val batchCount      = AtomicLong()
  private val busyNanoCount   = AtomicLong()
  private val rowGroupCount   = AtomicLong()
  private val rowGroupsPicked = AtomicLong()
  private val byteCount       = AtomicLong()

  def rows: Long          = rowCount.get()
  def batches: Long       = batchCount.get()
  def busyNanos: Long     = busyNanoCount.get()
  def rowGroups: Long     = rowGroupCount.get()
  def rowGroupsRead: Long = rowGroupsPicked.get()

  /** The compressed column data of the row groups read */
  def bytesRead: Long = byteCount.get()

  /** Pull a batch, counting its rows and the time */
  private[exec] def pull(next: () => Batch): Batch =
    val b = charge(next())
    if b != null then
      rowCount.addAndGet(b.size)
      batchCount.incrementAndGet()
    b

  /** Run `body`, counting its time for this operator */
  def charge[A](body: => A): A =
    val outer = running.get()
    val frame = Frame(this)
    running.set(frame)
    val start = System.nanoTime()
    try
      body
    finally
      val elapsed = System.nanoTime() - start
      busyNanoCount.addAndGet(elapsed - frame.excluded)
      if outer == null then
        running.remove()
      else
        outer.excluded += elapsed
        running.set(outer)

  /** The line under the operator in `explain` and `explain analyze`; empty when nothing is known */
  def describe: String =
    val estimate = Option.when(estimatedRows >= 0)(f"${math.round(estimatedRows)}%,d")
    if !profile.hasRun then
      estimate.fold("")(e => s"estimated rows ${e}")
    else if batches == 0 && busyNanos == 0 then
      "not run"
    else
      profile.shown.add(this)
      val parts = List.newBuilder[String]
      parts += f"rows ${rows}%,d${estimate.fold("")(e => s" (estimated ${e})")}"
      parts +=
        f"time ${busyNanos / 1e6}%,.1f ms (${busyNanos * 100.0 / profile.totalBusyNanos}%.1f%%)"
      if rowGroups > 0 then
        parts += f"row groups ${rowGroupsRead}%,d of ${rowGroups}%,d (${bytesRead / 1e6}%,.1f MB)"
      parts.result().mkString(", ")

end OperatorStats

object OperatorStats:
  /** An operator at work on a thread, and the time in it that isn't its own */
  private final class Frame(val stats: OperatorStats):
    var excluded: Long = 0

  private val running = ThreadLocal[Frame]()

  /**
    * Stats for an operator made now: null unless the current query is profiled. An operator that
    * another one makes while it runs (to join a spilled partition, say) has none either, so that
    * its time counts for the one that made it
    */
  private[engine] def forNewOperator(): OperatorStats =
    val p = QueryProfile.current
    if p == null || running.get() != null then
      null
    else
      p.newStats()

  /** `make`, whose operators count what they do in `stats` (null: as they are) */
  private[engine] def copies(
      stats: OperatorStats
  )(make: Operator => Operator): Operator => Operator =
    if stats == null then
      make
    else
      x => make(x).withStats(stats)

  /** `task` counted for the operator at work on this thread, wherever it runs */
  private[exec] def inherit[A](task: () => A): () => A =
    val frame = running.get()
    if frame == null then
      task
    else
      () => frame.stats.charge(task())

  /** Run `wait`, which waits for other threads, without counting its time */
  private[exec] def waiting[A](wait: => A): A =
    val frame = running.get()
    if frame == null then
      wait
    else
      val start = System.nanoTime()
      try wait
      finally frame.excluded += System.nanoTime() - start

  /** Whether an operator of a profiled query is at work on this thread */
  def isCounting: Boolean = running.get() != null

  /**
    * The operator at work on this thread reads `read` of a file's `total` row groups, `bytes` of
    * compressed column data
    */
  def recordRowGroups(read: Int, total: Int, bytes: Long): Unit =
    val frame = running.get()
    if frame != null then
      frame.stats.rowGroupsPicked.addAndGet(read)
      frame.stats.rowGroupCount.addAndGet(total)
      frame.stats.byteCount.addAndGet(bytes)

end OperatorStats

/**
  * Asks for the [[OperatorStats]] of a query's operators, when set on its [[QueryToken]]: the rows
  * the planner expects of each, and once it runs, what each did
  */
final class QueryProfile:
  private val estimating = AtomicLong()
  private val operators  = java.util.concurrent.ConcurrentLinkedQueue[OperatorStats]()

  private[exec] def newStats(): OperatorStats =
    val s = OperatorStats(this)
    operators.add(s)
    s

  // The stats that the plan's lines showed
  private[exec] val shown = java.util.concurrent.ConcurrentHashMap.newKeySet[OperatorStats]()

  /** The time in operators that the explained plan doesn't show: those run while planning */
  def hiddenBusyNanos: Long =
    operators.asScala.iterator.filterNot(shown.contains).map(_.busyNanos).sum

  /** Whether the query ran, so that `explain` shows what the operators did */
  @volatile
  private[engine] var hasRun: Boolean = false

  /** The threads' time in the query's operators, those run while planning included */
  def totalBusyNanos: Long = operators.asScala.iterator.map(_.busyNanos).sum.max(1L)

  /** Run `body`, which computes estimates for display only, and keep its time apart */
  private[engine] def estimate[A](body: => A): A =
    val start = System.nanoTime()
    try body
    finally estimating.addAndGet(System.nanoTime() - start)

  /** The time spent on estimates that the plan itself didn't need */
  def estimateNanos: Long = estimating.get()

end QueryProfile

object QueryProfile:
  /** The profile of the query that the current thread works for, or null */
  def current: QueryProfile =
    val t = QueryToken.current
    if t == null then
      null
    else
      t.profile
