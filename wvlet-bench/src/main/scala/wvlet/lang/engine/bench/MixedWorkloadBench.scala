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
package wvlet.lang.engine
package bench

import wvlet.lang.compiler.*
import wvlet.lang.engine.exec.TaskGroup
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation
import wvlet.uni.log.LogSupport

import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

/**
  * Short-query latency next to a long query, with and without `fair_task_scheduling` (`engine-bench
  * mixed`). A stream of short TPC-H queries runs one after another, first alone, then while another
  * thread runs the long query in a loop; rounds alternate between the toggles on and off in one
  * JVM. Logs the short query's median and 90th-percentile latency in each case, how many long runs
  * finished, and the GC pauses while the queries ran together: their count, total, and the longest
  * one
  */
object MixedWorkloadBench extends LogSupport:
  import EngineBench.*

  /** The long query by default: about 1 s at SF10, since no TPC-H query leaves the first levels */
  val defaultLong: String =
    "select l_partkey, l_suppkey, count(*) as n, sum(l_extendedprice) as s from lineitem " +
      "group by l_partkey, l_suppkey order by n desc, s desc limit 10"

  /**
    * Run the probe over the TPC-H files of `dataDir`. `longName` and `shortName` are a spec/tpch
    * query name (`q6`) or SQL text; `toggles` are the optimizations the "off" rounds disable
    */
  def run(
      sf: Double,
      dataDir: String,
      longName: String,
      shortName: String,
      runs: Int,
      rounds: Int,
      toggleNames: Seq[String]
  ): Unit =
    val on = WvletEngine(baseDir = "spec/tpch")
    tables.foreach(t => on.catalog.registerParquet(t, s"${dataDir}/${t}.parquet"))
    val toggles = toggleNames.map(n =>
      Optimization.fromName(n).getOrElse(throw IllegalArgumentException(s"No toggle ${n}"))
    )
    info(s"off rounds disable ${toggles.map(_.name).mkString(", ")}")
    val off    = on.withOptimizer(on.optimizer.withDisabled(toggles*))
    val pauses = GcPauses()

    val compiler = Compiler(
      CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
    )
    def compiled(name: String): (Relation, Context) =
      val unit =
        if name.contains(" ") then
          CompilationUnit.fromSqlString(name)
        else
          compiler
            .localCompilationUnits
            .find(_.sourceFile.fileName == s"${name}.wv")
            .map(benchUnit(_, "spec/tpch", sf))
            .getOrElse(throw IllegalArgumentException(s"No spec/tpch/${name}.wv"))
      val result = compiler.compileSingleUnit(unit)
      if result.hasFailures then
        throw BenchFailed(s"${name}: ${result.failureReport}")
      (
        queryOf(unit).getOrElse(throw IllegalArgumentException(s"No query in ${name}")),
        result.context
      )
    val (longQ, longCtx)   = compiled(longName)
    val (shortQ, shortCtx) = compiled(shortName)

    def runMs(e: WvletEngine, q: Relation, ctx: Context): Double = plannedRun(e, q)(using ctx).ms

    def shortStream(e: WvletEngine): Seq[Double] = (1 to runs).map(_ => runMs(e, shortQ, shortCtx))

    // Short-query latencies, and the long query's runs that finished, with the long one in a loop
    def mixed(e: WvletEngine): (Seq[Double], Seq[Double]) =
      val stop    = AtomicBoolean(false)
      val longMs  = Seq.newBuilder[Double]
      val failure = AtomicReference[Throwable]()
      val looper  = Thread(() =>
        try
          while !stop.get() do
            longMs += runMs(e, longQ, longCtx)
        catch
          case t: Throwable =>
            failure.set(t)
      )
      looper.start()
      // Let the long query queue its morsels first
      Thread.sleep(200)
      val shorts =
        try shortStream(e)
        finally stop.set(true)
      looper.join()
      Option(failure.get()).foreach(t => throw BenchFailed(s"${longName} failed: ${t}"))
      (shorts, longMs.result())

    def p90(xs: Seq[Double]): Double = xs.sorted.apply(((xs.size - 1) * 0.9).toInt)
    def fmt(xs: Seq[Double]): String = f"median ${median(xs)}%.1f ms, p90 ${p90(xs)}%.1f ms"

    // Warm-up of both queries and both engines
    Seq(on, off).foreach { e =>
      runMs(e, longQ, longCtx)
      shortStream(e)
    }
    // How much of each query's CPU time runs as pool tasks, which the scheduling can order
    def poolShare(label: String, q: Relation, ctx: Context): Unit =
      val g    = TaskGroup.newGroup()
      val cpu0 = processCpuNanos()
      val ms   = TaskGroup.withGroup(g)(runMs(on, q, ctx))
      val cpu  = (processCpuNanos() - cpu0) / 1e6
      val pool = g.runNanos / 1e6
      info(
        f"${label}: ${ms}%.1f ms, process CPU ${cpu}%.1f ms, pool tasks ${pool}%.1f ms in ${g
            .finishedTasks} tasks (mean ${pool / math.max(1L, g.finishedTasks)}%.2f ms)"
      )
    val longAlone = (1 to 3).map(_ => runMs(on, longQ, longCtx))
    val longLabel =
      if longName.contains(" ") then
        "long"
      else
        longName
    info(f"${longLabel} alone: median ${median(longAlone)}%.1f ms")
    poolShare(longLabel, longQ, longCtx)
    poolShare(shortName, shortQ, shortCtx)
    try (1 to rounds).foreach { r =>
        val order =
          if r % 2 == 1 then
            Seq("on" -> on, "off" -> off)
          else
            Seq("off" -> off, "on" -> on)
        order.foreach { (label, e) =>
          val alone = shortStream(e)
          val gc0   = gcMillis()
          pauses.reset()
          val (shorts, long) = mixed(e)
          val gc             = gcMillis() - gc0
          val gcPauses       = pauses.summary()
          info(
            f"round ${r} ${label}: ${shortName} alone ${fmt(alone)}; next to ${longLabel} ${fmt(
                shorts
              )} (${median(shorts) / median(alone)}%.2fx); ${long
                .size} ${longLabel} runs, median ${median(long)}%.1f ms; GC ${gc} ms, ${gcPauses}"
          )
        }
      }
    finally pauses.close()

  end run

end MixedWorkloadBench

/** Collects the stop-the-world GC pauses the JVM reports, from GC notifications */
private class GcPauses:
  import com.sun.management.GarbageCollectionNotificationInfo
  import java.lang.management.ManagementFactory
  import javax.management.NotificationEmitter
  import javax.management.openmbean.CompositeData
  import scala.jdk.CollectionConverters.*

  private val durations = java.util.concurrent.ConcurrentLinkedQueue[Long]()

  private val listener: javax.management.NotificationListener =
    (n, _) =>
      if n.getType == GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION then
        val info = GarbageCollectionNotificationInfo.from(n.getUserData.asInstanceOf[CompositeData])
        durations.add(info.getGcInfo.getDuration)

  // G1's "G1 Concurrent GC" bean reports its Remark and Cleanup pauses (JDK 20+), so it stays;
  // ZGC's and Shenandoah's "Cycles" beans time whole concurrent cycles, not pauses
  private val beans =
    ManagementFactory
      .getGarbageCollectorMXBeans
      .asScala
      .filterNot(_.getName.endsWith("Cycles"))
      .collect { case b: NotificationEmitter =>
        b
      }
      .toSeq

  beans.foreach(_.addNotificationListener(listener, null, null))

  def reset(): Unit = durations.clear()

  /** Stop collecting */
  def close(): Unit = beans.foreach(_.removeNotificationListener(listener))

  /** The pauses since the last reset: count, total, and longest, in ms */
  def summary(): String =
    val xs = durations.asScala.toSeq
    val mx =
      if xs.isEmpty then
        0L
      else
        xs.max
    s"${xs.size} GC pauses, ${xs.sum} ms in total, longest ${mx} ms"

end GcPauses
