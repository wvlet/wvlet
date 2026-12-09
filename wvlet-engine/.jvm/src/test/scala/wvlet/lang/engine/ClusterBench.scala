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

import wvlet.lang.compiler.Context
import wvlet.lang.engine.distributed.ClusterAccelerator
import wvlet.lang.engine.distributed.ClusterOptions
import wvlet.lang.engine.distributed.InputSize
import wvlet.lang.engine.distributed.LocalCluster
import wvlet.lang.engine.distributed.QueryCluster
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation
import wvlet.uni.log.LogSupport

import java.io.File
import java.nio.file.Files

/**
  * The bench's cluster mode (`WVLET_ENGINE_BENCH_CLUSTER=1,2,4,8`): each query runs on the plain
  * engine ("local") and on an in-JVM [[LocalCluster]] per listed worker count ("cN"), in a rotating
  * order run by run in the same JVM. Each worker of an N-worker cluster runs its operators on a
  * pool of its own with 1/N of the engine's threads, so every variant has the same threads.
  * `WVLET_ENGINE_BENCH_CLUSTER_SLOTS`, `_TASKS`, `_BUCKETS`, `_BROADCAST_ROWS` and
  * `_BROADCAST_BYTES` override [[ClusterOptions]]' defaults (task slots per worker, tasks per
  * stage, hash buckets, the largest estimated join input broadcast in rows, and in bytes over its
  * readers), and `WVLET_ENGINE_BENCH_CLUSTER_ONLY=1` leaves out the plain engine (to profile the
  * clusters alone; ratios are then to the first cluster).
  * `WVLET_ENGINE_BENCH_CLUSTER_AB=<optimizations>` (comma-separated) adds a "cN-off" variant per
  * worker count, whose engine and cluster run with those optimizations off: a one-JVM A/B of a
  * distributed toggle. `WVLET_ENGINE_BENCH_CLUSTER_DURABLE=1` adds a "cN-durable" variant per
  * worker count, whose exchanges are `durable` in an in-memory object store (its request counters
  * are logged with the cluster's); `=stages` runs it stage by stage.
  *
  * Logs, per query and variant, the fastest wall time, process CPU, the live heap
  * ([[LiveHeapProbe]]), and the cluster's counters per run ([[QueryCluster.counters]]), and writes
  * `target/engine-bench/<suite>-sf<sf>-cluster.tsv`. [[variants]] takes the cluster to run as a
  * factory, an in-JVM [[LocalCluster]] by default.
  */
object ClusterBench extends LogSupport:

  /** The cluster settings read from the environment, or None without a worker list */
  case class Settings(
      workers: Seq[Int],
      slots: Option[Int],
      tasks: Option[Int],
      buckets: Option[Int],
      broadcastRows: Option[Double] = None,
      broadcastBytes: Option[Long] = None,
      withLocal: Boolean = true,
      abOff: Seq[Optimization] = Nil,
      durable: Option[String] = None
  ):
    def options(n: Int): ClusterOptions =
      val threads = math.max(1, TaskRunner.default.parallelism / n)
      val base    = ClusterOptions().withWorkers(n).withWorkerThreads(threads)
      val s       = slots.fold(base)(base.withSlots)
      val t       = tasks.fold(s)(s.withTasks)
      val b       = buckets.fold(t)(t.withBuckets)
      val r       = broadcastRows.fold(b)(b.withBroadcastRows)
      broadcastBytes.fold(r)(r.withBroadcastBytes)

    /** [[options]] with durable exchanges in an in-memory object store */
    def durableOptions(n: Int): ClusterOptions = options(n)
      .withDurability(distributed.ExchangeDurability.Durable)
      .withExchangeStore(
        distributed.ExchangeStore(
          wvlet.lang.lstore.MemoryObjectStore(),
          wvlet.uni.cloud.storage.ObjectUri("bench", "exchange")
        )
      )
      .withStageByStage(durable.contains("stages"))

  end Settings

  object Settings:
    def fromEnv(): Option[Settings] = sys
      .env
      .get("WVLET_ENGINE_BENCH_CLUSTER")
      .map(_.split(",").map(_.trim).filter(_.nonEmpty).map(_.toInt).toSeq)
      .filter(_.nonEmpty)
      .map { ws =>
        def int(name: String) = sys.env.get(s"WVLET_ENGINE_BENCH_CLUSTER_${name}").map(_.toInt)
        Settings(
          ws,
          int("SLOTS"),
          int("TASKS"),
          int("BUCKETS"),
          sys.env.get("WVLET_ENGINE_BENCH_CLUSTER_BROADCAST_ROWS").map(_.toDouble),
          sys.env.get("WVLET_ENGINE_BENCH_CLUSTER_BROADCAST_BYTES").map(_.toLong),
          withLocal =
            !sys.env.get("WVLET_ENGINE_BENCH_CLUSTER_ONLY").exists(v => v == "1" || v == "true"),
          abOff = sys
            .env
            .get("WVLET_ENGINE_BENCH_CLUSTER_AB")
            .map(OptimizerOptions.parse(_).disabled.toSeq)
            .getOrElse(Nil),
          durable = sys.env.get("WVLET_ENGINE_BENCH_CLUSTER_DURABLE").filter(_ != "0")
        )
      }

  /** One way of running the queries: the plain engine, or an engine over a cluster */
  final class Variant(
      val label: String,
      val engine: WvletEngine,
      val cluster: Option[QueryCluster & AutoCloseable]
  ):
    /** Reset the cluster's peak counters, when it can */
    def resetPeaks(): Unit = cluster.foreach {
      case c: LocalCluster =>
        c.resetPeaks()
      case _ =>
        ()
    }

  /** Makes the cluster of a variant from the bench's engine and the variant's options */
  type ClusterFactory = (WvletEngine, ClusterOptions) => QueryCluster & AutoCloseable

  val localClusters: ClusterFactory = (e, o) => LocalCluster(e, o)

  def variants(
      base: WvletEngine,
      s: Settings,
      newCluster: ClusterFactory = localClusters
  ): Seq[Variant] =
    def variant(label: String, e: WvletEngine, n: Int, o: ClusterOptions) =
      val c = newCluster(e, o)
      Variant(label, e.withAccelerator(ClusterAccelerator(c)), Some(c))
    val off      = base.withOptimizer(base.optimizer.withDisabled(s.abOff*))
    val clusters = s
      .workers
      .flatMap { n =>
        variant(s"c${n}", base, n, s.options(n)) +: (
          Option.when(s.abOff.nonEmpty)(variant(s"c${n}-off", off, n, s.options(n))).toSeq ++
            Option.when(s.durable.isDefined)(
              variant(s"c${n}-durable", base, n, s.durableOptions(n))
            )
        )
      }
    if s.withLocal then
      Variant("local", base, None) +: clusters
    else
      clusters

  /** The timed runs of one query on one variant */
  case class Timing(
      name: String,
      variant: String,
      ms: Seq[Double],
      cpuMs: Seq[Double],
      liveHeapMb: Double,
      rows: Long,
      // Cluster counters per timed run
      stats: Seq[(String, Double)],
      rowCountEqual: Boolean
  ):
    def minMs: Double           = ms.min
    def minCpuMs: Double        = cpuMs.min
    def stat(k: String): Double = stats.find(_._1 == k).map(_._2).getOrElse(0.0)

  /**
    * Time `q` on every variant after a warm-up of each, rotating which variant goes first run by
    * run, and compare each variant's row count with the plain engine's
    */
  def timing(
      name: String,
      q: Relation,
      variants: Seq[Variant],
      runs: Int,
      contents: Option[BenchContents]
  )(using Context): Seq[Timing] =
    import EngineTPCHBench.*
    def once(v: Variant): (Double, Double, Double, Long) =
      val cpu0       = processCpuNanos()
      val heap       = LiveHeapProbe.start()
      var result     = Option.empty[EngineResult]
      val (ms, rows) =
        try timed {
            val r = v.engine.execute(q)
            if contents.isDefined then
              result = Some(r)
            r.numRows.toLong
          }
        finally heap.stop()
      val cpuMs = (processCpuNanos() - cpu0) / 1000000.0
      for
        c <- contents
        r <- result
      do
        c.record(name, v.label, r.schema, r.batches)
      (ms, cpuMs, heap.maxMb, rows)
    val rows = variants.map(v => once(v)._4)
    // The pruned input the mode selector sizes (distributed_mode_selection), for calibrating it
    val inputBytes =
      try
        InputSize
          .of(
            variants
              .head
              .engine
              .noAccelerator()
              .runtimePlan(wvlet.lang.compiler.codegen.GenSQL.expand(q, summon[Context]))
          )
          .bytes
          .toDouble
      catch
        case e: Exception =>
          warn(s"Failed to size the input of ${name}: ${e}")
          -1.0
    // The peak is per query: sampled over the timed runs only
    variants.foreach(_.resetPeaks())
    val before = variants.map(_.cluster.map(_.counters).getOrElse(Nil))
    val out    = variants.map(_ => Seq.newBuilder[(Double, Double, Double)])
    (0 until runs).foreach { r =>
      variants
        .indices
        .foreach { i =>
          val k               = (i + r) % variants.size
          val (ms, cpu, h, _) = once(variants(k))
          out(k) += ((ms, cpu, h))
        }
    }
    variants
      .zipWithIndex
      .map { (v, i) =>
        val t     = out(i).result()
        val after = v.cluster.map(_.counters).getOrElse(Nil)
        val stats =
          after
            .zip(before(i))
            .map { case ((k, a), (_, b)) =>
              // A peak is not a sum: keep the largest
              if k.endsWith("peak_bytes") then
                k -> a.toDouble
              else
                k -> (a - b).toDouble / runs
            } :+ ("input_bytes" -> inputBytes)
        Timing(
          name,
          v.label,
          t.map(_._1),
          t.map(_._2),
          t.map(_._3).max,
          rows(i),
          stats,
          rows(i) == rows.head
        )
      }

  end timing

  /** Logs each variant against the plain engine and writes `<label>-sf<sf>-cluster.tsv` */
  def report(
      label: String,
      sf: String,
      results: Seq[Seq[Timing]],
      failed: Seq[String],
      contentsOf: String => ContentsCheck
  ): Unit =
    val variants = results.headOption.map(_.map(_.variant)).getOrElse(Nil)
    val lines    = Seq.newBuilder[String]
    lines += s"${label} SF${sf} cluster mode: fastest run per variant, ratio to local"
    variants.foreach { v =>
      val local = results.map(_.head)
      val these = results.map(_.find(_.variant == v).get)
      val ms    = these.map(_.minMs).sum
      val cpu   = these.map(_.minCpuMs).sum
      lines +=
        f"  ${v}%-6s total ${ms}%9.0f ms (${ms /
            local.map(_.minMs).sum}%.2fx)  CPU ${cpu}%9.0f ms (${cpu /
            local.map(_.minCpuMs).sum}%.2fx)  exchange ${these.map(_.stat("page_bytes")).sum /
            1048576.0}%.0f MB in ${these.map(_.stat("pages")).sum}%.0f pages  rows differ: ${these
            .filterNot(_.rowCountEqual)
            .map(_.name)
            .mkString(",")}"
    }
    if failed.nonEmpty then
      lines += s"  failed: ${failed.mkString(", ")}"
    info(lines.result().mkString("\n"))
    val statKeys = results.flatMap(_.flatMap(_.stats.map(_._1))).distinct
    val tsv      = File("target/engine-bench", s"${label}-sf${sf}-cluster.tsv")
    val header   = (
      Seq(
        "query",
        "variant",
        "min_ms",
        "median_ms",
        "min_cpu_ms",
        "live_heap_mb",
        "rows",
        "row_count_equal",
        "contents"
      ) ++ statKeys
    ).mkString("\t")
    val body = results.flatMap(
      _.map { t =>
        (
          Seq(
            t.name,
            t.variant,
            f"${t.minMs}%.1f",
            f"${EngineTPCHBench.median(t.ms)}%.1f",
            f"${t.minCpuMs}%.1f",
            f"${t.liveHeapMb}%.1f",
            t.rows.toString,
            t.rowCountEqual.toString,
            contentsOf(t.name).status.label
          ) ++ statKeys.map(k => f"${t.stat(k)}%.0f")
        ).mkString("\t")
      }
    )
    Files.write(tsv.toPath, (header +: body).mkString("", "\n", "\n").getBytes)
    info(s"Wrote ${tsv}")

  end report

end ClusterBench
