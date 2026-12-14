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
package wvlet.lang.runner.bench

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.Connector
import wvlet.lang.connector.KeyedTableStore
import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.bench.O1Workload
import wvlet.lang.oltp.bench.OltpBench.LongBuffer
import wvlet.lang.oltp.connector.OltpConnectorFactory
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogLevel
import wvlet.uni.log.LogSupport

import java.util.concurrent.CountDownLatch
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import scala.collection.mutable

/**
  * The in-process part of O1: OLTP transactions written in Wvlet, run through the runner (the path
  * of the CLI, REPL, and server) with its plan cache, against the same transactions through the
  * OLTP connector's keyed-table API, in one JVM. The comparison with PostgreSQL runs over pgwire in
  * `PgBench`. Run on a bench machine, for example:
  *
  * {{{
  * ./sbt "runnerJVM/Test/runMain wvlet.lang.runner.bench.O1Bench --target=wvlet --workload=tpcc --clients=16 --dir=target/o1"
  * }}}
  *
  * Options (`--name=value`): target (wvlet, api), workload (ycsb-a, ycsb-b, tpcc), clients,
  * seconds, warmup (seconds), records (YCSB), warehouses, customers (per district), items (TPC-C),
  * iso (si or ssi), dir (the OLTP store folder; in memory without it), plan-cache (wvlet: true or
  * false), and fixed-width (wvlet: pad numbers so each kind of statement has one shape).
  */
object O1Bench extends LogSupport:
  case class Options(
      target: String = "wvlet",
      workload: String = "ycsb-a",
      clients: Int = 16,
      seconds: Int = 30,
      warmup: Int = 5,
      records: Int = 1000000,
      warehouses: Int = 4,
      customersPerDistrict: Int = 3000,
      items: Int = 100000,
      isolation: Isolation = Isolation.SI,
      dir: Option[String] = None,
      planCache: Boolean = true,
      fixedWidth: Boolean = true
  ):
    def newWorkload: O1Workload = O1Workload(
      workload,
      records,
      warehouses,
      customersPerDistrict,
      items
    )

  def parse(args: Seq[String]): Options =
    args.foldLeft(Options()) { (o, arg) =>
      arg.stripPrefix("--").split("=", 2) match
        case Array("target", v) =>
          o.copy(target = v)
        case Array("workload", v) =>
          o.copy(workload = v)
        case Array("clients", v) =>
          o.copy(clients = v.toInt)
        case Array("seconds", v) =>
          o.copy(seconds = v.toInt)
        case Array("warmup", v) =>
          o.copy(warmup = v.toInt)
        case Array("records", v) =>
          o.copy(records = v.toInt)
        case Array("warehouses", v) =>
          o.copy(warehouses = v.toInt)
        case Array("customers", v) =>
          o.copy(customersPerDistrict = v.toInt)
        case Array("items", v) =>
          o.copy(items = v.toInt)
        case Array("iso", v) =>
          o.copy(isolation = Isolation.valueOf(v.toUpperCase))
        case Array("dir", v) =>
          o.copy(dir = Some(v))
        case Array("plan-cache", v) =>
          o.copy(planCache = v.toBoolean)
        case Array("fixed-width", v) =>
          o.copy(fixedWidth = v.toBoolean)
        case _ =>
          throw IllegalArgumentException(s"Unknown option: ${arg}")
    }

  /** Count and latency percentiles of one kind of measurement, in microseconds */
  case class Latency(kind: String, count: Long, p50Micros: Long, p99Micros: Long):
    override def toString: String = s"${kind}: n=${count} p50=${p50Micros}us p99=${p99Micros}us"

  /**
    * @param kinds
    *   committed transactions by kind, each latency including its retries
    * @param attempts
    *   every try by kind and, for Wvlet, by whether it ran a cached plan (`kind/hit`, `kind/miss`):
    *   the latency of one statement call
    * @param retries
    *   tries that failed with a commit conflict or an expired read version
    */
  case class Result(
      options: Options,
      commits: Long,
      kinds: Seq[Latency],
      attempts: Seq[Latency],
      retries: Long,
      consistent: Option[Boolean]
  ):
    def commitsPerSecond: Double = commits / options.seconds.toDouble

    /** The share of tries that failed and were retried */
    def abortRate: Double = retries.toDouble / (commits + retries).max(1)

    def report: String =
      val o = options
      (
        Seq(
          s"target=${o.target} workload=${o.workload} iso=${o.isolation} clients=${o
              .clients} seconds=${o.seconds} plan-cache=${o.planCache} fixed-width=${o.fixedWidth}",
          f"commits=${commits} commits/s=${commitsPerSecond}%.0f retries=${retries} abort-rate=${abortRate *
              100}%.2f%%${consistent.map(c => s" consistent=${c}").getOrElse("")}"
        ) ++ kinds.map(k => s"  ${k}") ++ attempts.map(a => s"  try ${a}")
      ).mkString("\n")

  end Result

  def main(args: Array[String]): Unit = println(run(parse(args.toSeq)).report)

  /** The OLTP connector the Wvlet and API clients share, on `dir` or in memory */
  private def openOltp(o: Options, workEnv: WorkEnv): (ConnectorConfig, Connector) =
    val config = ConnectorConfig(
      name = "o1",
      `type` = "oltp",
      properties =
        Map("ddl" -> O1Workload.ddl, "isolation" -> o.isolation.toString.toLowerCase) ++
          o.dir.map("path" -> _)
    )
    config -> OltpConnectorFactory.create(config, workEnv)

  private def loadOltp(store: KeyedTableStore, workload: O1Workload): Unit = workload
    .initialRows()
    .foreach { (table, rows) =>
      val t = store.begin()
      rows.foreach(r => t.put(table, r))
      t.commit()
    }

  /** TPC-C consistency condition 1: each warehouse's YTD is the sum of its districts' YTDs */
  private def oltpConsistent(store: KeyedTableStore, warehouses: Int): Boolean =
    val t = store.begin()
    try (1L to warehouses).forall { w =>
        val wYtd = t.get("warehouse", Seq(w)).get(1).asInstanceOf[Long]
        wYtd ==
          (1L to O1Workload.districts)
            .map(d => t.get("district", Seq(w, d)).get(3).asInstanceOf[Long])
            .sum
      }
    finally t.rollback()

  def run(o: Options): Result =
    val workload  = o.newWorkload
    val loadStart = System.nanoTime()
    o.target match
      case "wvlet" | "api" =>
        // An empty work folder, so compiling a statement reads no other source files
        val workEnv = WorkEnv(
          path = FileSystem.createTempDirectory("o1-work").toString,
          logLevel = LogLevel.WARN
        )
        val (config, connector) = openOltp(o, workEnv)
        try
          val store = connector.keyedTables.get
          loadOltp(store, workload)
          info(f"Loaded ${workload.name} in ${(System.nanoTime() - loadStart) / 1e9}%.1f s")
          val statements                = O1Statements(config.name, workload.widths, o.fixedWidth)
          val newClient: () => O1Client =
            if o.target == "wvlet" then
              () => WvletO1Client(workEnv, config, connector, statements, o.planCache)
            else
              () => ApiO1Client(store)
          val r = run(o, workload, newClient)
          r.copy(consistent = Option.when(workload.isTpcc)(oltpConsistent(store, o.warehouses)))
        finally
          connector.close()
      case other =>
        throw IllegalArgumentException(s"Unknown target: ${other}")
    end match

  end run

  /** Runs `o.clients` threads, each with its own client, for the warm-up and measured seconds */
  def run(o: Options, workload: O1Workload, newClient: () => O1Client): Result =
    val kinds    = Array.fill(o.clients)(mutable.HashMap.empty[String, LongBuffer])
    val attempts = Array.fill(o.clients)(mutable.HashMap.empty[String, LongBuffer])
    val retries  = Array.fill(o.clients)(0L)
    val ready    = CountDownLatch(o.clients)
    val go       = CountDownLatch(1)
    val done     = CountDownLatch(o.clients)
    val error    = AtomicReference[Throwable]()
    @volatile
    var measureAt = 0L
    @volatile
    var endAt   = 0L
    val threads = (0 until o.clients).map { c =>
      val body: Runnable =
        () =>
          var client: O1Client = null
          try
            client = newClient()
            ready.countDown()
            go.await()
            val rnd = ThreadLocalRandom.current()
            var now = System.nanoTime()
            while now < endAt && error.get() == null do
              val txn       = workload.next(c, rnd)
              val start     = now
              var committed = false
              while !committed do
                val a = client.attempt(txn)
                val t = System.nanoTime()
                if start >= measureAt then
                  val kind =
                    txn.kind +
                      a.cachedPlan
                        .map(
                          if _ then
                            "/hit"
                          else
                            "/miss"
                        )
                        .getOrElse("")
                  attempts(c).getOrElseUpdate(kind, LongBuffer()).add((t - now) / 1000)
                  if !a.committed then
                    retries(c) += 1
                committed = a.committed
                now = t
              if start >= measureAt then
                kinds(c).getOrElseUpdate(txn.kind, LongBuffer()).add((now - start) / 1000)
          catch
            case e: Throwable =>
              error.compareAndSet(null, e)
              ready.countDown()
          finally
            if client != null then
              client.close()
            done.countDown()
          end try
      Thread(body, s"o1-bench-${c}")
    }
    threads.foreach(_.start())
    ready.await()
    val start = System.nanoTime()
    measureAt = start + TimeUnit.SECONDS.toNanos(o.warmup)
    endAt = measureAt + TimeUnit.SECONDS.toNanos(o.seconds)
    go.countDown()
    done.await()
    Option(error.get()).foreach(e => throw e)

    def latencies(per: Array[mutable.HashMap[String, LongBuffer]]): Seq[Latency] = per
      .flatMap(_.toSeq)
      .groupMapReduce(_._1)(_._2)(_ ++ _)
      .toSeq
      .sortBy(_._1)
      .map { (kind, buf) =>
        val s = buf.sorted
        Latency(kind, s.length, percentile(s, 0.50), percentile(s, 0.99))
      }
    val ks = latencies(kinds)
    Result(o, ks.map(_.count).sum, ks, latencies(attempts), retries.sum, None)

  end run

  private def percentile(sorted: Array[Long], p: Double): Long =
    if sorted.isEmpty then
      0
    else
      sorted(((sorted.length - 1) * p).round.toInt)

end O1Bench
