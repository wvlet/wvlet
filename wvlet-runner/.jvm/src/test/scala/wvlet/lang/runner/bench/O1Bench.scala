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
import wvlet.lang.connector.KeyedTableStore
import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.bench.O1Workload
import wvlet.lang.oltp.bench.OltpBench.LongBuffer
import wvlet.lang.runner.connector.ConnectorProvider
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
  * OLTP connector's keyed-table API, in one JVM. Run on a bench machine, for example:
  *
  * {{{
  * ./sbt "runnerJVM/Test/runMain wvlet.lang.runner.bench.O1Bench --target=wvlet --workload=tpcc --clients=16 --dir=target/o1"
  * }}}
  *
  * The target `server` sends the same Wvlet statements over the network to the `wvlet server start`
  * at `url`, whose profile has an `oltp` connector `o1` on a store that the target `load` filled.
  * It is the one to compare with PostgreSQL over JDBC (`PgBench`);
  * `wvlet-oltp/scripts/pg-host-bench.sh` runs both.
  *
  * Options (`--name=value`): target (wvlet, api, server, load), url (server), workload (ycsb-a,
  * ycsb-b, tpcc), clients, seconds, warmup (seconds), transactions (of each kind per client, run
  * instead of the warm-up and measured seconds), records (YCSB), warehouses, customers (per
  * district), items (TPC-C), iso (si or ssi), dir (the OLTP store folder; in memory without it),
  * plan-cache (wvlet: true or false), and fixed-width (wvlet: pad numbers so each kind of statement
  * has one shape).
  */
object O1Bench extends LogSupport:
  case class Options(
      target: String = "wvlet",
      url: Option[String] = None,
      workload: String = "ycsb-a",
      clients: Int = 16,
      seconds: Int = 30,
      warmup: Int = 5,
      transactions: Option[Int] = None,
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
        case Array("url", v) =>
          o.copy(url = Some(v))
        case Array("workload", v) =>
          o.copy(workload = v)
        case Array("clients", v) =>
          o.copy(clients = v.toInt)
        case Array("seconds", v) =>
          o.copy(seconds = v.toInt)
        case Array("warmup", v) =>
          o.copy(warmup = v.toInt)
        case Array("transactions", v) =>
          o.copy(transactions = Some(v.toInt))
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

  object Latency:
    def of(kind: String, micros: LongBuffer): Latency =
      val s = micros.sorted
      Latency(kind, s.length, percentile(s, 0.50), percentile(s, 0.99))

  /**
    * @param kinds
    *   committed transactions by kind, each latency including its retries
    * @param attempts
    *   every try by kind and, for Wvlet, by whether it ran a cached plan (`kind/hit`, `kind/miss`):
    *   the latency of one statement call
    * @param retries
    *   tries that failed with a commit conflict or an expired read version
    * @param seconds
    *   the measured time: `options.seconds`, or how long a fixed number of transactions took
    */
  case class Result(
      options: Options,
      commits: Long,
      kinds: Seq[Latency],
      attempts: Seq[Latency],
      retries: Long,
      seconds: Double,
      consistent: Option[Boolean]
  ):
    def commitsPerSecond: Double = commits / seconds

    /** The share of tries that failed and were retried */
    def abortRate: Double = retries.toDouble / (commits + retries).max(1)

    def report: String =
      val o           = options
      val secondsText =
        if o.transactions.isEmpty then
          o.seconds.toString
        else
          f"${seconds}%.1f"
      (
        Seq(
          s"target=${o.target} workload=${o.workload} iso=${o.isolation} clients=${o
              .clients} seconds=${secondsText} plan-cache=${o.planCache} fixed-width=${o
              .fixedWidth}",
          f"commits=${commits} commits/s=${commitsPerSecond}%.0f retries=${retries} abort-rate=${abortRate *
              100}%.2f%%${consistent.map(c => s" consistent=${c}").getOrElse("")}"
        ) ++ kinds.map(k => s"  ${k}") ++ attempts.map(a => s"  try ${a}")
      ).mkString("\n")

  end Result

  def main(args: Array[String]): Unit =
    val o = parse(args.toSeq)
    if o.target == "load" then
      load(o)
    else
      println(run(o).report)

  /** Fills the store at `dir`, for a server to open with the schema file `<dir>.sql` */
  private def load(o: Options): Unit =
    val dir = o.dir.getOrElse(throw IllegalArgumentException("--target=load needs --dir"))
    FileSystem.writeString(IOPath.parse(s"${dir}.sql"), O1Workload.ddl)
    val provider = ConnectorProvider(WorkEnv(path = ".", logLevel = LogLevel.WARN))
    try loadOltp(provider.getConnector(oltpConfig(o)).keyedTables.get, o.newWorkload)
    finally provider.close()

  /** The OLTP connector the Wvlet and API clients share, on `dir` or in memory */
  private def oltpConfig(o: Options): ConnectorConfig = ConnectorConfig(
    name = "o1",
    `type` = "oltp",
    properties =
      Map("ddl" -> O1Workload.ddl, "isolation" -> o.isolation.toString.toLowerCase) ++
        o.dir.map("path" -> _)
  )

  private def loadOltp(store: KeyedTableStore, workload: O1Workload): Unit = workload
    .initialRows()
    .foreach { (table, rows) =>
      val t = store.begin()
      rows.foreach(r => t.put(table, r))
      t.commit()
    }

  /** TPC-C consistency condition 1: each warehouse's YTD is the sum of its districts' YTDs */
  private[bench] def oltpConsistent(store: KeyedTableStore, warehouses: Int): Boolean =
    val t = store.begin()
    try (1L to warehouses).forall { w =>
        val wYtd = t.get("warehouse", Seq(w)).get(1).asInstanceOf[Long]
        wYtd ==
          (1L to O1Workload.districts)
            .map(d => t.get("district", Seq(w, d)).get(3).asInstanceOf[Long])
            .sum
      }
    finally t.rollback()

  /** The same condition as [[oltpConsistent]], read through the server */
  private def serverConsistent(client: ServerO1Client): Boolean =
    val wYtd = client.run("from o1.warehouse select w_id, w_ytd order by w_id")
    val dYtd = client.run(
      "from o1.district group by d_w_id agg d_ytd.sum as ytd select d_w_id, ytd order by d_w_id"
    )
    wYtd.nonEmpty && wYtd.map(_.map(_.toString)) == dYtd.map(_.map(_.toString))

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
        val config   = oltpConfig(o)
        val provider = ConnectorProvider(workEnv)
        try
          val store = provider.getConnector(config).keyedTables.get
          loadOltp(store, workload)
          info(f"Loaded ${workload.name} in ${(System.nanoTime() - loadStart) / 1e9}%.1f s")
          val statements                = O1Statements(config.name, workload.widths, o.fixedWidth)
          val newClient: () => O1Client =
            if o.target == "wvlet" then
              () => WvletO1Client(workEnv, config, provider, statements, o.planCache)
            else
              () => ApiO1Client(store)
          val r = run(o, workload, newClient)
          r.copy(consistent = Option.when(workload.isTpcc)(oltpConsistent(store, o.warehouses)))
        finally
          provider.close()
      case "server" =>
        val url = o.url.getOrElse(throw IllegalArgumentException("--target=server needs --url"))
        val statements = O1Statements("o1", workload.widths, o.fixedWidth)
        val r          = run(o, workload, () => ServerO1Client(url, statements))
        val checker    = ServerO1Client(url, statements)
        try r.copy(consistent = Option.when(workload.isTpcc)(serverConsistent(checker)))
        finally checker.close()
      case other =>
        throw IllegalArgumentException(s"Unknown target: ${other}")
    end match

  end run

  /**
    * Runs `o.clients` threads, each with its own client, for the warm-up and measured seconds, or
    * until each has committed `o.transactions` of each kind. Calls `onStart` with the start and the
    * end of the measured time (of `System.nanoTime`) once every client is ready
    */
  def run(
      o: Options,
      workload: O1Workload,
      newClient: () => O1Client,
      onStart: (Long, Long) => Unit = (_, _) => ()
  ): Result =
    val kinds    = Array.fill(o.clients)(mutable.HashMap.empty[String, LongBuffer])
    val attempts = Array.fill(o.clients)(mutable.HashMap.empty[String, LongBuffer])
    val retries  = Array.fill(o.clients)(0L)
    val ready    = CountDownLatch(o.clients)
    val go       = CountDownLatch(1)
    val done     = CountDownLatch(o.clients)
    val error    = AtomicReference[Throwable]()
    val timed    = o.transactions.isEmpty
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
            val rnd  = ThreadLocalRandom.current()
            val txns =
              o.transactions match
                case Some(n) =>
                  workload.ofEachKind(c, rnd, n)
                case None =>
                  Iterator.continually(workload.next(c, rnd))
            var now = System.nanoTime()
            while (!timed || now < endAt) && txns.hasNext && error.get() == null do
              val txn       = txns.next()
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
    measureAt =
      if timed then
        start + TimeUnit.SECONDS.toNanos(o.warmup)
      else
        start
    endAt = measureAt + TimeUnit.SECONDS.toNanos(o.seconds)
    onStart(measureAt, endAt)
    go.countDown()
    done.await()
    // Without clients, the measured time is for what the caller runs meanwhile
    if o.clients == 0 && timed then
      TimeUnit.NANOSECONDS.sleep(endAt - System.nanoTime())
    val elapsed = (System.nanoTime() - start) / 1e9
    Option(error.get()).foreach(e => throw e)

    def latencies(per: Array[mutable.HashMap[String, LongBuffer]]): Seq[Latency] = per
      .flatMap(_.toSeq)
      .groupMapReduce(_._1)(_._2)(_ ++ _)
      .toSeq
      .sortBy(_._1)
      .map { (kind, buf) =>
        Latency.of(kind, buf)
      }
    val ks = latencies(kinds)
    Result(
      o,
      ks.map(_.count).sum,
      ks,
      latencies(attempts),
      retries.sum,
      if timed then
        o.seconds.toDouble
      else
        elapsed
      ,
      None
    )

  end run

  private def percentile(sorted: Array[Long], p: Double): Long =
    if sorted.isEmpty then
      0
    else
      sorted(((sorted.length - 1) * p).round.toInt)

end O1Bench
