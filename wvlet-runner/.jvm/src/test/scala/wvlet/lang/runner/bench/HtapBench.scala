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

import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.bench.O1Store
import wvlet.lang.oltp.bench.O1Workload
import wvlet.lang.oltp.bench.OltpBench.LongBuffer
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogSupport

import java.lang.management.ManagementFactory
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.LockSupport
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

/**
  * Transactions and analytic queries on the same OLTP tables at the same time: TPC-C NewOrder and
  * Payment of [[O1Workload]] from `clients` threads, and the queries of [[HtapQueries]] one after
  * another from `analysts` threads. Reports commits/s and latencies of the transactions, the times
  * of the queries, and how old the data they saw was.
  *
  * It compares `sides`, ways to run the same work. A side is `<name>:<reads>[,<key>=<value>...]`:
  *   - reads: `none` (transactions only), `tables` (the queries read `o1.<table>` of the `oltp`
  *     connector), or `lstore` (they read the L-Store database at `{dir}/lstore`)
  *   - the keys are properties of the `oltp` connector, or with the prefix `engine.` those of the
  *     `wvlet` connector. `{dir}` in a value is the side's own folder
  *   - `disable=<optimization>[+<optimization>...]` turns optimizations of the engine off
  *
  * So a new way to read is a new side, not a change here. A side with the connector's `mirror`
  * property starts each round once the mirror has every commit. The store is loaded once, and each
  * side works on its own copy. The sides take turns for `rounds` rounds in one process, every other
  * round in the reverse order, and open their store again each time:
  *
  * {{{
  * ./sbt "runnerJVM/Test/runMain wvlet.lang.runner.bench.HtapBench --dir=target/htap --warehouses=40 --rounds=3 --side=txn:none --side=direct:tables"
  * }}}
  *
  * With `--target=postgres` the same work runs on PostgreSQL over JDBC, whose sides are `none` and
  * `tables`, each on its own copy of one database. Wvlet runs in the benchmark's process, so its
  * numbers have no network or protocol in them, and PostgreSQL's do.
  *
  * Options (`--name=value`): target (wvlet or postgres), side (repeatable), rounds, clients,
  * analysts, lookups (see below), seconds and warmup (seconds, of each round), transactions (of
  * each kind per client, run instead of the seconds), query-millis (see below), beat-millis (the
  * time between heartbeats), warehouses, customers (per district), items, orders (per district,
  * before the first transaction), txn (wvlet: statements, or api: the keyed-table API), iso (si or
  * ssi), dir (for the stores), and url, user, password (postgres).
  *
  * An analyst starts a query as soon as the one before it ends, so a side with fast queries runs
  * many more of them, and their work takes CPU from the transactions. With `query-millis`, it
  * starts them that far apart. Every side then does the same analytic work, if all can keep that
  * pace.
  *
  * With `lookups` (wvlet only), that many threads each run the single-statement queries of
  * [[HtapLookups]] in turn without pauses, on every side, and `item` and `orders` get an index.
  * `clients=0` runs them on an idle store: no transactions, and no heartbeats after the first.
  */
object HtapBench extends LogSupport:
  /** What the analytic queries of a side read */
  enum Reads:
    case None,
      Tables,
      LStore

  case class Side(name: String, reads: Reads, properties: Map[String, String] = Map.empty):
    /** Whether the queries read the row store with the connector's defaults */
    def isPlainScan: Boolean = reads == Reads.Tables && properties.isEmpty

    private def in(dir: String, isEngine: Boolean): Map[String, String] = properties.collect {
      case (k, v) if k != Side.disableKey && k.startsWith(Side.enginePrefix) == isEngine =>
        k.stripPrefix(Side.enginePrefix) -> v.replace("{dir}", dir)
    }

    def connectorProperties(dir: String): Map[String, String] = in(dir, isEngine = false)

    def engineProperties(dir: String): Map[String, String] =
      val lstore =
        if reads == Reads.LStore then
          Map("lstore" -> s"${dir}/lstore")
        else
          Map.empty
      lstore ++ in(dir, isEngine = true)

    /** The optimizations of the engine that this side runs without */
    def disabled: Set[Optimization] =
      properties
        .get(Side.disableKey)
        .fold(Set.empty)(names => OptimizerOptions.parse(names.replace('+', ',')).disabled)

    override def toString: String =
      (s"${name}:${reads.toString.toLowerCase}" +: properties.toSeq.map((k, v) => s"${k}=${v}"))
        .mkString(",")

  end Side

  object Side:
    private val enginePrefix = "engine."
    private val disableKey   = "disable"

    def parse(s: String): Side =
      def invalid = IllegalArgumentException(
        s"Not a side: ${s}. Use <name>:<none|tables|lstore>[,<key>=<value>...]"
      )
      val head :: properties = s.split(",").toList: @unchecked
      head.split(":") match
        case Array(name, reads) =>
          Side(
            name,
            Reads.values.find(_.toString.equalsIgnoreCase(reads)).getOrElse(throw invalid),
            properties
              .map(
                _.split("=", 2) match
                  case Array(k, v) =>
                    k -> v
                  case _ =>
                    throw invalid
              )
              .toMap
          )
        case _ =>
          throw invalid

  end Side

  case class Options(
      target: String = "wvlet",
      sides: Seq[Side] = Nil,
      rounds: Int = 3,
      clients: Int = 16,
      analysts: Int = 1,
      lookups: Int = 0,
      seconds: Int = 60,
      warmup: Int = 10,
      transactions: Option[Int] = None,
      queryMillis: Int = 0,
      beatMillis: Int = 10,
      warehouses: Int = 40,
      customersPerDistrict: Int = 3000,
      items: Int = 100000,
      orders: Int = 3000,
      txn: String = "wvlet",
      isolation: Isolation = Isolation.SI,
      dir: Option[String] = None,
      pgUrl: Option[String] = sys.env.get("OLTP_BENCH_PG_URL"),
      pgUser: String = sys.env.getOrElse("OLTP_BENCH_PG_USER", "postgres"),
      pgPassword: String = sys.env.getOrElse("OLTP_BENCH_PG_PASSWORD", "")
  ):
    def sidesOrDefault: Seq[Side] =
      if sides.isEmpty then
        Seq(Side("txn", Reads.None), Side("direct", Reads.Tables))
      else
        sides

    def ddl: String =
      if lookups > 0 then
        HtapBench.ddl + HtapLookups.indexDdl
      else
        HtapBench.ddl

    /** The same initial rows every time, so that two targets can be compared */
    lazy val workload: O1Workload = O1Workload(
      "tpcc",
      warehouses = warehouses,
      customersPerDistrict = customersPerDistrict,
      items = items,
      initialOrders = orders,
      seed = Some(1)
    )

    def o1: O1Bench.Options = O1Bench.Options(
      workload = "tpcc",
      clients = clients,
      seconds = seconds,
      warmup = warmup,
      transactions = transactions,
      warehouses = warehouses,
      customersPerDistrict = customersPerDistrict,
      items = items,
      isolation = isolation
    )

  end Options

  def parse(args: Seq[String]): Options =
    args.foldLeft(Options()) { (o, arg) =>
      arg.stripPrefix("--").split("=", 2) match
        case Array("target", v) =>
          o.copy(target = v)
        case Array("side", v) =>
          o.copy(sides = o.sides :+ Side.parse(v))
        case Array("rounds", v) =>
          o.copy(rounds = v.toInt)
        case Array("clients", v) =>
          o.copy(clients = v.toInt)
        case Array("analysts", v) =>
          o.copy(analysts = v.toInt)
        case Array("lookups", v) =>
          o.copy(lookups = v.toInt)
        case Array("seconds", v) =>
          o.copy(seconds = v.toInt)
        case Array("warmup", v) =>
          o.copy(warmup = v.toInt)
        case Array("transactions", v) =>
          o.copy(transactions = Some(v.toInt))
        case Array("query-millis", v) =>
          o.copy(queryMillis = v.toInt)
        case Array("beat-millis", v) =>
          o.copy(beatMillis = v.toInt)
        case Array("warehouses", v) =>
          o.copy(warehouses = v.toInt)
        case Array("customers", v) =>
          o.copy(customersPerDistrict = v.toInt)
        case Array("items", v) =>
          o.copy(items = v.toInt)
        case Array("orders", v) =>
          o.copy(orders = v.toInt)
        case Array("txn", v) =>
          require(v == "wvlet" || v == "api", s"Unknown txn: ${v}")
          o.copy(txn = v)
        case Array("iso", v) =>
          o.copy(isolation = Isolation.valueOf(v.toUpperCase))
        case Array("dir", v) =>
          o.copy(dir = Some(v))
        case Array("url", v) =>
          o.copy(pgUrl = Some(v))
        case Array("user", v) =>
          o.copy(pgUser = v)
        case Array("password", v) =>
          o.copy(pgPassword = v)
        case _ =>
          throw IllegalArgumentException(s"Unknown option: ${arg}")
    }

  val ddl: String = O1Workload.ddl + HtapQueries.heartbeatDdl

  private[bench] val loadThreads = 16

  /**
    * One run of a query beside the transactions
    *
    * @param ageAtStart
    *   how old the heartbeat it saw was when the query started, in milliseconds. About the time
    *   between two heartbeats or less when it reads everything committed before; negative when it
    *   saw one from after its start
    * @param ageAtEnd
    *   the same when its rows arrived
    */
  case class Sample(query: String, millis: Double, ageAtStart: Double, ageAtEnd: Double)

  /** One side's turn in one round */
  case class Round(
      side: String,
      txns: O1Bench.Result,
      samples: Seq[Sample],
      gcMillis: Long,
      lookups: Seq[O1Bench.Latency] = Nil
  )

  /**
    * @param loadedRows
    *   the rows of each query before the first transaction, which are equal for equal scales
    */
  case class Result(
      options: Options,
      loadedRows: Map[String, Seq[IndexedSeq[Long]]],
      rounds: Seq[Round]
  ):
    def roundsOf(side: Side): Seq[Round] = rounds.filter(_.side == side.name)

    /** The median time of each query of a side, over all rounds */
    def queryMillis(side: Side): Map[String, Double] = roundsOf(side)
      .flatMap(_.samples)
      .groupMap(_.query)(_.millis)
      .map((q, ms) => q -> median(ms))

    def commitsPerSecond(side: Side): Double = median(roundsOf(side).map(_.txns.commitsPerSecond))

    def report: String =
      val o     = options
      val where =
        if o.target == "wvlet" then
          s"in-process txn=${o.txn}"
        else
          "over JDBC"
      val sides = o.sidesOrDefault
      val lines = Seq.newBuilder[String]
      lines +=
        s"target=${o.target} (${where}) warehouses=${o.warehouses} orders=${o.orders} clients=${o
            .clients} analysts=${o.analysts} lookups=${o.lookups} seconds=${o.seconds} warmup=${o
            .warmup} rounds=${o.rounds} iso=${o.isolation} beat-millis=${o
            .beatMillis} query-millis=${o.queryMillis}"
      lines += s"loaded-rows=${loadedDigest}"
      rounds.foreach { r =>
        lines +=
          f"  round ${r.side}: commits/s=${r.txns.commitsPerSecond}%.0f retries=${r
              .txns
              .retries} queries=${r.samples.size} gc=${r.gcMillis}ms consistent=${r
              .txns
              .consistent
              .getOrElse("")}"
      }
      sides.foreach { s =>
        lines += s"side ${s}"
        lines += f"  commits/s=${commitsPerSecond(s)}%.0f (median of ${roundsOf(s).size} rounds)"
        roundsOf(s)
          .flatMap(_.txns.kinds)
          .groupBy(_.kind)
          .toSeq
          .sortBy(_._1)
          .foreach { (kind, ls) =>
            lines +=
              f"  ${kind}: p50=${median(ls.map(_.p50Micros.toDouble))}%.0fus p99=${median(
                  ls.map(_.p99Micros.toDouble)
                )}%.0fus"
          }
        roundsOf(s)
          .flatMap(_.lookups)
          .groupBy(_.kind)
          .toSeq
          .sortBy(_._1)
          .foreach { (kind, ls) =>
            def micros(of: O1Bench.Latency => Long): String =
              val xs = ls.map(of)
              f"${median(xs.map(_.toDouble))}%.0fus (${xs.min} to ${xs.max})"
            lines += s"  lookup ${kind}: n=${ls.map(_.count).sum} p50=${micros(_.p50Micros)} " +
              s"p99=${micros(_.p99Micros)}"
          }
        val byQuery = roundsOf(s).flatMap(_.samples).groupBy(_.query)
        if s.reads != Reads.None then
          HtapQueries
            .all
            .foreach { q =>
              byQuery.get(q.name) match
                case Some(xs) =>
                  val ms = xs.map(_.millis)
                  lines +=
                    f"  ${q.name}: n=${xs.size} median=${median(ms)}%.0fms min=${ms
                        .min}%.0fms max=${ms.max}%.0fms age-at-start=${median(
                        xs.map(_.ageAtStart)
                      )}%.0fms (max ${xs.map(_.ageAtStart).max}%.0fms) age-at-end=${median(
                        xs.map(_.ageAtEnd)
                      )}%.0fms"
                case None =>
                  lines += s"  ${q.name}: n=0 (none finished in the measured time)"
            }
      }
      // The first side with queries is what the others are compared with
      sides.filter(_.reads != Reads.None) match
        case base +: others =>
          others.foreach { s =>
            val (b, x) = (queryMillis(base), queryMillis(s))
            val ratios = HtapQueries
              .all
              .map(_.name)
              .filter(q => b.contains(q) && x.contains(q))
              .map(q => q -> b(q) / x(q))
            if ratios.nonEmpty then
              lines +=
                f"${s.name} vs ${base.name}: queries ${geomean(
                    ratios.map(_._2)
                  )}%.2fx faster (${ratios.map((q, r) => f"${q} ${r}%.2fx").mkString(", ")})" + (
                  if o.clients == 0 then
                    ""
                  else
                    f", commits/s ${commitsPerSecond(s) / commitsPerSecond(base)}%.2fx"
                )
          }
        case _ =>
          ()
      lines.result().mkString("\n")

    end report

    /** A short text that two results share only when they loaded the same rows */
    def loadedDigest: String =
      val text = loadedRows.toSeq.sortBy(_._1).map((q, rows) => s"${q}=${rows}").mkString(";")
      java
        .security
        .MessageDigest
        .getInstance("SHA-256")
        .digest(text.getBytes("UTF-8"))
        .take(8)
        .map(b => f"${b}%02x")
        .mkString

  end Result

  private def median(xs: Seq[Double]): Double =
    if xs.isEmpty then
      Double.NaN
    else
      val s = xs.sorted
      if s.size % 2 == 1 then
        s(s.size / 2)
      else
        (s(s.size / 2 - 1) + s(s.size / 2)) / 2

  private def geomean(xs: Seq[Double]): Double = math.exp(xs.map(math.log).sum / xs.size)

  private def nowMicros(): Long =
    val t = java.time.Instant.now()
    t.getEpochSecond * 1000000L + t.getNano / 1000

  private def gcMillis(): Long =
    ManagementFactory.getGarbageCollectorMXBeans.asScala.map(_.getCollectionTime).sum

  private def withoutBeat(rows: Seq[IndexedSeq[Long]]): Seq[IndexedSeq[Long]] = rows.map(_.init)

  /** Runs `query` and checks its rows; returns them without the heartbeat, and the heartbeat */
  private def runQuery(a: HtapAnalyst, query: HtapQuery): (Seq[IndexedSeq[Long]], Long) =
    val rows  = a.run(query)
    val data  = withoutBeat(rows)
    val beats = rows.map(_.last).distinct
    if beats.size != 1 || !query.check(data) then
      throw IllegalStateException(
        s"${query.name} returned rows that no version of the tables gives: ${rows.take(20)}"
      )
    (data, beats.head)

  private def runAll(s: HtapSession): Map[String, (Seq[IndexedSeq[Long]], Long)] =
    val a = s.newAnalyst()
    try HtapQueries.all.map(q => q.name -> runQuery(a, q)).toMap
    finally a.close()

  def run(o: Options): Result =
    val sides = o.sidesOrDefault
    require(
      sides.map(_.name).distinct.size == sides.size,
      s"Two sides have one name: ${sides.mkString(" ")}"
    )
    sides.foreach(s =>
      require(
        s.name.matches("[a-z][a-z0-9_]*") && s.name != loadedName,
        s"Use lower-case letters, digits, and _ in a side's name, and not ${loadedName}: ${s.name}"
      )
    )
    // The checks of the queries expect orders of every size
    require(
      o.orders * o.warehouses >= 20,
      s"Too few orders for the queries: ${o.orders} per district of ${o.warehouses} warehouses"
    )
    // A wrong name fails here, not after the load
    sides.foreach(_.disabled)
    require(o.lookups == 0 || o.target == "wvlet", "Only the target wvlet runs lookups")
    o.target match
      case "wvlet" =>
        o.dir match
          case Some(dir) =>
            (loadedName +: sides.map(_.name))
              .map(IOPath.parse(dir) / _)
              .find(FileSystem.exists)
              .foreach(d => throw IllegalArgumentException(s"${d} exists: use an empty --dir"))
            runWvlet(o, dir)
          case None =>
            val dir = FileSystem.createTempDirectory("htap")
            try runWvlet(o, dir.toString)
            finally FileSystem.deleteRecursively(dir)
      case "postgres" =>
        runPostgres(o)
      case other =>
        throw IllegalArgumentException(s"Unknown target: ${other}")

  end run

  private val loadedName = "loaded"

  private def runWvlet(o: Options, root: String): Result =
    val sides = o.sidesOrDefault
    val load  = s"${root}/${loadedName}"
    timed(s"Loaded ${o.warehouses} warehouses") {
      O1Store.load(IOPath.parse(s"${load}/store"), o.ddl, o.workload, loadThreads)
    }
    def dirOf(s: Side) = s"${root}/${s.name}"
    sides.foreach(s => copyFolder(load, dirOf(s)))
    val plain  = Side(loadedName, Reads.Tables)
    val result = runRounds(
      o,
      () => WvletHtapSession(o, plain, load),
      s => WvletHtapSession(o, s, dirOf(s))
    )
    // Every path must end at the rows that a plain scan of the same store returns
    sides
      .filter(s => s.reads != Reads.None && !s.isPlainScan)
      .foreach { s =>
        val rows     = closing(WvletHtapSession(o, s, dirOf(s)))(settledRows)
        val expected = closing(WvletHtapSession(o, plain, dirOf(s)))(settledRows)
        if rows != expected then
          throw IllegalStateException(
            s"Side ${s.name} returned other rows than the store holds:\n  ${rows}\n  ${expected}"
          )
      }
    result

  end runWvlet

  private def runPostgres(o: Options): Result =
    val sides = o.sidesOrDefault
    sides
      .find(s => s.reads == Reads.LStore || s.properties.nonEmpty)
      .foreach(s => throw IllegalArgumentException(s"PostgreSQL has no side ${s}"))
    val names = loadedName +: sides.map(_.name)
    try
      timed(s"Loaded ${o.warehouses} warehouses") {
        PgHtapSession.create(o, loadedName)
        closing(PgHtapSession(o, loadedName))(_.load())
      }
      sides.foreach(s => PgHtapSession.create(o, s.name, template = Some(loadedName)))
      runRounds(o, () => PgHtapSession(o, loadedName), s => PgHtapSession(o, s.name))
    finally
      names.foreach(PgHtapSession.drop(o, _))

  private def closing[S <: AutoCloseable, A](s: S)(body: S => A): A =
    try body(s)
    finally s.close()

  private def timed[A](what: String)(body: => A): A =
    val start = System.nanoTime()
    val a     = body
    info(f"${what} in ${(System.nanoTime() - start) / 1e9}%.1f s")
    a

  private def copyFolder(from: String, to: String): Unit =
    val (src, dst) = (Path.of(from), Path.of(to))
    val files      = Files.walk(src)
    try files
        .iterator()
        .asScala
        .foreach { f =>
          val target = dst.resolve(src.relativize(f))
          if Files.isDirectory(f) then
            Files.createDirectories(target)
          else
            Files.copy(f, target)
        }
    finally files.close()

  /** The rows of every query once all of them see a heartbeat written now, with no other writer */
  private def settledRows(s: HtapSession): Map[String, Seq[IndexedSeq[Long]]] =
    s.awaitCopies()
    val beat = nowMicros()
    s.beat(beat)
    val deadline = System.nanoTime() + 300 * 1000000000L
    var rows     = runAll(s)
    while rows.values.exists(_._2 != beat) do
      if System.nanoTime() > deadline then
        throw IllegalStateException("The queries still miss the last commit after 5 minutes")
      Thread.sleep(200)
      rows = runAll(s)
    rows.map((q, r) => q -> r._1)

  private def runRounds(
      o: Options,
      openLoaded: () => HtapSession,
      open: Side => HtapSession
  ): Result =
    val loaded  = closing(openLoaded())(settledRows)
    val sides   = o.sidesOrDefault
    val cursors = mutable.HashMap.empty[String, Int].withDefaultValue(0)
    val rounds  = (0 until o.rounds).flatMap { i =>
      val order =
        if i % 2 == 0 then
          sides
        else
          sides.reverse
      order.map { side =>
        val r =
          closing(open(side)) { s =>
            timed(s"Waited for the copies of ${side.name}")(s.awaitCopies())
            runRound(o, s, side, cursors(side.name))
          }
        // Each analyst goes on where the one before it stopped, about
        cursors(side.name) += Math.ceilDiv(r.samples.size, o.analysts)
        info(
          f"Round ${i + 1} of ${side.name}: ${r.txns.commitsPerSecond}%.0f commits/s, " +
            s"${r.samples.size} queries"
        )
        r
      }
    }
    Result(o, loaded, rounds)

  end runRounds

  /** One turn of a side; its queries start with number `first`, so that rounds share them evenly */
  private def runRound(o: Options, s: HtapSession, side: Side, first: Int): Round =
    val error = AtomicReference[Throwable]()
    @volatile
    var stop = false
    @volatile
    var measured: Option[(Long, Long)] = None
    val samples                        = mutable.ArrayBuffer.empty[Sample]

    def background(name: String)(body: => Unit): Thread =
      val run: Runnable =
        () =>
          try
            body
          catch
            case e: Throwable =>
              error.compareAndSet(null, e)
      val t = Thread(run, name)
      t.start()
      t

    s.beat(nowMicros())
    val heart =
      background("htap-beat") {
        while !stop && o.clients > 0 do
          s.beat(nowMicros())
          Thread.sleep(o.beatMillis)
      }
    val analysts =
      if side.reads == Reads.None then
        Nil
      else
        (0 until o.analysts).map { a =>
          background(s"htap-analyst-${a}") {
            closing(s.newAnalyst()) { analyst =>
              var i = first + a
              // At least one query even when the transactions end first
              var isFirst = true
              while isFirst || !stop do
                isFirst = false
                val q         = HtapQueries.all(i % HtapQueries.all.size)
                val startWall = nowMicros()
                val start     = System.nanoTime()
                val (_, beat) = runQuery(analyst, q)
                val end       = System.nanoTime()
                val millis    = (end - start) / 1e6
                val age       = (startWall - beat) / 1e3
                // With a fixed number of transactions there is no measured time, so all count
                if o.transactions.isDefined ||
                  measured.exists((from, until) => start >= from && end <= until)
                then
                  samples.synchronized(samples += Sample(q.name, millis, age, age + millis))
                i += 1
                // In short steps, so that the round ends on time
                val next = start + o.queryMillis * 1000000L
                while !stop && System.nanoTime() < next do
                  LockSupport.parkNanos(math.min(next - System.nanoTime(), 10000000L))
            }
          }
        }
    val lookups       = HtapLookups.of(o)
    val lookupTimes   = (0 until o.lookups).map(_ => lookups.map(_ => LongBuffer()))
    val lookupThreads = (0 until o.lookups).map { i =>
      background(s"htap-lookup-${i}") {
        closing(s.newLookupClient()) { client =>
          val rnd     = ThreadLocalRandom.current()
          var isFirst = true
          while isFirst || !stop do
            isFirst = false
            lookups
              .zip(lookupTimes(i))
              .foreach { (q, buf) =>
                val statement = q.statement(rnd)
                val start     = System.nanoTime()
                val rows      = client.count(statement)
                val end       = System.nanoTime()
                if !q.rows(rows) then
                  throw IllegalStateException(s"${rows} rows returned by: ${statement}")
                if o.transactions.isDefined ||
                  measured.exists((from, until) => start >= from && end <= until)
                then
                  buf.add((end - start) / 1000)
              }
        }
      }
    }
    val gcBefore = gcMillis()
    val txns     =
      try
        O1Bench.run(
          o.o1,
          o.workload,
          () => s.newTxnClient(),
          (from, until) => measured = Some((from, until))
        )
      finally
        stop = true
        (heart +: (analysts ++ lookupThreads)).foreach(_.join())
    val gc = gcMillis() - gcBefore
    Option(error.get()).foreach(e => throw e)
    val consistent = s.isConsistent
    if !consistent then
      throw IllegalStateException(s"The tables are inconsistent after a round of ${side.name}")
    Round(
      side.name,
      txns.copy(consistent = Some(consistent)),
      samples.toSeq,
      gc,
      lookups
        .zipWithIndex
        .map((q, k) =>
          O1Bench.Latency.of(q.name, lookupTimes.map(_(k)).foldLeft(LongBuffer())(_ ++ _))
        )
        .filter(_.count > 0)
    )

  end runRound

  def main(args: Array[String]): Unit = println(run(parse(args.toSeq)).report)

end HtapBench
