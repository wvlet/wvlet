package wvlet.lang.oltp.pg.bench

import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.bench.PostgresTarget
import wvlet.lang.oltp.bench.Ycsb
import wvlet.lang.oltp.bench.ZipfianGenerator
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.pg.PgSchema
import wvlet.lang.oltp.pg.PgServer
import wvlet.lang.oltp.pg.PgServerConfig
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

import wvlet.lang.oltp.bench.O1Workload

import java.sql.Connection
import java.sql.DriverManager
import java.sql.SQLException
import java.util.Properties
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable

/**
  * A pgbench-style benchmark over the PostgreSQL wire protocol: N JDBC clients run the same SQL
  * against the OLTP front end or against PostgreSQL, and it reports transactions/s and latency
  * percentiles. For example:
  *
  * {{{
  * ./sbt "oltpJVM/Test/runMain wvlet.lang.oltp.pg.bench.PgBench --target=oltp-memory --workload=select --clients=16"
  * }}}
  *
  * Options (`--name=value`):
  *   - target: oltp-memory or oltp-disk (an in-process front end on a store in memory or in `dir`),
  *     remote (an OLTP front end already serving `pgbench_accounts` at `url`, such as
  *     `PgServerMain` in another process, on an empty store), or postgres (`url`, or
  *     OLTP_BENCH_PG_URL, with `user` and `password`)
  *   - workload: select (pgbench -S: one point select by key, in autocommit), update (one
  *     transaction that adds to an account's `abalance` and reads it back), or ycsb-a / ycsb-b
  *     (autocommit point selects, 50% or 95%, and single-row updates of keys drawn from YCSB's
  *     scrambled zipfian distribution), or tpcc (TPC-C NewOrder and Payment, 45:43, over the tables
  *     of `O1Workload` with composite keys; see [[PgTpcc]] for the statements)
  *   - iso: si (REPEATABLE READ, the default) or ssi (SERIALIZABLE), the isolation Postgres runs
  *     at; the OLTP store's isolation is its own setting (`PgServerMain --iso`)
  *   - scale (100,000 accounts each), clients, seconds, warmup (seconds)
  *   - warehouses, customers (per district), items: the TPC-C scale
  *   - mode: the driver's query mode, extended (the default) or simple
  *
  * REPEATABLE READ in Postgres is snapshot isolation like the OLTP store's SI, and SERIALIZABLE is
  * serializable snapshot isolation like its SSI. A transaction that fails with 40001 or 40P01 is
  * retried and counted in `retries`.
  */
object PgBench:
  case class Options(
      target: String = "oltp-memory",
      workload: String = "select",
      scale: Int = 10,
      clients: Int = 16,
      seconds: Int = 30,
      warmup: Int = 5,
      mode: String = "extended",
      isolation: Isolation = Isolation.SI,
      dir: Option[String] = None,
      warehouses: Int = 4,
      customersPerDistrict: Int = 3000,
      items: Int = 100000,
      pgUrl: Option[String] = sys.env.get("OLTP_BENCH_PG_URL"),
      pgUser: String = sys.env.getOrElse("OLTP_BENCH_PG_USER", "postgres"),
      pgPassword: String = sys.env.getOrElse("OLTP_BENCH_PG_PASSWORD", "")
  ):
    def accounts: Int    = scale * 100000
    def isTpcc: Boolean  = workload == "tpcc"
    def tpcc: O1Workload = O1Workload(
      "tpcc",
      warehouses = warehouses,
      customersPerDistrict = customersPerDistrict,
      items = items
    )

    /** The tables of the workload */
    def schema: String =
      if isTpcc then
        O1Workload.ddl
      else
        PgBench.accountsSchema

  end Options

  def parse(args: Seq[String]): Options =
    args.foldLeft(Options()) { (o, arg) =>
      arg.stripPrefix("--").split("=", 2) match
        case Array("target", v) =>
          o.copy(target = v)
        case Array("workload", v) =>
          o.copy(workload = v)
        case Array("scale", v) =>
          o.copy(scale = v.toInt)
        case Array("clients", v) =>
          o.copy(clients = v.toInt)
        case Array("seconds", v) =>
          o.copy(seconds = v.toInt)
        case Array("warmup", v) =>
          o.copy(warmup = v.toInt)
        case Array("mode", v) =>
          o.copy(mode = v)
        case Array("iso", v) =>
          o.copy(isolation = Isolation.valueOf(v.toUpperCase))
        case Array("dir", v) =>
          o.copy(dir = Some(v))
        case Array("warehouses", v) =>
          o.copy(warehouses = v.toInt)
        case Array("customers", v) =>
          o.copy(customersPerDistrict = v.toInt)
        case Array("items", v) =>
          o.copy(items = v.toInt)
        case Array("url", v) =>
          o.copy(pgUrl = Some(v))
        case Array("user", v) =>
          o.copy(pgUser = v)
        case Array("password", v) =>
          o.copy(pgPassword = v)
        case _ =>
          throw IllegalArgumentException(s"Unknown option: ${arg}")
    }

  val accountsSchema: String =
    "create table pgbench_accounts (aid bigint primary key, bid integer, abalance integer, " +
      "filler text)"

  /** A JDBC endpoint and what to close after the run */
  private class Target(val url: String, val user: String, val password: String, onClose: () => Unit)
      extends AutoCloseable:
    def connect(o: Options): Connection =
      val p = Properties()
      p.setProperty("user", user)
      p.setProperty("password", password)
      p.setProperty("sslmode", "disable")
      if o.mode == "simple" then
        p.setProperty("preferQueryMode", "simple")
      DriverManager.getConnection(url, p)

    override def close(): Unit = onClose()

  private def newTarget(o: Options): Target =
    def oltp(store: OltpStore): Target =
      val server = PgServer.start(
        store,
        PgServerConfig().withPort(0).withTables(PgSchema.parse(o.schema)).withMaxConnections(1024)
      )
      Target(
        s"jdbc:postgresql://127.0.0.1:${server.port}/oltp",
        "bench",
        "",
        () =>
          server.close()
          store.close()
      )
    val config = OltpConfig().withIsolation(o.isolation)
    o.target match
      case "oltp-memory" =>
        oltp(OltpStore.inMemory(config))
      case "oltp-disk" =>
        val base = IOPath.parse(o.dir.getOrElse("target/pgbench"))
        FileSystem.createDirectoryIfNotExists(base)
        oltp(OltpStore.open(FileSystem.createTempDirectory("store", Some(base)), config))
      case "remote" =>
        Target(
          o.pgUrl.getOrElse(throw IllegalArgumentException("--url of the OLTP front end")),
          o.pgUser,
          o.pgPassword,
          () => ()
        )
      case "postgres" =>
        val t = Target(
          o.pgUrl.getOrElse(throw IllegalArgumentException("--url or OLTP_BENCH_PG_URL")),
          o.pgUser,
          o.pgPassword,
          () => ()
        )
        val c = t.connect(o)
        try
          val st = c.createStatement()
          (Seq("pgbench_accounts") ++ O1Workload.tables).foreach(t =>
            st.execute(s"drop table if exists ${t}")
          )
          o.schema.split(";").map(_.trim).filter(_.nonEmpty).foreach(st.execute)
        finally
          c.close()
        t
      case other =>
        throw IllegalArgumentException(s"Unknown target: ${other}")
    end match

  end newTarget

  private def load(t: Target, o: Options): Unit =
    val c = t.connect(o)
    try
      if o.isTpcc then
        PgTpcc.load(c, o.tpcc)
      else
        loadAccounts(c, o)
    finally c.close()

  private def loadAccounts(c: Connection, o: Options): Unit =
    c.setAutoCommit(false)
    val ins = c.prepareStatement(
      "insert into pgbench_accounts (aid, bid, abalance, filler) values (?, ?, 0, ?)"
    )
    val filler = " " * 84
    (1 to o.accounts).foreach { aid =>
      ins.setLong(1, aid)
      ins.setInt(2, (aid - 1) / 100000 + 1)
      ins.setString(3, filler)
      ins.addBatch()
      if aid % 1000 == 0 then
        ins.executeBatch()
        c.commit()
    }
    ins.executeBatch()
    c.commit()

  /** Latencies in microseconds, kept in a histogram of 1 µs buckets up to 1 s */
  private class Histogram:
    private val buckets         = new Array[Long](1000001)
    var count: Long             = 0
    def add(micros: Long): Unit =
      buckets(micros.min(1000000L).toInt) += 1
      count += 1

    def merge(o: Histogram): Unit =
      (0 until buckets.length).foreach(i => buckets(i) += o.buckets(i))
      count += o.count

    def percentile(p: Double): Long =
      val target = math.ceil(count * p).toLong.max(1)
      var seen   = 0L
      var i      = 0
      while i < buckets.length && seen < target do
        seen += buckets(i)
        i += 1
      (i - 1).max(0)

  private def retryable(e: SQLException): Boolean =
    e.getSQLState == "40001" || e.getSQLState == "40P01"

  /** Transactions of one kind (TPC-C NewOrder or Payment): count, tps, and latency percentiles */
  case class KindResult(kind: String, txns: Long, tps: Double, p50: Long, p99: Long)

  /**
    * @param retries
    *   tries that failed with 40001 or 40P01 and ran again
    * @param consistent
    *   for TPC-C, whether each warehouse's YTD is the sum of its districts' YTDs after the run
    */
  case class Result(
      o: Options,
      txns: Long,
      tps: Double,
      p50: Long,
      p99: Long,
      retries: Long,
      kinds: Seq[KindResult] = Nil,
      consistent: Option[Boolean] = None
  ):
    /** The share of tries that failed and were retried */
    def abortRate: Double = retries.toDouble / (txns + retries).max(1)

    def report: String = (
      Seq(
        f"target=${o.target} workload=${o.workload} iso=${o.isolation} mode=${o.mode} " +
          f"scale=${o.scale} " +
          f"clients=${o.clients} seconds=${o.seconds}: tps=${tps}%.0f p50=${p50}us p99=${p99}us " +
          f"retries=${retries} txns=${txns} abort-rate=${abortRate * 100}%.2f%%" +
          consistent.map(c => s" consistent=${c}").getOrElse("")
      ) ++
        kinds.map(k =>
          f"  ${k.kind}: txns=${k.txns} tps=${k.tps}%.0f p50=${k.p50}us p99=${k.p99}us"
        )
    ).mkString("\n")

  def run(o: Options): Result =
    val t = newTarget(o)
    try
      load(t, o)
      val stop      = AtomicBoolean(false)
      val measuring = AtomicBoolean(false)
      val done      = CountDownLatch(o.clients)
      val hists     = Array.fill(o.clients)(Histogram())
      // TPC-C: latencies by kind of transaction
      val kindHists = Array.fill(o.clients)(mutable.HashMap.empty[String, Histogram])
      val tpcc      = Option.when(o.isTpcc)(o.tpcc)
      val retries   = new Array[Long](o.clients)
      val failure   = java.util.concurrent.atomic.AtomicReference[Throwable]()
      val zipf      = Option.when(o.workload.startsWith("ycsb"))(ZipfianGenerator(o.accounts))
      (0 until o.clients).foreach { i =>
        val th = Thread(() =>
          var c: Connection = null
          try
            c = t.connect(o)
            val select = c.prepareStatement("select abalance from pgbench_accounts where aid = ?")
            val update = c.prepareStatement(
              "update pgbench_accounts set abalance = abalance + ? where aid = ?"
            )
            val set = c.prepareStatement("update pgbench_accounts set abalance = ? where aid = ?")
            if o.target == "postgres" then
              c.setTransactionIsolation(PostgresTarget.jdbcLevel(o.isolation))
            if o.workload == "update" || o.isTpcc then
              c.setAutoCommit(false)
            val tpccClient                   = Option.when(o.isTpcc)(PgTpcc(c))
            var kind                         = ""
            val rnd                          = ThreadLocalRandom.current()
            def pointSelect(aid: Long): Unit =
              select.setLong(1, aid)
              val rs = select.executeQuery()
              rs.next()
              rs.close()
            // Retries a statement in autocommit that failed to serialize
            def retrying(body: => Unit): Unit =
              var done = false
              while !done do
                try
                  body
                  done = true
                catch
                  case e: SQLException if retryable(e) =>
                    if measuring.get() then
                      retries(i) += 1
            while !stop.get() do
              val aid   = zipf.fold(rnd.nextLong(1, o.accounts + 1L))(_.nextScrambled(rnd) + 1)
              val start = System.nanoTime()
              o.workload match
                case "ycsb-a" | "ycsb-b" =>
                  if rnd.nextDouble() < Ycsb.readFractions(o.workload) then
                    retrying(pointSelect(aid))
                  else
                    val v = rnd.nextInt()
                    retrying {
                      set.setInt(1, v)
                      set.setLong(2, aid)
                      set.executeUpdate()
                    }
                case "select" =>
                  retrying(pointSelect(aid))
                case "update" =>
                  val delta     = rnd.nextInt(-5000, 5001)
                  var committed = false
                  while !committed do
                    try
                      update.setInt(1, delta)
                      update.setLong(2, aid)
                      update.executeUpdate()
                      select.setLong(1, aid)
                      val rs = select.executeQuery()
                      rs.next()
                      rs.close()
                      c.commit()
                      committed = true
                    catch
                      case e: SQLException if retryable(e) =>
                        c.rollback()
                        if measuring.get() then
                          retries(i) += 1
                case "tpcc" =>
                  val txn = tpcc.get.next(i, rnd)
                  kind = txn.kind
                  var committed = false
                  while !committed do
                    try
                      tpccClient.get.run(txn)
                      committed = true
                    catch
                      case e: SQLException if retryable(e) =>
                        c.rollback()
                        if measuring.get() then
                          retries(i) += 1
                case other =>
                  throw IllegalArgumentException(s"Unknown workload: ${other}")
              end match
              if measuring.get() then
                val micros = (System.nanoTime() - start) / 1000
                hists(i).add(micros)
                if o.isTpcc then
                  kindHists(i).getOrElseUpdate(kind, Histogram()).add(micros)
            end while
          catch
            case e: Throwable =>
              failure.compareAndSet(null, e)
              ()
          finally
            if c != null then
              c.close()
            done.countDown()
          end try
        )
        th.setDaemon(true)
        th.start()
      }
      Thread.sleep(o.warmup * 1000L)
      measuring.set(true)
      val start = System.nanoTime()
      Thread.sleep(o.seconds * 1000L)
      measuring.set(false)
      val elapsed = (System.nanoTime() - start) / 1e9
      stop.set(true)
      done.await()
      Option(failure.get()).foreach(e => throw e)
      val all = Histogram()
      hists.foreach(all.merge)
      val kinds = kindHists
        .flatMap(_.toSeq)
        .groupMapReduce(_._1)(_._2) { (a, b) =>
          val m = Histogram()
          m.merge(a)
          m.merge(b)
          m
        }
        .toSeq
        .sortBy(_._1)
        .map((k, h) =>
          KindResult(k, h.count, h.count / elapsed, h.percentile(0.5), h.percentile(0.99))
        )
      val consistent = tpcc.map { w =>
        val c = t.connect(o)
        try
          c.setAutoCommit(false)
          PgTpcc.consistent(c, w.warehouses)
        finally
          c.close()
      }
      Result(
        o,
        all.count,
        all.count / elapsed,
        all.percentile(0.5),
        all.percentile(0.99),
        retries.sum,
        kinds,
        consistent
      )
    finally
      t.close()
    end try

  end run

  def main(args: Array[String]): Unit = println(run(parse(args.toSeq)).report)

end PgBench
