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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.oltp.bench.O1Txn
import wvlet.lang.oltp.bench.O1Workload
import wvlet.lang.oltp.bench.PgTpcc
import wvlet.lang.oltp.bench.PostgresTarget
import wvlet.lang.runner.PlanResult
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.TableRows
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.oltp.Isolation
import wvlet.uni.io.FileSystem
import wvlet.uni.log.LogLevel

import java.sql.Connection
import java.sql.DriverManager
import java.sql.SQLException
import java.util.Properties

/** Runs analytic queries for one thread of [[HtapBench]] */
trait HtapAnalyst extends AutoCloseable:
  /** The rows of `query`, with the heartbeat it saw as the last column */
  def run(query: HtapQuery): Seq[IndexedSeq[Long]]

/** An open database under one side's settings */
trait HtapSession extends AutoCloseable:
  def newTxnClient(): O1Client
  def newAnalyst(): HtapAnalyst

  /** Commits `micros` as the time in `heartbeat`. Called by one thread at a time */
  def beat(micros: Long): Unit

  /**
    * Waits until the copies that the side's queries may read have every commit so far. Without
    * this, a round would measure how a mirror is made, or a query that reads the store meanwhile
    */
  def awaitCopies(): Unit = ()

  /** TPC-C consistency condition 1 */
  def isConsistent: Boolean

/** The store at `dir` through the `oltp` connector, and the Wvlet engine, in this process */
class WvletHtapSession(o: HtapBench.Options, side: HtapBench.Side, dir: String) extends HtapSession:
  // An empty work folder, so compiling a statement reads no other source files
  private val workFolder = FileSystem.createTempDirectory("htap-work")
  private val workEnv    = WorkEnv(path = workFolder.toString, logLevel = LogLevel.WARN)

  private val oltp = ConnectorConfig(
    name = "o1",
    `type` = "oltp",
    properties =
      Map(
        "ddl"       -> HtapBench.ddl,
        "isolation" -> o.isolation.toString.toLowerCase,
        "path"      -> s"${dir}/store"
      ) ++ side.connectorProperties(dir)
  )

  private val engine = ConnectorConfig(
    name = "wvlet",
    `type` = "wvlet",
    properties = side.engineProperties(dir)
  )

  private val provider   = ConnectorProvider(workEnv)
  private val store      = provider.getConnector(oltp).keyedTables.get
  private val statements = O1Statements(oltp.name, o.workload.widths, fixedWidth = true)

  private def newWvletClient(engine: ConnectorConfig = engine): WvletO1Client = WvletO1Client(
    workEnv,
    oltp,
    provider,
    statements,
    planCache = true,
    engine = engine
  )

  // The mirror is an L-Store database, so its own `heartbeat` tells which commits it has. An `oltp`
  // table may read the store as long as the mirror isn't there
  override def awaitCopies(): Unit = side
    .connectorProperties(dir)
    .get("mirror")
    .foreach { mirror =>
      val beat = System.currentTimeMillis() * 1000
      this.beat(beat)
      val client = newWvletClient(
        ConnectorConfig(name = "wvlet", `type` = "wvlet", properties = Map("lstore" -> mirror))
      )
      try
        val deadline                = System.nanoTime() + 900 * 1000000000L
        var last: Option[Throwable] = None
        def hasBeat: Boolean        =
          try
            WvletHtapSession.rowsOf(client.run("from heartbeat select beat")) ==
              Seq(IndexedSeq(beat))
          catch
            // The first copy isn't done
            case e: WvletLangException if e.statusCode == StatusCode.TABLE_NOT_FOUND =>
              last = Some(e)
              false
        while !hasBeat do
          if System.nanoTime() > deadline then
            throw IllegalStateException(
              s"The mirror ${mirror} still misses a commit after 15 minutes",
              last.orNull
            )
          Thread.sleep(100)
      finally
        client.close()
    }

  override def newTxnClient(): O1Client =
    if o.txn == "api" then
      ApiO1Client(store)
    else
      newWvletClient()

  override def newAnalyst(): HtapAnalyst =
    new HtapAnalyst:
      private val client = newWvletClient()
      private val table  =
        (t: String) =>
          if side.reads == HtapBench.Reads.LStore then
            t
          else
            s"${oltp.name}.${t}"

      override def run(query: HtapQuery): Seq[IndexedSeq[Long]] = WvletHtapSession
        .rowsOf(client.run(query.wvlet(table)))
        .map(_.map(v => BigDecimal(v.toString).toLongExact))

      override def close(): Unit = client.close()

  override def beat(micros: Long): Unit =
    val t = store.begin()
    try
      t.put("heartbeat", Array[Any](1L, micros))
      t.commit()
    finally
      t.rollback()

  override def isConsistent: Boolean = O1Bench.oltpConsistent(store, o.warehouses)

  override def close(): Unit =
    try provider.close()
    finally FileSystem.deleteRecursively(workFolder)

end WvletHtapSession

object WvletHtapSession:
  /** The rows of the last query of a statement's result */
  private def rowsOf(r: QueryResult): Seq[IndexedSeq[Any]] =
    r match
      case t: TableRows =>
        if t.isTruncated then
          throw IllegalStateException(s"The result was cut at ${t.rows.size} rows")
        t.valueRows
      case PlanResult(_, inner) =>
        rowsOf(inner)
      case QueryResultList(list) if list.nonEmpty =>
        rowsOf(list.last)
      case other =>
        throw IllegalStateException(s"Not rows: ${other}")

/**
  * The database `htap_<name>` of a PostgreSQL server over JDBC: a process of its own, which every
  * statement reaches over a connection
  */
class PgHtapSession(o: HtapBench.Options, name: String) extends HtapSession:
  private def connect(autoCommit: Boolean, isolation: Isolation = o.isolation): Connection =
    val c = PgHtapSession.connect(o, PgHtapSession.urlOf(o, name))
    c.setTransactionIsolation(PostgresTarget.jdbcLevel(isolation))
    c.setAutoCommit(autoCommit)
    c

  private lazy val control    = connect(autoCommit = true)
  private lazy val upsertBeat = control.prepareStatement(
    "insert into heartbeat (id, beat) values (1, ?) on conflict (id) do update set beat = excluded.beat"
  )

  /** Creates the tables and fills them */
  def load(): Unit =
    val st = control.createStatement()
    HtapBench.ddl.split(";").map(_.trim).filter(_.nonEmpty).foreach(st.execute)
    val connections = ThreadLocal.withInitial(() => connect(autoCommit = false))
    val opened      = java.util.concurrent.ConcurrentLinkedQueue[Connection]()
    try
      O1Workload.loadInParallel(o.workload.initialRows(), HtapBench.loadThreads) { (table, rows) =>
        val c = connections.get()
        if !opened.contains(c) then
          opened.add(c)
        PgTpcc.insert(c, table, rows)
      }
    finally opened.forEach(_.close())
    st.execute("vacuum analyze")
    st.execute("checkpoint")
    st.close()

  override def newTxnClient(): O1Client =
    new O1Client:
      private val c    = connect(autoCommit = false)
      private val tpcc = PgTpcc(c)

      override def attempt(txn: O1Txn): O1Attempt =
        try
          tpcc.run(txn)
          O1Attempt(true)
        catch
          case e: SQLException if e.getSQLState == "40001" || e.getSQLState == "40P01" =>
            c.rollback()
            O1Attempt(false)

      override def close(): Unit = c.close()

  override def newAnalyst(): HtapAnalyst =
    new HtapAnalyst:
      // One statement reads one snapshot. SERIALIZABLE would add only failures to retry
      private val c = connect(autoCommit = true, isolation = Isolation.SI)

      override def run(query: HtapQuery): Seq[IndexedSeq[Long]] =
        val st = c.createStatement()
        try
          val rs  = st.executeQuery(query.sql)
          val n   = rs.getMetaData.getColumnCount
          val out = Seq.newBuilder[IndexedSeq[Long]]
          while rs.next() do
            out += (1 to n).map(i => rs.getBigDecimal(i).longValueExact)
          out.result()
        finally
          st.close()

      override def close(): Unit = c.close()

  override def beat(micros: Long): Unit =
    upsertBeat.setLong(1, micros)
    upsertBeat.executeUpdate()

  override def isConsistent: Boolean =
    val c = connect(autoCommit = false)
    try PgTpcc.consistent(c, o.warehouses)
    finally c.close()

  override def close(): Unit = control.close()

end PgHtapSession

object PgHtapSession:
  /** Creates the database of `name` again, as a copy of that of `template` if one is given */
  def create(o: HtapBench.Options, name: String, template: Option[String] = None): Unit =
    drop(o, name)
    onServer(o, s"create database htap_${name}${template.fold("")(t => s" template htap_${t}")}")

  /** Drops the database of `name`, if there is one */
  def drop(o: HtapBench.Options, name: String): Unit = onServer(
    o,
    s"drop database if exists htap_${name}"
  )

  private def onServer(o: HtapBench.Options, statement: String): Unit =
    val c = connect(o, serverUrl(o))
    try c.createStatement().execute(statement)
    finally c.close()

  private def connect(o: HtapBench.Options, url: String): Connection =
    val p = Properties()
    p.setProperty("user", o.pgUser)
    p.setProperty("password", o.pgPassword)
    p.setProperty("reWriteBatchedInserts", "true")
    DriverManager.getConnection(url, p)

  private def serverUrl(o: HtapBench.Options): String = o
    .pgUrl
    .getOrElse(throw IllegalArgumentException("Set --url or OLTP_BENCH_PG_URL"))

  /** The server's URL with another database: `jdbc:postgresql://host:port/<database>[?options]` */
  private def urlOf(o: HtapBench.Options, name: String): String = serverUrl(o).replaceFirst(
    "/[^/?]*(\\?.*)?$",
    s"/htap_${name}$$1"
  )

end PgHtapSession
