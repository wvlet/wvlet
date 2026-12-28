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

  /** TPC-C consistency condition 1 */
  def isConsistent: Boolean

/** The store at `dir` through the `oltp` connector, and the Wvlet engine, in this process */
class WvletHtapSession(o: HtapBench.Options, side: HtapBench.Side, dir: String) extends HtapSession:
  // An empty work folder, so compiling a statement reads no other source files
  private val workEnv = WorkEnv(
    path = FileSystem.createTempDirectory("htap-work").toString,
    logLevel = LogLevel.WARN
  )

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

  private def newWvletClient(): WvletO1Client = WvletO1Client(
    workEnv,
    oltp,
    provider,
    statements,
    planCache = true,
    engine = engine
  )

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

  override def close(): Unit = provider.close()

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

/** PostgreSQL over JDBC: a process of its own, which every statement reaches over a connection */
class PgHtapSession(o: HtapBench.Options) extends HtapSession:
  private val url = o
    .pgUrl
    .getOrElse(throw IllegalArgumentException("Set --url or OLTP_BENCH_PG_URL"))

  private def connect(autoCommit: Boolean): Connection =
    val p = Properties()
    p.setProperty("user", o.pgUser)
    p.setProperty("password", o.pgPassword)
    p.setProperty("reWriteBatchedInserts", "true")
    val c = DriverManager.getConnection(url, p)
    c.setTransactionIsolation(PostgresTarget.jdbcLevel(o.isolation))
    c.setAutoCommit(autoCommit)
    c

  private lazy val control    = connect(autoCommit = true)
  private lazy val upsertBeat = control.prepareStatement(
    "insert into heartbeat (id, beat) values (1, ?) on conflict (id) do update set beat = excluded.beat"
  )

  /** Creates the tables again and fills them */
  def load(): Unit =
    val st = control.createStatement()
    ("heartbeat" +: O1Workload.tables).foreach(t => st.execute(s"drop table if exists ${t}"))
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
      private val c = connect(autoCommit = true)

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
