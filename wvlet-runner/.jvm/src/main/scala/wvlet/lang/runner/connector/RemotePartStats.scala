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
package wvlet.lang.runner.connector

import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.query.QueryAudit
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.DBConnector
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.log.LogSupport

import java.util.concurrent.Callable
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

/**
  * A connector's estimate of a remote part's result: its rows and the distinct non-null values of
  * its columns, each None or missing when the connector gave none
  */
case class RemoteEstimate(rows: Option[Long], distinct: Map[String, Double] = Map.empty):
  def isUnknown: Boolean = rows.isEmpty && distinct.isEmpty

  /** The estimate as `explain` prints it */
  def describe: String = rows.fold("rows unknown")(r => s"~${r} rows")

object RemoteEstimate:
  val unknown: RemoteEstimate = RemoteEstimate(None)

/** How to stop a running stats query from another thread, set by the query once it starts */
class StatsCancel:
  private var hook: () => Unit = () => ()
  private var cancelled        = false

  /** Set how to stop the query; runs it at once when the fetch was already cancelled */
  def set(f: () => Unit): Unit =
    val run = synchronized {
      hook = f
      cancelled
    }
    if run then
      stop(f)

  def cancel(): Unit =
    val f = synchronized {
      cancelled = true
      hook
    }
    stop(f)

  private def stop(f: () => Unit): Unit =
    try
      f()
    catch
      case NonFatal(_) =>

/**
  * Plan-time estimates of remote parts, each fetched from its connector within `timeout`. A fetch
  * that times out or fails gives [[RemoteEstimate.unknown]]: estimates only steer join order and
  * the remote-row guard, so they never fail a statement
  */
class RemotePartStats(
    val timeout: FiniteDuration,
    fetch: (DBConnector, String, StatsCancel) => RemoteEstimate = RemotePartStats.fetch
) extends LogSupport:

  /**
    * Estimates for one statement: each (connector, sql) is fetched once, and fetches run in the
    * background, so the parts of a statement wait for their connectors together
    */
  def forStatement(): RemotePartStats.StatementStats = RemotePartStats.StatementStats(this)

  private[connector] def start(db: DBConnector, sql: String): RemotePartStats.PendingEstimate =
    val cancel                         = StatsCancel()
    val started                        = System.nanoTime()
    val future: Future[RemoteEstimate] = RemotePartStats
      .pool
      .submit {
        val task = QueryAudit.inherit(() => fetch(db, sql, cancel))
        new Callable[RemoteEstimate]:
          def call(): RemoteEstimate = task()
      }
    lazy val result: RemoteEstimate =
      val left = timeout.toNanos - (System.nanoTime() - started)
      try
        future.get(left.max(0L), TimeUnit.NANOSECONDS)
      catch
        case _: TimeoutException =>
          debug(s"Stats of a part on ${db.name} timed out after ${timeout}")
          cancel.cancel()
          future.cancel(true)
          RemoteEstimate.unknown
        case e: ExecutionException =>
          debug(s"Failed to read stats of a part on ${db.name}: ${Option(e.getCause).getOrElse(e)}")
          RemoteEstimate.unknown
        case _: InterruptedException =>
          cancel.cancel()
          future.cancel(true)
          Thread.currentThread().interrupt()
          RemoteEstimate.unknown
    RemotePartStats.PendingEstimate(
      () => result,
      () =>
        if !future.isDone then
          cancel.cancel()
          future.cancel(true)
    )

  end start

end RemotePartStats

object RemotePartStats extends LogSupport:
  /** How long `explain` and planning wait for a connector's estimate of a part */
  val defaultTimeout: FiniteDuration = FiniteDuration(3, TimeUnit.SECONDS)

  private lazy val pool: ExecutorService = Executors.newCachedThreadPool { r =>
    val t = Thread(r, "wvlet-remote-stats")
    t.setDaemon(true)
    t
  }

  /** An estimate being fetched: `get` waits for it within the timeout, `cancel` stops the fetch */
  case class PendingEstimate(get: () => RemoteEstimate, cancel: () => Unit)

  /** The estimates of one statement's parts, by (connector, sql) */
  class StatementStats(stats: RemotePartStats) extends AutoCloseable:
    private val fetches = ConcurrentHashMap[(String, String), PendingEstimate]()

    /** Stop the fetches still running, e.g. when the statement failed before reading them */
    override def close(): Unit = fetches.values().forEach(_.cancel())

    /** Start fetching the estimate of `sql` on `db` unless already started; read it with apply() */
    def of(db: DBConnector, sql: String): () => RemoteEstimate =
      fetches.computeIfAbsent((db.name, sql), _ => stats.start(db, sql)).get

  /**
    * Ask the connector: Trino `SHOW STATS FOR (<sql>)` (rows and distinct values per column),
    * DuckDB the root cardinality of `EXPLAIN (FORMAT JSON)`. Other connectors give no estimate:
    * Snowflake's `EXPLAIN USING JSON` reports partitions and bytes, not rows
    */
  def fetch(db: DBConnector, sql: String, cancel: StatsCancel): RemoteEstimate =
    db.sqlConnector match
      case Some(sc) =>
        given QueryProgressMonitor = QueryProgressMonitor.noOp
        val handle                 = sc.submit(s"show stats for (${sql})")
        cancel.set(() => handle.close())
        try
          val result = handle.await()
          trinoEstimate(result.columns.map(_.name.name), result.rows.map(_.values))
        finally
          handle.close()
      case None =>
        db.dbType match
          case DBType.DuckDB =>
            val conn = db.newSession
            try
              val stmt = conn.createStatement()
              cancel.set(() => stmt.cancel())
              try
                val rs = stmt.executeQuery(s"explain (format json) ${sql}")
                try
                  var plan: Option[String] = None
                  while rs.next() do
                    plan = plan.orElse(Option(rs.getString(rs.getMetaData.getColumnCount)))
                  plan.map(duckdbEstimate).getOrElse(RemoteEstimate.unknown)
                finally
                  rs.close()
              finally
                stmt.close()
            finally
              conn.close()
          case _ =>
            RemoteEstimate.unknown

  /**
    * Rows and distinct counts from the rows of Trino's `SHOW STATS`: one row per column with its
    * `distinct_values_count`, and a summary row (no `column_name`) with `row_count`
    */
  def trinoEstimate(columns: Seq[String], rows: Seq[Seq[Option[String]]]): RemoteEstimate =
    val colName  = columns.indexOf("column_name")
    val distinct = columns.indexOf("distinct_values_count")
    val rowCount = columns.indexOf("row_count")
    def number(row: Seq[Option[String]], i: Int): Option[Double] =
      if i < 0 then
        None
      else
        row.lift(i).flatten.flatMap(_.toDoubleOption).filter(d => !d.isNaN && d >= 0)
    val (summary, perColumn) = rows.partition(r => colName < 0 || r.lift(colName).flatten.isEmpty)
    RemoteEstimate(
      rows = summary.flatMap(number(_, rowCount)).headOption.map(math.round),
      distinct = perColumn.flatMap(r => r.lift(colName).flatten.zip(number(r, distinct))).toMap
    )

  /**
    * The estimated cardinality of a DuckDB `EXPLAIN (FORMAT JSON)` plan's root. When the root has
    * none, it's searched below projections only, as other nodes (a limit) may return fewer rows
    */
  def duckdbEstimate(json: String): RemoteEstimate =
    def cardinality(v: JSONValue): Option[Long] =
      v match
        case a: JSONArray =>
          a.v.iterator.flatMap(cardinality).nextOption()
        case o: JSONObject =>
          o.get("extra_info")
            .collect { case info: JSONObject =>
              info
            }
            .flatMap(_.get("Estimated Cardinality"))
            .flatMap(c => c.toJSON.stripPrefix("\"").stripSuffix("\"").toDoubleOption)
            .map(math.round)
            .orElse {
              val keepsRows = o.get("name").exists(_.toJSON.contains("PROJECTION"))
              if keepsRows then
                o.get("children").flatMap(cardinality)
              else
                None
            }
        case _ =>
          None
    try
      RemoteEstimate(cardinality(JSON.parse(json)))
    catch
      case NonFatal(e) =>
        debug(s"Unreadable DuckDB plan: ${e.getMessage}")
        RemoteEstimate.unknown

end RemotePartStats
