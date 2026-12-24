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
package wvlet.lang.server.monitor

import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.monitor.MonitorApi
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.PlanResult
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.TableRows
import wvlet.lang.server.ScriptRunnerSessions
import wvlet.uni.log.LogSupport

/** A row of a monitor table. A value that is null, or whose column is absent, is None */
private[monitor] class MonitorRow(values: Map[String, Any]):
  private def get(column: String): Option[Any] = values.get(column).filter(_ != null)

  def long(column: String): Option[Long] = get(column).map {
    case n: Number =>
      n.longValue
    case other =>
      BigDecimal(other.toString).toLong
  }

  def int(column: String): Option[Int] = long(column).map(_.toInt)

  def double(column: String): Option[Double] = get(column).map {
    case n: Number =>
      n.doubleValue
    case other =>
      other.toString.toDouble
  }

  /** A text; an empty one means unknown too */
  def text(column: String): Option[String] = get(column).map(_.toString).filter(_.nonEmpty)

  def textOrEmpty(column: String): String = text(column).getOrElse("")

  def boolean(column: String): Boolean = get(column).exists(_.toString == "true")

end MonitorRow

/**
  * Reads the monitor's tables for `caller`, under the caller's grants. The queries run in
  * `sessions` of the monitor's own, not through the query service, so they are neither queued nor
  * listed with people's queries
  */
private[monitor] class MonitorReader(
    sessions: ScriptRunnerSessions,
    profile: Profile,
    caller: Principal
) extends LogSupport:
  private val unreadable = List.newBuilder[String]

  private val isConfigured = profile
    .connectors
    .exists(c => c.name == MonitorApi.ConnectorName && c.`type` == "oltp")

  /** The tables asked for that don't exist or that the caller may not see */
  def missing: Seq[String] = unreadable.result().distinct

  /**
    * The first `limit` rows of `from <table> <query>`, or none for a table that is [[missing]]
    */
  def rows(table: String, query: String = "", limit: Int = MonitorReader.MaxRows): Seq[MonitorRow] =
    Option
      .when(isConfigured)(run(s"from ${MonitorApi.ConnectorName}.${table}\n${query}", limit))
      .flatten
      .getOrElse {
        unreadable += table
        Nil
      }

  // None if the table is missing
  private def run(query: String, limit: Int): Option[Seq[MonitorRow]] =
    val request = QueryRequest(
      query = query,
      querySelection = QuerySelection.All,
      isDebugRun = false,
      maxRows = Some(limit),
      language = Some("wvlet")
    )
    val runner = sessions.runnerFor(None, None, caller)
    // A session's compiler is not thread-safe
    val result = runner.synchronized {
      runner.runStatement(request)(using QueryProgressMonitor.noOp)
    }
    result.getAllErrors.headOption match
      case Some(e: WvletLangException) if MonitorReader.missingCodes.contains(e.statusCode) =>
        debug(s"Not readable for ${caller.user}: ${e.getMessage}")
        None
      case Some(e) =>
        throw e
      case None =>
        val rows = MonitorReader
          .tableRows(result)
          .toSeq
          .flatMap { t =>
            val names = t.schema.fields.map(_.name.name)
            t.valueRows.map(r => MonitorRow(names.zip(r).toMap))
          }
        Some(rows)

  end run

end MonitorReader

private[monitor] object MonitorReader:
  /** The most rows of one table that a call reads */
  val MaxRows: Int = 20_000

  private val missingCodes = Set(
    StatusCode.TABLE_NOT_FOUND,
    StatusCode.SCHEMA_NOT_FOUND,
    StatusCode.CATALOG_NOT_FOUND,
    StatusCode.PERMISSION_DENIED
  )

  /** A text as a Wvlet string literal */
  def literal(text: String): String = s"'${text.replace("'", "''")}'"

  private def tableRows(r: QueryResult): Option[TableRows] =
    r match
      case t: TableRows =>
        Some(t)
      case l: QueryResultList =>
        l.list.reverseIterator.flatMap(tableRows).nextOption()
      case p: PlanResult =>
        tableRows(p.result)
      case _ =>
        None

end MonitorReader
