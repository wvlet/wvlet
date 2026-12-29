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
package wvlet.lang.runner

import wvlet.lang.api.LinePosition
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.json.JSON
import wvlet.uni.log.LogLevel

import java.nio.file.Files
import java.nio.file.Paths
import scala.util.control.NonFatal

/** Runs queries on several engines and compares their rows, for the agreement tests */
object EngineAgreement:

  /** The profile of a single connector */
  def profileOf(connector: ConnectorConfig): Profile = Profile(
    connector.name,
    Seq(connector.copy(default = true))
  )

  class Engine(profile: Profile, path: String = "target/stdlib-agreement/work")
      extends AutoCloseable:
    private val connector = profile.defaultEngine
    private val workEnv   = WorkEnv(path, logLevel = LogLevel.ERROR)
    private val provider  = ConnectorProvider(workEnv)
    private val threads   = ThreadManager()
    private val runner    = WvletScriptRunner(
      workEnv,
      WvletScriptRunnerConfig(
        interactive = false,
        profile = profile,
        catalog = connector.catalog,
        schema = connector.schema,
        precompileSourcePaths = false
      ),
      QueryExecutor(provider, profile, workEnv),
      threads
    )

    /** The rows of the query, or the first line of the error */
    def run(
        query: String,
        isSQL: Boolean = false,
        monitor: QueryProgressMonitor = QueryProgressMonitor.noOp,
        selection: QuerySelection = QuerySelection.All,
        linePosition: LinePosition = LinePosition.NoPosition
    ): Either[String, Seq[Seq[Any]]] =
      try
        val r =
          runner.runStatement(
            QueryRequest(
              query = query,
              querySelection = selection,
              linePosition = linePosition,
              maxRows = Some(10000),
              language = Option.when(isSQL)("sql")
            )
          )(using monitor)
        def rowsOf(q: QueryResult): Option[TableRows] =
          q match
            case t: TableRows =>
              Some(t)
            case QueryResultList(list) =>
              list.reverseIterator.flatMap(rowsOf).nextOption()
            case _ =>
              None
        r.getError match
          case Some(e) =>
            Left(message(e))
          case None =>
            rowsOf(r)
              .map(t => t.positionalRows.getOrElse(t.rows.map(_.values.toIndexedSeq)))
              .toRight("no rows")
      catch
        case NonFatal(e) =>
          Left(message(e))

    /** Runs statements of the engine's own SQL, such as those that make the tables of a test */
    def execute(statements: List[String]): Unit =
      given QueryProgressMonitor = QueryProgressMonitor.noOp
      val sql                    = provider.getConnector(profile)
      statements.foreach(sql.execute(_))

    private def message(e: Throwable): String = s"${e.getMessage}".linesIterator.next().take(300)

    override def close(): Unit =
      runner.close()
      threads.close()
      provider.close()

  end Engine

  def write(path: String, lines: List[String]): Unit =
    val file = Paths.get(path)
    Files.createDirectories(file.getParent)
    Files.writeString(file, lines.mkString("", "\n", "\n"))

  def text(r: Either[String, Seq[Seq[Any]]]): String = r.fold(
    e => s"ERROR ${e}",
    _.map(_.map(String.valueOf).mkString("[", ", ", "]")).mkString(" ")
  )

  def canonical(r: Either[String, Seq[Seq[Any]]]): Any = r.map(_.map(_.map(value)))

  /** Whether the rows are the same up to the last digit that the less exact number of a pair has */
  def sameWhenRounded(a: Seq[Seq[Any]], b: Seq[Seq[Any]]): Boolean =
    a.size == b.size && a.zip(b).forall((x, y) => x.size == y.size && x.zip(y).forall(sameNumber))

  private def sameNumber(a: Any, b: Any): Boolean =
    value(a) == value(b) || {
      (
        scala.util.Try(BigDecimal(String.valueOf(a))),
        scala.util.Try(BigDecimal(String.valueOf(b)))
      ) match
        case (scala.util.Success(x), scala.util.Success(y)) =>
          (x - y).abs <= BigDecimal(1, x.scale.min(y.scale).max(1))
        case _ =>
          false
    }

  /** A value without what only its printing decides: the form of a list, zeros, the last digits */
  private def value(v: Any): Any =
    v match
      case m: scala.collection.Map[?, ?] =>
        m.map((k, x) => String.valueOf(k) -> value(x)).toMap
      case xs: Iterable[?] =>
        xs.map(value).toList
      case json: String if json.matches("""(?s)\[.*\]|\{.*\}""") =>
        try
          value(plain(JSON.parse(json)))
        catch
          case NonFatal(_) =>
            json
      case null =>
        null
      case other =>
        val s = other.toString
        if s.matches("""-?[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?""") then
          BigDecimal(s).round(java.math.MathContext(12)).bigDecimal.stripTrailingZeros.toString
        else if s.matches("""[0-9-]{10} [0-9:]{8}\.0+""") then
          s.takeWhile(_ != '.')
        else
          s

  private def plain(j: JSON.JSONValue): Any =
    j match
      case JSON.JSONArray(xs) =>
        xs.map(plain)
      case JSON.JSONObject(kvs) =>
        kvs.map((k, x) => k -> plain(x)).toMap
      case JSON.JSONString(x) =>
        x
      case _: JSON.JSONNull =>
        null
      case other =>
        other.toString

end EngineAgreement
