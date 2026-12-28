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

import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.lsp.StdLibReference
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.engine.StdLibExamples
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.connector.trino.TestTrinoServer
import wvlet.uni.json.JSON
import wvlet.uni.log.LogLevel
import wvlet.uni.test.TestTag.Integration
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import scala.util.control.NonFatal

/**
  * Runs the examples of the standard library on Trino and Hive, and compares their rows with those
  * of the Wvlet engine. The examples that fail or differ are listed in
  * `spec/stdlib-agreement/<engine>.tsv`, and all rows are in `target/stdlib-agreement/<engine>.tsv`
  */
class StdLibAgreementTest extends UniTest:

  private class Engine(connector: ConnectorConfig) extends AutoCloseable:
    private val workEnv  = WorkEnv("target/stdlib-agreement/work", logLevel = LogLevel.ERROR)
    private val profile  = Profile(connector.name, Seq(connector.copy(default = true)))
    private val provider = ConnectorProvider(workEnv)
    private val threads  = ThreadManager()
    private val runner   = WvletScriptRunner(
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

    /** The rows of the example, or the first line of the error */
    def run(example: String): Either[String, Seq[Seq[Any]]] =
      try
        val r =
          runner.runStatement(
            QueryRequest(
              query = StdLibExamples.queryOf(example),
              querySelection = QuerySelection.All
            )
          )(using QueryProgressMonitor.noOp)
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

    private def message(e: Throwable): String = s"${e.getMessage}".linesIterator.next().take(300)

    override def close(): Unit =
      runner.close()
      threads.close()
      provider.close()

  end Engine

  // Where engines are known to disagree, and the documented examples don't show it
  private val edgeCases: List[(String, String)] = List(
    "'a.b|c'.split('.')",
    "'a.b|c'.split('|')",
    "'a,,b,'.split(',')",
    "'2024-02-29'.to_date.add_months(1)",
    "'2024-01-31'.to_date.add_months(1)",
    "'2024-02-29'.to_date.add_years(1)",
    "'2024-02-29 10:11:12'.to_timestamp.add_months(1)",
    "'2024-01-31'.to_date.diff_months('2024-02-01'.to_date)",
    "'2024-12-31'.to_date.diff_years('2025-01-01'.to_date)",
    "'2024-03-18 09:00:00'.to_timestamp.diff_days('2024-03-15 10:00:00'.to_timestamp)",
    "'2024-03-15 10:59:59'.to_timestamp.diff_hours('2024-03-15 11:00:00'.to_timestamp)",
    "'2024-03-10 01:30:00'.to_timestamp.diff_hours('2024-03-10 04:30:00'.to_timestamp)",
    "'2024-03-15 10:05:09'.to_timestamp.format('%Y-%m-%dT%H:%M:%S')",
    "'2024-03-15 10:05:09'.to_timestamp.format('%A, %B %d at %H')",
    "'2024-03-15'.to_date.format('%d %b %Y')",
    "'2024-03-15 15:05:09'.to_timestamp.format('%a %I:%M %p, day %j of %y')",
    "from [[2], [null], [1]] as t(x) select x, row_number() over (order by x desc) as r order by r",
    "'2024-03-13'.to_date.truncate_to('week')",
    "'2024-05-13'.to_date.truncate_to('quarter')",
    "'2024-03-13'.to_date.truncate_to('day')",
    "'2024-03-13 10:20:30'.to_timestamp.truncate_to('minute')",
    "'2024-03-13 10:20:30'.to_timestamp.truncate_to('week')",
    "'2024-03-13 10:20:30'.to_timestamp.truncate_to('month')",
    "'2024-03-17'.to_date.extract('dow')",
    "'2024-03-17'.to_date.extract('isodow')",
    "'2024-03-17'.to_date.extract('week')",
    "'2021-01-01'.to_date.iso_year",
    "from [['a', 3], ['b', null], ['c', 1]] as t(n, s) agg n.min_by(s)",
    "from [['a', 3], ['b', null], ['c', 1]] as t(n, s) agg n.max_by(s)",
    "from [['a', 1], [null, 9]] as t(n, s) agg n.max_by(s)",
    "from [[1], [2], [3], [4]] as t(x) agg x.median",
    "from [[7]] as t(x) agg x.variance",
    "from [[1, 2], [2, 4], [3, null]] as t(x, y) agg y.corr(x)",
    "from [[1], [null], [3]] as t(x) agg x.avg as a, x.count as c, x.sum as s",
    "from [[2], [null], [1]] as t(x) order by x",
    "from [[2], [null], [1]] as t(x) order by x desc",
    "7 / 2",
    "7 % -3",
    "1 / 3.0",
    "'10'.to_int + 1",
    "2.5.round(0)",
    "(-2.5).round(0)"
  ).map("edge case" -> _)

  private def compare(connector: ConnectorConfig): Unit =
    val wvlet  = Engine(ConnectorConfig(name = "wvlet", `type` = "wvlet"))
    val other  = Engine(connector)
    val report =
      try
        val documented =
          for
            section <- StdLibReference.sections
            e       <- section.entries
            example <- e.examples
          yield (e.name, example)
        (documented ++ edgeCases).map { (name, example) =>
          val expected = wvlet.run(example)
          val actual   = other.run(example)
          val state    =
            if actual.isLeft then
              "error"
            else if canonical(expected) == canonical(actual) then
              "same"
            else
              "differs"
          List(state, name, example, text(expected), text(actual))
        }
      finally
        wvlet.close()
        other.close()
    write(
      s"target/stdlib-agreement/${connector.name}.tsv",
      report.map(_.map(_.replaceAll("[\\t\\n]", " ")).mkString("\t"))
    )
    info(s"${connector.name}: ${report.groupMapReduce(_.head)(_ => 1)(_ + _)}")

    // An error keeps a query off the engine by itself. A result that differs doesn't
    val found = report.collect {
      case state :: _ :: example :: _ if state != "same" =>
        s"${state}\t${example}"
    }
    val known = s"spec/stdlib-agreement/${connector.name}.tsv"
    val next  = s"target/stdlib-agreement/${connector.name}-known.tsv"
    write(next, found)
    val expected = Files.readString(Paths.get(known)).linesIterator.toList
    val changed  = found.diff(expected).map("+ " + _) ++ expected.diff(found).map("- " + _)
    if changed.nonEmpty then
      fail(
        s"${known} has other results. If they are right, copy ${next}\n${changed.mkString("\n")}"
      )

  end compare

  private def write(path: String, lines: List[String]): Unit =
    val file = Paths.get(path)
    Files.createDirectories(file.getParent)
    Files.writeString(file, lines.mkString("", "\n", "\n"))

  private def text(r: Either[String, Seq[Seq[Any]]]): String = r.fold(
    e => s"ERROR ${e}",
    _.map(_.map(String.valueOf).mkString("[", ", ", "]")).mkString(" ")
  )

  private def canonical(r: Either[String, Seq[Seq[Any]]]): Any = r.map(_.map(_.map(value)))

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

  test("should give the same rows on Trino", Integration) {
    val server = TestTrinoServer().withCustomMemoryPlugin
    try compare(
        ConnectorConfig(
          name = "trino",
          `type` = "trino",
          user = Some("test"),
          password = Some(""),
          host = Some(server.address),
          catalog = Some("memory"),
          schema = Some("main"),
          properties = Map("useSSL" -> false)
        )
      )
    finally server.close()
  }

  test("should give the same rows on Hive", Integration) {
    if HiveTestEnv.address.isEmpty then
      skip(HiveTestEnv.missingMessage)
    compare(HiveTestEnv.connectorConfig)
  }

end StdLibAgreementTest
