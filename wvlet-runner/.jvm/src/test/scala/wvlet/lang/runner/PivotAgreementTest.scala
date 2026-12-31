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

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.runner.connector.trino.TestTrinoServer
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths

/**
  * Runs pivots on the Wvlet engine, on DuckDB, which has a PIVOT of its own, and on Trino, which
  * runs the group by of `TrinoRewritePivot`. The rows of the Lean model of pivots (formal/,
  * exported by `lake exe pivot-traces`) are the expected ones: the model says what a pivot means,
  * and proves that the group by keeps its rows. The SQL templates of library functions are outside
  * the model, so their rows are compared between the engines only
  */
class PivotAgreementTest extends UniTest:
  import EngineAgreement.*

  private def obj(v: JSONValue): Map[String, JSONValue] =
    v match
      case JSONObject(entries) =>
        entries.toMap
      case other =>
        fail(s"Expected a JSON object: ${other.toJSON}")

  private def arr(v: JSONValue): List[JSONValue] =
    v match
      case JSONArray(elems) =>
        elems.toList
      case other =>
        fail(s"Expected a JSON array: ${other.toJSON}")

  private def cell(v: JSONValue): Any =
    v match
      case _: JSONNull =>
        null
      case JSONString(s) =>
        s
      case other =>
        other.toJSON

  private case class Case(query: String, unsupported: Set[String], rows: List[List[Any]])

  private val cases: List[Case] =
    val path = "wvlet-lang/.jvm/src/test/resources/wvlet/lang/compiler/transform/pivot-traces.json"
    arr(obj(JSON.parse(Files.readString(Paths.get(path))))("cases"))
      .map(obj)
      .map(c =>
        Case(
          cell(c("query")).toString,
          arr(c("unsupported")).map(v => cell(v).toString).toSet,
          arr(c("rows")).map(r => arr(r).map(cell))
        )
      )

  private def withEngine(c: ConnectorConfig)(f: Engine => Unit): Unit =
    val e = Engine(profileOf(c), path = "target/pivot-agreement/work")
    try f(e)
    finally e.close()

  private def withTrino(f: Engine => Unit): Unit =
    val server = TestTrinoServer().withCustomMemoryPlugin
    try
      withEngine(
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
      )(f)
    finally server.close()

  private val wvlet  = ConnectorConfig(name = "wvlet", `type` = "wvlet")
  private val duckdb = ConnectorConfig(name = "duckdb", `type` = "duckdb")

  /** The rows in any order, each as often as it occurs */
  private def bag(r: Either[String, Seq[Seq[Any]]]): Either[String, Map[Any, Int]] = r.map(rows =>
    canonical(Right(rows)) match
      case Right(values: Seq[?]) =>
        values.groupMapReduce(identity)(_ => 1)(_ + _)
      case other =>
        fail(s"Unexpected rows: ${other}")
  )

  private def replay(name: String, e: Engine): Unit =
    cases.size shouldBe 365
    val wrong = cases.flatMap { c =>
      // An engine with a table of no rows gives no row, and may give no result
      val actual =
        e.run(c.query) match
          case Left("no rows") =>
            Right(Nil)
          case other =>
            other
      val agrees =
        if c.unsupported.contains(name) then
          actual.left.exists(e => name != "wvlet" || e.contains("Unsupported pivot aggregate"))
        else
          bag(actual) == bag(Right(c.rows))
      Option.when(!agrees)(
        s"${c.query}\n  expected: ${text(Right(c.rows))}\n  ${name}: ${text(actual)}"
      )
    }
    wrong.take(5).foreach(w => warn(w))
    wrong.size shouldBe 0

  test("should return the rows of the model on the Wvlet engine") {
    withEngine(wvlet)(replay("wvlet", _))
  }

  test("should return the rows of the model on DuckDB") {
    withEngine(duckdb)(replay("duckdb", _))
  }

  test("should return the rows of the model on Trino") {
    withTrino(replay("trino", _))
  }

  // Three values of s in two groups. Those of s = 'c' are in no column
  private val samples =
    val rows =
      for i <- 1 to 24
      yield s"[${i % 2}, '${"abc".charAt(i % 3)}', ${i * i % 17}, ${i}]"
    s"from [${rows.mkString(", ")}] as t(id, s, k, w)"

  // Functions whose SQL on Trino is a template, with one or more aggregate calls or a FILTER
  private val templates = List(
    "k.string_agg('-')",
    "k.first",
    "k.last",
    "k.to_array",
    "k.count_distinct",
    "k.max_by(w)",
    "k.skewness",
    "k.kurtosis",
    "k.corr(w)",
    "k.regr_count(w)",
    "k.regr_slope(w)",
    "k.bit_or",
    "k.stddev",
    "(k > 5).bool_or",
    "count_if(k > 5)",
    "over_five(k)",
    "keep_nulls(k)",
    "of_two(k, w)"
  )

  private val definitions =
    """def over_five(x: long): long = sql"count(*) FILTER (WHERE ${x} > 5 or ${x} is null)"
      |def keep_nulls(x: long): any = sql"array_agg(nullif(${x}, 1)) filter ( where (${x} % 2) = 1 )"
      |def of_two(x: long, y: long): long = sql"sum(${x}) filter (where ${y} > 3 or ${y} < 2)"
      |""".stripMargin

  test("should filter each aggregate call in the SQL of a function on Trino") {
    withEngine(wvlet) { engine =>
      withTrino { trino =>
        val wrong = templates.flatMap { f =>
          val query =
            s"${definitions}${samples}\npivot on s in ('a', 'b')\ngroup by id\nagg ${f}\norder by id"
          val expected = engine.run(query)
          val actual   = trino.run(query)
          val agrees   =
            (expected, actual) match
              case (Right(a), Right(b)) =>
                canonical(expected) == canonical(actual) || sameWhenRounded(a, b)
              case _ =>
                false
          Option.when(!agrees)(s"${f}\n  wvlet: ${text(expected)}\n  trino: ${text(actual)}")
        }
        wrong.foreach(w => warn(w))
        wrong.size shouldBe 0
      }
    }
  }

end PivotAgreementTest
