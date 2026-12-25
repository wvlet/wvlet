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
package wvlet.lang.engine

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import java.sql.DriverManager
import scala.util.Using

/** `ulid_string` gives a new ULID for every row and every lambda element, on every route */
class VolatileUlidTest extends UniTest:
  private val conformance = EngineConformance.tpch(OptimizerOptions().withValidatePlans(true))

  override def afterAll: Unit = conformance.close()

  private val ulid = "[0-9a-hjkmnp-tv-z]{26}"

  private def compile(query: String, dbType: DBType): (CompilationUnit, Context) =
    val unit     = CompilationUnit.fromWvletString(query)
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = dbType)
    )
    val r = compiler.compileSingleUnit(unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    (unit, r.context)

  private def engineRows(query: String): Seq[Seq[Any]] =
    val (unit, ctx) = compile(query, DBType.Wvlet)
    given Context   = ctx
    val q           = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    conformance.engine.execute(GenSQL.expand(q, ctx)).rows.toList

  private def sqlOf(query: String, dbType: DBType): String =
    val (unit, ctx) = compile(query, dbType)
    given Context   = ctx
    GenSQL.generateSQLFromRelation(EngineTPCHBench.queryOf(unit).get, addHeader = false).sql

  private def duckdbRows(query: String): Seq[Seq[Any]] =
    val sql = sqlOf(query, DBType.DuckDB)
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Using.resource(conn.createStatement()) { st =>
        Using.resource(st.executeQuery(sql)) { rs =>
          val n = rs.getMetaData.getColumnCount
          val b = Seq.newBuilder[Seq[Any]]
          while rs.next() do
            b += (1 to n).map(i => rs.getObject(i))
          b.result()
        }
      }
    }

  private val perRow     = "from [[1], [2], [3], [4]] as t(n)\nselect ulid_string as id"
  private val perElement = "select list_transform([1, 2, 3, 4], y -> ulid_string) as ids"

  private def elements(v: Any): Seq[String] =
    v match
      case a: java.sql.Array =>
        a.getArray.asInstanceOf[Array[AnyRef]].map(_.toString).toSeq
      case s: Seq[?] =>
        s.map(_.toString)
      case other =>
        fail(s"Not a list: ${other}")

  for (route, run) <- Seq("the engine" -> engineRows, "DuckDB" -> duckdbRows) do
    test(s"draw a ULID per row on ${route}") {
      val ids = run(perRow).map(_.head.toString)
      ids.distinct.size shouldBe 4
      ids.filterNot(_.matches(ulid)) shouldBe Nil
    }

    test(s"draw a ULID per lambda element on ${route}") {
      val ids = elements(run(perElement).head.head)
      ids.distinct.size shouldBe 4
      ids.filterNot(_.matches(ulid)) shouldBe Nil
    }

  test("start a ULID with the query's time") {
    val before   = System.currentTimeMillis()
    val id       = duckdbRows(perRow).head.head.toString
    val after    = System.currentTimeMillis()
    val alphabet = "0123456789abcdefghjkmnpqrstvwxyz"
    val millis   = id.take(10).foldLeft(0L)((t, c) => t * 32 + alphabet.indexOf(c))
    (millis >= before - 1000 && millis <= after) shouldBe true
  }

  test("write a ULID per row in Trino SQL") {
    val sql = sqlOf(perRow, DBType.Trino)
    sql shouldContain "random()"
    sql shouldContain "to_unixtime(current_timestamp)"
  }

  test("fail on a dialect with no per-row ULID") {
    for db <- Seq(DBType.Snowflake, DBType.Hive) do
      val e = intercept[WvletLangException](sqlOf(perRow, db))
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      e.getMessage shouldContain "ulid_string"
  }

end VolatileUlidTest
