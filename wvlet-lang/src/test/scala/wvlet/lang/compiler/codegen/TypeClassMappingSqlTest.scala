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
package wvlet.lang.compiler.codegen

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

/**
  * `extend X as edge[A]` and `extend X as interval[A]` let connected_components and the interval
  * operators take their columns from a mapping, given by `cast as X` or by a table named X
  */
class TypeClassMappingSqlTest extends UniTest:
  private val link =
    """extend link as edge[long] = {
      |  def edge_src = a
      |  def edge_dst = b
      |}
      |""".stripMargin

  private val jobRun =
    """extend job_run as interval[long] = {
      |  def interval_start = created_at
      |  def interval_end = created_at + elapsed
      |}
      |""".stripMargin

  private val edges = "from [[1, 2], [2, 3], [5, 6]] as e(a, b)"
  private val jobs  = "from [[1, 4], [3, 4]] as jobs(created_at, elapsed)"

  private def sql(wv: String, dbType: DBType = DBType.DuckDB): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL
      .generateSQL(unit)(using result.context)
      .linesIterator
      .filterNot(_.startsWith("--"))
      .map(_.trim)
      .mkString(" ")

  private def error(wv: String): WvletLangException = intercept[WvletLangException](sql(wv))

  test("should give connected_components the edge columns of a cast") {
    sql(s"${link}${edges}\ncast as link\napply connected_components") shouldBe
      sql(s"${edges}\napply connected_components(a, b)")
  }

  test("should keep a cast through where and order by") {
    sql(
      s"${link}${edges}\ncast as link\nwhere a > 0\norder by a\napply connected_components"
    ) shouldBe sql(s"${edges}\nwhere a > 0\norder by a\napply connected_components(a, b)")
  }

  test("should give interval operators the interval columns of a cast") {
    for op <- Seq("interval_depth", "interval_merge") do
      sql(s"${jobRun}${jobs}\ncast as job_run\napply ${op}") shouldBe
        sql(s"${jobs}\napply ${op}(created_at, created_at + elapsed)")
  }

  test("should change no SQL for a cast without an operator") {
    sql(s"${link}${edges}\ncast as link\nwhere a > 1") shouldBe sql(s"${edges}\nwhere a > 1")
  }

  test("should take the mapping of a table named like it") {
    val follows =
      """extend follows as edge[long] = {
        |  def edge_src = follower
        |  def edge_dst = followee
        |}
        |model follows = {
        |  from [[1, 2], [2, 3]] as f(follower, followee)
        |}
        |""".stripMargin
    sql(s"${follows}from follows apply connected_components") shouldContain
      "as ( select follower, followee from ("
  }

  test("should take the mapping of a named value") {
    val q =
      s"""extend jobs as interval[long] = {
         |  def interval_start = started_at
         |  def interval_end = ended_at
         |}
         |val jobs(started_at, ended_at) = [[1, 5], [3, 7]]
         |from jobs apply interval_depth""".stripMargin
    sql(q) shouldContain "started_at < ended_at"
  }

  test("should parse a qualified mapping name and match the table by its parts") {
    val q =
      """extend t as edge[long] = {
        |  def edge_src = b
        |  def edge_dst = a
        |}
        |extend s.t as edge[long] = {
        |  def edge_src = a
        |  def edge_dst = b
        |}
        |val t(a, b) = [[1, 2], [2, 3]]
        |from t apply connected_components""".stripMargin
    sql(q) shouldBe sql("val t(a, b) = [[1, 2], [2, 3]]\nfrom t apply connected_components(b, a)")
  }

  test("should end a cast's mapping at select") {
    val e = error(s"${link}${edges}\ncast as link\nselect a, b\napply connected_components")
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "cast as X before connected_components"
  }

  test("should reject a cast without a mapping") {
    error(s"${edges}\ncast as missing").statusCode shouldBe StatusCode.TYPE_CLASS_MAPPING_NOT_FOUND
  }

  test("should reject a mapping over columns the rows do not have") {
    val e = error(s"${link}from [[1, 2]] as e(x, y)\ncast as link")
    e.statusCode shouldBe StatusCode.COLUMN_NOT_FOUND
    e.getMessage shouldContain "link.edge_src uses column a"
  }

  test("should reject a mapping whose defs do not have type A") {
    val e = error(s"""extend link as edge[string] = {
         |  def edge_src = a
         |  def edge_dst = b
         |}
         |${edges}
         |cast as link""".stripMargin)
    e.statusCode shouldBe StatusCode.TYPE_ERROR
    e.getMessage shouldContain "needs string"
  }

  test("should reject a mapping with a missing or unknown member") {
    error("extend link as edge[long] = {\n  def edge_src = a\n}\nfrom [[1]] as t(a)")
      .getMessage shouldContain "needs def edge_dst"
    error("extend link as edge[long] = {\n  def edge_src = a\n  def src = b\n}\nfrom [[1]] as t(a)")
      .getMessage shouldContain "edge has no member src"
    error("extend link as graph[long] = {\n  def x = a\n}\nfrom [[1]] as t(a)")
      .getMessage shouldContain "Unknown type class 'graph'"
  }

  test("should require an orderable type for interval") {
    error(
      "extend r as interval[boolean] = {\n  def interval_start = a\n  def interval_end = a\n}\n" +
        "from [[true]] as t(a)"
    ).getMessage shouldContain "needs a type with an order"
  }

  test("should still take explicit columns") {
    sql(s"${link}${edges}\ncast as link\napply connected_components(b, a)") shouldBe
      sql(s"${edges}\napply connected_components(b, a)")
  }

end TypeClassMappingSqlTest
