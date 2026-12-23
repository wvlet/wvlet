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

/** Trino has no pivot, so a pivot becomes a group by, which needs the values of its keys */
class TrinoPivotTest extends UniTest:
  private def sql(wv: String, dbType: DBType = DBType.Trino): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    GenSQL
      .generateSQL(unit)(using result.context)
      .linesIterator
      .filterNot(_.startsWith("--"))
      .map(_.trim)
      .mkString(" ")

  private val rows = "from [[1, 'a', 10], [1, 'b', 20]] as t(id, s, k)"

  private def failure(wv: String): WvletLangException =
    val e = intercept[WvletLangException](sql(wv))
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e

  test("ask for the values of a pivot key") {
    val e = failure(s"${rows}\npivot on s\ngroup by id\nagg k.sum as total")
    e.getMessage shouldContain "pivot on s in ('a', 'b')"
    e.sourceLocation.position.line shouldBe 2
  }

  test("ask for the values of a pivot without aggregates") {
    failure(s"${rows}\npivot on s")
    failure(s"${rows}\npivot on s\ngroup by id")
  }

  test("ask for the values of each of several pivot keys") {
    failure(s"${rows}\npivot on s in ('a', 'b'), k\ngroup by id\nagg _.count")
      .getMessage shouldContain "pivot on k needs its values"
  }

  test("ask for the values of a pivot inside a query and a model") {
    failure(s"${rows}\npivot on s\ngroup by id\nagg k.sum as total\nlimit 1")
    failure(s"model m = {\n  ${rows}\n  pivot on s\n  group by id\n  agg k.sum\n}\n\nfrom m")
  }

  test("ignore a pivot in a model that the query doesn't read") {
    sql(s"model m = {\n  ${rows}\n  pivot on s\n  agg k.sum\n}\n\nselect 1 as x") shouldContain "1"
  }

  test("keep the aggregates of a pivot with values") {
    val s = sql(s"${rows}\npivot on s in ('a', 'b')\ngroup by id\nagg k.sum")
    s shouldContain "sum(if(s = 'a', k, null))"
    s shouldContain "sum(if(s = 'b', k, null))"
  }

  test("let DuckDB find the values") {
    sql(s"${rows}\npivot on s\ngroup by id\nagg k.sum as total", DBType.DuckDB) shouldContain
      "using sum(k)"
  }

end TrinoPivotTest
