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

  private val on = "pivot on s in ('a', 'b')"

  test("aggregate the rows of each value") {
    val s = sql(s"${rows}\n${on}\ngroup by id\nagg k.sum")
    s shouldContain """sum(k) filter (where s = 'a') as a"""
    s shouldContain """sum(k) filter (where s = 'b') as b"""
  }

  test("count the rows of each value") {
    sql(s"${rows}\n${on}\ngroup by id\nagg _.count") shouldContain
      "count(*) filter (where s = 'a') as a"
  }

  test("filter each aggregate call of a function") {
    val s = sql(s"${rows}\n${on}\ngroup by id\nagg k.string_agg(')')")
    s shouldContain "array_join(array_agg(k) filter (where (k is not null) and (s = 'a')),')')"
    sql(s"${rows}\n${on}\ngroup by id\nagg k.skewness")
      .split("filter \\(where s = 'a'\\)")
      .length shouldBe 7
  }

  test("filter each aggregate of an expression") {
    sql(s"${rows}\n${on}\ngroup by id\nagg k.sum / _.count") shouldContain
      "sum(k) filter (where s = 'a') / count(*) filter (where s = 'a')"
  }

  test("filter an aggregate passed to another one") {
    sql(s"${rows}\n${on}\ngroup by id\nagg k.string_agg(s.max)") shouldContain
      "array_join(array_agg(k) filter (where (k is not null) and (s = 'a')),max(s) filter (where s = 'a'))"
  }

  test("extend the FILTER clause of a function") {
    val nulls = "def null_count(x: long): long = sql\"count(*) filter (where ${x} is null)\""
    val s     = sql(s"${nulls}\n${rows}\n${on}\ngroup by id\nagg null_count(k)")
    s shouldContain "count(*) filter (where (k is null) and (s = 'a'))"
    // Beside a call without a clause, in capitals, and with parentheses in the condition
    val two =
      "def two(x: long): long = sql\"sum(${x}) FILTER ( WHERE (${x} + 1) > 2 or ${x} = 0) + max(${x})\""
    sql(s"${two}\n${rows}\n${on}\ngroup by id\nagg two(k)") shouldContain
      "sum(k) FILTER ( WHERE ((k + 1) > 2 or k = 0) and (s = 'a')) + max(k) filter (where s = 'a')"
  }

  test("find the rows whose pivot key is NULL") {
    sql(s"${rows}\npivot on s in ('a', null)\ngroup by id\nagg k.sum") shouldContain
      "sum(k) filter (where s is null) as \"null\""
  }

  test("filter the aggregates of an input whose columns are unknown") {
    val s = sql(
      s"from sql\"select 1 as id, 'a' as s, 2 as k\"\n${on}\ngroup by id\nagg k.sum, _.count"
    )
    s shouldContain "sum(k) filter (where s = 'a')"
    s shouldContain "count(*) filter (where s = 'a')"
  }

  test("need a group by over an input whose columns are unknown") {
    val input = "from sql\"select 1 as id, 'a' as s, 2 as k\""
    Seq(input, s"${input}\nselect *", s"${input}\nselect *, 1 as x").foreach { q =>
      failure(s"${q}\n${on}\nagg k.sum").getMessage shouldContain "needs a group by"
    }
  }

  test("append the names of the aggregates") {
    val s = sql(s"${rows}\n${on}\ngroup by id\nagg k.sum as total, k.max, _.count")
    s shouldContain "sum(k) filter (where s = 'a') as a_total"
    s shouldContain "max(k) filter (where s = 'a') as \"a_max(k)\""
    s shouldContain "count(*) filter (where s = 'b') as \"b_count_star()\""
  }

  test("pivot several keys on the combinations of their values") {
    val s = sql(s"${rows}\n${on}, k in (10, 20)\ngroup by id\nagg _.count as n")
    s shouldContain "count(*) filter (where s = 'a' and k = 10) as a_10_n"
    s shouldContain "count(*) filter (where s = 'b' and k = 20) as b_20_n"
  }

  test("group by the columns that the pivot doesn't read") {
    val s = sql(s"${rows}\n${on}\nagg k.sum")
    s shouldContain "select id, sum(k)"
    s shouldContain "group by id"
    s shouldNotContain "group by id, k"
    sql(s"${rows}\n${on}\nagg t.k.sum") shouldNotContain "group by id, k"
  }

  test("name a grouping key") {
    sql(s"${rows}\n${on}\ngroup by id as g\nagg k.sum") shouldContain "select id as g, "
  }

  test("let DuckDB find the values") {
    sql(s"${rows}\npivot on s\ngroup by id\nagg k.sum as total", DBType.DuckDB) shouldContain
      "using sum(k)"
  }

end TrinoPivotTest
