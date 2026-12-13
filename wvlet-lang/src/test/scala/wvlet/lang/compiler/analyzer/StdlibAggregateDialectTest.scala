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
package wvlet.lang.compiler.analyzer

import wvlet.uni.test.UniTest
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL

/** Generated SQL of stdlib aggregates whose variants differ by engine */
class StdlibAggregateDialectTest extends UniTest:
  private def generateSQL(wv: String, dbType: DBType): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context)

  private val mapAgg = "from [['a', 1]] as kv(k, v)\ngroup by 'all'\nagg k.map_agg(v) as m\n"

  test("build map_agg from key and value lists without NULL keys on DuckDB") {
    generateSQL(mapAgg, DBType.DuckDB) shouldContain
      "map(list(k) filter (where k is not null), list(v) filter (where k is not null)) as m"
  }

  test("use Trino's map_agg") {
    generateSQL(mapAgg, DBType.Trino) shouldContain "map_agg(k, v) as m"
  }

  private val ordered =
    "from [['a', 1]] as ev(item, ts)\ngroup by 'all'\nagg item.to_array(ts) as items\n"

  test("order to_array inside the call on DuckDB, Trino, and BigQuery") {
    generateSQL(ordered, DBType.DuckDB) shouldContain "array_agg(item order by ts) as items"
    generateSQL(ordered, DBType.Trino) shouldContain "array_agg(item order by ts) as items"
    generateSQL(ordered, DBType.BigQuery) shouldContain "array_agg(item order by ts) as items"
  }

  test("order to_array with WITHIN GROUP on Snowflake") {
    generateSQL(ordered, DBType.Snowflake) shouldContain
      "array_agg(item) within group (order by ts) as items"
  }

  private val numbers = "from [[1500], [3000]] as t(n)\n"

  test("chain a numeric method after an aggregation without group by") {
    generateSQL(s"${numbers}agg n.sum.sqrt as a", DBType.DuckDB) shouldContain "sqrt(sum(n)) as a"
    generateSQL(s"${numbers}agg (n * 2).sum.sqrt as a", DBType.DuckDB) shouldContain
      "sqrt(sum((n * 2))) as a"
    generateSQL(s"${numbers}agg n.max.power(2) as a", DBType.Trino) shouldContain
      "power(max(n),2) as a"
    generateSQL(s"${numbers}agg n.sum.round(1) as a", DBType.DuckDB) shouldContain
      "round(sum(n),1) as a"
    generateSQL(s"${numbers}agg n.avg.round(1) as a", DBType.DuckDB) shouldContain
      "round(avg(n),1) as a"
  }

  test("keep the aggregated type in the next stage") {
    generateSQL(s"${numbers}agg n.sum as s\nselect s.sqrt as a", DBType.DuckDB) shouldContain
      "sqrt(s) as a"
  }

  test("chain a string method after an aggregation without group by") {
    generateSQL("from [['b'], ['a']] as t(s)\nagg s.max.upper as a", DBType.DuckDB) shouldContain
      "upper(max(s)) as a"
  }

  test("keep the type of an aggregated unit value") {
    val unit =
      """trait my_unit = {
        |  def show: string = sql"concat(cast(${this} as varchar), 'u')"
        |}
        |trait numeric = {
        |  def my_unit: my_unit = sql"${this}"
        |}
        |""".stripMargin
    generateSQL(s"${unit}${numbers}agg n.my_unit.sum.show as a", DBType.DuckDB) shouldContain
      "concat(cast(sum(n) as varchar), 'u') as a"
    generateSQL(s"${unit}${numbers}agg n.sum.my_unit.show as a", DBType.DuckDB) shouldContain
      "concat(cast(sum(n) as varchar), 'u') as a"
  }

  test("type a fractional aggregation of integers as double") {
    generateSQL(s"${numbers}agg n.avg.from_unixtime as a", DBType.DuckDB) shouldContain
      "make_timestamp(cast(avg(n) * 1000000 as bigint)) as a"
    generateSQL(s"${numbers}agg n.avg.truncate as a", DBType.DuckDB) shouldContain
      "trunc(avg(n)) as a"
  }

  test("chain a date method after an aggregation of dates without group by") {
    val dates =
      "from [['2024-03-01'], ['2025-07-04']] as t(s)\nselect s.to_date as d, s.to_timestamp as ts\n"
    val sql = generateSQL(s"${dates}agg d.max.year as y, ts.min.month as m", DBType.DuckDB)
    sql shouldNotContain ".year"
    sql shouldNotContain ".month"
  }

  test("report no type mismatch for a difference of aggregated timestamps or dates") {
    Seq("to_timestamp", "to_date").foreach { f =>
      val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
      val unit     = CompilationUnit.fromWvletString(
        s"from [['2024-01-01']] as t(s)\nselect s.${f} as x\nagg x.max - x.min as d"
      )
      compiler.compileSingleUnit(unit)
      unit.typerErrors shouldBe Nil
    }
  }

end StdlibAggregateDialectTest
