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

import wvlet.uni.test.UniTest
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.parser.DataTypeParser
import wvlet.lang.compiler.parser.SqlParser
import wvlet.lang.compiler.parser.WvletParser
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.ArrayType
import wvlet.lang.model.DataType.DurationType

/**
  * Wvlet's duration type is SQL's INTERVAL: Wvlet sources write `duration`, engine and SQL type
  * names say `interval`, and generated SQL keeps INTERVAL
  */
class DurationTypeTest extends UniTest:

  private def wvletToSQL(wv: String, dbType: DBType): String =
    val plan = WvletParser(CompilationUnit.fromWvletString(wv)).parse()
    SqlGenerator(CodeFormatterConfig(sqlDBType = dbType)).print(plan).replaceAll("\\s+", " ")

  private def sqlToWvlet(sql: String): String =
    val plan = SqlParser(CompilationUnit.fromSqlString(sql)).parse()
    WvletGenerator().print(plan)

  test("should read SQL interval type names as duration") {
    DataType.parse("interval") shouldBe DurationType
    DataType.parse("INTERVAL") shouldBe DurationType
    DataType.parse("interval day to second") shouldBe DurationType
    DataType.parse("interval[]") shouldBe ArrayType(DurationType)
    DataType.parse("array(interval)") shouldBe ArrayType(DurationType)
    DataType.parse("duration") shouldBe DurationType
  }

  test("should print duration in Wvlet and interval in SQL") {
    DurationType.typeDescription shouldBe "duration"
    DurationType.wvExpr shouldBe "duration"
    DurationType.sqlExpr shouldBe "interval"
    DataType.toSQLType(DurationType, DBType.Trino) shouldBe "interval"
  }

  test("should not treat interval as a type name in Wvlet sources") {
    DataTypeParser.parse("duration", Nil) shouldBe DurationType
    DataTypeParser.parse("interval", Nil) shouldNotBe DurationType
    DataTypeParser.parseWvlet("interval") shouldNotBe DurationType
  }

  test("should generate INTERVAL for a duration literal in every dialect") {
    for t <- Seq(DBType.DuckDB, DBType.Trino, DBType.Snowflake, DBType.Hive) do
      val sql = wvletToSQL("from [[1]] as t(x)\nselect current_date - '7 days':duration as d", t)
      sql shouldContain "interval '7 days'"
      sql shouldNotContain "duration"
  }

  test("should keep INTERVAL in casts to duration") {
    val sql = wvletToSQL("from [['1 day']] as t(x)\nselect x::duration as d", DBType.Trino)
    sql shouldContain "as interval)"
  }

  test("should print a SQL interval literal as a Wvlet duration literal") {
    val wv = sqlToWvlet("select current_date - interval '1' day")
    wv shouldContain ":duration"
    wv shouldNotContain "interval"
  }

end DurationTypeTest
