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
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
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
    for (t, expected) <- Seq(
        DBType.DuckDB    -> "interval '7 days'",
        DBType.Snowflake -> "interval '7 days'",
        DBType.Trino     -> "interval '7' day",
        DBType.Hive      -> "interval '7' day"
      )
    do
      val sql = wvletToSQL("from [[1]] as t(x)\nselect current_date - '7 days':duration as d", t)
      sql shouldContain expected
      sql shouldNotContain "duration"
  }

  test("should generate a single-unit INTERVAL for Trino") {
    for (text, expected) <- Seq(
        "1 year"          -> "interval '1' year",
        "1 year 2 months" -> "interval '14' month",
        "2 quarters"      -> "interval '6' month",
        "2 weeks"         -> "interval '14' day",
        "-3 hours"        -> "interval '-3' hour",
        "1 day 2 hours"   -> "interval '26' hour",
        "1.5 hours"       -> "interval '90' minute",
        "1.5 seconds"     -> "interval '1.5' second",
        "0.5 years"       -> "interval '6' month",
        "1 day"           -> "interval '1' day"
      )
    do
      wvletToSQL(s"select '${text}':duration as d", DBType.Trino) shouldContain expected
  }

  test("should refuse a duration that no single INTERVAL of Trino or Hive holds") {
    for
      t    <- List(DBType.Trino, DBType.Hive)
      text <- List("1 month 2 days", "2 days 03:00:00", "0.5 months")
    do
      val e = intercept[WvletLangException] {
        wvletToSQL(s"select '${text}':duration as d", t)
      }
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      e.getMessage shouldContain "one by one"
      wvletToSQL(s"select '${text}':duration as d", DBType.DuckDB) shouldContain text
  }

  test("should separate the units of an INTERVAL with commas for Snowflake") {
    wvletToSQL("select '1 year 2 months':duration as d", DBType.Snowflake) shouldContain
      "interval '1 year, 2 months'"
  }

  test("should convert SQL interval literals to Wvlet and back to SQL") {
    for (literal, wvlet, duckdb, trino) <- Seq(
        ("interval '90' day", "'90 days'", "'90 days'", "'90' day"),
        ("interval 1 days", "'1 day'", "'1 day'", "'1' day"),
        ("interval - '1' month", "'-1 month'", "'-1 month'", "'-1' month"),
        ("interval '-3' month", "'-3 months'", "'-3 months'", "'-3' month"),
        ("interval - '-3' month", "'3 months'", "'3 months'", "'3' month"),
        ("interval '1.5' second", "'1.5 seconds'", "'1.5 seconds'", "'1.5' second"),
        ("interval '1-2' year to month", "'1 year 2 months'", "'1 year 2 months'", "'14' month"),
        (
          "interval -'1-2' year to month",
          "'-1 year -2 months'",
          "'-1 year -2 months'",
          "'-14' month"
        ),
        (
          "interval '2 03:04:05.5' day to second",
          "'2 days 3 hours 4 minutes 5.5 seconds'",
          "'2 days 3 hours 4 minutes 5.5 seconds'",
          "'183845.5' second"
        ),
        (
          "interval '1:30' hour to minute",
          "'1 hour 30 minutes'",
          "'1 hour 30 minutes'",
          "'90' minute"
        ),
        ("interval '1 week 2 days'", "'1 week 2 days'", "'1 week 2 days'", "'9' day")
      )
    do
      val wv = sqlToWvlet(s"select ${literal} as d")
      wv shouldContain s"${wvlet}:duration"
      wvletToSQL(wv, DBType.DuckDB) shouldContain s"interval ${duckdb}"
      wvletToSQL(wv, DBType.Trino) shouldContain s"interval ${trino}"
  }

  test("should reject a SQL interval that is not a duration") {
    for literal <- Seq("interval 'x' day", "interval '1' epoch", "interval '1:2' year to month") do
      intercept[WvletLangException](sqlToWvlet(s"select ${literal} as d")).getMessage shouldContain
        "can't be converted to Wvlet"
  }

  test("should print a SQL interval literal for each dialect") {
    def print(sql: String, dbType: DBType): String =
      val plan = SqlParser(CompilationUnit.fromSqlString(sql)).parse()
      SqlGenerator(CodeFormatterConfig(sqlDBType = dbType)).print(plan)
    val yearToMonth = "select interval - '1-2' year to month as d"
    print(yearToMonth, DBType.Trino) shouldContain "interval - '1-2' year to month"
    print(yearToMonth, DBType.DuckDB) shouldContain "interval '-1 year -2 months'"
    print("select interval - '1' day as d", DBType.DuckDB) shouldContain "interval '-1 day'"
  }

  test("should keep INTERVAL in casts to duration") {
    val sql = wvletToSQL("from [['1 day']] as t(x)\nselect x::duration as d", DBType.Trino)
    sql shouldContain "as interval)"
  }

  test("should cast only the text of a duration on Trino and Hive") {
    def compile(wv: String, dbType: DBType): String =
      val unit   = CompilationUnit.fromWvletString(wv)
      val result = Compiler(CompilerOptions(workEnv = WorkEnv("target"), dbType = dbType))
        .compileSingleUnit(unit)
      result.reportAllErrors
      GenSQL.generateSQL(unit)(using result.context)
    for t <- List(DBType.Trino, DBType.Hive) do
      compile("select '2 days'::duration as d", t) shouldContain "interval '2' day"
      intercept[WvletLangException](compile("from [['1 day']] as t(x)\nselect x::duration as d", t))
        .statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should print a SQL interval literal as a Wvlet duration literal") {
    val wv = sqlToWvlet("select current_date - interval '1' day")
    wv shouldContain "'1 day':duration"
    wv shouldNotContain "interval"
  }

end DurationTypeTest
