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
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL

/** The values of `val t(id: int) = [...]` have the declared types */
class ValTableTypesTest extends UniTest:

  private def sqlOf(tpe: String, value: String, dbType: DBType = DBType.DuckDB): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("spec/empty"), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(s"val t(x: ${tpe}) = [[${value}]]\nfrom t")
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context).toLowerCase

  test("convert a constant to the declared type") {
    List(
      ("int", "10", "(10)"),
      ("int", "-10", "(-10)"),
      ("int", "'10'", "(10)"),
      ("int", "' -7 '", "(-7)"),
      ("int", "2.0", "(2)"),
      ("long", "1", "(cast(1 as bigint))"),
      ("long", "3000000000", "(3000000000)"),
      ("double", "1", "(cast(1 as double))"),
      ("double", "'nan'", "(cast('nan' as double))"),
      ("string", "10", "('10')"),
      ("string", "1.50", "('1.50')"),
      ("boolean", "'TRUE'", "(true)"),
      ("decimal[5,2]", "'1.5'", "(cast('1.5' as decimal(5,2)))"),
      ("date", "'2024-02-29'", "(cast('2024-02-29' as date))"),
      ("timestamp", "'2024-02-29'", "(cast('2024-02-29 00:00:00' as timestamp))"),
      ("timestamp", "'2024-02-29T01:02'", "(cast('2024-02-29 01:02:00' as timestamp))"),
      ("timestamp", "'2024-01-01 00:00:00.123456000'", "'2024-01-01 00:00:00.123456000'"),
      (
        "timestamptz",
        "'2024-01-01 10:00:00+09:00'",
        "(cast('2024-01-01 10:00:00+09:00' as timestamp with time zone))"
      ),
      (
        "timestamptz",
        "'2024-01-01 10:00 America/New_York'",
        "(cast('2024-01-01 10:00:00 america/new_york' as timestamp with time zone))"
      ),
      ("decimal[5,2]", "1.1f", "(cast('1.1' as decimal(5,2)))"),
      ("string", "1.5f", "('1.5')"),
      ("int", "null", "(cast(null as int))"),
      ("int", "1 + 1", "(cast(1 + 1 as int))"),
      ("array[string]", "[1, 'a']", "(['1', 'a'])")
    ).foreach { (tpe, value, expected) =>
      sqlOf(tpe, value) shouldContain expected
    }
    sqlOf("float", "1.5", DBType.Trino) shouldContain "cast(1.5 as real)"
    sqlOf("array[string]", "null", DBType.Hive) shouldContain "cast(null as array<string>)"
  }

  test("report a constant that has no value of the declared type") {
    List(
      ("int", "'ten'", "Cannot convert 'ten' to int in column x"),
      ("int", "1.5", "Cannot convert 1.5 to int in column x"),
      ("int", "3000000000", "Cannot convert 3000000000 to int"),
      ("int", "''", "Cannot convert '' to int"),
      ("int", "true", "Cannot convert true to int"),
      ("int", "[1]", "Cannot convert an array to int"),
      ("byte", "200", "Cannot convert 200 to byte"),
      ("double", "'1.5x'", "Cannot convert '1.5x' to double"),
      ("boolean", "1", "Cannot convert 1 to boolean"),
      ("decimal[5,2]", "1.255", "Cannot convert 1.255 to decimal(5,2)"),
      ("decimal[5,2]", "1000", "Cannot convert 1000 to decimal(5,2)"),
      ("date", "'2023-02-29'", "Cannot convert '2023-02-29' to date"),
      ("date", "20240229", "Cannot convert 20240229 to date"),
      ("timestamp", "'2024-02-29 25:00:00'", "Cannot convert '2024-02-29 25:00:00' to timestamp"),
      ("timestamp", "'2024-02-29 10:00:00+09:00'", "Cannot convert '2024-02-29 10:00:00+09:00'"),
      (
        "timestamp",
        "'2024-02-29 10:00:00.1234567'",
        "Cannot convert '2024-02-29 10:00:00.1234567'"
      ),
      ("timestamptz", "'2024-02-29 10:00:5'", "Cannot convert '2024-02-29 10:00:5' to timestamp"),
      ("timestamp[3]", "'2024-02-29 10:00:00.1234'", "to timestamp(3) in column x"),
      ("float", "1e300", "Cannot convert 1e300 to float"),
      ("array[int]", "[1, 'a']", "Cannot convert 'a' to array(int) in column x")
    ).foreach { (tpe, value, message) =>
      val e = intercept[WvletLangException](sqlOf(tpe, value))
      e.statusCode shouldBe StatusCode.TYPE_ERROR
      e.getMessage shouldContain message
    }
  }

  test("keep the values of columns without a type, and of types without a conversion") {
    List("any", "json", "uuid").foreach { tpe =>
      sqlOf(tpe, "'a'") shouldContain "('a')"
    }
  }

end ValTableTypesTest
