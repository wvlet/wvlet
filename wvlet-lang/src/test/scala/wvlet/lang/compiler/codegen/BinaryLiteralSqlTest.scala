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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.BinaryLiteral
import wvlet.lang.model.expr.GenericLiteral
import wvlet.lang.model.plan.LogicalPlan
import wvlet.uni.test.UniTest

/** SQL's `X'4142'` is binary, not a literal of a type named X */
class BinaryLiteralSqlTest extends UniTest:

  private def parse(sql: String): LogicalPlan = ParserPhase.parseOnly(
    CompilationUnit.fromSqlString(sql)
  )

  private def printed(sql: String, dbType: DBType): String = SqlGenerator(
    CodeFormatterConfig(sqlDBType = dbType)
  ).print(parse(sql))

  test("should parse hex digits as binary") {
    val types = List.newBuilder[(String, DataType)]
    parse("select X'4142' as a, x'' as b").traverseExpressions { case b: BinaryLiteral =>
      types += b.hex -> b.dataType
    }
    types.result().distinct shouldBe List("4142" -> DataType.BinaryType, "" -> DataType.BinaryType)
  }

  test("should print a binary literal for each dialect and as flow") {
    for db <- Seq(DBType.DuckDB, DBType.Trino, DBType.Snowflake) do
      printed("select x'4a4B' as a", db) shouldContain "X'4a4B'"
    printed("select X'4142' as a", DBType.Hive) shouldContain "unhex('4142')"
    WvletGenerator().print(parse("select X'4142' as a")) shouldContain "from_hex('4142')"
  }

  test("should reject an odd number of digits and other characters") {
    for sql <- Seq("select X'F'", "select X'GG'", "select X'4 1'") do
      intercept[WvletLangException](parse(sql)).getMessage shouldContain "hexadecimal digits"
  }

  test("should read a national string as a plain one") {
    printed("select N'abc' as a, n'it''s' as b", DBType.DuckDB) shouldContain
      "'abc' as a, 'it''s' as b"
  }

  test("should keep a type or an alias named x") {
    var generic = 0
    parse("select x 'a', y.x from y").traverseExpressions { case _: GenericLiteral =>
      generic += 1
    }
    (generic > 0) shouldBe true
  }

end BinaryLiteralSqlTest
