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
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv

class TrinoCastTypeTest extends UniTest:
  private def generateSQL(wv: String, dbType: DBType): String = generate(
    CompilationUnit.fromWvletString(wv),
    dbType
  )

  private def generate(unit: CompilationUnit, dbType: DBType): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val result   = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context)

  test("should print varchar for string inside nested cast types on Trino") {
    val q =
      """from [[1]] as t(x)
        |select a = [x]::array[string], n = [x]::map[string, string], s = x::string
        |""".stripMargin
    val trino = generateSQL(q, DBType.Trino).replaceAll("\\s+", " ")
    trino shouldContain "as array(varchar))"
    trino shouldContain "as map(varchar,varchar))"
    trino shouldContain "as varchar) as s"
    trino shouldNotContain "string"
  }

  test("should keep string in nested cast types for other engines") {
    val q =
      """from [[1]] as t(x)
        |select a = [x]::array[string]
        |""".stripMargin
    generateSQL(q, DBType.DuckDB).replaceAll("\\s+", " ") shouldContain "as string[])"
  }

  test("should keep a row field named string on Trino") {
    val q = "select cast(row(1, 'a') as row(string bigint, s string))"
    val trino =
      generate(CompilationUnit.fromSqlString(q), DBType.Trino).replaceAll("\\s+", " ")
    trino shouldContain "row(string bigint, s varchar)"
  }

  test("should convert string only in type positions") {
    SqlGenerator.stringToVarchar("array(string)") shouldBe "array(varchar)"
    SqlGenerator.stringToVarchar("map(string,string)") shouldBe "map(varchar,varchar)"
    SqlGenerator.stringToVarchar("row(s string)") shouldBe "row(s varchar)"
    SqlGenerator.stringToVarchar("row(string bigint)") shouldBe "row(string bigint)"
    SqlGenerator.stringToVarchar("row(\"string\" string)") shouldBe "row(\"string\" varchar)"
    SqlGenerator.stringToVarchar("row(my_string bigint, string_x string)") shouldBe
      "row(my_string bigint, string_x varchar)"
    SqlGenerator.stringToVarchar("bigint") shouldBe "bigint"
  }
