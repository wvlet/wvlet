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

class TrinoStructLiteralTest extends UniTest:
  private def generateSQL(wv: String, dbType: DBType): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context)

  test("should print a struct literal as a row cast for Trino") {
    val q =
      """from [['a']] as t(s)
        |select r = {id: s}
        |""".stripMargin
    generateSQL(q, DBType.Trino).replaceAll("\\s+", " ") shouldContain
      "cast(row(s) as row(id varchar)) as r"
  }

  test("should print a struct literal with several fields for Trino") {
    val q =
      """from [['a', 1]] as t(s, n)
        |select r = {id: s, n: n}
        |""".stripMargin
    generateSQL(q, DBType.Trino).replaceAll("\\s+", " ") shouldContain
      "cast(row(s, n) as row(id varchar, n bigint)) as r"
  }

  test("should keep the type of a field whose name alone says too little for Trino") {
    def structOf(value: String): String = generateSQL(
      s"from [[1.55]] as t(d)\nselect r = {price: ${value}}",
      DBType.Trino
    ).replaceAll("\\s+", " ")
    structOf("1.55") shouldContain "row(1.55 as \"price\")"
    structOf("d * d") shouldContain "row(d * d as \"price\")"
    structOf("current_timestamp") shouldContain "as timestamp(6)) as \"price\")"
    structOf("[1, 2]") shouldContain "row(ARRAY[1, 2] as \"price\")"
    structOf("{n: 1}") shouldContain "row(cast(row(1) as row(n bigint)) as \"price\")"
    structOf("unknown_type(d)") shouldContain "row(unknown_type(d) as \"price\")"
  }

end TrinoStructLiteralTest
