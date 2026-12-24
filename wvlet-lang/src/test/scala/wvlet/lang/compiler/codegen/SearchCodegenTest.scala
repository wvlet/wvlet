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
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

/** `search` has no SQL form, and is a partial query name that users may define themselves */
class SearchCodegenTest extends UniTest:
  private val docs = "from [['a b', 1]] as docs(body, n)"

  private def compile(wv: String, dbType: DBType): (CompilationUnit, Context) =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    (unit, result.context)

  private def sql(wv: String, dbType: DBType): String =
    val (unit, ctx) = compile(wv, dbType)
    GenSQL.generateSQL(unit)(using ctx)

  test("should fail to compile to the SQL of other engines") {
    for dbType <- Seq(DBType.DuckDB, DBType.Trino, DBType.Snowflake, DBType.Hive) do
      val e = intercept[WvletLangException] {
        sql(s"${docs}\napply search('a', body)", dbType)
      }
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      e.getMessage shouldContain "search runs only on the Wvlet engine"
      e.getMessage shouldContain ":2:"
  }

  test("should run a partial query of the same name instead") {
    val q = sql(
      s"def search(w: string) = where body = w\n${docs}\napply search('a b')",
      DBType.DuckDB
    )
    q shouldContain "body = 'a b'"
  }

  test("should print a search as Wvlet that compiles to the same search") {
    val q                         = s"${docs}\napply search('a', body, tokenizer = 'trigrams')"
    def print(wv: String): String =
      val (unit, ctx) = compile(wv, DBType.Wvlet)
      WvletGenerator()(using ctx).print(unit.resolvedPlan)
    val printed = print(q)
    printed shouldContain "search('a', body, tokenizer = 'trigrams')"
    print(printed) shouldBe printed
  }

end SearchCodegenTest
