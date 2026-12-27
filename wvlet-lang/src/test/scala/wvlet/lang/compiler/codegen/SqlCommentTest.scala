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

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

class SqlCommentTest extends UniTest:

  private def sqlOf(unit: CompilationUnit, dbType: DBType): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val result   = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    GenSQL.generateSQL(unit)(using
      result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    )

  private val dbTypes = Seq(DBType.DuckDB, DBType.Trino, DBType.Snowflake)

  test("should keep the comments of a query out of its SQL") {
    val queries = Seq(
      "---\n*/ select secret /*\n---\nfrom [[1]] as t(x)",
      "/* /* secret */ from [[1]] as t(x)",
      "-- secret\nfrom [[1]] as t(x)\nselect x -- secret",
      "from [[1]] as t(x)\n---\n*/ secret /*\n---\nselect x",
      "---\nsecret\n---\nfrom [[1]] as t(x)\ntest _.size should be 1"
    )
    for
      q      <- queries
      dbType <- dbTypes
    do
      val sql = GenSQL.withoutHeader(sqlOf(CompilationUnit.fromWvletString(q), dbType))
      sql shouldNotContain "secret"
      sql shouldNotContain "/*"
      sql shouldNotContain "*/"
      sql shouldNotContain "--"
  }

  test("should keep the comments of a SQL query out of its SQL") {
    for dbType <- dbTypes do
      val unit = CompilationUnit.fromSqlString("/* /* secret */ select 1 -- secret\n")
      sqlOf(unit, dbType) shouldNotContain "secret"
  }

  test("should not let the name of a file end the header") {
    val unit = CompilationUnit(
      SourceFile.fromString("a\nselect secret --.wv", "from [[1]] as t(x)")
    )
    sqlOf(unit, DBType.DuckDB).linesIterator.filter(_.contains("secret")).toSeq match
      case Seq(line) =>
        line.startsWith("-- wvlet ") shouldBe true
      case other =>
        fail(s"The name is not on one line: ${other}")
  }

  test("should not let a text end a line comment") {
    for br <- Seq("\n", "\r", "\r\n", "\u000b", "\u000c", "\u0085", "\u2028", "\u2029") do
      val comment = SqlComment.line(s"src=a${br}drop table t")
      comment.startsWith("-- src=a ") shouldBe true
      comment shouldNotContain br
  }

end SqlCommentTest
