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
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.parser.SqlParser
import wvlet.lang.compiler.parser.WvletParser
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

/**
  * Quoting and escaping edge cases in generated SQL: identifiers with embedded double quotes
  * (#1697) and multi-line string literals (#1698)
  */
class SqlQuotingTest extends UniTest:

  private def generateSQL(wv: String, dbType: DBType = DBType.DuckDB): String =
    val unit      = CompilationUnit.fromWvletString(wv)
    val plan      = WvletParser(unit).parse()
    val generator = SqlGenerator(CodeFormatterConfig(sqlDBType = dbType))
    generator.print(plan)

  test("escape embedded double quotes in quoted identifiers") {
    val sql = generateSQL("select 1 as `my\"col`")
    sql shouldContain "\"my\"\"col\""
  }

  test("keep plain quoted identifiers unchanged") {
    val sql = generateSQL("select 1 as `group by`")
    sql shouldContain "\"group by\""
  }

  test("preserve newlines of triple-quoted strings via chr(10)") {
    val sql = generateSQL("select \"\"\"hello\nworld\"\"\" as greeting")
    sql shouldContain "'hello' || chr(10) || 'world'"
  }

  test("preserve trailing newlines of triple-quoted strings") {
    val sql = generateSQL("select \"\"\"hello\n\"\"\" as greeting")
    sql shouldContain "'hello' || chr(10) || ''"
  }

  private def reprint(sql: String, dbType: DBType = DBType.DuckDB): String =
    val plan = SqlParser(CompilationUnit.fromSqlString(sql)).parse()
    SqlGenerator(CodeFormatterConfig(sqlDBType = dbType)).print(plan).replaceAll("\\s+", " ").trim

  private val quotedNames = List(
    "select t.\"x.y\" as \"p.q\" from t",
    "select \"*\" from \"s\"\"1\".\"t.u\"",
    "select \"\"\"a\"\"\" from (values (1)) as t(\"\"\"a\"\"\")",
    "select \"a.b\" from (values (1)) as t(\"a.b\")",
    "create table \"a.b\"(\"c.d\" int, \"e\"\"f\" int)"
  )

  test("print quoted names of SQL as they were written") {
    for
      sql    <- quotedNames
      dbType <- List(DBType.DuckDB, DBType.Trino)
    do
      reprint(sql, dbType) shouldBe sql
  }

  test("read names in backquotes, and print them in the quotes of the dialect") {
    val sql = "select t.`a``b` as `x.y` from t"
    reprint(sql) shouldBe "select t.\"a`b\" as \"x.y\" from t"
    reprint(sql, DBType.Hive) shouldBe sql
  }

  test("read a quoted key of a SQL map as a column") {
    for name <- List("k", "x.y") do
      reprint(s"select map {\"${name}\": 1} from t") shouldContain s"{\"${name}\": 1}"
  }

  test("keep quoted names in the flow form of a SQL query") {
    for sql <- quotedNames.init do
      val flow = WvletGenerator().print(SqlParser(CompilationUnit.fromSqlString(sql)).parse())
      val back = WvletParser(CompilationUnit.fromWvletString(flow)).parse()
      val out  = SqlGenerator(CodeFormatterConfig(sqlDBType = DBType.DuckDB)).print(back)
      "\"[^ ,()]*\"".r.findAllIn(sql).toSet.filterNot(out.contains) shouldBe Set.empty
  }

  test("should quote an updated column only when the query does, unless it isn't a plain name") {
    def update(column: String): String =
      val unit   = CompilationUnit.fromWvletString(s"from t where id = 1 update ${column} = 'x'")
      val result = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Snowflake))
        .compileSingleUnit(unit)
      GenSQL.generateSQL(unit)(using result.context)
    update("status") shouldContain "set status = 'x'"
    update("name") shouldContain "set name = 'x'"
    update("`Order`") shouldContain "set \"Order\" = 'x'"
    update("`a b`") shouldContain "set \"a b\" = 'x'"
  }

end SqlQuotingTest
