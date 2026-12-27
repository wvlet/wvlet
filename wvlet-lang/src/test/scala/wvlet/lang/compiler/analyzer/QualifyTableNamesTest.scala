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

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.test.UniTest

class QualifyTableNamesTest extends UniTest:

  private def sqlOf(
      dbType: DBType,
      text: String,
      connectionSchema: Option[String],
      isSQL: Boolean = false,
      catalog: Option[String] = None
  ): String =
    val c = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    c.setDefaultSchema("mine")
    connectionSchema.foreach { s =>
      c.setConnectionSchema(s)
      c.useSchema("mine", catalog)
    }
    val unit =
      if isSQL then
        CompilationUnit.fromSqlString(text)
      else
        CompilationUnit.fromWvletString(text)
    val result = c.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    val ctx = result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    GenSQL.withoutHeader(GenSQL.generateSQL(unit)(using ctx))

  private val dbTypes = Seq(DBType.DuckDB, DBType.Trino, DBType.Snowflake)

  private val queries = Seq(
    "from t",
    "from t where id in (from t select id)",
    "from t join t as b on t.id = b.id",
    "with x as { from t }\nfrom x",
    "from [[1]] as v(id) save to t",
    "from [[1]] as v(id) append to t",
    "from t where id = 1 delete",
    "drop table t",
    "rename table t to u"
  )

  test("should write the chosen schema into names without one") {
    for
      dbType <- dbTypes
      q      <- queries
    do
      val sql = sqlOf(dbType, q, Some("main"))
      debug(s"${dbType}: ${sql}")
      sql shouldContain "mine.t"
      // No name is left for the connection to look up
      s"(from|table|into|exists|join) t\\b".r.findFirstIn(sql) shouldBe None
  }

  test("should write the chosen schema into the statements of SQL") {
    for q <- Seq(
        "insert into t values (1)",
        "delete from t where id = 1",
        "create table t as select 1 as id",
        "create view t as select 1 as id"
      )
    do
      sqlOf(DBType.DuckDB, q, Some("main"), isSQL = true) shouldContain "mine.t"
  }

  test("should leave the names that a query defines itself, and names with a schema") {
    for dbType <- dbTypes do
      sqlOf(dbType, "with x as { from t }\nfrom x", Some("main")) shouldNotContain "mine.x"
      sqlOf(dbType, "from other.t", Some("main")) shouldNotContain "mine"
  }

  test("should leave names alone when the connection looks them up in the chosen schema") {
    for
      dbType <- dbTypes
      // An append to a new table always writes the schema
      q      <- queries.filterNot(_.contains("append"))
      schema <- Seq(None, Some("mine"), Some("MINE"))
    do
      sqlOf(dbType, q, schema) shouldNotContain "mine"
  }

  test("should write the chosen catalog too when the connection has another one") {
    for dbType <- Seq(DBType.Trino, DBType.Snowflake) do
      sqlOf(dbType, "from t", Some("main"), catalog = Some("c2")) shouldContain "c2.mine.t"
      sqlOf(dbType, "from t", Some("mine"), catalog = Some("c2")) shouldContain "c2.mine.t"
      sqlOf(dbType, "from s.t", Some("main"), catalog = Some("c2")) shouldContain "c2.s.t"
      sqlOf(dbType, "drop table s.t", Some("main"), catalog = Some("c2")) shouldContain "c2.s.t"
      sqlOf(dbType, "from c3.s.t", Some("main"), catalog = Some("c2")) shouldNotContain "c2"
  }

  test("should follow use schema through a script") {
    sqlOf(DBType.DuckDB, "use schema main\ndrop table t", Some("main")) shouldContain "main.t"
    sqlOf(DBType.DuckDB, "drop table t\nuse schema other", Some("main")) shouldContain "mine.t"
    sqlOf(DBType.DuckDB, "use connector c\ndrop table t", Some("main")) shouldNotContain "mine"
  }

  test("should leave a name alone only where the query defines it") {
    val sql = sqlOf(DBType.DuckDB, "with t as { from t }\nfrom t", Some("main"))
    "mine.t".r.findAllIn(sql).size shouldBe 1
    val script = sqlOf(DBType.DuckDB, "with t as { from x }\nfrom t\n\nfrom t", Some("main"))
    script shouldContain "mine.x"
    script shouldContain "mine.t"
    val model = "model g = { from orders }\nmodel f(tbl: any) = { from tbl }\nfrom f(g)"
    sqlOf(DBType.DuckDB, model, Some("main")) shouldContain "mine.orders"
    sqlOf(DBType.DuckDB, model, Some("main")) shouldNotContain "mine.tbl"
    sqlOf(DBType.DuckDB, model, Some("main")) shouldNotContain "mine.g"
  }

end QualifyTableNamesTest
