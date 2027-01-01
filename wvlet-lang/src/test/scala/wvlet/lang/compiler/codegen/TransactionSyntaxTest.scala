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
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.parser.SqlParser
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/** `transaction { … }` and SQL `BEGIN; … COMMIT;` / `ROLLBACK` */
class TransactionSyntaxTest extends UniTest:
  private def parse(wv: String): LogicalPlan = ParserPhase.parseOnly(
    CompilationUnit.fromWvletString(wv)
  )

  private def statements(wv: String): List[LogicalPlan] =
    parse(wv) match
      case p: PackageDef =>
        p.statements
      case other =>
        List(other)

  private def parseSql(sql: String): List[LogicalPlan] =
    SqlParser(CompilationUnit.fromSqlString(sql)).parse() match
      case p: PackageDef =>
        p.statements
      case other =>
        List(other)

  private def generateSQL(wv: String, dbType: DBType): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context)

  private val block =
    """transaction {
      |  from [[1, 'a']] as t(id, name)
      |  save to orders
      |
      |  from orders
      |  test _.size should be 1
      |
      |  from orders
      |  select id
      |  save to order_ids
      |}""".stripMargin

  test("should parse a transaction block with its statements") {
    statements(block) shouldMatch { case List(TransactionBlock(body, false, _)) =>
      body.size shouldBe 3
    }
  }

  test("should round-trip a transaction block") {
    val printed = WvletGenerator().print(parse(block))
    printed shouldContain "transaction {"
    statements(printed) shouldMatch { case List(TransactionBlock(body, false, _)) =>
      body.size shouldBe 3
    }
  }

  test("should reject a nested transaction block") {
    val e = intercept[WvletLangException] {
      parse("transaction {\n  transaction {\n    select 1\n  }\n}")
    }
    e.statusCode shouldBe StatusCode.SYNTAX_ERROR
    e.getMessage shouldContain "don't nest"
  }

  test("should keep transaction usable as a table and column name") {
    statements("from transaction\nselect transaction") shouldMatch {
      case List(Query(_: Project, _)) =>
    }
    statements("from [[1]] as t(transaction)\nsave to transaction") shouldMatch {
      case List(_: SaveTo) =>
    }
  }

  test("should parse BEGIN, COMMIT, and ROLLBACK in SQL") {
    parseSql(
      "BEGIN TRANSACTION; INSERT INTO a VALUES (1); INSERT INTO b VALUES (2); COMMIT; SELECT 1"
    ) shouldMatch { case List(TransactionBlock(body, false, _), _: Query) =>
      body.size shouldBe 2
    }
    parseSql("begin; insert into a values (1); rollback work;") shouldMatch {
      case List(TransactionBlock(List(_), true, _)) =>
    }
    intercept[WvletLangException] {
      parseSql("BEGIN; INSERT INTO a VALUES (1);")
    }.getMessage shouldContain "without COMMIT"
  }

  test("should not convert a transaction that ends with ROLLBACK, which Wvlet can't write") {
    def convert(end: String): String = WvletGenerator(fromSQL = true).print(
      SqlParser(CompilationUnit.fromSqlString(s"BEGIN; INSERT INTO a VALUES (1); ${end};")).parse()
    )
    convert("COMMIT") shouldContain "transaction {"
    intercept[WvletLangException](convert("ROLLBACK")).statusCode shouldBe
      StatusCode.NOT_IMPLEMENTED
  }

  test("should print BEGIN TRANSACTION and COMMIT in SQL") {
    val sql = SqlGenerator(CodeFormatterConfig(sqlDBType = DBType.DuckDB)).print(
      SqlParser(CompilationUnit.fromSqlString("BEGIN; INSERT INTO a VALUES (1); ROLLBACK;")).parse()
    )
    sql shouldContain "BEGIN TRANSACTION"
    sql shouldContain "ROLLBACK"
  }

  test("should compile to BEGIN TRANSACTION and COMMIT on DuckDB and Snowflake") {
    for dbType <- Seq(DBType.DuckDB, DBType.Snowflake) do
      val sql   = generateSQL(block, dbType)
      val begin = sql.indexOf("BEGIN TRANSACTION")
      val write = sql.indexOf("order_ids")
      (begin >= 0 && begin < write && write < sql.indexOf("COMMIT")) shouldBe true
  }

  test("should reject a transaction block on targets without transactions") {
    val e = intercept[WvletLangException] {
      generateSQL(block, DBType.Trino)
    }
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e.getMessage shouldContain "transaction"
  }

end TransactionSyntaxTest
