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
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.catalog.LazyCatalog
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/**
  * `in <connector>`: raw SQL sent to a connector, models pinned to one, and flow stages run on one
  */
class PinnedConnectorSyntaxTest extends UniTest:
  private def parse(wv: String): LogicalPlan = ParserPhase.parseOnly(
    CompilationUnit.fromWvletString(wv)
  )

  private def print(wv: String): String = WvletGenerator().print(parse(wv))

  private def syntaxError(wv: String): WvletLangException =
    val e = intercept[WvletLangException](parse(wv))
    e.statusCode shouldBe StatusCode.SYNTAX_ERROR
    e

  test("should parse raw SQL pinned to a connector as a from or join input") {
    val plan = parse("""from sql"select * from t tablesample bernoulli (1)" in td as s
        |join sql"select id from u" in td as u on s.id = u.id""".stripMargin)
    val pinned = List.newBuilder[Option[String]]
    plan.traverse { case r: RawSQL =>
      pinned += r.connector
    }
    pinned.result() shouldBe List(Some("td"), Some("td"))
  }

  test("should keep raw SQL without in on the active connector") {
    var connector: Option[String] = Some("unset")
    parse("""from sql"select 1 as x"""").traverse { case r: RawSQL =>
      connector = r.connector
    }
    connector shouldBe None
  }

  test("should parse a model pinned to a connector") {
    parse("model m(n: int) in td with { materialized: 'table' } = { from t limit n }") match
      case p: PackageDef =>
        p.statements
          .collectFirst { case m: ModelDef =>
            m.connector.map(_.fullName)
          } shouldBe Some(Some("td"))
      case other =>
        fail(s"Unexpected plan: ${other}")
  }

  test("should round-trip pinned raw SQL, models, and stages") {
    print("""from sql"select 1 as x" in td as s""") shouldContain
      """sql"select 1 as x" in td as s"""
    print("model m in td = { from t }") shouldContain "model m in td = {"
    print("flow f = {\n  stage s in duck = from t\n}") shouldContain "stage s in duck ="
  }

  test("should reject stage on with a hint to use in") {
    val e = syntaxError("flow f = {\n  stage s on duck = from t\n}")
    e.getMessage shouldContain "stage s in <connector>"
  }

  test("should reject pinning a stored table") {
    syntaxError("from duck.t in td").getMessage shouldContain "stored table"
    syntaxError("from t as a join duck.t in td as b on a.id = b.id").getMessage shouldContain
      "stored table"
  }

  test("should reject an inline pinned query") {
    syntaxError("from { from t } in td").getMessage shouldContain "model <name> in <connector>"
  }

  test("should inline a pinned model's functions for its connector's dialect") {
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
    compiler.addConnectorCatalog(
      "td",
      LazyCatalog("td", DBType.Trino, () => InMemoryCatalog("td", Nil)),
      "main"
    )
    def sqlOf(wv: String): String =
      val unit   = CompilationUnit.fromWvletString(wv)
      val result = compiler.compileSingleUnit(unit)
      GenSQL.generateSQL(unit)(using result.context)
    val body = "from [[[1, 2]]] as t(a) select a.length as n"
    sqlOf(s"model on_td in td = { ${body} }\nfrom on_td") shouldContain "cardinality("
    sqlOf(s"model on_duck = { ${body} }\nfrom on_duck") shouldNotContain "cardinality("
  }

end PinnedConnectorSyntaxTest
