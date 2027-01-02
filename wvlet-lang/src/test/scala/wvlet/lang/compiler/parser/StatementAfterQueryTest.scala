package wvlet.lang.compiler.parser

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.model.plan.PackageDef
import wvlet.lang.model.plan.TypeDef
import wvlet.uni.test.UniTest

/** Statements on the next line of another one, without a semicolon between them */
class StatementAfterQueryTest extends UniTest:

  private def statementsOf(text: String): List[String] =
    ParserPhase.parseOnly(CompilationUnit.fromWvletString(text)) match
      case p: PackageDef =>
        p.statements.map(_.nodeName)
      case other =>
        fail(s"Unexpected plan: ${other}")

  test("keep each statement that follows a query") {
    statementsOf("from t\nrename table a to b\nsave to c { from y }") shouldBe
      List("Query", "AlterTable", "SaveTo")
    statementsOf("from t\nsave to c { from y }\nrename table a to b") shouldBe
      List("Query", "SaveTo", "AlterTable")
    // Without a block, save to writes the rows of the query
    statementsOf("from t\nrename table a to b\nsave to c") shouldBe List("SaveTo", "AlterTable")
  }

  test("tell a with query from options") {
    val withQuery = "with r as { from t }\nfrom r"
    for head <- List("import 'sales.duckdb'", "from t save to x", "put 'a' to docs") do
      statementsOf(s"${head}\n${withQuery}").size shouldBe 2
    statementsOf("from t save to x with k: 1, l: 2\nput 'a' to docs").size shouldBe 2
    statementsOf("from t save to x with k: 1 l: 2").size shouldBe 1
  }

  test("end a query at a transaction block") {
    statementsOf("from t\ntransaction { from a append to b }") shouldBe
      List("Query", "TransactionBlock")
    // A partial query of this name
    statementsOf("from t | apply transaction\n{ from b }") shouldBe List("Query", "Query")
  }

  test("read a table like another one with a location") {
    ParserPhase.parseOnly(CompilationUnit.fromWvletString("table b in c.s like a")) shouldMatch {
      case PackageDef(_, List(t: TypeDef), _, _) =>
        t.defContexts.map(_.contextType.fullName) shouldBe List("c.s")
        t.likeSource.map(_.fullName) shouldBe Some("a")
    }
  }

  test("keep reading a context that isn't complete") {
    for text <- List("def f(x: int) in", "def f(x: int) in duckdb,", "table b in like a") do
      intercept[WvletLangException](statementsOf(text))
    statementsOf("def f(x: int) in like: int = x").size shouldBe 1
  }

end StatementAfterQueryTest
