package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/** Text that the grammar doesn't have is an error that shows the right form, not a guess */
class MalformedTextTest extends UniTest:

  private def statementsOf(text: String): List[LogicalPlan] =
    ParserPhase.parseOnly(CompilationUnit.fromWvletString(text)) match
      case p: PackageDef =>
        p.statements
      case other =>
        fail(s"Unexpected plan: ${other}")

  private def bodyOf(text: String): LogicalPlan =
    statementsOf(text) match
      case List(q: Query) =>
        q.body
      case other =>
        fail(s"Unexpected statements: ${other}")

  private def refused(text: String, message: String): Unit =
    val e = intercept[WvletLangException](statementsOf(text))
    e.statusCode shouldBe StatusCode.SYNTAX_ERROR
    e.getMessage shouldContain message

  test("need a comma between the keys of a pivot") {
    refused("from t pivot on a b", "Expected ',' before 'b'")
    refused("from t pivot on a in ('x') b", "Expected ',' before 'b'")
    for text <- List(
        "from t pivot on a\napply f",
        "from t pivot on a apply f",
        "from t pivot on a | apply f",
        "from t pivot on a,\n| apply f"
      )
    do
      bodyOf(text) shouldMatch { case PartialQueryApply(p: Pivot, f, _, _) =>
        f.fullName shouldBe "f"
        p.pivotKeys.map(_.name.fullName) shouldBe List("a")
      }
    bodyOf("from t pivot on a in ('x', 'y'),\n b group by c") shouldMatch { case p: Pivot =>
      p.pivotKeys.map(k => (k.name.fullName, k.values.size)) shouldBe List(("a", 2), ("b", 0))
      p.groupingKeys.size shouldBe 1
    }
  }

  test("need a branch in a case, an order of nulls, and one =") {
    refused("from t select case x", "Expected 'when'")
    refused("from t select case x else 1", "Expected 'when'")
    refused("from t order by x nulls", "Expected 'first' or 'last'")
    refused("from t order by x desc nulls, y", "Expected 'first' or 'last'")
    refused("from t where a = = b", "write '='")
    refused("from t select a = = b", "write '='")
  }

  test("refuse a slice of an array") {
    refused("from t select xs[1:2]", "list_slice(xs, 1, 2)")
    statementsOf("from t select xs[1], '2024-01-01':date, 1:decimal[10, 2]").size shouldBe 1
  }

  test("need a comma between contexts") {
    refused("type x in duckdb trino = { a: int }", "Expected ',' before 'trino'")
    refused("def f(x: int) in duckdb trino: int = x", "Expected ',' before 'trino'")
    statementsOf("type x in duckdb, trino = { a: int }") shouldMatch { case List(t: TypeDef) =>
      t.defContexts.size shouldBe 2
    }
    // A declaration without a body ends at the next statement
    for next <- List("from t", "type y in trino", "reshape t { exclude a }", "table y like x") do
      statementsOf(s"type x in duckdb\n${next}").size shouldBe 2
  }

  private val notHere = "is a statement, and can't be inside of a query, a model, or a stage"

  test("refuse a statement inside of a model or a stage") {
    for statement <- List("rename table a to b", "rename schema a to b", "save to x { from y }") do
      for text <- List(
          s"model m = { from t ${statement} }",
          s"for x in [1] { model m = { from t ${statement} } }",
          s"flow f = { stage s = from t ${statement} }"
        )
      do
        refused(text, notHere)
  }

  test("refuse a rename inside of a query") {
    for text <- List(
        "with q as { from t rename table a to b } from q",
        "from { from t rename table a to b }",
        "from a join { from t rename table a to b } on a.id = b.id",
        "from a where exists { from t rename table a to b }",
        "save to c { from t rename table a to b }",
        "from a\nsave to c { from t rename table a to b }"
      )
    do
      refused(text, notHere)
  }

  test("read a statement after a query") {
    statementsOf("from t\nrename table a to b").size shouldBe 2
    statementsOf("from t\nrename table a to b\nsave to c { from y }").size shouldBe 3
    statementsOf("from { from t }\nrename table a to b").size shouldBe 2
    statementsOf("from t\nsave to x { from y }\nrename table a to b").size shouldBe 3
    statementsOf("for x in [1] { from t\nrename table a to b }\nfrom t\nrename table a to b")
      .size
      .shouldBe(3)
    // An error must not change how the next statement is read
    val parsed = ParserPhase.parseIntact(
      CompilationUnit.fromWvletString("from f(1, 2 ;\nfrom t\nrename table a to b")
    )
    parsed.errors.size shouldBe 1
  }

end MalformedTextTest
