package wvlet.lang.compiler.query

import wvlet.lang.api.LinePosition
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.model.plan.PackageDef
import wvlet.lang.model.plan.TopLevelStatement
import wvlet.uni.test.UniTest

class QuerySelectorTest extends UniTest:

  private val text =
    """-- first
    |from [[1]] as t(a)
    |-- end of first
    |
    |from [[2]] as t(b)
    |save to second
    |
    |-- third
    |-- and more
    |from [[3]] as t(c)
    |""".stripMargin

  /** The last line of the statement that is run at a line and a column */
  private def selectedAt(line: Int, column: Int = 1): String =
    val unit = CompilationUnit.fromWvletString(text)
    Compiler.default(".").compileSingleUnit(unit).hasFailures shouldBe false
    QuerySelector.selectQuery(unit, LinePosition(line, column), QuerySelection.Single) match
      case s: TopLevelStatement =>
        text.take(s.span.end).linesIterator.toSeq.last
      case other =>
        s"all of ${other.nodeName}"

  test("should select the statement at the cursor") {
    selectedAt(2) shouldBe "from [[1]] as t(a)"
    selectedAt(2, 19) shouldBe "from [[1]] as t(a)"
    // The query of a save comes before the statement's own keyword
    selectedAt(5, 3) shouldBe "save to second"
    selectedAt(6, 3) shouldBe "save to second"
  }

  test("should select the nearest statement from a comment or a blank line") {
    selectedAt(1, 4) shouldBe "from [[1]] as t(a)"
    selectedAt(3, 4) shouldBe "from [[1]] as t(a)"
    selectedAt(8) shouldBe "from [[3]] as t(c)"
    selectedAt(9, 5) shouldBe "from [[3]] as t(c)"
    // The end of the text
    selectedAt(11) shouldBe "from [[3]] as t(c)"
  }

  test("should select the statements up to the cursor, without the queries inside them") {
    val unit = CompilationUnit.fromWvletString(text)
    Compiler.default(".").compileSingleUnit(unit).hasFailures shouldBe false
    // In the query of the save, and at its keyword
    for line <- List(5, 6) do
      QuerySelector.selectQuery(unit, LinePosition(line, 1), QuerySelection.AllBefore) match
        case p: PackageDef =>
          p.statements.map(s => text.take(s.span.end).linesIterator.toSeq.last) shouldBe
            List("from [[1]] as t(a)", "save to second")
        case other =>
          fail(s"unexpected: ${other.nodeName}")
  }

end QuerySelectorTest
