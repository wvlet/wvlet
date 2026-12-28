package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.uni.test.UniTest

class CommentFormatTest extends UniTest:

  private def format(wv: String): String = WvletGenerator().print(
    ParserPhase.parseOnly(CompilationUnit.fromWvletString(wv))
  )

  test("keep the items after a comment in an operator") {
    List("select", "add", "exclude", "group by").foreach { op =>
      val formatted = format(s"from t\n${op}\n  -- the first one\n  a, b")
      formatted shouldContain "-- the first one\n"
      // The items are still there when the formatted text is read again
      val code = format(formatted).linesIterator.map(_.replaceAll("--.*", "")).mkString(" ")
      code.replaceAll("\\s+", " ") shouldContain s"${op} a"
      code.replaceAll("\\s+", " ") shouldContain ", b"
    }
  }

  test("keep a statement after its comment") {
    format("-- a note\nfrom t") shouldContain "-- a note\nfrom t"
  }

  test("keep a comment between two queries with the second one") {
    val formatted = format("from t\nselect id\n\n-- two\nfrom u\nselect id")
    formatted shouldContain ";\n\n-- two\nfrom u"
    format(formatted) shouldBe formatted
  }

  test("keep a comment before the value of a select without a source") {
    format("select - -- one\n1, 2") shouldContain "-- one"
    format("select -- why\n1") shouldContain "-- why"
  }

  test("print each comment once, on a line of its own") {
    for wv <- Seq(
        "from t\nselect distinct\n-- c\nnode",
        "from t\nselect a, -- c\nb",
        "from { -- c\n  from t concat { from u } }\nselect x",
        "model m with { materialized: 'table' -- c\n} = { from t }",
        "from t\nsave to\n-- c\nu",
        "from t\nselect a.\n-- c\nb"
      )
    do
      val formatted = format(wv)
      formatted.linesIterator.count(_.trim == "-- c") shouldBe 1
      formatted.split("-- c").length shouldBe 2
  }

end CommentFormatTest
