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
      code shouldContain ", b"
    }
  }

  test("keep a statement after its comment") {
    format("-- a note\nfrom t") shouldContain "-- a note\nfrom t"
  }

end CommentFormatTest
