package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.expr.InterpolatedString
import wvlet.lang.model.expr.StringPart
import wvlet.uni.test.UniTest

class InterpolatedStringFormatTest extends UniTest:
  private val q = "\"\"\""

  private def format(wv: String): String = WvletGenerator().print(
    ParserPhase.parseOnly(CompilationUnit.fromWvletString(wv))
  )

  /** The text of each string part, and a mark for each expression */
  private def partsOf(wv: String): List[String] =
    val parts = List.newBuilder[String]
    ParserPhase
      .parseOnly(CompilationUnit.fromWvletString(wv))
      .traverseExpressions { case i: InterpolatedString =>
        parts ++=
          i.parts
            .map {
              case s: StringPart =>
                s.value
              case _ =>
                "<expr>"
            }
      }
    parts.result()

  test("parse expressions in a triple-quoted string") {
    partsOf(s"select s${q}a \"b\"\n$${1 + 1}${q} as v") shouldBe List("a \"b\"\n", "<expr>", "")
  }

  test("keep the text of interpolated strings when formatting") {
    List(
      s"select s${q}a \"b\" $${1 + 1} \\$${x} \\$$y \\n${q} as v",
      "select s\"a \\\"b\\\" ${1 + 1} \\${x} $y \\\\$z\" as v"
    ).foreach { src =>
      partsOf(src).mkString shouldContain "${x}"
      partsOf(format(src)) shouldBe partsOf(src)
    }
  }

  test("continue after an empty interpolated string") {
    format("select s\"\" as v, 1 as w") shouldContain "1 as w"
  }

  test("keep the text of SQL that a statement is converted to") {
    val unit = CompilationUnit.fromSqlString("update t set b = 1 where a in (select '${x}')")
    val wv   = WvletGenerator().print(ParserPhase.parseOnly(unit))
    partsOf(wv).mkString shouldContain "'${x}'"
  }

end InterpolatedStringFormatTest
