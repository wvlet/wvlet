package wvlet.lang.compiler.typer

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.test.UniTest

/** Partial queries that the body of a function applies */
class PartialQueryInFunctionTest extends UniTest:
  private def toSQL(wv: String): String =
    val unit = CompilationUnit.fromWvletString(wv)
    val r    = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
      .compileSingleUnit(unit)
    r.reportAllErrors
    GenSQL
      .generateSQL(unit)(using r.context)
      .linesIterator
      .filterNot(_.startsWith("--"))
      .mkString(" ")
      .replaceAll("\\s+", " ")

  private val defs =
    """model ev = { from [[1, 'a'], [2, 'b']] as t(id, name) }
      |def keep1 = where id = 1
      |def keepn(n: int) = where id = n
      |""".stripMargin

  /** The query in each kind of definition, and a select that reads it */
  private def definitions(q: String): List[(String, String)] = List(
    "a function"                -> s"def f(a: int): int = { ${q} }\nselect f(1) as x",
    "a function of no argument" -> s"def f: int = { ${q} }\nselect f as x",
    "a method of a type"        -> s"type int = {\n  def m: int = { ${q} }\n}\nselect (1).m as x",
    "a method of a trait"       ->
      s"trait ms extends string = {\n  def m: int = { ${q} }\n}\ntable u = {\n  s: ms\n}\nfrom u select s.m as x",
    "a method of a table" ->
      s"table u = {\n  s: string\n  def m: int = { ${q} }\n}\nfrom u select _.m as x"
  )

  for step <- List("keep1", "keepn(1)") do
    val q        = s"from ev ${step} select count(*)"
    val expected = toSQL(s"${defs}val v = { ${q} }\nselect v as x").trim
    for (place, wv) <- definitions(q) do
      test(s"should apply ${step} in the body of ${place}") {
        expected shouldContain "where id = 1"
        toSQL(defs + wv) shouldContain expected
      }

  for (place, wv) <- definitions("from ev nosuch select count(*)") do
    test(s"should name an unknown step in the body of ${place}") {
      val e = intercept[WvletLangException](toSQL(defs + wv))
      e.statusCode shouldBe StatusCode.PARTIAL_QUERY_NOT_FOUND
      e.getMessage shouldContain "'nosuch' is not found"
    }

  test("should apply a step to the argument of a function") {
    toSQL(
      s"${defs}def f(a: int): int = { from ev keepn(a) select count(*) }\nselect f(7) as x"
    ) shouldContain "where id = 7"
  }

  test("should end a function and a step that use each other") {
    def recursive(cond: String) =
      s"${defs}def again = where ${cond}\ndef g: int = { from ev again select count(*) }\nselect g as x"
    // Not known as a recursion, as `g` may be a column, but it ends
    (toSQL(recursive("id = g")).length < 10000) shouldBe true
    val e = intercept[WvletLangException](toSQL(recursive(List.fill(5)("id = g").mkString(" or "))))
    e.statusCode shouldBe StatusCode.INLINE_EXPANSION_LIMIT_EXCEEDED
  }

end PartialQueryInFunctionTest
