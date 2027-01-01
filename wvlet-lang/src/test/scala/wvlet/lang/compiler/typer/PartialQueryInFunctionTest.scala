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
    val q        = s"from ev apply ${step} select count(*)"
    val expected = toSQL(s"${defs}val v = { ${q} }\nselect v as x").trim
    for (place, wv) <- definitions(q) do
      test(s"should apply ${step} in the body of ${place}") {
        expected shouldContain "where id = 1"
        toSQL(defs + wv) shouldContain expected
      }

  for (place, wv) <- definitions("from ev apply nosuch select count(*)") do
    test(s"should name an unknown step in the body of ${place}") {
      val e = intercept[WvletLangException](toSQL(defs + wv))
      e.statusCode shouldBe StatusCode.PARTIAL_QUERY_NOT_FOUND
      e.getMessage shouldContain "'nosuch' is not found"
    }

  test("should apply a step to the argument of a function") {
    toSQL(
      s"${defs}def f(a: int): int = { from ev apply keepn(a) select count(*) }\nselect f(7) as x"
    ) shouldContain "where id = 7"
  }

  for (name, wv) <- List(
      "a function that uses itself" -> "def g: int = { from ev where id = g select count(*) }",
      "two functions that use each other"         -> "def h: int = g + 1\ndef g: int = h + 1",
      "a function and a step that use each other" ->
        "def again = where id = g\ndef g: int = { from ev apply again select count(*) }",
      "a function of an argument and a step that use each other" ->
        "def again = where id = h(1)\ndef h(a: int): int = { from ev apply again select count(*) }\ndef g: int = h(1)",
      "a function and a step in a with" ->
        "def g: int = { from { with a as { from ev where id = g } from a } apply keep1 select count(*) }",
      "a function and steps in and after a with" ->
        "def g: int = { from { with a as { from ev apply keep1 where id = g } from a apply keep1 } select count(*) }"
    )
  do
    test(s"should report ${name}") {
      val e = intercept[WvletLangException](toSQL(s"${defs}${wv}\nselect g as x"))
      e.statusCode shouldBe StatusCode.RECURSIVE_FUNCTION_REFERENCE
    }

  test("should not take a function in an argument for a recursion") {
    val f =
      "def f(a: int): int = { from { with t as { from ev where id = a } from t } apply keep1 select count(*) }"
    for q <- List("def h: int = f(g)\nselect h as x", "from unknown_table select f(g) as x") do
      toSQL(s"${defs}${f}\ndef g: int = f(1)\n${q}") shouldContain "id = 1"
  }

  test("should read the with of the function rather than a model of its name") {
    val sql = toSQL(
      s"${defs}def f: int = { from { with ev as { from [[5]] as t(id) } from ev apply keep1 } select count(*) }\nselect f as x"
    )
    sql shouldContain "values (5)"
    sql.contains("'a'") shouldBe false
  }

  test("should read a model rather than a name of the query that calls the function") {
    val f    = s"${defs}def f: int = { from ev apply keep1 select count(*) }\n"
    val mine = "with ev as { from [[5]] as t(id) }\n"
    for q <- List(
        s"${mine}with b as { select f as x }\nfrom b, ev",
        s"${mine}from ev select f as x"
      )
    do
      toSQL(f + q) shouldContain "(2, 'b')"
  }

  test("should apply a step to a long val") {
    val rows = List.fill(40000)("[1, 'a']").mkString(", ")
    toSQL(
      s"${defs}val t(id, name) = [${rows}]\ndef f: int = { from t apply keep1 select count(*) }\nselect f as x, f as y"
    ) shouldContain "where id = 1"
  }

  test("should apply a step to a with of unknown columns rather than to a model of its name") {
    val q = "with ev as { from unknown_table } from ev apply keep1"
    toSQL(defs + q).contains("'a'") shouldBe false
  }

end PartialQueryInFunctionTest
