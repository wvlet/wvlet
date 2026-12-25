package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.uni.test.UniTest

/** Lists with nothing between two commas, and operators without the items they need */
class EmptyItemTest extends UniTest:

  private def errorOf(text: String): WvletLangException =
    val e = intercept[WvletLangException] {
      ParserPhase.parseOnly(CompilationUnit.fromWvletString(text))
    }
    e.statusCode shouldBe StatusCode.SYNTAX_ERROR
    e

  // ^ marks the comma that is reported
  for marked <- List(
      "from t select a, ^, b",
      "from t select a,^, b",
      "from t select a, b, ^,",
      "from t group by a, ^, b",
      "from t exclude a, ^, b",
      "from t where a in (1, ^, 2)",
      "from [[1, ^, 2]] as t(a, b)",
      "from [[1], ^, [2]] as t(a)",
      "from t select {a: 1, ^, b: 2}",
      "model m(a: int, ^, b: int) = from t"
    )
  do
    test(s"reject two commas in a row: ${marked}") {
      val e = errorOf(marked.replace("^", ""))
      e.message shouldContain "Nothing between two commas"
      e.sourceLocation.position.column shouldBe marked.indexOf("^") + 1
    }

  for op <- List(
      "select",
      "select distinct",
      "add",
      "add to left",
      "agg",
      "exclude",
      "shift",
      "shift to right",
      "pivot on"
    )
  do
    test(s"reject `${op}` with no items") {
      for rest <- List("", " ,", "\nwhere a = 1", "\n| limit 1") do
        val e = errorOf(s"from t\n${op}${rest}")
        e.message shouldContain s"'${op}' needs at least one item after it"
        e.sourceLocation.position.line shouldBe 2
    }

  test("reject `rename` with no items or an empty one") {
    errorOf("from t rename")
    errorOf("from t rename a as b, , c as d")
  }

  test("accept a trailing comma") {
    for text <- List(
        "from t select a, b,",
        "from t select a, b,\nlimit 1",
        "from t add a as b,",
        "from t group by a, agg _.count,",
        "from t exclude a,",
        "from t where a in (1, 2,)",
        "from [[1, 2,],] as t(a, b,)",
        "from a, 'b.parquet', c"
      )
    do
      ParserPhase.parseOnly(CompilationUnit.fromWvletString(text))
  }

  test("read `group by` with no keys, which HAVING without GROUP BY is converted to") {
    val sql  = "select count(*) as n from t having count(*) > 5"
    val flow = WvletGenerator().print(ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql)))
    flow shouldContain "group by"
    ParserPhase.parseOnly(CompilationUnit.fromWvletString(flow))
  }

end EmptyItemTest
