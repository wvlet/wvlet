package wvlet.lang.compiler.parser

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

class KnownMistakesTest extends UniTest:

  private def errorOf(query: String, sql: Boolean): String =
    val unit =
      if sql then
        CompilationUnit.fromSqlString(query)
      else
        CompilationUnit.fromWvletString(query)
    try
      Compiler(CompilerOptions(workEnv = WorkEnv(path = "."))).compileSingleUnit(unit)
      ""
    catch
      case e: WvletLangException =>
        e.getMessage

  private def suggests(sql: Boolean)(cases: (String, String, String)*): Unit =
    for (mistake, hint, fixed) <- cases do
      (mistake, errorOf(mistake, sql).contains(hint)) shouldBe (mistake, true)
      (fixed, errorOf(fixed, sql)) shouldBe (fixed, "")

  private val t = "from [[1, 2]] as t(a, b)"

  // A query, the hint in its error, and the query as the hint says
  test("suggest forms of Wvlet that compile") {
    suggests(sql = false)(
      (s"${t} where a == 1", "write '='", s"${t} where a = 1"),
      (s"${t} where a == b", "write '='", s"${t} where a = b"),
      (s"${t} where a <> 1", "write '!='", s"${t} where a != 1"),
      (s"${t} where a !== 1", "write '!='", s"${t} where a != 1"),
      (s"${t} where a = 1 && b = 2", "write 'and'", s"${t} where a = 1 and b = 2"),
      (s"${t} where a = 1 || b = 2", "write 'or'", s"${t} where a = 1 or b = 2"),
      (s"${t} select 'x' || 'y' as c, a", "'+' to join text", s"${t} select 'x' + 'y' as c, a"),
      (
        s"${t} group by a having count(*) > 1",
        "use 'where' after 'group by'",
        s"${t} group by a where count(*) > 1"
      ),
      (s"${t} order a", "write 'order by a'", s"${t} order by a"),
      (s"${t} group a", "write 'group by a'", s"${t} group by a"),
      (
        s"${t} select if a > 1 then 'x'",
        "add 'else null'",
        s"${t} select if a > 1 then 'x' else null"
      ),
      (
        "from { select a from [[1]] as t(a) }",
        "from t select a",
        "from { from [[1]] as t(a) select a }"
      ),
      (s"${t} select a as x, order", "write `order`", s"${t} rename a as `order` select `order`"),
      (s"${t} where limit = 1", "write `limit`", s"${t} rename a as `limit` where `limit` = 1"),
      ("form [[1, 2]] as t(a, b)", "did you mean 'from'?", t),
      (s"${t} selec a", "did you mean 'select'?", s"${t} select a"),
      (s"${t}\n| slect a, b", "did you mean 'select'?", s"${t}\n| select a, b"),
      (s"${t} sort a", "use 'order by'", s"${t} order by a"),
      (s"${t} filter a = 1", "use 'where'", s"${t} where a = 1"),
      (s"${t} union { ${t} }", "use 'concat { ... }'", s"${t} concat { ${t} }"),
      (s"${t}\ndedpu", "did you mean 'dedup'?", s"${t}\ndedup"),
      (s"${t}\nmodle m = { ${t} }", "did you mean 'model'?", s"${t}\nmodel m = { ${t} }"),
      (
        s"model m = { ${t} }\nfrom m x where x.a = 1",
        "write 'as x' to name the table",
        s"model m = { ${t} }\nfrom m as x where x.a = 1"
      ),
      (
        s"model m = { ${t} }\nfrom m addr where addr.a = 1",
        "write 'as addr' to name the table",
        s"model m = { ${t} }\nfrom m as addr where addr.a = 1"
      ),
      (
        s"model m = { ${t} }\nfrom m x count",
        "write 'as x' to name the table",
        s"model m = { ${t} }\nfrom m as x count"
      ),
      (
        s"model m = { ${t} }\nfrom m dedpu",
        "Did you mean 'dedup'?",
        s"model m = { ${t} }\nfrom m dedup"
      ),
      (s"${t} selct count(*)", "did you mean 'select'?", s"${t} select count(*)"),
      (s"${t} select a as x b", "add a comma", s"${t} select a as x, b"),
      (
        s"model m = { ${t} }\nfrom m join m y on m.a = y.a",
        "write 'as y' to name the table",
        s"model m = { ${t} }\nfrom m join m as y on m.a = y.a"
      ),
      (s"${t} limt 1", "did you mean 'limit'?", s"${t} limit 1")
    )
  }

  test("suggest commas and spaces that make the query compile") {
    suggests(sql = false)(
      ("select [1 2] as a", "add ',' after 1", "select [1, 2] as a"),
      ("from [[1] [2]] as t(a)", "add ',' after ]", "from [[1], [2]] as t(a)"),
      (s"${t} where a in (1 2)", "add ',' after 1", s"${t} where a in (1, 2)"),
      ("select {a: 1 b: 2} as s", "add ',' after 1", "select {a: 1, b: 2} as s"),
      ("select map {a: 1 b: 2} as m", "add ',' after 1", "select map {a: 1, b: 2} as m"),
      ("from [[1, 2]] as t(a b)", "add ',' after a", t),
      (s"${t} select a::decimal[15 2]", "add ',' after 15", s"${t} select a::decimal[15, 2]"),
      (s"${t} where a =-1", "write '= -'", s"${t} where a = -1"),
      (s"${t} where a <>-1", "write '!= -'", s"${t} where a != -1")
    )
    suggests(sql = true)(
      ("select [1 2] as a", "add ',' after 1", "select [1, 2] as a"),
      ("select map {1: 2 3: 4} as m", "add ',' after 2", "select map {1: 2, 3: 4} as m"),
      (
        "select * from (values (1, 2)) as t(a b)",
        "add ',' after a",
        "select * from (values (1, 2)) as t(a, b)"
      ),
      (
        "with t(a b) as (select 1, 2) select * from t",
        "add ',' after a",
        "with t(a, b) as (select 1, 2) select * from t"
      ),
      (
        "select reduce(xs, 0, (s x) -> s + x) from (values ([1])) as t(xs)",
        "add ',' after s",
        "select reduce(xs, 0, (s, x) -> s + x) from (values ([1])) as t(xs)"
      ),
      ("select cast(1 as foo(1 2)) as a", "add ',' after 1", "select cast(1 as foo(1, 2)) as a"),
      ("select 'a' || 'b' as c", "write 'concat(a, b)'", "select concat('a', 'b') as c")
    )
  }

  test("accept symbols in quotes as names, and commas at the ends of lists") {
    for q <- List(
        s"${t} rename a as `==` select `==`",
        s"${t} rename a as `||` where `||` = 1",
        s"${t} select a, b,",
        "select [1, 2,] as a",
        "select [1,\n 2] as a"
      )
    do
      (q, errorOf(q, sql = false)) shouldBe (q, "")
    errorOf("select cast('a' as varchar2(10 byte)) as a", sql = true) shouldBe ""
    val sql = "select \"==\" from (values (1)) as t(\"==\")"
    errorOf(sql, sql = true) shouldBe ""
  }

  test("suggest forms of SQL that compile") {
    val v = "from (values (1, 2)) as t(a, b)"
    suggests(sql = true)(
      (s"select a ${v} where a == 1", "write '='", s"select a ${v} where a = 1"),
      (
        s"select a ${v} where a = 1 && b = 2",
        "write 'AND'",
        s"select a ${v} where a = 1 AND b = 2"
      ),
      (s"select a ${v} order a", "write 'order by a'", s"select a ${v} order by a"),
      (s"select a ${v} group a", "write 'group by a'", s"select a ${v} group by a"),
      (s"slect a ${v}", "did you mean 'select'?", s"select a ${v}"),
      (s"select a ${v} wher a = 1", "did you mean 'where'?", s"select a ${v} where a = 1"),
      (
        s"select * form (values (1)) as t(a)",
        "did you mean 'from'?",
        "select * from (values (1)) as t(a)"
      ),
      (s"select a ${v} grop by a", "did you mean 'group'?", s"select a ${v} group by a"),
      (
        "select order from (values (1)) as t(\"order\")",
        "write \"order\"",
        "select \"order\" from (values (1)) as t(\"order\")"
      )
    )
  }

  test("suggest nothing for a word that is close to no keyword") {
    for
      w               <- List("foo", "ab", "total", "a")
      startsStatement <- List(true, false)
    do
      KnownMistakes.wvletWordFor(w, startsStatement) shouldBe None
      KnownMistakes.sqlWordFor(w, startsStatement) shouldBe None
    errorOf(s"${t} foo a", sql = false).toLowerCase shouldNotContain "did you mean"
    // The name of a table is not taken for an operator
    errorOf("from orders 1", sql = false).toLowerCase shouldNotContain "did you mean"
  }

  test("report the error of each statement") {
    errorOf("select a from t where a == 1; slect b from t", sql = true) shouldContain
      "did you mean 'select'?"
    errorOf("select 1\nfrom a join from b", sql = false) shouldNotContain "comes before 'select'"
  }

  test("don't suggest what the query has already") {
    errorOf("select a from t where side 'left'", sql = true) shouldNotContain "did you mean"
    errorOf("from t where kind 'test'", sql = false) shouldNotContain "did you mean"
    errorOf(s"${t} select if a > 1 then 'x' esle 'y'", sql = false) shouldContain "found 'esle'"
  }

  test("explain column aliases, also next to a similar keyword") {
    for q <- List(
        "select count(*) counts",
        "select a counts",
        "select a + 1 counts",
        "select distinct a counts",
        "add a * 2 counts",
        "add to left a * 2 counts",
        "agg a.sum counts",
        "group by a agg b.count counts where a = 1"
      )
    do
      errorOf(s"${t} ${q}", sql = false) shouldContain "write 'as counts' to name the column"
  }

  test("don't suggest a second name for a column") {
    for q <- List("select a as x total", "select x = a total", "select * total") do
      errorOf(s"${t} ${q}", sql = false) shouldNotContain "as total"
  }

  test("don't take a keyword for a name where a value or 'by' is missing") {
    for (q, sql) <- List(
        "from t order"                           -> false,
        "from t group"                           -> false,
        "select a from t order"                  -> true,
        "select case when a = 1 then end from t" -> true
      )
    do
      errorOf(q, sql) shouldNotContain "reserved word"
  }

  test("don't blame a name for an error behind it") {
    // `dedupe` could be a fragment, and `wher` an alias
    errorOf(s"${t} apply dedupe where )", sql = false) shouldNotContain "dedup'"
    errorOf("select a from t wher where )", sql = true) shouldNotContain "did you mean"
  }

end KnownMistakesTest
