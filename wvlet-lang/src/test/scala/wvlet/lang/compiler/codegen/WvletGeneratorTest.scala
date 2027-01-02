package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.parser.WvletParser
import wvlet.lang.compiler.transform.RewriteExpr
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit

class WvletGeneratorTest extends UniTest:

  private def print(wv: String): String =
    val unit = CompilationUnit.fromWvletString(wv)
    val plan = ParserPhase.parseOnly(unit)
    WvletGenerator().print(plan)

  test("should round-trip the forms of test") {
    for t <- Seq(
        "test _.rows should be exactly [[1], [2]]",
        "test _.rows should not be exactly [[1]]",
        "test _.rows should be {[1, 'a'], [2, 'b']}",
        "test _.rows should not be {[1]}",
        "test _.rows should be exactly {[1], [2]}",
        "test _.types should be ['int']"
      )
    do
      val printed = print(s"from t\n${t}")
      // `rows` is printed in backquotes
      printed shouldContain t.substring(t.indexOf("should"))
      print(printed).replace("`", "") shouldBe printed.replace("`", "")
  }

  test("should print partial query applications with apply") {
    val printed = print("from t apply in_segment('a') apply is_adult")
    printed shouldContain "apply in_segment('a')"
    printed shouldContain "apply is_adult"
    print(printed) shouldBe printed
  }

  test("should round-trip explain and explain analyze") {
    for q <- Seq("explain from t", "explain analyze from t") do
      val printed = print(q)
      printed.linesIterator.next() shouldContain q.stripSuffix(" from t")
      printed.contains("analyze") shouldBe q.contains("analyze")
      print(printed) shouldBe printed
  }

  test("should print a comma join after a list as a join, not as one more item") {
    for step <- Seq("pivot on r", "select a", "order by a", "group by a", "exclude a", "limit 1") do
      val printed = print(s"from t ${step}\n| , u")
      printed shouldContain "cross join u"
      print(printed) shouldBe printed
    print("from t, u as x, {from v} select 1").replaceAll("\\s+", " ") shouldContain
      "from t, u as x , {"
  }

  test("should print a query on the right side of a join in braces") {
    for join <- Seq("from t, ", "from t join ", "from t cross join ") do
      val printed = print(s"${join}from v select a").replaceAll("\\s+", " ")
      printed.trim shouldBe s"${join}{ from v select a }"
      print(printed).replaceAll("\\s+", " ") shouldBe printed
  }

  test("should keep the pipe between a merge and a step that reads another query") {
    for step <- Seq("join d on x", "cross join d", "concat { from d }", "except { from d }") do
      val printed = print(s"flow c = {\n  stage t = merge r | ${step}\n}")
      printed.replaceAll("\\s+", " ") shouldContain s"merge r | ${step.takeWhile(_ != '{')}"
      print(printed) shouldBe printed
  }

  test("should not add braces to the query of a set operation") {
    for q <- Seq("from t\nconcat { from d }", "from t\nexcept { from d select a }") do
      val printed = print(q)
      printed.count(_ == '{') shouldBe 1
      print(printed) shouldBe printed
  }

  test("should print function definitions") {
    for f <- Seq(
        "def f",
        "def f: int",
        "def f(a:int, b:string = 'x') in duckdb: array[string] = a + 1",
        "def in(v:any*): boolean = sql\"${this} in (${v})\"",
        "def +(x:int): int = native",
        "def split_words(s:string): (word: string, n: long) = native 'words.py'"
      )
    do
      val printed = print(f)
      printed.trim.replace('"', '\'') shouldBe f.replace('"', '\'')
      val inTrait = print(s"trait m = {\n  ${f.replaceAll(": \\(.*\\)| 'words.py'", "")}\n}")
      inTrait shouldNotContain "Unsupported"
      print(inTrait) shouldBe inTrait
  }

  test("should print the names and contexts of definitions so that they read back") {
    for f <- Seq(
        "def - : int = native",
        "def `->`(a:int): int = native",
        "def f(`my arg`:int): int = `my arg` + 1",
        "def f in duckdb, trino =\n  where x",
        "def f(x: $t): int",
        "def f(x:`my type`, y:array[`my type`]): `my type`",
        "def f(x:`a.b`, y:`select`, z:\"a`b\"): `my type`[int]",
        "def f =\n  where a = 8 join u"
      )
    do
      print(f).trim shouldBe f
  }

  test("should print each comment of a function definition once") {
    val printed = print(
      "trait m = {\n  -- doc\n  def to_int: int =\n    -- in the engine\n    native\n}\n-- top\ndef g: int = 1"
    )
    for text <- Seq("-- doc", "-- in the engine", "-- top") do
      printed.split(text, -1).length shouldBe 2
    print(printed) shouldBe printed
  }

  test("should print only the steps of debug, on its input") {
    val printed = print("from t select a debug { join u on b limit 3 }").replaceAll("\\s+", " ")
    printed shouldContain "debug { join u on b limit 3 }"
    print(printed).replaceAll("\\s+", " ") shouldBe printed
    print(print("from s as d debug {}")) shouldContain "debug"
    val concat = print("from t debug { concat { from u } }").replaceAll("\\s+", " ")
    concat shouldContain "debug { concat { from u } }"
  }

  test("should print a name with a dot in quotes") {
    print("select as \"`\"").trim shouldBe "select as \"`\""
    print("select \"`\" as \"`\"").trim shouldBe "select \"`\" as \"`\""
    print("select map {\"b.c\": 2}").trim shouldBe "select map {\"b.c\": 2}"
    print("from t select t.\"a.b\"").replaceAll("\\s+", " ").trim shouldBe "from t select t.`a.b`"
  }

  test("should print a comma only between the sources of a query") {
    val printed = print("flow c = { stage e = from p apply e, e, r save to a }").replaceAll(
      " +",
      " "
    )
    printed shouldContain "cross join e cross join r | save to a"
  }

  test("should keep the from of a stage that joins a select") {
    for body <- Seq("from select 1 join a", "from select 1 join a save to x") do
      val printed = print(s"flow f = { stage a = from t stage b = ${body} }").replaceAll(" +", " ")
      printed shouldContain "stage b = from select 1"
      print(printed).replaceAll(" +", " ") shouldBe printed
  }

  test("should print a cast of a window function in parentheses") {
    val printed = print("from t select (rank() over (order by a))::string")
    print(printed) shouldBe printed
  }

  test("should keep a backtick in an interpolated name") {
    val printed = print("select as s`a\\`b`")
    printed.trim shouldBe "select as s`a\\`b`"
    intercept[WvletLangException](print("select as s`a` 'b'")).statusCode shouldBe
      StatusCode.SYNTAX_ERROR
  }

  test("should end a partial query before a query") {
    for query <- Seq("select d", "from t", "select d\nsave to p", "transaction {\n  from t\n}") do
      val printed = print(s"def n =\n  where f;\n${query}")
      printed shouldContain ";"
      print(printed) shouldBe printed
    print("def n =\n  where f\nval x = 1") shouldNotContain ";"
  }

  test("should keep the inputs of a stage") {
    for body <- Seq("from { from a }", "{ from a }", "select 1 concat { from a }") do
      val printed = print(s"flow f = { stage b = ${body} }").replaceAll("\\s+", " ")
      printed shouldContain s"stage b = ${body.take(4)}"
      print(printed).replaceAll("\\s+", " ") shouldBe printed
  }

  test("should keep the from of a stage that concatenates queries") {
    val printed = print("flow f = { stage s = from { select 1 } concat { from c } }")
    printed shouldContain "stage s = from {"
    print(printed) shouldBe printed
  }

  test("should print the names of types in the quotes they need") {
    for q <- Seq(
        "from t select x::`a b`, '1':`a as`",
        "from t select x::array[`a b`]",
        "from t select '1':`(`",
        "val r = (1, 1)",
        "select map {`*`: 2}",
        "model m: `a b` = { from t }"
      )
    do
      val printed = print(q)
      printed.replaceAll("\\s+", "") shouldBe q.replaceAll("\\s+", "")
      print(printed) shouldBe printed
    intercept[WvletLangException](print("select 1::\"\"")).getMessage shouldContain
      "Expected the name of a type"
  }

  test("should print names in the quotes they need in statements") {
    for q <- Seq(
        "for `a b` in [1] { from t }",
        "from t(distinct f => 1)",
        "call `a b`(`c d`: 1, `from`: 2)",
        "from sql\"select 1\" in `a b`",
        "extend int as `a b`[long] = { def f: int = 1 }"
      )
    do
      val printed = print(q)
      printed.replaceAll("\\s+", "") shouldContain q.takeWhile(_ != '{').replaceAll("\\s+", "")
      print(printed) shouldBe printed
  }

  test("should keep the nested types of a converted SQL query") {
    for tpe <- Seq(
        "row(id bigint, name varchar)",
        "timestamp(3) with time zone",
        "row(p decimal(10, 2))"
      )
    do
      val unit = CompilationUnit.fromSqlString(s"select cast(x as array(${tpe})) from t")
      val wv   = WvletGenerator().print(ParserPhase.parseOnly(unit))
      wv shouldContain s"array[`${tpe}`]"
      print(wv) shouldBe wv
  }

  test("should print a name with a backtick in other quotes") {
    val unit = CompilationUnit.fromSqlString("select a as \"x`y\" from t")
    WvletGenerator().print(ParserPhase.parseOnly(unit)) shouldContain "as \"x`y\""
    fromSql("select t.\"x`y\" from t") shouldContain "t.\"x`y\""
    fromSql("insert into t (\"x`y\") select a from u") shouldContain "(\"x`y\")"
    fromSql("select a from t join u using (a, \"x`y\")") shouldContain "on a, \"x`y\""
  }

  test("should refuse a name with a backtick where its quotes would make it a text or a file") {
    for sql <- Seq(
        "select \"x`y\" from t",
        "select a from t where \"x`y\" = 1",
        "select a from \"x`y\"",
        "select a from t as \"x`y\"",
        "select a from t join u using (\"x`y\")",
        "select a from (values (1)) as t(\"x`y\")"
      )
    do
      intercept[WvletLangException](fromSql(sql)).statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should print the keys of a pivot") {
    for q <- Seq(
        "from t pivot on a in ('x', 'y') group by b, c agg d.sum",
        "from t pivot on a | group by b agg d.sum"
      )
    do
      val printed = print(q)
      printed.replaceAll("\\s+", " ").trim shouldBe q
      print(printed) shouldBe printed
  }

  test("should print the names of grouping keys") {
    for q <- Seq(
        "from t pivot on a group by upper(b) as k agg d.sum",
        "from t group by upper(b) as k, c agg d.sum",
        "from t select (this) as x"
      )
    do
      print(q).replaceAll("\\s+", " ").trim shouldBe q
  }

  test("should keep a nested join in a flow stage") {
    val printed = print(
      "flow f = { stage s = from a join from b join c on b.x = c.x on a.x = b.x where a.y = 1 }"
    )
    printed.replaceAll("\\s+", " ") shouldContain "join from b join c on b.x = c.x on a.x = b.x"
    print(printed) shouldBe printed
  }

  test("should accept pipes between the steps of debug") {
    val lines = print("from t\ndebug {\n  where a = 1\n  limit 3\n}")
    print("from t | debug { where a = 1 | limit 3 }") shouldBe lines
    val stage = print("flow f = { stage s = from t | debug { where a = 1 | limit 3 } }")
    print(stage) shouldBe stage
  }

  test("should refuse braces without rows in a test") {
    for q <- Seq("from t test _ should be {}", "from t test _ should be {,}") do
      intercept[WvletLangException](print(q)).getMessage shouldContain "Use [] for no rows"
  }

  test("should quote names that are an underscore") {
    for q <- Seq("from `_` as `_` select `_`, a as `_`", "from t select _.a, `_`.a") do
      print(q).replaceAll("\\s+", " ").trim shouldBe q
    val unit = CompilationUnit.fromSqlString("select \"_\" from t")
    WvletGenerator().print(ParserPhase.parseOnly(unit)) shouldContain "select `_`"
  }

  test("should explain a delete") {
    val q = "explain from t where a = 1 delete"
    print(q).replaceAll("\\s+", " ").trim shouldBe q
  }

  test("should keep the sides of nested joins, and the names of their tables") {
    def fromSQL(sql: String): String =
      WvletGenerator()
        .print(ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql)))
        .replaceAll("\\s+", " ")
        .trim
    val bc = "(b join c on b.x = c.x)"
    for (sql, expected) <- Seq(
        s"a left join ${bc} on a.x = b.x" ->
          "from a left join from b join c on b.x = c.x on a.x = b.x",
        "a join (b cross join c) on a.x = b.x" -> "from a join from b cross join c on a.x = b.x",
        "a cross join (b cross join c)"        -> "from a cross join b cross join c",
        s"a cross join ${bc}"                  -> "from a cross join b join c on b.x = c.x",
        "a cross join (b full join c on b.x = c.x)" ->
          "from a cross join { from b full join c on b.x = c.x }"
      )
    do
      val printed = fromSQL(s"select * from ${sql}")
      printed shouldContain expected
      print(printed).replaceAll("\\s+", " ").trim shouldBe printed
  }

  test("should keep a star apart from a cast") {
    for q <- Seq("from t select (*)::string", "from t select (t.*)::string") do
      print(print(q)).replaceAll("\\s+", " ").trim shouldBe q
  }

  test("should print the columns of a val, and names in the quotes they need") {
    for q <- Seq(
        "val t(id, `my col`: array[int]) = [[1, [2]]]",
        "val `a b`: int = 1",
        "type `a b` = { `c d`: int }",
        "from f(`a b` => 1)",
        "model `a b` = { from t }",
        "from t sample reservoir (59999990%)"
      )
    do
      val printed = print(q)
      print(printed) shouldBe printed
      printed.replaceAll("[\\s]+", "").replace(".0%", "%") shouldBe q.replaceAll("\\s+", "")
  }

  test("should keep a sign apart from a comment") {
    val printed = print("select\n- -- one\n1, 2")
    printed.replaceAll("\\s+", " ") shouldContain "- -- one 1"
    print(printed) shouldBe printed
  }

  test("should quote names that start an operator, but not after a dot") {
    val wv      = "from t as `agg`\nselect `add`, `agg`.test, x as `model`"
    val printed = print(wv)
    printed shouldContain "`agg`.test"
    printed shouldContain "as `model`"
    print(printed) shouldBe printed
  }

  test("should keep a step after describe parseable") {
    val printed = print("from t\ndescribe\n| apply is_adult")
    printed shouldContain "| apply is_adult"
    print(printed) shouldBe printed
  }

  test("should keep columns named exactly") {
    val printed = print("from t select exactly, x as exactly2 where exactly = 1")
    printed.replaceAll("\\s+", " ").trim shouldBe
      "from t select exactly, x as exactly2 where exactly = 1"
  }

  private def fromSql(sql: String): String =
    val plan = ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql))
    WvletGenerator(fromSQL = true).print(plan)

  test("should keep the files that SQL reads") {
    fromSql("select a from 'x.parquet'") shouldContain "from 'x.parquet'"
    fromSql("select a from 'it''s.json' as t where a > 1") shouldContain "from 'it''s.json' as t"
    fromSql("select * from 'a.csv' a join 'b.csv' b on a.id = b.id") shouldContain "join 'b.csv'"
    fromSql("select * from t where id in (select id from 'x.json')") shouldContain "'x.json'"
  }

  test("should keep SQL's unnest") {
    for (sql, expected) <- Seq(
        "select x from t cross join unnest(t.xs) as u(x)" -> "unnest(t.xs) as u(x)",
        "select * from t cross join unnest(t.xs)"         -> "cross join unnest(t.xs)",
        "select * from unnest(array[1, 2]) as t(x)"       -> "unnest([1, 2]) as t(x)",
        "select * from unnest(array[1, 2])"               -> "unnest([1, 2])",
        "select * from unnest(array[1, 2]), b"            -> "unnest([1, 2]), b",
        "select * from a where x in (select y from unnest(array[1, 2]) as t(y))" ->
          "unnest([1, 2]) as t(y)"
      )
    do
      val wv = fromSql(sql)
      wv shouldContain expected
      wv shouldNotContain "Unsupported"
      // A function name is printed in backquotes
      print(wv).replace("`", "") shouldContain expected
  }

  test("should keep the operands of signs and postfix forms of SQL") {
    for (sql, expected) <- Seq(
        "- - a"                              -> "-(-a)",
        "- + a"                              -> "-(+a)",
        "- - - a"                            -> "-(-(-a))",
        "- (a + b)"                          -> "-(a + b)",
        "1 - - a"                            -> "1 - -a",
        "cast(a + b as integer)"             -> "(a + b)::int",
        "cast(+ a + a as integer)"           -> "(+a + a)::int",
        "cast(- a as integer)"               -> "(-a)::int",
        "cast(a = b as integer)"             -> "(a = b)::int",
        "cast(a and b as integer)"           -> "(a and b)::int",
        "cast(not a as integer)"             -> "(not a)::int",
        "cast(a is null as integer)"         -> "(a is null)::int",
        "cast(a in (1, 2) as integer)"       -> "(a in (1, 2))::int",
        "cast(a between 1 and 2 as integer)" -> "(a between 1 and 2)::int",
        "cast(a like 'x' as integer)"        -> "(a like 'x')::int",
        "- cast(a as integer)"               -> "-a::int",
        "cast((a + b) as integer)"           -> "(a + b)::int",
        "cast(f(a) as integer)"              -> "f(a)::int",
        "extract(year from a + b)"           -> "(a + b).extract('year')",
        "extract(year from a)"               -> "a.extract('year')"
      )
    do
      val printed = fromSql(s"select ${sql} as x from t").linesIterator.mkString(" ")
      (sql, printed) shouldMatch {
        case (_, p: String) if p.contains(s"select ${expected} as x") =>
      }
      printed.contains("--") shouldBe false
      // The printed query is read as it was meant
      print(printed).linesIterator.mkString(" ").replace("`", "") shouldBe printed
  }

  test("should keep the structure of SQL where Wvlet reads it otherwise") {
    def converted(sql: String) =
      val printed = fromSql(sql)
      // Printed again, the query is the same
      print(printed).replace("`", "") shouldBe printed.replace("`", "")
      printed.linesIterator.map(_.trim).mkString(" ").replaceAll(" +", " ").replace("`", "")
    for (sql, expected) <- Seq(
        "select a = b from t"                                    -> "select (a = b)",
        "select a from t where a not between 1 and 2"            -> "where not (a between 1 and 2)",
        "select all a from t"                                    -> "from t select a",
        "select count(all a) as n from t"                        -> "select count(a) as n",
        "select a = b as c from t"                               -> "select (a = b) as c",
        "select a = null from t"                                 -> "select (a = (null))",
        "select count(*) from t group by a = b"                  -> "group by (a = b)",
        "select count(*) from t group by case when p then 1 end" -> "group by (case when p then 1)",
        "select count(*) from t group by case when p then 1 end, b" ->
          "group by (case when p then 1), b",
        "select count(*) from t group by not a"           -> "group by (not a)",
        "select count(*) from t group by s not rlike 'x'" ->
          "group by (not regexp_matches(s, 'x'))",
        "select count(*) from t group by if(p, 1, 2)"        -> "group by if(p, 1, 2)",
        "select case when p then 1 end, b from t"            -> "select case when p then 1, b",
        "select a from t order by case when p then 1 end, b" -> "order by (case when p then 1), b",
        "select case when p then case when q then 1 end else 2 end from t" ->
          "case when p then (case when q then 1) else 2",
        "select case case a when 1 then 2 end when 2 then 3 end from t" ->
          "case (case a when 1 then 2) when 2 then 3",
        "select case when p then 1 else case when q then 2 end end from t" ->
          "else (case when q then 2)",
        "select cast(s as varchar)[2] from t"              -> "(s::string)[2]",
        "select extract(year from cast(s as date)) from t" -> "(s::date).extract('year')",
        "select cast(cast(s as varchar) as date) from t"   -> "s::string::date",
        "select a from t where s not rlike 'x' is null"    ->
          "where (not regexp_matches(s, 'x')) is null",
        "select a from t where s not rlike 'x'"               -> "where not regexp_matches(s, 'x')",
        "select a from t where a not between 1 and 2 is null" ->
          "where (not (a between 1 and 2)) is null",
        "select a from t where not a not between 1 and 2" -> "where not (not (a between 1 and 2))",
        "select a from t where a = b"                     -> "where a = b"
      )
    do
      val c = converted(sql)
      if !c.contains(expected) then
        fail(s"${sql}: ${c}")
    end for
  }

  test("should convert SQL that Wvlet has no form of to templates") {
    for (sql, expected) <- Seq(
        "select a from t where a is distinct from b" -> "where sql\"${a} is distinct from ${b}\"",
        "select a from t where a is not distinct from b + 1" ->
          "where sql\"${a} is not distinct from ${b + 1}\"",
        "select try_cast(a as decimal(10,2)) from t" ->
          "select sql\"try_cast(${a} as decimal(10,2))\"",
        "select try_cast(a as varchar) from t" -> "select sql\"try_cast(${a} as varchar)\"",
        "select try_cast(a as bigint) from t"  -> "select sql\"try_cast(${a} as bigint)\"",
        "select a from t join u using (a, b)"  -> "on a, b",
        "select a from t join u using (a)"     -> "on a"
      )
    do
      val printed = fromSql(sql)
      printed shouldContain expected
      print(printed) shouldBe printed
  }

  test("should read braces inside the holes of templates") {
    for q <- Seq(
        "from t\nselect sql\"f(${{ from u }})\" as x, y",
        "from t\nselect sql\"f(${if a then b else c})\" as x, y",
        "from t\nselect sql\"f(${sql\"g(${a})\"}, ${b})\" as x, y",
        "from t\nselect sql\"f(${{a: {b: 1}}})\" as x, y",
        "from t\nselect sql\"\"\"f(${{a: 1}})\n g\"\"\" as x, y"
      )
    do
      val printed = print(q)
      printed shouldContain "as x"
      printed.trim.endsWith("y") shouldBe true
      print(printed) shouldBe printed
  }

  test("should not convert a TRY_CAST to a type that has no common name") {
    intercept[wvlet.lang.api.WvletLangException] {
      fromSql("select try_cast(a as row(x integer)) from t")
    }.statusCode shouldBe wvlet.lang.api.StatusCode.NOT_IMPLEMENTED
  }

  test("should not convert ORDER BY with a window over a computed column") {
    intercept[wvlet.lang.api.WvletLangException] {
      fromSql("select 10 - v as v from t order by sum(v) over (), id")
    }.statusCode shouldBe wvlet.lang.api.StatusCode.NOT_IMPLEMENTED
    fromSql("select v, id from t order by sum(v) over (), id") shouldContain "order by"
  }

  test("should preserve names of named function arguments") {
    val printed = print("""from t
        |select approx_percentile(price, percentile = 0.95)""".stripMargin)
    printed shouldContain "percentile = 0.95"

    // The printed query should parse back to the same named argument
    val reprinted = print(printed)
    reprinted shouldContain "percentile = 0.95"
  }

  test("should print positional and named arguments together") {
    val printed = print("""from t
        |select f(a, b, mode = 'fast')""".stripMargin)
    printed shouldContain "f(a, b, mode = 'fast')"
  }

  test("should keep distinct arguments without names") {
    val printed = print("""from t
        |select count(distinct user_id)""".stripMargin)
    printed shouldContain "count(distinct user_id)"
  }

  test("should print run flow arguments") {
    val printed = print("run flow F('a', min_id = 10)")
    printed shouldContain "run flow F('a', min_id = 10)"

    // The printed statement should parse back to the same flow call
    print(printed) shouldContain "run flow F('a', min_id = 10)"
  }

  test("should print a run flow statement without arguments as a bare name") {
    val printed = print("run flow F")
    printed shouldContain "run flow F"
    printed.contains("F()") shouldBe false
  }

  test("should print call statement arguments in name: value form") {
    val printed = print("call slack.post_message(channel: '#reports', text: 'hello')")
    printed shouldContain "call slack.post_message(channel: '#reports', text: 'hello')"

    // The printed statement should parse back to the same tool call
    print(printed) shouldContain "call slack.post_message(channel: '#reports', text: 'hello')"
  }

  test("should round-trip schema statements with trailing modifiers") {
    val printed = print("""create schema staging if not exists
        |drop schema staging if exists""".stripMargin)
    printed shouldContain "create schema staging if not exists"
    printed shouldContain "drop schema staging if exists"
    print(printed) shouldContain "create schema staging if not exists"
  }

  test("should round-trip a table shape declaration as `table`, not `type`") {
    val printed = print("""table users = {
        |  id: int
        |  name: string
        |}""".stripMargin)
    printed shouldContain "table users"
    printed shouldContain "id: int"
    printed.contains("type users") shouldBe false
    print(printed) shouldContain "table users"
  }

  test("should round-trip table field defaults (#1997)") {
    val printed = print("""table users = {
        |  id: int
        |  active: boolean = true
        |  created_at: timestamp = now()
        |}""".stripMargin)
    printed shouldContain "active: boolean = true"
    printed shouldContain "= now()"
    print(printed) shouldContain "active: boolean = true"
  }

  test("should round-trip table field constraints (#1997)") {
    val printed = print("""table users = {
        |  id: int primary key
        |  email: string unique not null
        |  active: boolean not null = true
        |}""".stripMargin)
    printed shouldContain "id: int primary key"
    printed shouldContain "email: string unique not null"
    printed shouldContain "active: boolean not null = true"
    print(printed) shouldContain "id: int primary key"
  }

  test("should round-trip a model with a type annotation") {
    val printed = print("""model rm_all: rm_users = {
        |  from rm_users
        |}""".stripMargin)
    printed shouldContain "model rm_all: rm_users"
    print(printed) shouldContain "model rm_all: rm_users"
  }

  test("should round-trip schema locations, schema options, and cascade drops") {
    val printed = print(
      """create schema sales in 's3://bucket/sales/' if not exists with owner: 'etl'
        |drop schema staging if exists with cascade: true""".stripMargin
    )
    printed shouldContain
      "create schema sales in 's3://bucket/sales/' if not exists with owner: 'etl'"
    printed shouldContain "drop schema staging if exists with cascade: true"
    print(printed) shouldContain "drop schema staging if exists with cascade: true"
  }

  test("should round-trip a like-based table declaration") {
    val printed = print("""table users = {
        |  id: int
        |}
        |table users_backup like users""".stripMargin)
    printed shouldContain "table users_backup like users"
    print(printed) shouldContain "table users_backup like users"
  }

  test("should round-trip a trait declaration as `trait`, not `type`") {
    val printed = print("""trait ip_address in duckdb extends string = {
        |  def country_name: string = sql"'N/A'"
        |}""".stripMargin)
    printed shouldContain "trait ip_address in duckdb extends string"
    printed.contains("type ip_address") shouldBe false
    print(printed) shouldContain "trait ip_address in duckdb extends string"
  }

  test("should round-trip comma-separated mixin parent lists (#2012)") {
    val printed = print("""type timestamped = {
        |  created_at: string
        |}
        |trait auditable = {
        |  def tag: string = sql"'a'"
        |}
        |table events extends timestamped, auditable = {
        |  id: int
        |}
        |trait combined extends auditable, string = {
        |  def tag2: string = sql"'b'"
        |}""".stripMargin)
    printed shouldContain "table events extends timestamped, auditable"
    printed shouldContain "trait combined extends auditable, string"
    print(printed) shouldContain "table events extends timestamped, auditable"
    print(printed) shouldContain "trait combined extends auditable, string"
  }

  test("should round-trip a table declaration with an `in` binding") {
    val printed = print("""table events in mydb.analytics = {
        |  id: int
        |  label: string
        |}""".stripMargin)
    printed shouldContain "table events in mydb.analytics"
    print(printed) shouldContain "table events in mydb.analytics"
  }

  test("should round-trip table actions") {
    val printed = print("""create table users
        |truncate users
        |drop table users if exists""".stripMargin)
    printed shouldContain "create table users"
    printed shouldContain "truncate users"
    printed shouldContain "drop table users if exists"
    print(printed) shouldContain "drop table users if exists"
  }

  test("should round-trip save to with the if not exists modifier") {
    val printed = print("""from t
        |save to snapshot if not exists""".stripMargin)
    printed shouldContain "save to snapshot if not exists"
    print(printed) shouldContain "save to snapshot if not exists"
  }

  test("should round-trip a reshape block") {
    val printed = print("""reshape users {
        |  add email: string
        |  rename name as full_name
        |  exclude age
        |  cast age as long
        |}""".stripMargin)
    printed shouldContain "reshape users"
    printed shouldContain "add email: string"
    printed shouldContain "rename name as full_name"
    printed shouldContain "exclude age"
    printed shouldContain "cast age as long"
    print(printed) shouldContain "cast age as long"
  }

  test("should round-trip rename statements") {
    val printed = print("""rename table users to customers
        |rename schema staging to archive""".stripMargin)
    printed shouldContain "rename table users to customers"
    printed shouldContain "rename schema staging to archive"
    print(printed) shouldContain "rename table users to customers"
  }

  test("should round-trip save as view in flow and block forms") {
    val printed = print("""from t
        |save as view active_users""".stripMargin)
    printed shouldContain "save as view active_users"
    print(printed) shouldContain "save as view active_users"

    val block = print("""save as view v2 {
        |  from t
        |}""".stripMargin)
    block shouldContain "save as view v2"
  }

  test("should round-trip drop view") {
    val printed = print("drop view v1 if exists")
    printed shouldContain "drop view v1 if exists"
    print(printed) shouldContain "drop view v1 if exists"
  }

  test("should round-trip a flow update") {
    val printed = print("""from users
        |where id = 2
        |update status = 'dormant', name = 'x'""".stripMargin)
    printed shouldContain "update status = 'dormant', name = 'x'"
    print(printed) shouldContain "update status = 'dormant', name = 'x'"
  }

  test("should round-trip keyed append") {
    val printed = print("""from staged
        |append to users on id, name""".stripMargin)
    printed shouldContain "append to users on id, name"
    print(printed) shouldContain "append to users on id, name"
  }

  test("should round-trip a merge with when clauses") {
    val src =
      """from staged
        |append to users on id
        |  when matched and new.op = 'd' then delete
        |  when matched then update visits = users.visits + new.visits
        |  when unmatched then insert
        |  when missing then delete""".stripMargin
    val printed = print(src)
    List(
      "append to users on id",
      "when matched and new.op = 'd' then delete",
      "when matched then update visits = users.visits + new.visits",
      "when unmatched then insert",
      "when missing then delete"
    ).foreach { s =>
      printed shouldContain s
      print(printed) shouldContain s
    }
  }

  test("should reject a merge clause whose action its rows can't take") {
    intercept[wvlet.lang.api.WvletLangException] {
      print("""from staged
          |append to users on id
          |  when missing then insert""".stripMargin)
    }
  }

  test("should round-trip SQL-equivalent create table forms") {
    val printed = print("""create table users if not exists
        |create or replace table users""".stripMargin)
    printed shouldContain "create table users if not exists"
    printed shouldContain "create or replace table users"
    print(printed) shouldContain "create or replace table users"
  }

  test("should round-trip a database attachment") {
    // `use '<path>' as x` is the older spelling of the import
    val printed = print("use 'archive.duckdb' as archive")
    printed shouldContain "import database 'archive.duckdb' as archive"
    print(printed) shouldContain "import database 'archive.duckdb' as archive"
  }

  test("should round-trip a database attachment with options") {
    val printed = print("import 'postgres://host/db' as pg with read_only: true")
    printed shouldContain "import database 'postgres://host/db' as pg with read_only: true"
    print(printed) shouldContain "import database 'postgres://host/db' as pg with read_only: true"
  }

  test("should keep plain use statements as schema/connector switches") {
    val printed = print("use memory.main")
    printed shouldContain "use memory.main"
    printed.contains("attach") shouldBe false
  }

  test("should parse block-form save and append statements") {
    val printed = print("""save to snapshot {
        |  from t
        |}""".stripMargin)
    printed shouldContain "save to snapshot"

    val appended = print("""append to users(id, name) {
        |  from t
        |}""".stripMargin)
    appended shouldContain "append to users(id, name)"
  }

  test("should keep the arguments of parameter types") {
    val printed = print(
      """model m(q: array[double], g: array[array[int]], d: decimal[10, 2] = 1.5, ts: array[timestamptz], b: array) = {
        |  from t
        |}
        |def near(q: array[double], k: int) = where a > q[1]""".stripMargin
    )
    printed shouldContain "q:array[double]"
    printed shouldContain "g:array[array[int]]"
    printed shouldContain "d:decimal[10,2] = 1.5"
    printed shouldContain "ts:array[timestamptz]"
    printed.linesIterator.map(_.trim).contains("b:array") shouldBe true
    print(printed) shouldBe printed
  }

  test("should keep the comments and the quotes of option keys") {
    val saved = print("from t\nsave to 'x.parquet' with\n  -- codec\n  compression: 'zstd'")
    saved shouldContain "-- codec"
    print(saved) shouldContain "-- codec"

    val put = print("put 'a' to docs with `my key`: 'x'")
    put shouldContain "`my key`: 'x'"
    print(put) shouldBe put
  }

  test("should print a set operation in an expression so that it parses again") {
    val flow = print("from t where a = { from { select 1 } concat { select 2 } }")
    flow shouldContain "{ from { select 1 } concat"
    print(flow) shouldContain "concat"
    for (op, flowOp) <- Seq(
        "union"     -> "dedup",
        "union all" -> "concat",
        "except"    -> "except",
        "intersect" -> "intersect"
      )
    do
      val printed = fromSql(s"select * from t where a = (select 1 ${op} select 2)")
      printed shouldContain "{ from"
      printed shouldContain flowOp
      print(printed) shouldBe printed
  }

  test("should print nested queries with the braces that they have") {
    for wv <- Seq(
        "from {\nfrom t\n} as a join b on a.x = b.x",
        "from t\nconcat { from u }",
        "{ from t select a }\nconcat { from u }"
      )
    do
      val printed = print(wv)
      printed.count(_ == '{') shouldBe wv.count(_ == '{')
      print(printed) shouldBe printed
  }

  test("should keep what a formatted text says") {
    print("from t as x(a: int, b)") shouldContain "x(a: int, b)"
    // Without `;`, the select would be a part of the explained query
    print("explain\nfrom t\n;\nselect 1") shouldContain ";"
    // Without quotes, the key would be a column
    print("select map {\"a\": 1, b: 2}") shouldContain "map {\"a\": 1, b: 2}"
    print("from t select a | -> f") shouldContain "a | -> f"
    print("from t | group by | count") shouldContain "| count"
    print("from t apply f(a => 1)") shouldContain "f(a => 1)"
    // `x = y` would name the argument
    print("from t apply f(x is y)") shouldContain "f((x = y))"
    print("flow f = {\n  stage a = from t | group by ;\n  stage b = from a\n}") shouldContain ";"
    print("flow f = {\n  stage a = b as c\n}") shouldContain "stage a = b as c"
    // `apply` would be a key
    print("from t | group by | apply f | agg _.count as n") shouldContain "| apply f"
    print("flow f = {\n  stage a = b\n}") shouldContain "stage a = b"
    print("from t where (a like 'x' escape '!') like 'y'") shouldContain
      "(a like 'x' escape '!') like 'y'"
  }

  test("should convert SQL that needs other words in Wvlet") {
    fromSql("select 1 where x = 1") shouldContain "from [[1]]\nwhere x = 1"
    fromSql("select a in (select 1 where x = 1) from t") shouldContain "from [[1]]"
    fromSql("select decimal '1.50'") shouldContain "'1.50':decimal[3,2]"
    fromSql("select json '{\"a\": 1}'") shouldContain ":json"
    fromSql("select (json '{}')['a']") shouldContain "('{}':json)['a']"
    fromSql("select * from t, unnest(a = 1) as u(b)") shouldContain "unnest((a = 1))"
    fromSql("select (a like 'x' escape b) = c") shouldContain "(a like 'x' escape b) = c"
    // The + of Wvlet would join the text
    fromSql("select '1' + 1") shouldContain "sql\"(${'1'} + ${1})\""
    fromSql("select not not a") shouldContain "not (not a)"
    fromSql("select a = null, date\n-- c\n'2025-01-01' -- c") shouldContain "-- c\n-- c\n"
    // `with` would start the options of the schema
    fromSql("drop schema s; with a as (select 1) select * from a") shouldContain ";\n"
    fromSql("select * group by a") shouldContain "from [[1]]"
    fromSql("select 10 // 3") shouldContain "10.div(3)"
    fromSql("select (1 + 6) div -2") shouldContain "(1 + 6).div(-2)"
    fromSql("select -7 // 2") shouldContain "(-7).div(2)"
    // The type of a or 7 / 2 isn't known to be an integer in Wvlet
    fromSql("select a // 3") shouldContain "sql\"(${a} // ${3})\""
    fromSql("select 7.5 // 2") shouldContain "sql\"(${7.5} // ${2})\""
    fromSql("select (7 / 2) // 2") shouldContain "sql\"(${(7 / 2)} // ${2})\""
    fromSql("select cast(x as timestamp(3) with time zone)") shouldContain "with time zone"
    fromSql("select a in (1, x and y)") shouldContain "(x and y)"
    fromSql("select * from (values (1), (f(2))) t") shouldContain "[[1], [f(2)]]"
    fromSql("select map(array[1 + 1], array[2])") shouldContain "`map`([1 + 1], [2])"
    fromSql("select map {1: 'a'}") shouldContain "map {1: 'a'}"
    fromSql("select map {1.5: 'a'}") shouldContain "`map`([1.5], ['a'])"
    fromSql("select map {-1: 'a'}") shouldContain "`map`([-1], ['a'])"
    fromSql("select map {'k': 1}") shouldContain "map {\"k\": 1}"
    // Can be a map of two lists
    fromSql("select map(ks, vs) from t") shouldContain "`map`(ks, vs)"
    fromSql("select map(\"ks\", vs) from t") shouldContain "`map`(`ks`, vs)"
    fromSql("select map(array[1, 2], array[3])") shouldContain "`map`([1, 2], [3])"
    fromSql("select map('k', a) from t") shouldContain "map {\"k\": a}"
    fromSql("select map(1 + 1, 2, a, b) from t") shouldContain "`map`([1 + 1, a], [2, b])"
    for sql <- Seq("map {\"k\": 1}", "map([\"k\"], [1])") do
      fromSql(s"select ${sql}") shouldContain "map {`k`: 1}"
    fromSql("select (with a as (select 1) select * from a)") shouldContain "{ from {"
    fromSql("select * from \"count\"") shouldContain "from `count`"
    fromSql("----- note\nselect a from t") shouldContain "\n-- note\n"
  }

  test("should run SQL statements that Wvlet has no form of, with their comments") {
    for sql <- Seq(
        "prepare p from select 1",
        "describe input p",
        "explain (type distributed) select 1",
        "create view v as select 1",
        "alter table t add column if not exists a int",
        "create table t with (a = 1)"
      )
    do
      val printed = fromSql(s"-- why\n${sql}")
      printed shouldContain "-- why"
      printed shouldContain "execute sql"
  }

  test("should refuse SQL that would lose a part in Wvlet") {
    for sql <- Seq(
        "select sum(a) filter (where b) from t",
        "select lag(a) ignore nulls over (order by b) from t",
        "select a from t group by grouping sets ((a), ())",
        "select a from t lateral view explode(b) u as a",
        "select a from t order by a limit 3 offset 8"
      )
    do
      val e = intercept[WvletLangException](fromSql(sql))
      e.getMessage shouldContain "can't be converted to Wvlet"
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should convert a ruler of dashes to a comment of one line") {
    for ruler <- Seq("-" * 6, "-" * 8, "-" * 20, "-------- Section --------", "--- x ---") do
      val printed = fromSql(s"${ruler}\nselect a from t")
      printed.linesIterator.count(_.startsWith("-- ")) shouldBe 1
      printed shouldContain "select a"
      print(printed) shouldBe printed
  }

  test("should run an explained statement that Wvlet has no form of with all its comments") {
    val printed = fromSql("explain\n-- a\n-- b\ncreate view v as select 1")
    printed shouldContain "execute sql"
    printed shouldContain "-- a"
    printed shouldContain "-- b"
    print(printed) shouldContain "execute sql"
  }

  test("should keep what an ORDER BY of SQL reads") {
    // SQL sorts by the input column, a flow by the computed one
    for sql <- Seq(
        "select -a as a from t order by a + 1 limit 1",
        "select distinct -a as a from t order by a + 1",
        "select sum(a) as a from t group by b order by sum(a) + 1",
        "select cast(a as varchar) as a from t order by cast(a as integer)",
        // The key of the join is not u.b
        "select u.b as b from t left join u using (b) order by b + 0"
      )
    do
      intercept[WvletLangException](fromSql(sql)).statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    fromSql("select sum(a) as a from t group by b order by sum(a) desc") shouldContain
      "order by a desc"
    fromSql("select -a as a from t order by a") shouldContain "order by a"
    fromSql("select a from t order by a + 1") shouldContain "order by a + 1"
    fromSql("select SUM(a) as a from t group by b order by sum(a)") shouldContain "order by a"
    // These select the input's column, and `sum` is also the name of a function
    for (sql, key) <- Seq(
        "select u.a, o.b from u join o on u.id = o.id order by lower(a)" -> "lower(a)",
        "select o.a as a from orders o order by a * 2"                   -> "a * 2",
        "select b, sum(a) as sum from t group by b order by sum(a) / b"  -> "sum(a) / b"
      )
    do
      fromSql(sql) shouldContain s"order by ${key}"
  }

  test("should keep what an argument passes") {
    // For a parameter x, `x is null` would pass true or false
    print("from t select f(x = null)") shouldContain "f(x = null)"
    print("from t select f(x is null)") shouldContain "f(x is null)"
    print("run flow F(a: string = 'x', 3)") shouldContain "(a = (string = 'x'), 3)"
  }

  test("should not turn the table of a stage into another stage") {
    val stage = "stage b = f({from a}, 1)"
    print(s"flow c = {\n  ${stage}\n}") shouldNotContain "from f("
    print("flow c = {\n  stage b = from f({from a}, 1)\n}") shouldContain "from f("
  }

  test("should convert EXPLAIN of a statement, and a lambda next to an operator") {
    fromSql("explain create schema s") shouldContain "execute sql"
    fromSql("select f(a, x -> x is null - c) from t").replace("`", "") shouldContain
      "((x) -> x is null) - c"
  }

  test("should keep json texts, columns named like this_1, and the inputs of a stage") {
    print("from json\"[1]\"") shouldContain "from json\"[1]\""
    print("from t select this_1") shouldContain "select this_1"
    print("from t select a, (this)") shouldContain "(this)"
    val rows = "[[{from a}]] as t(id)"
    print(s"flow c = {\n  stage b = ${rows}\n}") shouldNotContain "= from"
    print(s"flow c = {\n  stage b = from ${rows}\n}") shouldContain "= from"
  }

  test("should add to an s string as to any other text") {
    val unit = CompilationUnit.fromWvletString("from t select s\"id\" + a, s\"${b}\" + a")
    val plan = RewriteExpr.rewriteOnly(WvletParser(unit).parse())
    val sql  = SqlGenerator(CodeFormatterConfig(sqlDBType = DBType.DuckDB)).print(plan)
    sql shouldNotContain "+"
  }

  test("should keep a comparison as an argument of a flow, and a function named like cast") {
    print("run flow F(x is 'a')") shouldContain "((x = 'a'))"
    print("run flow F(x = 'a')") shouldContain "F(x = 'a')"
    print("select `CAST`(1)") shouldContain "`CAST`(1)"
  }

  test("should print a comment at the key of a semi join once") {
    val wv = fromSql("select a from l semi join r using (\n-- the key\na)")
    wv.split("-- the key", -1).length shouldBe 2
  }

  test("should keep a constraint of a field whose type has a comment") {
    val text = "type t = {\n  a: int --- c --- primary key\n}"
    print(print(text)) shouldContain "primary key"
    print("type t = {\n  a: int\n  unique: string\n}") shouldContain "unique: string"
  }

  test("should quote a struct's field that is a word of Wvlet") {
    val printed = print("select {'count': 1, 'depends': 2, 'x': 3} as o")
    printed shouldContain "{`count`: 1, `depends`: 2, x: 3}"
    print(printed) shouldBe printed
  }

  test("should keep a join on the right side of an outer join") {
    val joined = "t left join u on t.k = u.k"
    print(s"from a\nfull join from ${joined}") shouldContain "{"
    print(s"from a\ncross join from ${joined}") shouldNotContain "{"
  }

  test("should refuse SQL that would end the text of execute sql") {
    intercept[WvletLangException] {
      fromSql("create table \"\"\"a\" as select 1")
    }.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should print a comment at the table of a semi join once") {
    for table <- Seq("t as\nl", "\ns.l") do
      val wv = fromSql(
        s"select a from ${table} anti join (-- the table\nselect a from u) as r using (a)"
      )
      wv.split("-- the table", -1).length shouldBe 2
  }

  test("should add no braces to a query with a comment") {
    val printed = print("from {\n  -- one\n  from { from a } as b\n  select x\n} as c")
    printed shouldContain "-- one"
    printed shouldNotContain "{ from a }"
    print(printed) shouldBe printed
  }

  test("should refuse a function of SQL that would read the files of a workspace") {
    for f <- Seq("files", "read_text", "read_bytes", "blame") do
      intercept[WvletLangException](fromSql(s"select a from ${f}(b)")).statusCode shouldBe
        StatusCode.NOT_IMPLEMENTED
    fromSql("select a from read_text('x.md')") shouldContain "read_text('x.md')"
  }

  test("should print a comma after a nested join as a cross join") {
    for join <- Seq("join", "cross join") do
      val printed = print(s"from s ${join} from t join u on k and d, n").replaceAll("\\s+", " ")
      printed shouldContain "cross join n"
      print(printed).replaceAll("\\s+", " ") shouldBe printed
  }

  test("should print a comma after the second joins of a query as a cross join") {
    def convert(from: String): String = fromSql(s"select * from ${from}")
      .replaceAll("\\s+", " ")
      .replace(" ,", ",")
    val twice = "s join a on s.x = a.x, n join b on n.x = b.x"
    convert(s"${twice}, e") shouldContain s"from ${twice} cross join e"
    convert(s"${twice}, e, f") shouldContain s"from ${twice} cross join e cross join f"
    convert(s"${twice}, e join f on e.x = f.x") shouldContain
      s"from ${twice} cross join e join f on e.x = f.x"
    // One group of joins takes commas on both sides
    for from <- Seq("s, n join b on n.x = b.x, e, f", "s join a on s.x = a.x, n, e") do
      convert(from) shouldContain s"from ${from}"
  }

  test("should read the side of a trim in any case") {
    fromSql("select trim(Both from a) from t").replace("`", "") shouldContain "trim(a)"
    fromSql("select trim(Leading from a) from t").replace("`", "") shouldContain "ltrim(a)"
  }

  test("should keep a line break in a text of execute sql") {
    fromSql("execute q('a\n${b', 40)") shouldContain "'a\n\\${b'"
  }

  test("should refuse a recursive query, and drop RECURSIVE from another") {
    intercept[WvletLangException] {
      fromSql(
        "with recursive t as (select 1 as n union all select n + 1 from t where n < 5) " +
          "select * from t"
      )
    }.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    fromSql("with recursive t as (select 1 as n) select * from t") shouldContain "with t as"
  }

  test("should keep the comments inside a package name") {
    val printed = print("package a.\n-- one\n-- two\nb\nfrom t")
    printed shouldContain "-- one\n-- two\npackage a.b"
    print(printed) shouldBe printed
  }

  test("should not take a step of a flow for a grouping key") {
    for step <- Seq(
        "activate('x')",
        "wait('1m')",
        "route { case a -> b }",
        "fork { stage a = from t }"
      )
    do
      val printed = print(s"model m = {\n  from t\n  | group by | ${step}\n}")
      printed shouldContain s"| ${step.takeWhile(_.isLetter)}"
      print(printed) shouldBe printed
      print(s"flow f = {\n  stage s = from t | group by | ${step}\n}").replaceAll(
        "\\s",
        ""
      ) shouldContain s"groupby|${step.takeWhile(_.isLetter)}"
  }

  test("should keep the properties of a replaced table") {
    val sql = "create or replace table u with (bucket_count = 4) as select a from t"
    fromSql(sql) shouldContain "bucket_count = 4"
    fromSql("create or replace table u as select a from t") shouldContain "save to u"
  }

  test("should keep the names of a WITH query in parentheses from the next query of a union") {
    val query = "with t as (select 1 as a) select * from t"
    for (first, op) <- Seq(
        s"(${query})"         -> "union all",
        s"(${query})"         -> "intersect",
        s"(${query} limit 1)" -> "union all",
        s"(${query}) limit 1" -> "union all"
      )
    do
      val sql = s"(${first}) ${op} select * from t"
      fromSql(sql) shouldContain "from { with t as"
    fromSql(s"${query} union all select * from t") shouldNotContain "from { with"
  }

  test("should keep the body of a def apart from the operators around its call") {
    def printed(call: String): String =
      val unit = CompilationUnit.fromWvletString(s"""def f(x: int): boolean = x = 1 or x = 2
           |def g(x: int): int = x + 1
           |from [[1, 3]] as t(a, c)
           |where ${call}""".stripMargin)
      Compiler(CompilerOptions(workEnv = WorkEnv("."))).compileSingleUnit(unit)
      WvletGenerator().print(unit.resolvedPlan)
    printed("f(a) and c = 3") shouldContain "where (a = 1 or a = 2) and c = 3"
    printed("not f(a)") shouldContain "where not (a = 1 or a = 2)"
    printed("f(a) is null") shouldContain "where (a = 1 or a = 2) is null"
    printed("g(a) * 2 > c") shouldContain "where (a + 1) * 2 > c"
    printed("c * g(a) > 2") shouldContain "where c * (a + 1) > 2"
  }

end WvletGeneratorTest
