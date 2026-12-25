package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.vector.Interval
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

/**
  * Expressions that differ only in what a row function's closure holds (a unit, an interval, a
  * sign, a lambda) are different expressions wherever the engine matches them by signature: each
  * query returns DuckDB's rows
  */
class EngineExpressionIdentityTest extends UniTest:
  private val conformance = EngineConformance.tpch(OptimizerOptions().withValidatePlans(true))

  override def afterAll: Unit = conformance.close()

  private def check(source: SourceFile): Unit =
    val unit     = CompilationUnit(source)
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
    )
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val text      = source.getContentAsString
    val rel       = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${text}"))
    // A failure, not an error, so that the other tests still run
    val result =
      try
        conformance.compare(text, rel)
      catch
        case e: Exception =>
          fail(s"${e.getMessage}\n${text}")
    if !result.matched || result.message.startsWith("skipped") then
      fail(s"${result.message}\n${text}")

  private def sql(q: String): Unit = check(SourceFile.fromString("q.sql", q))
  private def wv(q: String): Unit  = check(SourceFile.fromString("q.wv", q))

  /** Two expressions as arguments of one aggregation, next to each other and filtered */
  private def aggregates(a: String, b: String): Unit = sql(
    s"select max(${a}) as a, max(${b}) as b, count(distinct ${a}) as c, count(distinct ${b}) as d from orders"
  )

  private val year  = "date_part('year', o_orderdate)"
  private val month = "date_part('month', o_orderdate)"
  private val toY   = "cast(date_trunc('year', o_orderdate) as date)"
  private val toM   = "cast(date_trunc('month', o_orderdate) as date)"

  for (name, a, b) <- Seq(
      ("date_part units", year, month),
      ("date_trunc units", toY, toM),
      (
        "date_diff units",
        "date_diff('month', o_orderdate, date '1999-01-01')",
        "date_diff('day', o_orderdate, date '1999-01-01')"
      ),
      (
        "date_sub units",
        "date_sub('month', o_orderdate, date '1999-01-01')",
        "date_sub('day', o_orderdate, date '1999-01-01')"
      ),
      (
        "intervals",
        "cast(o_orderdate + interval '1' month as date)",
        "cast(o_orderdate + interval '1' day as date)"
      ),
      (
        "added and subtracted days",
        "o_orderdate + cast(o_custkey % 5 as int)",
        "o_orderdate - cast(o_custkey % 5 as int)"
      ),
      ("round digits", "round(o_totalprice, 1)", "round(o_totalprice, 0)"),
      (
        "round digits of doubles",
        "round(cast(o_totalprice as double), 1)",
        "round(cast(o_totalprice as double), 0)"
      ),
      ("negative round digits", "round(o_custkey, -1)", "round(o_custkey, -2)"),
      (
        "regexp_replace options",
        "regexp_replace(o_clerk, '0', 'x')",
        "regexp_replace(o_clerk, '0', 'x', 'g')"
      ),
      (
        "regexp_extract groups",
        "regexp_extract(o_clerk, '(Cl)(erk)', 1)",
        "regexp_extract(o_clerk, '(Cl)(erk)', 2)"
      )
    )
  do
    test(s"tell ${name} apart in aggregates") {
      aggregates(a, b)
      aggregates(b, a)
    }

  end for

  test("tell conditions apart in aggregate filters") {
    sql("""select count(*) filter (where o_clerk like o_orderstatus) as a,
          |  count(*) filter (where o_clerk not like o_orderstatus) as b
          |from orders""".stripMargin)
    sql(s"""select sum(case when ${toM} = date '1996-01-01' then 1 else 0 end) as a,
           |  sum(case when ${toY} = date '1996-01-01' then 1 else 0 end) as b
           |from orders""".stripMargin)
  }

  /** The engine's rows of a query, for what DuckDB has no same syntax for */
  private def rows(q: String): Seq[Seq[Any]] =
    val unit = CompilationUnit.fromWvletString(q)
    val r    = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
      .compileSingleUnit(unit)
    given Context = r.context
    val rel       = GenSQL.expand(
      EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${q}")),
      summon[Context]
    )
    val op = conformance.engine.physicalPlan(rel)
    try op.drain().flatMap(b => (0 until b.size).map(i => b.row(i).toSeq))
    finally op.close()

  test("tell lambdas and struct fields apart") {
    val xs = "from [[[1, 2, 3]], [[4, 5]]] as t(xs)"
    rows(s"""${xs}
         |select max(list_transform(xs, x -> x + 1)[1]) as a, max(list_transform(xs, x -> x + 2)[1]) as b
         |""".stripMargin).map(_.map(String.valueOf)) shouldBe Seq(Seq("5", "6"))
    rows(s"""${xs}
         |select max(list_filter(xs, x -> x > 1)[1]) as a, max(list_filter(xs, x -> x > 4)[1]) as b
         |""".stripMargin).map(_.map(String.valueOf)) shouldBe Seq(Seq("4", "5"))
    // Parameters of other names are other lambdas, with equal rows
    rows(s"""${xs}
         |select max(list_transform(xs, x -> x * 2)[1]) as a, max(list_transform(xs, y -> y * 2)[1]) as b
         |""".stripMargin).map(_.map(String.valueOf)) shouldBe Seq(Seq("8", "8"))
  }

  test("tell subqueries of tuple IN apart") {
    wv("""from orders
         |where ((o_custkey, o_orderkey) in (from orders where o_custkey < 500 select o_custkey, o_orderkey)
         |    and o_orderstatus = 'F')
         |  or ((o_custkey, o_orderkey) in (from orders where o_custkey > 1000 select o_custkey, o_orderkey)
         |    and o_orderstatus = 'O')
         |select o_orderkey""".stripMargin)
  }

  test("tell group keys apart, in GROUP BY, select items, HAVING, and grouping()") {
    sql(s"select ${year} as y, ${month} as m, count(*) as c from orders group by ${year}, ${month}")
    sql(
      s"select ${toM} as m, ${toY} as y, count(*) as c from orders group by 1, 2 having ${toY} > date '1994-01-01'"
    )
    sql("""select o_orderstatus, o_orderpriority, max(o_custkey) as k,
          |  rank() over (partition by grouping(o_orderstatus)
          |    order by max(o_custkey), o_orderstatus, o_orderpriority) as a,
          |  rank() over (partition by grouping(o_orderpriority)
          |    order by max(o_custkey), o_orderstatus, o_orderpriority) as b
          |from orders group by rollup(o_orderstatus, o_orderpriority)""".stripMargin)
  }

  test("tell conjuncts of OR branches apart") {
    sql(s"""select o_orderkey from orders
           |where (${toY} = date '1996-01-01' and o_custkey < 500)
           |  or (${toM} = date '1996-01-01' and o_custkey > 1000)""".stripMargin)
  }

  test("tell scan conditions of subqueries over one table apart") {
    sql(s"""select (select count(*) from orders where ${toY} = date '1996-01-01') as a,
           |  (select count(*) from orders where ${toM} = date '1996-01-01') as b""".stripMargin)
  }

  test("tell partition keys, sort keys, arguments, and options of window calls apart") {
    sql(s"""select o_orderkey, count(*) over (partition by ${toY}) as a,
           |  count(*) over (partition by ${toM}) as b from orders""".stripMargin)
    sql(
      s"""select o_orderkey, rank() over (order by ${toY}) as a, rank() over (order by ${toM}) as b
           |from orders""".stripMargin
    )
    sql(s"""select o_orderkey, max(${year}) over (partition by o_custkey) as a,
           |  max(${month}) over (partition by o_custkey) as b from orders""".stripMargin)
    wv("""from [[1, null], [2, 10], [3, null], [4, 20]] as t(k, v)
         |select k, rank() over (order by v nulls first) as a,
         |  rank() over (order by v nulls last) as b""".stripMargin)
  }

  test("tell try_cast and cast apart") {
    sql(
      """select max(try_cast(o_clerk as double)) as a, max(cast(o_orderkey as double)) as b from orders"""
    )
  }

  test("find an expression again whose values differ between its bindings") {
    // The binder binds window calls and group keys twice: each binding runs the subquery
    val subquery =
      "(o_custkey, o_orderkey) in (from orders where random() < 0.5 select o_custkey, o_orderkey)"
    (1 to 3).foreach { _ =>
      rows(s"""from orders
              |select rank() over (order by if ${subquery} then 1 else 0) as r
              |agg _.count as c""".stripMargin).map(_.map(String.valueOf)) shouldBe
        Seq(Seq("15000"))
    }
    // The clock moves between the bindings
    (1 to 50).foreach { _ =>
      rows("""from orders where o_orderkey < 10
             |select o_orderkey, rank() over (
             |  order by o_orderdate::timestamp + (now() - '2024-01-01 00:00:00'::timestamp)) as r
             |agg _.count as c""".stripMargin).size shouldBe 1
      rows("""from orders where o_orderkey < 10
             |select o_orderkey, rank() over (order by now(), o_orderkey) as r
             |agg _.count as c""".stripMargin).size shouldBe 1
    }
  }

  /** A value with its class, also of nested values: their text alone doesn't tell types apart */
  private def classed(v: Any): String =
    v match
      case null =>
        "null"
      case xs: Seq[?] =>
        xs.map(classed).mkString("[", ",", "]")
      case m: scala.collection.Map[?, ?] =>
        m.map((k, x) => s"${classed(k)}=${classed(x)}").mkString("{", ",", "}")
      case i: Interval =>
        s"interval(${i.months},${i.days},${i.micros})"
      case x =>
        s"${x}:${x.getClass.getSimpleName}"

  private def rawRows(q: String): Seq[Seq[String]] =
    val unit = CompilationUnit.fromSqlString(q)
    val r    = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.DuckDB)
    ).compileSingleUnit(unit)
    given Context = r.context
    val rel       = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${q}"))
    conformance.engine.execute(rel).rows.map(r => r.indices.map(i => classed(r(i)))).toSeq

  /** Calls of two constants return together what each returns alone */
  private def aloneAndTogether(a: String, b: String)(call: String => String): Unit =
    val from             = "from (values (1), (2)) as t(k)"
    def alone(x: String) = rawRows(s"select ${call(x)} as a ${from}").map(_.head)
    val (xs, ys)         = (alone(a), alone(b))
    xs == ys shouldBe false
    rawRows(s"select ${call(a)} as a, ${call(b)} as b ${from}") shouldBe
      xs.zip(ys).map((x, y) => Seq(x, y))

  // Not foldable to a constant, so that the calls of two constants are matched by signature
  private def perRow(x: String): String = s"case when k > 0 then ${x} end"

  for (a, b) <- Seq(
      "[1]"                 -> "['1']",
      "[true]"              -> "['true']",
      "[null]"              -> "['null']",
      "[1]"                 -> "[1.0e0]",
      "[1]"                 -> "[cast(1 as bigint)]",
      "[1.5]"               -> "['1.5']",
      "[[1]]"               -> "[['1']]",
      "['1', '2']"          -> "['1,2']",
      "map {1: 2}"          -> "map {'1': 2}",
      "map {'a': 1}"        -> "map {'a': '1'}",
      "interval '1' second" -> "interval '1.5' second"
    )
  do
    test(s"tell ${a} and ${b} apart") {
      Seq((a, b), (b, a)).foreach { (a, b) =>
        aloneAndTogether(a, b)(x => s"max(${perRow(x)})")
        aloneAndTogether(a, b)(x => s"max(${perRow(x)}) filter (where k > 1)")
        aloneAndTogether(a, b)(x => s"first_value(${perRow(x)}) over (order by k)")
        // Group keys: the items are expressions over the keys they match
        def grouped(xs: Seq[String]) = rawRows(
          s"select ${xs.mkString(", ")}, count(*) as c from (values (1), (2)) as t(k) group by ${xs
              .mkString(", ")}"
        )
        val (x, y) = (perRow(a), perRow(b))
        grouped(Seq(x, y)) shouldBe
          Seq(Seq(grouped(Seq(x)).head.head, grouped(Seq(y)).head.head, "2:Long"))
      }
    }

  test("tell nested constants of OR branches apart") {
    def keys(cond: String) = rawRows(
      s"select k from (values (1), (2)) as t(k) where ${cond} order by k"
    )
    // Conditions whose rows depend on the type: 10 is above 9, and '10' is not
    for (isX, isY) <- Seq(
        s"${perRow("[10]")} > [9]"        -> s"${perRow("['10']")} > [9]",
        s"${perRow("map {1: 2}")}[1] = 2" -> s"${perRow("map {'1': 2}")}[1] = 2"
      )
    do
      val (xs, ys) = (keys(isX), keys(isY))
      if xs == ys then
        fail(s"${isX} and ${isY} keep the same rows: ${xs}")
      val expected = xs.filter(_ == Seq("1:Integer")) ++ ys.filter(_ == Seq("2:Integer"))
      keys(s"(${isX} and k = 1) or (${isY} and k = 2)") shouldBe expected
  }

end EngineExpressionIdentityTest
