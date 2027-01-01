package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

/**
  * The window rewrites (`collapse_window_frames`, `window_partition_filters`, `window_semi_joins`,
  * `reduce_window_keys`, `window_top_n_prefix`) return the rows of the unoptimized plan and of
  * DuckDB, and fire only where they apply
  */
class EngineWindowRewritesTest extends UniTest:
  private val rewrites = Seq(
    Optimization.CollapseWindowFrames,
    Optimization.WindowPartitionFilters,
    Optimization.WindowSemiJoins,
    Optimization.ReduceWindowKeys,
    Optimization.WindowTopNPrefix
  )

  private val options     = OptimizerOptions().withValidatePlans(true)
  private val conformance = EngineConformance.tpch(options, declaredKeys = true)
  private val engine      = conformance.engine
  private val off         = engine.withOptimizer(options.withDisabled(rewrites*))

  override def afterAll: Unit = conformance.close()

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  /**
    * A filter over a select with windows, as a subquery: the generated SQL folds `where` into the
    * SELECT, which filters before the windows, unless it reads a window's column
    */
  private def filtered(select: String, where: String): String =
    s"""from {
       |${select}
       |} as t
       |where ${where}""".stripMargin

  /** The plan with only `o` disabled, then with everything on */
  private def plans(query: String, o: Optimization, sql: Boolean = false): (String, String) =
    val unit =
      if sql then
        CompilationUnit.fromSqlString(query)
      else
        CompilationUnit.fromWvletString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    val e         = GenSQL.expand(q, summon[Context])
    val without   = engine.withOptimizer(options.withDisabled(o))
    // The rows match DuckDB's with everything on, with only `o` off, and with no rewrite
    conformance.assertMatches(query, e)
    conformance.assertMatches(query, e, target = without)
    conformance.assertMatches(query, e, target = off)
    (without.explain(e), engine.explain(e))

  private def fires(o: Optimization)(query: String): String =
    val (before, after) = plans(query, o)
    debug(s"${before}\n=>\n${after}")
    if before == after then
      fail(s"${o.name} didn't change the plan:\n${query}\n${after}")
    after

  private def stays(o: Optimization)(query: String): Unit =
    val (before, after) = plans(query, o)
    after shouldBe before

  // ---- collapse_window_frames

  private val collapse = Optimization.CollapseWindowFrames

  test("collapse frames of the current row for each aggregate") {
    val over = "over (partition by l_suppkey order by l_orderkey rows[0, 0])"
    val plan =
      fires(collapse)(s"""from lineitem
         |select l_orderkey, l_linenumber,
         |  sum(l_linenumber) ${over} as a, sum(l_quantity) ${over} as b,
         |  count(l_comment) ${over} as c, count(*) ${over} as d,
         |  min(l_shipdate) ${over} as e, max(l_shipmode) ${over} as f,
         |  avg(l_linenumber) ${over} as g, first_value(l_tax) ${over} as h,
         |  last_value(l_tax) ${over} as i, sum(l_tax::double) ${over} as j""".stripMargin)
    plan shouldNotContain "Window"
  }

  test("collapse frames over NULLs") {
    val over = "over (partition by g order by v rows[0, 0])"
    val plan =
      fires(collapse)(s"""from [['a', 1], ['a', null], ['b', 2], [null, null]] as t(g, v)
         |select g, v, sum(v) ${over} as s, count(v) ${over} as c, avg(v) ${over} as a,
         |  max(v) ${over} as m""".stripMargin)
    plan shouldNotContain "Window"
  }

  test("collapse rankings, lag and aggregates over partitions of one row") {
    val over = "over (partition by o_orderkey order by o_orderdate)"
    val plan =
      fires(collapse)(s"""from orders
         |select o_orderkey, rank() ${over} as r, row_number() ${over} as n,
         |  lag(o_custkey) ${over} as l, lag(o_custkey, 1, o_custkey) ${over} as ld,
         |  percent_rank() ${over} as p, cume_dist() ${over} as u, sum(o_totalprice) ${over} as s
         |""".stripMargin)
    plan shouldNotContain "Window"
  }

  test("keep RANGE frames with offsets over partitions of one row") {
    // The frame of `2 preceding and 1 preceding` is empty, not the current row
    val (before, after) = plans(
      """select o_orderkey, count(*) over (partition by o_orderkey order by o_orderdate
        |  range between 2 preceding and 1 preceding) as n from orders""".stripMargin,
      collapse,
      sql = true
    )
    after shouldBe before
  }

  test("keep the calls that read other rows") {
    stays(collapse)("""from lineitem
        |select l_orderkey, l_linenumber,
        |  sum(l_quantity) over (partition by l_orderkey order by l_linenumber
        |    rows[-1, 0]) as s,
        |  row_number() over (partition by l_orderkey order by l_linenumber
        |    rows[0, 0]) as rn""".stripMargin)
    // l_orderkey alone isn't unique; a join may repeat a unique key
    stays(collapse)("""from orders
        |join lineitem on o_orderkey = l_orderkey
        |select o_orderkey, l_linenumber,
        |  rank() over (partition by o_orderkey order by l_linenumber) as r""".stripMargin)
  }

  test("keep a window on the spilling path rather than leave its rankings alone") {
    val q =
      """from lineitem
        |select l_orderkey, l_suppkey, l_linenumber,
        |  rank() over (partition by l_suppkey order by l_orderkey) as r,
        |  max(l_tax) over (partition by l_suppkey order by l_orderkey rows[0, 0]) as m
        |where r <= 2""".stripMargin
    stays(collapse)(q)
    // Bounded, and not by the streamed top-N, whose rows can't spill
    val plan = fires(prefix)(q)
    plan shouldContain "top=2"
    plan shouldNotContain "streamed"
  }

  test("collapse some calls of a window and keep the others") {
    val over = "over (partition by l_suppkey order by l_orderkey, l_linenumber"
    val plan =
      fires(collapse)(s"""from lineitem
         |select l_orderkey, l_linenumber, lead(l_tax) ${over}) as l,
         |  max(l_tax) ${over} rows[0, 0]) as m""".stripMargin)
    plan shouldContain "win:lead"
    plan shouldNotContain "win:max"
  }

  // ---- window_partition_filters

  private val partition = Optimization.WindowPartitionFilters

  private def yearly(where: String, key: String = "year(o_orderdate)") = filtered(
    s"""from orders
         |select o_orderkey, o_orderdate, o_custkey,
         |  avg(o_totalprice) over (partition by ${key}) as a""".stripMargin,
    where
  )

  test("derive filters of whole date partitions from each comparison") {
    for
      where <- Seq(
        "o_orderdate >= '1996-02-15':date",
        "o_orderdate > '1995-12-31':date",
        "o_orderdate <= '1994-06-30':date",
        "o_orderdate < '1994-06-30':date",
        "o_orderdate = '1996-02-15':date",
        "'1996-02-15':date <= o_orderdate",
        "o_orderdate between '1995-03-01':date and '1996-02-01':date"
      )
      key <- Seq(
        "year(o_orderdate)",
        "date_trunc('month', o_orderdate)",
        "date_trunc('week', o_orderdate)"
      )
    do
      fires(partition)(yearly(where, key))
  }

  test("drop the comparison above the window when it bounds whole partitions") {
    val plan =
      fires(partition)(
        yearly("o_orderdate >= '1996-01-01':date", "date_trunc('year', o_orderdate)")
      )
    // The scan is filtered, and no filter reads the window
    plan shouldContain "o_orderdate"
    plan.linesIterator.count(_.contains("Filter")) <= 1 shouldBe true
  }

  test("derive filters through a projection below the window") {
    fires(partition)(
      filtered(
        """from orders
          |select o_orderkey, o_orderdate, o_totalprice, year(o_orderdate) as y
          |select o_orderkey, o_orderdate, sum(o_totalprice) over (partition by y) as s"""
          .stripMargin,
        "o_orderdate >= '1997-05-05':date"
      )
    )
  }

  test("push filters that the partition key determines") {
    // o_orderkey is declared unique, so it determines o_orderstatus
    fires(partition)(
      filtered(
        """from lineitem
          |join orders on o_orderkey = l_orderkey
          |select o_orderkey, o_orderstatus, l_linenumber,
          |  rank() over (partition by o_orderkey order by l_linenumber) as r""".stripMargin,
        "o_orderstatus = 'F'"
      )
    )
    // x + 1 determines x, and a month its year
    fires(partition)(
      filtered(
        """from orders
          |select o_orderkey, o_custkey,
          |  sum(o_totalprice) over (partition by o_custkey + 1 order by o_orderkey) as s"""
          .stripMargin,
        "o_custkey < 10"
      )
    )
    fires(partition)(yearly("year(o_orderdate) = 1996", "date_trunc('month', o_orderdate)"))
  }

  test("keep filters that would split partitions") {
    // A year doesn't determine its week, and the calls must agree on the partitions
    stays(partition)(yearly("date_trunc('week', o_orderdate) = '1996-01-01':date"))
    // Nor does a week, which can span two years
    stays(partition)(yearly("year(o_orderdate) = 1996", "date_trunc('week', o_orderdate)"))
    stays(partition)(yearly("o_orderdate >= '1996-02-15':date", "month(o_orderdate)"))
    stays(partition)(yearly("o_orderdate != '1996-02-15':date"))
    stays(partition)(yearly("o_custkey % 2 = 0", "o_custkey % 4 "))
    stays(partition)(
      filtered(
        """from orders
          |select o_orderkey, o_orderdate,
          |  avg(o_totalprice) over (partition by year(o_orderdate)) as a,
          |  avg(o_totalprice) over (partition by o_custkey) as b""".stripMargin,
        "o_orderdate >= '1996-02-15':date"
      )
    )
  }

  // ---- window_semi_joins

  private val semi = Optimization.WindowSemiJoins

  private def existing(not: String, key: String) =
    s"""from {
       |  from orders
       |  select o_orderkey, o_custkey, o_clerk,
       |    rank() over (partition by o_custkey order by o_orderkey) as r
       |} as o
       |where r <= 2 and ${not} exists { from customer as c where c.c_custkey = o.${key} and c.c_nationkey < 5 }
       |select o_orderkey, o_custkey, r""".stripMargin

  test("run semi and anti joins on the partition key below the window") {
    for not <- Seq("", "not") do
      val plan = fires(semi)(existing(not, "o_custkey"))
      plan shouldContain "top=2"
  }

  test("keep semi joins on other columns above the window") {
    stays(semi)(existing("", "o_orderkey"))
  }

  // ---- reduce_window_keys

  private val keys = Optimization.ReduceWindowKeys

  test("drop partition and sort keys that others determine") {
    // Declared unique key, repeated keys, constants, and expressions over partition keys
    fires(keys)(
      """from lineitem
        |join orders on o_orderkey = l_orderkey
        |select l_orderkey, l_linenumber, rank() over (
        |  partition by o_orderkey, o_orderstatus, o_clerk order by l_linenumber) as r"""
        .stripMargin
    )
    fires(keys)("""from lineitem
        |select l_orderkey, l_linenumber, sum(l_quantity) over (
        |  partition by l_suppkey
        |  order by l_suppkey + 1, l_orderkey, l_orderkey desc, l_linenumber) as r""".stripMargin)
    fires(keys)("""from lineitem
        |where l_shipmode = 'AIR'
        |select l_orderkey, l_linenumber, rank() over (
        |  partition by l_shipmode, l_suppkey order by l_shipmode, l_orderkey) as r""".stripMargin)
    // Every sort key is constant in a partition: each row is a peer of the others
    fires(keys)("""from lineitem
        |select l_orderkey, l_linenumber, count(*) over (
        |  partition by l_suppkey order by l_suppkey) as n, sum(l_linenumber) over (
        |  partition by l_suppkey order by l_suppkey) as r""".stripMargin)
  }

  test("keep keys that no other key determines") {
    stays(keys)("""from lineitem
        |select l_orderkey, l_linenumber, rank() over (
        |  partition by l_orderkey, l_shipmode order by l_linenumber % 2, l_linenumber) as r
        |""".stripMargin)
  }

  // ---- window_top_n_prefix

  private val prefix = Optimization.WindowTopNPrefix

  test("bound windows with other calls that read only the rows before") {
    val over = "over (partition by l_suppkey order by l_shipdate)"
    val plan =
      fires(prefix)(s"""from lineitem
         |select l_suppkey, l_shipdate, rank() ${over} as r, dense_rank() ${over} as d,
         |  sum(l_quantity) ${over} as s, count(*) ${over} as c, min(l_tax) ${over} as m
         |where r <= 3""".stripMargin)
    plan shouldContain "top=3 with ties"
  }

  test("bound dense_rank() by its distinct keys") {
    for (where, k) <- Seq("d <= 3" -> 3, "d < 2" -> 1, "d = 2" -> 2, "d between 2 and 4" -> 4) do
      val plan =
        fires(prefix)(s"""from lineitem
           |select l_suppkey, l_shipmode,
           |  dense_rank() over (partition by l_suppkey order by l_shipmode desc) as d
           |where ${where}""".stripMargin)
      plan shouldContain s"top=${k} dense"
  }

  test("keep windows whose other calls read later rows") {
    val over = "over (partition by l_suppkey order by l_orderkey, l_linenumber)"
    for other <- Seq(
        s"lead(l_tax) ${over}",
        s"percent_rank() ${over}",
        s"cume_dist() ${over}",
        s"ntile(3) ${over}",
        "sum(l_quantity) over (partition by l_suppkey)",
        "sum(l_quantity) over (partition by l_suppkey order by l_orderkey, l_linenumber " +
          "rows[0, 1])"
      )
    do
      stays(prefix)(s"""from lineitem
           |select l_orderkey, l_linenumber, rank() ${over} as r, ${other} as o
           |where r <= 3""".stripMargin)
    // A bound on another call isn't a rank bound
    stays(prefix)(s"""from lineitem
         |select l_orderkey, l_linenumber, rank() ${over} as r, count(*) ${over} as c
         |where c <= 3""".stripMargin)
  }

  test("not bound calls partitioned by different units of one date") {
    // A RowFn's signature doesn't hold the unit, so both windows have the same one
    for calls <- Seq(("m", "y"), ("y", "m")) do
      val rank =
        "rank() over (partition by date_trunc('month', o_orderdate) order by o_orderkey) as m"
      val sum =
        "sum(o_custkey) over (partition by date_trunc('year', o_orderdate) order by o_orderkey) as y"
      val items =
        if calls._1 == "m" then
          s"${rank}, ${sum}"
        else
          s"${sum}, ${rank}"
      stays(prefix)(s"""from orders
           |select o_orderkey, ${items}
           |where m <= 2""".stripMargin)
    // The same unit is one window
    val over = "over (partition by date_trunc('month', o_orderdate) order by o_orderkey)"
    fires(prefix)(s"""from orders
         |select o_orderkey, rank() ${over} as r, sum(o_custkey) ${over} as s
         |where r <= 2""".stripMargin) shouldContain "top=2"
  }

  test("keep the bound of a window whose sort key is constant") {
    val over = "over (partition by l_suppkey order by l_shipmode)"
    val plan =
      fires(prefix)(s"""from lineitem
         |where l_shipmode = 'AIR'
         |select l_suppkey, rank() ${over} as r, sum(l_quantity) ${over} as s
         |where r <= 2""".stripMargin)
    plan shouldContain "top=2"
  }

  test("run each of several semi and anti joins below the window") {
    val plan =
      fires(semi)("""from {
        |  from orders
        |  select o_orderkey, o_custkey, sum(o_totalprice) over (partition by o_custkey) as s
        |} as o
        |where exists { from customer as c where c.c_custkey = o.o_custkey and c.c_nationkey < 20 }
        |  and not exists { from customer as d where d.c_custkey = o.o_custkey and d.c_acctbal < 0 }
        |select o_orderkey, s""".stripMargin)
    // The plan reads source first: no join after the window
    val lines  = plan.linesIterator.toIndexedSeq
    val window = lines.lastIndexWhere(_.contains("Window"))
    lines.drop(window).exists(_.contains("Join")) shouldBe false
  }

end EngineWindowRewritesTest
