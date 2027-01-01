/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.exec.AggSpill
import wvlet.lang.engine.exec.JoinSpill
import wvlet.lang.engine.exec.SortSpill
import wvlet.lang.engine.exec.WindowSpill
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths

/**
  * `-0.0` equals `0.0`, and NaN equals NaN and is above every number, in every operation that
  * compares doubles, as in DuckDB. What tells the zeros apart (`atan2`, dividing by them) still
  * does
  */
class EngineDoubleEqualityTest extends UniTest:
  private val dir = Paths.get("target/engine-test/double-equality").toAbsolutePath
  Files.createDirectories(dir)

  private val rowCount = 3000

  // x: both zeros, NaN, NULL, and numbers. x2: the same values, paired differently
  private def value(i: String) =
    s"""case ${i} % 8 when 0 then 0e0 when 1 then -0e0 when 2 then 'NaN'::double when 3 then null
       | when 4 then -1e0 when 5 then 2.5e0 when 6 then -0e0 else 'Infinity'::double end"""
      .stripMargin

  private val tables = Seq(
    "t" -> s"""select i as k, i % 5 as g, ${value("i")} as x, ${value("(i // 8)")} as x2
         |from range(${rowCount}) r(i)""".stripMargin,
    "r"        -> s"select i as k2, ${value("i")} as y from range(1, 24, 3) r(i)",
    "e"        -> "select 1 as k2, -0e0 as y where false",
    "negative" -> "select i as k, -0e0 as x from range(10) t(i)",
    "positive" -> "select i as k, 0e0 as x from range(10) t(i)"
  )

  private val conformance = EngineConformance(
    dir.toString,
    tables.flatMap { (name, sql) =>
      val path = dir.resolve(s"${name}.parquet")
      Seq(
        s"copy (${sql}) to '${path}' (format parquet, row_group_size 2048)",
        s"create view ${name} as select * from '${path}'"
      )
    },
    e =>
      tables.foreach((t, _) => e.catalog.registerParquet(t, dir.resolve(s"${t}.parquet").toString)),
    OptimizerOptions().withValidatePlans(true)
  )

  override def afterAll: Unit = conformance.close()

  private val engine  = conformance.engine
  private val spilled = engine.withSpillThreshold(20000)
  private val plain   = engine.withOptimizer(
    OptimizerOptions().withDisabled(wvlet.lang.engine.plan.Optimization.values.toSeq*)
  )

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def check(queries: String*): Unit = checkOn(
    Seq("default" -> engine, "spilled" -> spilled, "no optimization" -> plain),
    queries
  )

  private def rowsOf(e: WvletEngine, query: String): Seq[String] =
    val unit      = CompilationUnit.fromSqlString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    e.execute(GenSQL.expand(q, summon[Context])).rows.map(_.mkString(",")).toSeq

  /** Rows in the same order too */
  private def checkOrder(queries: String*): Unit = checkOn(
    Seq("default" -> engine, "spilled" -> spilled, "no optimization" -> plain),
    queries,
    ordered = true
  )

  private def checkOn(
      engines: Seq[(String, WvletEngine)],
      queries: Seq[String],
      ordered: Boolean = false
  ): Unit =
    val failures = queries.flatMap { query =>
      val unit      = CompilationUnit.fromSqlString(query)
      val r         = compiler.compileSingleUnit(unit)
      given Context = r.context
      val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
      val e         = GenSQL.expand(q, summon[Context])
      engines.flatMap { (n, t) =>
        val r = conformance.compare(query, e, target = t, ordered = ordered)
        Option.when(!r.matched)(s"${n}: ${query}\n${r.message}")
      }
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  private val zeros = "(select k, g, x, x2 from t where x2 = 0e0 and x = 0e0)"

  test("the data holds both zeros") {
    for
      (table, negative, positive) <- Seq(("t", 750, 375), ("negative", 10, 0), ("positive", 0, 10))
      (condition, expected)       <- Seq("< -3e0" -> negative, "> 0e0" -> positive)
    do
      val q = s"select count(*) as n from ${table} where x = 0e0 and atan2(x, -1e0) ${condition}"
      rowsOf(engine, q) shouldBe Seq(expected.toString)
      check(q)
  }

  test("comparisons with a constant") {
    for
      op <- Seq("=", "<>", "<", "<=", ">", ">=")
      c  <- Seq("0e0", "-0e0", "2.5e0", "cast('NaN' as double)", "cast('Infinity' as double)")
    do
      check(s"select count(*) as n from t where x ${op} ${c}")
      check(s"select count(*) as n from t where ${c} ${op} x")
  }

  test("comparisons of columns") {
    Seq("=", "<>", "<", "<=", ">", ">=", "is distinct from", "is not distinct from").foreach(op =>
      check(s"select count(*) as n from t where x ${op} x2", s"select k, x ${op} x2 as b from t")
    )
    check(
      "select count(*) as n from t where x = k * 0",
      "select count(*) as n from t where x between 0e0 and 5e0",
      "select count(*) as n from t where x in (0e0, 7e0)",
      "select count(*) as n from t where x in (x2, 7e0)",
      "select count(*) as n from t where x not in (0e0, 7e0)",
      "select k, case x when 0e0 then 1 else 2 end as c from t",
      "select k, nullif(x, 0e0) as c from t",
      "select k, greatest(x, x2) = 0e0 as b, least(x, x2) = 0e0 as c from t where x <> 'NaN'::double and x2 <> 'NaN'::double",
      "select count(*) as n from t where [x] = [x2] and x is not null and x2 is not null",
      "select count(*) as n from t where list_contains([x2], x) and x = x and x < 1e9"
    )
  }

  test("grouping") {
    check(
      "select case when x = 0e0 then 0e0 else x end as z, count(*) as n from t group by x",
      "select case when x = 0e0 then 0e0 else x end as z, g, count(*) as n from t group by x, g",
      "select case when x = 0e0 then 0e0 else x end as z, case when x2 = 0e0 then 0e0 else x2 end as z2, count(*) as n, sum(k) as s from t group by x, x2",
      "select case when x = 0e0 then 0e0 else x end as z, g, count(*) as n from t group by rollup(x, g)",
      "select case when x = 0e0 then 0e0 else x end as z, g, count(*) as n from t group by grouping sets ((x), (g), (x, g))",
      "select case when x = 0e0 then 0e0 else x end as z, g from (select distinct x, g from t) d",
      s"select count(*) as n from (select distinct x from ${zeros} z) d",
      "select count(distinct x) as n from t where x < 1e9",
      "select g, count(distinct x) as n from t where x < 1e9 group by g",
      "select g, sum(distinct x) as n from t where x < 1e9 group by g",
      "select count(*) as n from t where x < 1e9 group by [x]",
      "select count(*) as n from (select list_extract([x], 1) as y from t) u group by y",
      "select count(*) as n from (select list_extract([x], 1) as y from t where k > 0) u group by y"
    )
  }

  test("set operations") {
    check(
      "select case when x = 0e0 then 0e0 else x end as z from (select x from t union select y from r) s",
      "select case when x = 0e0 then 0e0 else x end as z from (select x from t where x < 1e9 intersect all select y from r where y < 1e9) s",
      "select case when x = 0e0 then 0e0 else x end as z from (select x from t where x < 1e9 except all select y from r where y < 1e9) s"
    )
    check(
      "select case when x = 0e0 then 0e0 else x end as z from (select x from t intersect select y from r) s",
      "select case when x = 0e0 then 0e0 else x end as z from (select x from t except select y from r where y < 2e0) s"
    )
  }

  test("set operations over several columns") {
    val finite = "x is not null and x < 1e9"
    for
      op  <- Seq("union", "intersect", "except", "intersect all", "except all")
      rhs <- Seq("select k % 2 as a, x from positive", "select k % 2 as a, x from negative")
    do
      check(
        s"select a, case when x = 0e0 then 0e0 else x end as z from (select k % 2 as a, x from t where ${finite} ${op} ${rhs}) s"
      )
  }

  test("maps and lists of doubles") {
    val finite = "x < 1e9 and x2 < 1e9"
    check(
      s"select k, map([1], [x]) = map([1], [x2]) as b from t where ${finite}",
      s"select k, map([x], [1]) = map([x2], [1]) as b from t where ${finite}",
      s"select k, [x, x2] < [x2, x] as b from t where ${finite}",
      s"select k, rank() over (order by [x, 1e0]) as r from t where ${finite}",
      s"select count(*) as n from t where ${finite} group by map([1], [x])"
    )
  }

  test("NaN is above every number in min and max, and equals NaN") {
    val nan = "cast('NaN' as double)"
    check(
      "select min(x) as a, max(x) as b, min(x2) as c, max(x2) as d from t",
      "select g, min(x) as a, max(x) as b from t group by g",
      "select g, min(x) as a, max(x) as b from t where x is null or x <> 'Infinity'::double group by g",
      "select k, max(x) over (order by k rows between 2 preceding and current row) as a, min(x) over (order by k rows between 2 preceding and current row) as b from t",
      "select k, max(x) over (partition by g order by k) as a, min(x) over (partition by g order by k) as b from t",
      "select count(distinct x) as n, count(distinct x2) as m from t",
      "select g, count(distinct x) as n from t group by g",
      "select count(*) as n from t group by [x]",
      "select count(distinct [x]) as n from t",
      s"select k, x in (${nan}, 5e0) as a, x not in (${nan}, 5e0) as b from t",
      s"select k from t where x in (1e0, 2e0, 3e0, 4e0, 5e0, 6e0, 7e0, 8e0, 9e0, 10e0, 11e0, 12e0, ${nan})",
      s"select min(x) as m from (values (${nan}), ('-Infinity'::double), (1e0)) as v(x)",
      s"select max(x) as m from (values (1e0), (${nan})) as v(x)"
    )
  }

  // A row group with one of the zeros only: statistics and dictionaries must not hide it
  test("scans pruned by a zero") {
    for
      file <- Seq("negative", "positive")
      op   <- Seq("=", "<>", "<", "<=", ">", ">=")
      zero <- Seq("0e0", "-0e0")
    do
      check(s"select count(*) as n from ${file} where x ${op} ${zero}")
    check(
      "select count(*) as n from positive p join negative n on p.x = n.x",
      "select count(*) as n from positive where x in (select x from negative)"
    )
  }

  // DuckDB takes the two constants as one
  test("constants that differ by the sign of zero stay apart") {
    val (p, n) = ("cast('0.0' as double)", "cast('-0.0' as double)")
    for e <- Seq(engine, spilled, plain) do
      rowsOf(
        e,
        s"select atan2(x * ${p}, -1e0) > 0, atan2(x * ${n}, -1e0) > 0 from t where x = 2.5e0 limit 1"
      ) shouldBe Seq("true,false")
  }

  test("windows and sorts") {
    check(
      "select k, count(*) over (partition by x) as n from t",
      "select k, count(*) over (partition by x, g) as n, sum(k) over (partition by x) as s from t",
      "select k, rank() over (order by x) as r, dense_rank() over (order by x desc) as d from t",
      "select k, row_number() over (partition by x order by k) as r from t",
      "select k, count(*) over (order by x range between current row and current row) as n from t",
      "select * from (select k, rank() over (partition by g order by x2) as r from t) u where r <= 2",
      "select k, row_number() over (order by x, k) as r from t"
    )
  }

  test("the order of sorted rows") {
    checkOrder(
      "select k from t order by x, k limit 20",
      "select k from t order by x desc, k limit 900",
      "select k from t order by x, k",
      "select k from t order by x2 desc, x, k"
    )
  }

  // Either zero may show for a group: its filter sees one of them, for the whole group
  test("a filter that tells equal doubles apart sees whole groups") {
    for
      (query, whole) <- Seq(
        "select n from (select x, count(*) as n from t group by x) q where COND"      -> "1125",
        "select 1 as n from (select distinct x from t) q where COND"                  -> "1",
        "select 1 as n from (select x from t intersect select y from r) q where COND" -> "1",
        "select 1 as n from (select x from t where x = 0e0 except select y from e) q where COND" ->
          "1"
      )
      e <- Seq(engine, spilled, plain)
    do
      // Exactly one of the two complementary filters keeps the group of the zeros, whole
      val kept = Seq("atan2(x, -1e0) < -3e0", "atan2(x, -1e0) > 3e0 and x = 0e0").flatMap(c =>
        rowsOf(e, query.replace("COND", c))
      )
      (query, kept) shouldBe (query, Seq(whole))
  }

  test("joins") {
    check(
      "select k, k2 from t join r on x = y",
      "select k, k2 from t left join r on x = y",
      "select k, k2 from t right join r on x = y",
      "select k, k2 from t full join r on x = y",
      "select k, k2 from t join r on x = y and g = k2 % 5",
      "select count(*) as n from t join r on x <= y and x >= y",
      "select count(*) as n from t join r on x < y",
      "select k from t where x not in (select y from e)",
      "select k from t where exists (select 1 from r where y = x)",
      "select k from t where not exists (select 1 from r where y = x)",
      "select k, k2 from t join r on x2 + 0e0 = y and x = y",
      "select a.k from t a join t b on a.x = b.x2 and a.k = b.k",
      "select k, (select count(*) from r where y = x) as n from t",
      "select count(*) as n from t join (select x as y, count(*) as c from t group by x) u on x = y"
    )
    check(
      "select k from t where x in (select y from r)",
      "select k from t where x not in (select y from r where y is not null)"
    )
  }

  // Each tells the zeros apart above or beside an operation that merges them
  test("expressions that tell equal doubles apart keep their rows") {
    check(
      "select atan2(x, -1e0) < -3e0 as b, count(*) as n from t group by atan2(x, -1e0) < -3e0",
      "select case when x = 0e0 then 0e0 else x end as z, atan2(x, -1e0) < -3e0 as b, count(*) as n from t group by x, atan2(x, -1e0) < -3e0",
      "select k, count(*) over (partition by x, atan2(x, -1e0)) as n from t",
      "select k, row_number() over (partition by x order by atan2(x, -1e0), k) as r from t",
      "select atan2(x, -1e0) < -3e0 as b, g, sum(k2) as s from t join r on g = k2 % 5 group by atan2(x, -1e0) < -3e0, g",
      "select distinct atan2(x, -1e0) < -3e0 as b, k2 from t join r on g = k2 % 5",
      "select distinct atan2(l.x, -1e0) < -3e0 as b from t l where exists (select 1 from t s where s.x = l.x and s.k <> l.k)",
      """select k, atan2(x, -1e0) < -3e0 as b from t, r
        |where x = y and k > (select avg(u.k) from t u where u.x = r.y)""".stripMargin
    )
    check("""select atan2(t.x, -1e0) < -3e0 as b, sum(t.k) as s from r, t
        |where r.y = t.x and t.x in (select x from t group by x having sum(k) > 0)
        |group by atan2(t.x, -1e0) < -3e0""".stripMargin)
  }

  // DuckDB moves these filters below the window, and counts only the rows that pass
  test("filters that split a partition stay above its window") {
    def counts(e: WvletEngine, keys: String): Seq[String] = rowsOf(
      e,
      s"""select distinct n from (
         |  select x, count(*) over (partition by ${keys}) as n from t
         |) w where atan2(x, -1e0) < -3e0""".stripMargin
    )
    for e <- Seq(engine, spilled, plain) do
      counts(e, "x") shouldBe Seq("1125")
      counts(e, "x, g") shouldBe Seq("225")
  }

  test("each kind of spilling takes place on the spilled engine only") {
    for (count, query) <- Seq(
        AggSpill.filesWritten ->
          "select k % 1500 as m, x = 0e0 as b, count(*) as n from t group by x, k % 1500",
        JoinSpill.partitionsEvicted ->
          "select a.k, b.k as k3 from t a join t b on a.x = b.x and a.k % 700 = b.k % 700",
        WindowSpill.inputsSpilled -> "select k, count(*) over (partition by x, k % 7) as n from t",
        SortSpill.runsWritten     -> "select k, x = 0e0 as b from t order by x, k"
      )
    do
      check(query)
      def written(e: WvletEngine): Long =
        val before = count.get
        rowsOf(e, query)
        count.get - before
      (query, written(spilled) > 0) shouldBe (query, true)
      (query, written(engine)) shouldBe (query, 0L)
  }

end EngineDoubleEqualityTest
