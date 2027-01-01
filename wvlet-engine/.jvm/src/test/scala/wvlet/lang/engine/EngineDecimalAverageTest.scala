package wvlet.lang.engine

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

/** The average of decimals is their exact sum divided by their count, whatever the plan */
class EngineDecimalAverageTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private def rows(q: String): List[Seq[Any]] =
    val unit      = CompilationUnit(SourceFile.fromString("q.sql", q))
    val ctx       = compiler.compileSingleUnit(unit).context
    given Context = ctx
    WvletEngine().execute(EngineTPCHBench.queryOf(unit).get).rows.toList.map(_.toSeq)

  private val t = "(values (1, 0.1), (1, 0.2), (1, 0.3), (2, 0.7), (2, null), (3, null)) t(k, x)"

  test("should divide the exact sum beside an aggregate that runs in one phase") {
    // As doubles, 0.1 + 0.2 + 0.3 = 0.6000000000000001
    rows(s"select avg(x), median(x) from ${t} where k = 1").map(_.head) shouldBe List(0.6 / 3)
    rows(s"select avg(x) from ${t} where k = 1") shouldBe List(Seq(0.6 / 3))
  }

  test("should divide the exact sum per group, of distinct values, and in a window") {
    val expected = List(Seq(1, 0.6 / 3), Seq(2, 0.7), Seq(3, null))
    rows(s"select k, avg(x) from ${t} group by k order by k") shouldBe expected
    rows(s"select k, avg(distinct x) from ${t} group by k order by k") shouldBe expected
    rows(s"select k, avg(x) as a, median(x) as m from ${t} group by k order by k").map(
      _.take(2)
    ) shouldBe expected
    rows(s"select distinct k, avg(x) over (partition by k) as a from ${t} order by k") shouldBe
      expected
  }

  test("should average decimals that don't fit 64 bits, alone or in their sum") {
    val wide = s"cast(${"9" * 36} as decimal(38, 2))"
    rows(s"select avg(x), median(x) from (values (${wide}), (${wide})) t(x)").map(_.head) shouldBe
      List(1e36)
    // Long sums that overflow
    val big = "cast(90000000000000000.5 as decimal(18, 1))"
    rows(s"select avg(x), median(x) from (values ${Seq.fill(20)(s"(${big})").mkString(", ")}) t(x)")
      .map(_.head) shouldBe List(90000000000000000.5)
  }

end EngineDecimalAverageTest
