package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

/** Hive SQL generated through the whole compiler, with the Hive rewrite phases */
class HiveRewriteTest extends UniTest:

  private def hiveSQL(wv: String): String = hiveSQL(CompilationUnit.fromWvletString(wv))

  private def hiveSQL(unit: CompilationUnit): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Hive))
    val result   = compiler.compileSingleUnit(unit)
    val ctx      = result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    GenSQL.generateSQL(unit)(using ctx).replaceAll("\\s+", " ")

  test("should rewrite regexp_like and array_agg to Hive functions") {
    val sql = hiveSQL("""from [['a', 1]] as t(a, b)
        |group by a
        |agg array_agg(b) as l, regexp_like(a, 'x') as m""".stripMargin)
    sql shouldContain "collect_list(b)"
    sql shouldContain "regexp(a, 'x')"
  }

  test("should rewrite regexp_like in a select over a table") {
    hiveSQL("from [['a']] as t(a) select regexp_like(a, 'x') as m") shouldContain
      "regexp(a, 'x') as m"
  }

  test("should keep an unnest whose positions Hive can't give") {
    def from(ordinality: String) = hiveSQL(
      CompilationUnit.fromSqlString(s"select * from t cross join unnest(arr)${ordinality}")
    )
    from("") shouldContain "lateral view explode(arr)"
    from(" with ordinality") shouldNotContain "explode"
    from(" with ordinality") shouldContain "with ordinality"
  }

  test("should keep the constant arguments of an aggregate with a filter") {
    def select(expr: String) = hiveSQL(
      CompilationUnit.fromSqlString(s"select ${expr} filter (where c) from t")
    )
    for f <- List("percentile_approx", "percentile_cont") do
      select(s"${f}(x, 0.5)") shouldContain s"${f}(if(c, x, null), 0.5)"
    select("max_by(x, y)") shouldContain "max_by(if(c, x, null), if(c, y, null))"
  }

  test("should rewrite cross join unnest to lateral view") {
    val sql = hiveSQL("""from [['a', [1, 2]]] as t(a, arr)
        |cross join unnest(arr) as u(x)
        |select a, x""".stripMargin)
    sql shouldContain "lateral view explode(arr) u as x"
    sql shouldNotContain "unnest"
  }

end HiveRewriteTest
