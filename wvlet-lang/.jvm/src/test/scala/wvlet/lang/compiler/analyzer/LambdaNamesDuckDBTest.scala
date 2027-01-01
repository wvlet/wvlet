package wvlet.lang.compiler.analyzer

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.duckdb.DuckDB
import wvlet.lang.compiler.analyzer.duckdb.DuckDBSqlConnector
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.uni.test.UniTest

/** Rows of lambdas in defs that read a column of the caller, which the wvlet engine doesn't run */
class LambdaNamesDuckDBTest extends UniTest:
  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private def resultOf(wv: String): String =
    val unit   = CompilationUnit.fromWvletString(wv)
    val result = Compiler(CompilerOptions(workEnv = WorkEnv("."))).compileSingleUnit(unit)
    val conn   = DuckDBSqlConnector.withNewSession()
    try conn
        .execute(GenSQL.generateSQL(unit)(using result.context))
        .rows
        .flatMap(_.values.map(_.getOrElse("NULL")))
        .mkString("|")
    finally conn.close()

  private val lists = "from [[[1, 2], 10]] as t(ys, x)"

  for (name, query) <- List(
      "a def" -> s"""def add_to(xs: array[int], n: int) = xs.transform(x -> x + n)
           |${lists} select add_to(ys, x).mk_string(',') as v""".stripMargin,
      "a fragment" -> s"""def add_to(n: int) = select ys.transform(x -> x + n).mk_string(',') as v
           |${lists} apply add_to(x)""".stripMargin,
      "a template" ->
        s"""def add_to(xs: any, n: int): array[int] = sql"list_transform($${xs}, lambda x: x + $${n})"
           |${lists} select add_to(ys, x).mk_string(',') as v""".stripMargin
    )
  do
    test(s"read the caller's column in a lambda of ${name}") {
      if !DuckDB.canExecute then
        ignore("DuckDB is not available on this platform")
      resultOf(query) shouldBe "11,12"
    }

end LambdaNamesDuckDBTest
