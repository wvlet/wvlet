package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

/** A table value without rows, which SQL's VALUES can't express */
class EmptyTableValueSqlTest extends UniTest:

  private def generateSQL(wv: String, dbType: DBType): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context).replaceAll("\\s+", " ")

  test("select no rows with the declared columns") {
    for db <- Seq(DBType.DuckDB, DBType.Trino) do
      val sql = generateSQL("val t(id, name) = []\nfrom t", db)
      sql shouldContain "(select null, null where 1 = 0) as t(id, name)"
      sql shouldNotContain "values"
  }

  test("select no rows with the columns of an alias") {
    generateSQL("from [] as t(id, name)", DBType.DuckDB) shouldContain
      "(select null, null where 1 = 0) as t(id, name)"
  }

  test("keep the declared columns and types under an alias") {
    val e     = "val e(id:long, d:date) = []\n"
    val nulls = "(select cast(null as bigint), cast(null as date) where 1 = 0)"
    generateSQL(s"${e}from e as u", DBType.Trino) shouldContain s"${nulls} as u(id, d)"
    generateSQL(s"${e}from e as u(a, b)", DBType.Trino) shouldContain s"${nulls} as u(a, b)"
    generateSQL(s"${e}from e as u(a)", DBType.DuckDB) shouldContain ", cast(null as date) where"
  }

  test("keep the declared column types") {
    val sql = generateSQL("val t(id:long, d:date) = []\nfrom t", DBType.Trino)
    sql shouldContain "cast(null as bigint), cast(null as date)"
  }

end EmptyTableValueSqlTest
