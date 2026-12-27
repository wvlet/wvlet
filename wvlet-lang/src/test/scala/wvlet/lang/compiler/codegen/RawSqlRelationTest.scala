package wvlet.lang.compiler.codegen

import wvlet.uni.test.UniTest
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv

/**
  * Raw SQL used as a relation inside generated SQL is a parenthesized subquery
  */
class RawSqlRelationTest extends UniTest:

  private def generateSQL(wv: String): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv(".")))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context)

  test("should emit top-level raw SQL as is") {
    val sql = generateSQL("""from sql"select 1 as x"""")
    sql shouldContain "select 1 as x"
    sql shouldNotContain "("
  }

  test("should parenthesize aliased raw SQL in a join") {
    val sql = generateSQL(
      """from [[1]] as t(x) join sql"select 1 as x" as s on s.x = t.x select t.x"""
    )
    sql shouldContain "join (\n"
    sql shouldNotContain "join select"
  }

  test("should parenthesize raw SQL as either join input") {
    val left = generateSQL(
      """from sql"select 1 as x" as s join [[1]] as t(x) on s.x = t.x select t.x"""
    )
    left shouldNotContain "from select"
    val unaliased = generateSQL("""from [[1]] as t(x) cross join sql"select 1 as y" select t.x""")
    unaliased shouldContain "cross join (\n"
  }

end RawSqlRelationTest
