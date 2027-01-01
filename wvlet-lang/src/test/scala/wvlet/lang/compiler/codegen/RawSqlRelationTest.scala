package wvlet.lang.compiler.codegen

import wvlet.uni.test.UniTest
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv

/**
  * Raw SQL used as a relation inside generated SQL is a parenthesized subquery
  */
class RawSqlRelationTest extends UniTest:

  private def generateSQL(wv: String, dbType: DBType = DBType.DuckDB): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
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

  private def flat(sql: String): String = sql.replaceAll("\\s+", " ")

  test("should put raw SQL in parentheses as an input of a set operation") {
    for t <- List(DBType.DuckDB, DBType.Trino, DBType.Hive) do
      flat(generateSQL("""from a concat { from sql"select * from b limit 5" }""", t)) shouldContain
        "union all select * from ( select * from b limit 5 ) as t"
      flat(generateSQL("""from sql"select * from b limit 5" concat { from a }""", t)) shouldContain
        "select * from ( select * from b limit 5 ) as t union all"
    // The parenthesis isn't part of the comment
    generateSQL("""from a except { from sql"select 1 as x -- one" }""") shouldContain "-- one\n"
    generateSQL(
      """from a concat { from sql"select 1 as x -- one" test _.size should be 1 }"""
    ) shouldContain "-- one\n"
  }

  test("should put rows that Trino samples in parentheses as an input of a set operation") {
    flat(generateSQL("from a concat { from b sample 5 }", DBType.Trino)) shouldContain
      "union all (select * from b order by random() limit 5)"
  }

  test("should keep the name of a sampled table for the operators that read it") {
    flat(
      generateSQL(
        "from edges as e sample 100 apply reachable(e.src, e.dst, max_depth = 3)",
        DBType.Trino
      )
    ) shouldContain "limit 100 ) as e"
  }

end RawSqlRelationTest
