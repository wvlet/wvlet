package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

class HiddenTableNameTest extends UniTest:

  private def compiledSQL(wvlet: String, dbType: DBType = DBType.Hive): String =
    val unit   = CompilationUnit.fromWvletString(wvlet)
    val result = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
      .compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context).replaceAll("\\s+", " ")

  test("should keep the name of a table after operators that open a subquery") {
    for dbType <- List(DBType.DuckDB, DBType.Trino, DBType.Hive) do
      compiledSQL("from orders limit 10 where orders.price > 1", dbType) shouldContain
        "limit 10 ) as orders where orders.price > 1"
      compiledSQL(
        "from orders as o dedup select o.*, o.price + 1 as p where p > 1",
        dbType
      ) shouldContain ") as o"
      // A correlated subquery reads the name below its top operator
      compiledSQL(
        "from orders limit 10 where exists { from items where items.oid = orders.id select 1 }",
        dbType
      ) shouldContain "limit 10 ) as orders where"
      compiledSQL("from orders as o sample 10 limit 5 where o.price > 1", dbType) shouldContain
        "limit 5 ) as o where"
      // The name isn't read
      compiledSQL("from orders as o limit 10 where price > 1", dbType) shouldNotContain
        "limit 10 ) as o "
  }

  test("should not name the subquery when a column has the name of the table") {
    for dbType <- List(DBType.DuckDB, DBType.Trino) do
      compiledSQL("from [[1, {id: 5}]] as o(id, o) limit 1 where o.id = 5 select id", dbType)
        .toLowerCase shouldNotContain ") as o where"
  }

end HiddenTableNameTest
