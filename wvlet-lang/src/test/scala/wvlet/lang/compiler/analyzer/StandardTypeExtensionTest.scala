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
package wvlet.lang.compiler.analyzer

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.test.UniTest

/**
  * A definition with the name of a standard type adds its methods to those of the standard library
  */
class StandardTypeExtensionTest extends UniTest:

  private def sqlOf(query: String, dbType: DBType, definitions: String*): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(query)
    val result   = compiler.compileMultipleUnits(
      definitions.map(CompilationUnit.fromWvletString(_)).toList,
      contextUnit = unit
    )
    result.reportAllErrors
    GenSQL
      .generateSQL(unit)(using result.context)
      .linesIterator
      .filterNot(_.startsWith("--"))
      .mkString("\n")

  private val targets = List(DBType.DuckDB, DBType.Trino, DBType.Snowflake, DBType.Hive)

  test("keep the standard methods of a type that is defined again") {
    val query =
      """from [[1.7::double, 'Abc', [3, 1]]] as t(x, s, xs)
        |select x.to_int as i, x.round(1) as r, s.length as n, s.upper as u,
        |  xs.sort.mk_string(',') as m""".stripMargin
    val definitions = List(
      "trait double = { def half: double = this / 2 }",
      "type string = { def shout: string = sql\"${this} || '!'\" }",
      "trait array = { def one: int = 1 }"
    )
    for db <- targets do
      val expected = sqlOf(query, db)
      (db, sqlOf(query, db, definitions*)) shouldBe (db, expected)
      // In the same file as the query
      (db, sqlOf(s"${definitions.mkString("\n")}\n${query}", db)) shouldBe (db, expected)
  }

  test("call the added methods, and prefer them to the standard ones on their engine") {
    val added = "trait double = { def half: double = this / 2 }"
    sqlOf("from [[1.7::double]] as t(x) select x.half as h", DBType.DuckDB, added) shouldContain
      "/ 2"
    val query = "from [['a']] as t(s) select s.upper as u"
    val upper = "trait string in duckdb = { def upper: string = sql\"my_upper(${this})\" }"
    sqlOf(query, DBType.DuckDB, upper) shouldContain "my_upper("
    sqlOf(query, DBType.Trino, upper) shouldBe sqlOf(query, DBType.Trino)
  }

  test("keep the standard methods of a type that extends one that is defined again") {
    val code  = "trait code extends string = { def head: string = this.substring(0, 1) }"
    val table = "table items = {\n  c: code\n}"
    val again = "trait string = { def shout: string = 'x' }"
    val query = "from items select c.upper as u, c.head as h, c.length as n"
    sqlOf(query, DBType.DuckDB, code, table, again) shouldBe
      sqlOf(query, DBType.DuckDB, code, table)
  }

  test("keep the aggregations of a column when array is defined again") {
    val again = List(
      "trait array = { def one: int = 1 }",
      "trait string = { def shout: string = 'x' }"
    )
    val query =
      """from [['a', 1.5]] as t(k, x)
        |group by k
        |select k, x.sum.round(1) as s, x.max as m, x.count_if(x > 1) as c,
        |  k.max.concat('!') as e""".stripMargin
    for db <- targets do
      (db, sqlOf(query, db, again*)) shouldBe (db, sqlOf(query, db))

    val own = "trait array = { def max: int = sql\"my_max(${this})\" }"
    val sql = sqlOf(query, DBType.DuckDB, own)
    sql shouldContain "my_max(x) as m"
    sql shouldContain "round(sum(x),1) as s"
  }

  test("prefer an added method with defaults to the standard one without parameters") {
    val trim =
      "trait string = { def trim(c: string = ' '): string = sql\"my_trim(${this}, ${c})\" }"
    def query(call: String) = s"from [['a']] as t(s) select s.${call} as u"
    for call <- List("trim", "trim()", "trim('x')") do
      sqlOf(query(call), DBType.DuckDB, trim) shouldContain "my_trim("
  }

  test("read the columns of a table that has the name of a standard type") {
    val table = "table date = {\n  year: int\n  month: int\n}"
    val sql   = sqlOf("from date select _.year as y", DBType.DuckDB, table)
    sql shouldNotContain "extract"
    sql shouldContain "year"
  }

  test("list the added and the standard methods for completion") {
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv(".")))
    val unit     = CompilationUnit.fromWvletString(
      "trait string = { def shout: string = 'x' }\nselect 1 as a"
    )
    val context = compiler.compileSingleUnit(unit).context
    val names   = FunctionInliner
      .memberMethodsInHierarchy(Name.typeName("string"), context)
      .map(_.name.name)
    names shouldContain "shout"
    names shouldContain "upper"
  }

end StandardTypeExtensionTest
