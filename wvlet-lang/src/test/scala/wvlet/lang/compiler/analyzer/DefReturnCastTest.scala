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

import wvlet.uni.test.UniTest
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL

/** A def's declared return type casts its body: `def f(...): int = expr` means `(expr)::int` */
class DefReturnCastTest extends UniTest:

  private def generateSQL(wv: String, dbType: DBType = DBType.DuckDB): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context).toLowerCase

  test("cast a body whose type differs from the declared return type") {
    val query =
      """def ratio_rc(a: int, b: int): int = a / b
        |from [[7, 2]] as t_rc(x, y)
        |select ratio_rc(x::int, y::int) as r
        |""".stripMargin
    for dbType <- List(DBType.DuckDB, DBType.Hive, DBType.Snowflake) do
      generateSQL(query, dbType) shouldContain "cast(cast(x as int) / cast(y as int) as int)"
    // Trino's own `/` drops the fraction
    generateSQL(query, DBType.Trino) shouldContain
      "cast(cast(cast(x as int) as double) / cast(y as int) as int)"
  }

  test("divide as doubles where the engine divides integers") {
    val query =
      """def ratio_rd(a: int, b: int): double = a / b
        |from [[7, 2]] as t_rc(x, y)
        |select ratio_rd(x::int, y::int) as r
        |""".stripMargin
    generateSQL(query) shouldContain "select cast(x as int) / cast(y as int) as r"
    generateSQL(query, DBType.Trino) shouldContain
      "select cast(cast(x as int) as double) / cast(y as int) as r"
  }

  test("add no cast when the body already has the declared type") {
    val query =
      """def succ_rc(a: int): int = a + 1
        |from [[7]] as t_rc(x)
        |select succ_rc(x::int) as r
        |""".stripMargin
    generateSQL(query) shouldContain "select cast(x as int) + 1 as r"
  }

  test("cast an integer division nested in arithmetic, which is a double") {
    val query =
      """def bit_rc(a: int, p: int): int = (a % (2 * p) - a % p) / p
        |def bits_rc(a: int): int = bit_rc(a, 1) + bit_rc(a, 2) * 2
        |from [[7]] as t_rc(x)
        |select bits_rc(x::int) as r
        |""".stripMargin
    val sql = generateSQL(query)
    // Each bit_rc call casts its quotient; bits_rc's body is then an int
    "/ 1 as int\\)".r.findAllIn(sql).size shouldBe 1
    "/ 2 as int\\)".r.findAllIn(sql).size shouldBe 1
    sql shouldNotContain "as int) * 2 as int)"
  }

  test("add no cast for a body with no declared return type") {
    val query =
      """def raw_rc(a: int, b: int) = a / b
        |from [[7, 2]] as t_rc(x, y)
        |select raw_rc(x::int, y::int) as r
        |""".stripMargin
    generateSQL(query) shouldContain "select cast(x as int) / cast(y as int) as r"
  }

  test("add no cast when the declared type is a string subtype") {
    val query =
      """def id_rc(s: string): uuid = s
        |from [['a']] as t_rc(x)
        |select id_rc(x) as r
        |""".stripMargin
    generateSQL(query) shouldNotContain "cast("
  }

  test("add no cast for a sql template body") {
    val query =
      """def half_rc(a: int): int = sql"${a} / 2"
        |from [[7]] as t_rc(x)
        |select half_rc(x::int) as r
        |""".stripMargin
    generateSQL(query) shouldNotContain "/ 2 as int)"
  }

  test("cast a body that calls a function, whose declared type may not be the real one") {
    // round is declared to return a double, but returns a decimal for a decimal
    val query =
      """def tax_rc(price: int): double = (price * 1.1).round(1)
        |from [[7]] as t_rc(x)
        |select tax_rc(x) as r
        |""".stripMargin
    for dbType <- List(DBType.DuckDB, DBType.Trino) do
      generateSQL(query, dbType) shouldContain "select cast(round((x * 1.1),1) as double) as r"
    generateSQL(query.replace(".round(1)", ".round")) shouldContain
      "select cast(round((x * 1.1),0) as double) as r"
  }

  test("add no cast to a windowed call of a sql template, or to an integer result") {
    val sql = generateSQL("""def half_wrc(a: double): double = sql"sum(${a} / 2)"
        |def millis_rc(s: string): int = s.to_int * 1000
        |from [['1700000000', 1.5]] as t_rc(x, y)
        |select
        |  row_number() over (order by x) as n,
        |  half_wrc(y::double) over (order by x) as h,
        |  millis_rc(x) as ms
        |""".stripMargin)
    sql shouldNotContain "cast(row_number"
    sql shouldNotContain "cast(sum"
    sql shouldNotContain "as int)"
  }

  test("cast the body of the engine variant only where it differs") {
    val query =
      """def half_ev(a: int): int = a / 2
        |def half_ev(a: int) in trino: int = sql"${a} / 2"
        |from [[7]] as t_rc(x)
        |select half_ev(x::int) as r
        |""".stripMargin
    generateSQL(query, DBType.DuckDB) shouldContain "cast(cast(x as int) / 2 as int)"
    generateSQL(query, DBType.Trino) shouldNotContain "/ 2 as int)"
  }

  test("apply each nested def's declared type to its own body") {
    val query =
      """def third_rc(a: int): double = a / 3
        |def third_int_rc(a: int): int = third_rc(a) * 3
        |from [[7]] as t_rc(x)
        |select third_int_rc(x::int) as r
        |""".stripMargin
    // third_rc's body is already a double, so only the outer int cast remains
    generateSQL(query) shouldContain "select cast(cast(x as int) / 3 * 3 as int) as r"
  }

  test("cast the body of a zero-argument def called without parentheses") {
    val query =
      """def seven_halves_rc: int = 7 / 2
        |select seven_halves_rc as r, seven_halves_rc() as r2
        |""".stripMargin
    val sql = generateSQL(query)
    sql shouldContain "cast(7 / 2 as int) as r,"
    sql shouldContain "cast(7 / 2 as int) as r2"
  }

  test("cast a def's body bound to a val") {
    val query =
      """def seven_halves_v: int = 7 / 2
        |val v2 = seven_halves_v
        |select v2 as a2
        |""".stripMargin
    generateSQL(query) shouldContain "cast(7 / 2 as int) as a2"
  }

  test("cast a windowed call around its window") {
    val query =
      """def count_w(x: long): int = count(x)
        |from [[1, 'a'], [2, 'a']] as t_rc(v, k)
        |select count_w(v) over (partition by k) as c
        |""".stripMargin
    generateSQL(query) shouldContain "cast(count(v) over (partition by k) as int) as c"
  }

  test("add no cast for an integer literal body, and fold a def in limit") {
    val query =
      """def page_rc: long = 5
        |def half_page_rc: int = 20 / 2
        |val lim_rc = half_page_rc
        |from [[1], [2]] as t_rc(v)
        |select page_rc as p
        |limit lim_rc
        |""".stripMargin
    val sql = generateSQL(query)
    sql shouldContain "select 5 as p"
    sql shouldContain "limit 10"
  }

  test("leave query fragment defs unchanged") {
    val query =
      """def small_rc(n: int) = where x < n
        |from [[7], [1]] as t_rc(x)
        |small_rc(5)
        |""".stripMargin
    generateSQL(query) shouldNotContain "cast("
  }

end DefReturnCastTest
