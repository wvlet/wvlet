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
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.test.UniTest

/** Methods called on columns qualified with a relation name, and methods with default arguments */
class MethodReceiverTest extends UniTest:
  private def compile(wv: String): (CompilationUnit, String) =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Wvlet))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    (unit, GenSQL.generateSQL(unit)(using result.context))

  private def sql(wv: String): String = compile(wv)._2

  private val t = "from [['a', 2.6]] as t(s, x)\n"

  test("resolve a method of a qualified column") {
    sql(s"${t}select t.s.upper as a") shouldContain "upper(t.s) as a"
    sql(s"${t}select t.s.upper.lower as a") shouldContain "lower(upper(t.s)) as a"
    sql(s"${t}select t.x.round(1) as a") shouldContain "round(t.x,1) as a"
    sql(s"${t}where t.s.upper = 'A'") shouldContain "where upper(t.s) = 'A'"
    sql(s"${t}order by t.s.upper") shouldContain "order by upper(t.s)"
    sql(s"${t}add t.x.sqrt as y") shouldContain "sqrt(t.x) as y"
  }

  test("match a relation name without regard to case") {
    sql("from [['a']] as T(s)\nselect t.s.upper as a") shouldContain "upper(t.s) as a"
  }

  test("resolve a method of a qualified column on both sides of a join and in its condition") {
    val q = sql("""from [['a']] as t(s)
                  |join [['b']] as u(s) on t.s.upper = u.s.lower
                  |select t.s.length as a, u.s.length as b""".stripMargin)
    q shouldContain "upper(t.s) = lower(u.s)"
    q shouldContain "length(t.s) as a"
    q shouldContain "length(u.s) as b"
  }

  test("resolve a method of a qualified column after a join on the same column") {
    sql("from [[1]] as t(id)\njoin [[1]] as u(id) on id\nselect u.id.sqrt as a") shouldContain
      "sqrt(u.id) as a"
  }

  test("resolve a method through a CTE name") {
    sql("with c as {from [[4]] as t(x)} from c\nselect c.x.sqrt as a") shouldContain
      "sqrt(c.x) as a"
  }

  test("read a qualified grouping key as one value and other columns as arrays") {
    val g = "from [[4, 1]] as t(k, v)\n"
    sql(s"${g}group by t.k\nagg t.k.sqrt as a") shouldContain "sqrt(t.k) as a"
    sql(s"${g}group by k\nagg t.k.sqrt as a") shouldContain "sqrt(t.k) as a"
    sql(s"${g}group by t.k as key\nagg t.k.sqrt as a") shouldContain "sqrt(t.k) as a"
    sql(s"${g}group by t.k\nagg t.v.max.sqrt as a") shouldContain "sqrt(max(t.v)) as a"
  }

  test("not resolve a relation name hidden by an outer alias") {
    sql("from {from [[4]] as i(x)} as q\nselect i.x.sqrt as a") shouldContain "i.x.sqrt as a"
  }

  test("read a same-named column of another relation than the grouping key's as an array") {
    val q = "from [['a', 1]] as t(k, v)\njoin [['a', 1]] as u(k, w) on t.v = u.w\n"
    sql(s"${q}group by t.k\nagg u.k.max.upper as a, t.k.upper as b") shouldContain
      "upper(max(u.k)) as a, upper(t.k) as b"
  }

  test("resolve an outer alias of a join, and hide the aliases inside") {
    val q = "from {from [['a']] as t(s) join [['b']] as u(r) on t.s != u.r} as q(x, y)\nselect "
    sql(s"${q}q.x.upper as a") shouldContain "upper(q.x) as a"
    sql(s"${q}t.s.upper as a") shouldContain "t.s.upper as a"
  }

  test("prefer a relation alias to a function of the same name") {
    sql("def src(a: int): int = a\nfrom [['a']] as src(s)\nselect src.s.upper as x") shouldContain
      "upper(src.s) as x"
  }

  test("let a default argument read the parameters before it and this") {
    sql("""def my_add(a: int, b: int = a): int = sql"${a} + ${b}"
          |from [[1]] as t(x)
          |select my_add(x) as y, my_add(x, 3) as z""".stripMargin) shouldContain
      "x + x as y, x + 3 as z"
    sql("""trait numeric = {
          |  def my_self(b: int = this): double = sql"f(${this}, ${b})"
          |}
          |from [[1]] as t(x)
          |select x.my_self as y""".stripMargin) shouldContain "f(x, x) as y"
  }

  test("fill in default arguments") {
    Seq("x.round", "x.round()", "t.x.round").foreach { e =>
      val column = e.takeWhile(_ != '(').stripSuffix(".round")
      sql(s"${t}select ${e} as a") shouldContain s"round(${column},0) as a"
    }
    sql(s"${t}select x.round(2) as a") shouldContain "round(x,2) as a"
    sql("select 1.5.round as a") shouldContain "round(1.5,0) as a"
  }

  test("fill in a default argument of a top-level function") {
    sql("""def my_add(a: int, b: int = 2): int = sql"${a} + ${b}"
          |from [[4]] as t(x)
          |select my_add(x) as y, my_add(x, 5) as z""".stripMargin) shouldContain
      "x + 2 as y, x + 5 as z"
  }

  test("report no type mismatch for date arithmetic and comparisons on qualified columns") {
    val (unit, _) = compile("""from {from [['2024-01-01']] as t(s) select s.to_date as d} as u
                              |where u.d > '2023-01-01' and u.d + 5 > u.d
                              |select u.d - u.d as diff""".stripMargin)
    unit.typerErrors shouldBe Nil
  }

end MethodReceiverTest
