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
package wvlet.lang.compiler.typer

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.plan.AddColumnsToRelation
import wvlet.uni.test.UniTest

/** Reports an argument that can't be of the type its parameter is declared with */
class ArgumentTypeCheckTest extends UniTest:

  private val defs =
    """def at_least(n: int) = where id >= n
      |def named(s: string) = where name = s
      |def since(d: date) = where day >= d
      |def in_range(lo: int, hi: int) = where id >= lo and id <= hi
      |def outer_least(x: string) = where id > 0 apply at_least(x)
      |def below(x: double) = where id < x
      |def anything(v: any) = where id = v
      |def close_to(v: array[double]) = where id > v[1]
      |def outer_close(x: string) = where id > 0 apply close_to([x])
      |def in_grid(g: array[array[int]]) = where id > g[1][1]
      |model v(q: array[double]) = { from [[q]] as t(q) }
      |model bare(q: array) = { from [[q]] as t(q) }
      |model m(n: int, s: string) = {
      |  from [[1, 'x']] as t(id, name)
      |  where id = n and name = s
      |}
      |""".stripMargin

  private val rows = "from [[1, 'x', '2026-01-01':date]] as t(id, name, day)\n"

  private def mismatchesOf(query: String): List[ArgumentTypeMismatch] =
    val unit = CompilationUnit.fromWvletString(s"${defs}${query}")
    Compiler(CompilerOptions(workEnv = WorkEnv("spec/empty")))
      .compileSingleUnit(unit)
      .reportAllErrors
    // The bodies may report a comparison of their own
    unit
      .typerErrors
      .collect { case e: ArgumentTypeMismatch =>
        e
      }

  test("warn of an argument of another type than its parameter's") {
    List(
      s"${rows}apply at_least('A')"         -> "parameter 'n' of 'at_least' is int, got string",
      s"${rows}apply at_least(name)"        -> "parameter 'n' of 'at_least' is int, got string",
      s"${rows}apply at_least(true)"        -> "parameter 'n' of 'at_least' is int, got boolean",
      s"${rows}apply named(1)"              -> "parameter 's' of 'named' is string, got int",
      s"${rows}apply since(3)"              -> "parameter 'd' of 'since' is date, got int",
      s"${rows}apply in_range(hi = 'A', 1)" -> "parameter 'hi' of 'in_range' is int, got string",
      s"${rows}apply outer_least('A')"      -> "parameter 'n' of 'at_least' is int, got string",
      s"${rows}apply close_to(['a', 'b'])"  ->
        "parameter 'v' of 'close_to' is array[double], got array[string]",
      s"${rows}apply outer_close('A')" ->
        "parameter 'v' of 'close_to' is array[double], got array[string]",
      s"${rows}apply close_to(1)" -> "parameter 'v' of 'close_to' is array[double], got int",
      s"${rows}apply close_to([0.1, 'a'])" ->
        "parameter 'v' of 'close_to' is array[double], got array[any]",
      s"${rows}apply in_grid([[1], ['a']])" ->
        "parameter 'g' of 'in_grid' is array[array[int]], got array[any]",
      s"${rows}apply at_least([1])" -> "parameter 'n' of 'at_least' is int, got array[int]",
      "from v('abc')"               -> "parameter 'q' of 'v' is array[double], got string",
      "from v(q = [true])"          -> "parameter 'q' of 'v' is array[double], got array[boolean]",
      "from m('abc', 'x')"          -> "parameter 'n' of 'm' is int, got string",
      "from m(s = 'x', n = 'abc')"  -> "parameter 'n' of 'm' is int, got string"
    ).foreach { (query, message) =>
      mismatchesOf(query).map(e => (query, e.severity, e.message)) shouldBe
        List((query, TyperError.Severity.Warning, s"Type mismatch: ${message}"))
    }
  }

  test("fail at the argument with --strict") {
    val query    = s"${rows}apply at_least('A')"
    val compiler = Compiler(
      CompilerOptions(workEnv = WorkEnv("spec/empty")).withFailOnTypeErrors(true)
    )
    val e = intercept[WvletLangException] {
      compiler
        .compileSingleUnit(CompilationUnit.fromWvletString(s"${defs}${query}"))
        .reportAllErrors
    }
    e.statusCode shouldBe StatusCode.TYPE_ERROR
    e.sourceLocation.codeLineAt shouldBe "apply at_least('A')"
    e.sourceLocation.position.column shouldBe 16
  }

  test("accept arguments that engines convert, and those of unknown types") {
    List(
      s"${rows}apply at_least(1.5)",
      s"${rows}apply at_least('1')",
      s"${rows}apply at_least(null)",
      s"${rows}apply at_least(id + 1)",
      s"${rows}apply at_least(no_col)",
      s"${rows}apply since('2026-01-01')",
      s"${rows}apply since(current_timestamp)",
      s"${rows}apply anything('A')",
      s"${rows}apply below('Infinity')",
      // The difference of two dates is a number of days
      s"${rows}apply at_least(day - day)",
      s"${rows}apply at_least('2026-12-22':date - '2026-01-01':date)",
      // A val hides a column of its name
      s"val name = 5\n${rows}apply at_least(name)",
      s"for name in [1, 2] {\n  ${rows}  apply at_least(name)\n}",
      s"${rows}apply close_to([1, -0.5, null, id])",
      s"${rows}apply close_to(null)",
      s"${rows}apply close_to([])",
      s"${rows}apply in_grid([[1, 2], []])",
      "from v([0.1, 0.2])",
      "from v('[0.1, 0.2]')",
      "from bare([0.1, 0.2])",
      "from m(1, 'x')",
      "from m(n = '2', s = 'x')"
    ).foreach { query =>
      (query, mismatchesOf(query)) shouldBe (query, Nil)
    }
  }

  test("keep the type of a column that a def adds before a nested apply") {
    val unit = CompilationUnit.fromWvletString(
      s"${defs}def nested(k: int) = add id * 2 as twice apply at_least(twice)\n${rows}apply nested(1)"
    )
    Compiler(CompilerOptions(workEnv = WorkEnv("spec/empty")))
      .compileSingleUnit(unit)
      .reportAllErrors
    val types = List.newBuilder[String]
    unit
      .resolvedPlan
      .traverse { case a: AddColumnsToRelation =>
        types ++= a.relationType.fields.filter(_.name.name == "twice").map(_.dataType.toString)
      }
    // The body in the def itself stays untyped
    types.result() shouldContain "int"
  }

  test("mark nothing in the query's file for an argument in another file") {
    val lib = CompilationUnit.fromWvletString(
      "-- a comment\ndef low(n: int) = where id >= n\ndef outer_low = where id > 0 apply low('A')"
    )
    val query = CompilationUnit.fromWvletString("from [[1]] as t(id)\napply outer_low")
    Compiler(CompilerOptions(workEnv = WorkEnv("spec/empty")))
      .compileMultipleUnits(List(lib), query)
      .reportAllErrors
    query
      .typerErrors
      .collect { case e: ArgumentTypeMismatch =>
        (e.location.fileName, e.span.exists)
      } shouldBe List((lib.sourceFile.fileName, false))
  }

end ArgumentTypeCheckTest
