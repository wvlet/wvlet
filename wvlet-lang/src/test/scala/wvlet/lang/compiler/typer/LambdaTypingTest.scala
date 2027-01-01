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
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.model.DataType
import wvlet.lang.model.Type.FunctionType
import wvlet.lang.model.expr.LambdaExpr
import wvlet.uni.test.UniTest

import scala.collection.mutable.ListBuffer

/**
  * Tests for typing lambda parameters from the element type of the list they are applied to
  */
class LambdaTypingTest extends UniTest:

  private def generateSQL(wv: String, dbType: DBType = DBType.DuckDB): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context).replaceAll("\\s+", " ")

  private def compileLambdas(wv: String, dbType: DBType = DBType.DuckDB): List[LambdaExpr] =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    compiler.compileSingleUnit(unit)
    val lambdas = ListBuffer.empty[LambdaExpr]
    unit
      .resolvedPlan
      .traverseExpressions { case l: LambdaExpr =>
        lambdas += l
      }
    lambdas.toList

  test("type the lambda parameter of a method call with the receiver's element type") {
    val List(l) = compileLambdas("select [4, 5, 6].transform(x -> x * 2) as a"): @unchecked
    val x       = l.args.head
    x.dataType.isNumeric shouldBe true
    l.body.dataType shouldBe x.dataType
    l.tpe match
      case ft: FunctionType =>
        ft.returnType shouldBe l.body.dataType
      case other =>
        fail(s"Expected a function type, but got ${other}")
  }

  test("type the lambda parameter of a call on the result of another lambda call") {
    val List(_, afterFilter) =
      compileLambdas("select ['a', 'b'].filter(x -> x > 'a').transform(y -> y) as a"): @unchecked
    afterFilter.args.head.dataType shouldBe DataType.StringType

    for (t, trimmed) <- List(DBType.DuckDB -> "trim(z)", DBType.Trino -> "regexp_replace(z,") do
      val sql = generateSQL(
        "select ['a', 'b'].transform(x -> x.upper).filter(y -> y.lower > 'a').transform(z -> z.trim) as a",
        t
      )
      sql shouldContain "upper(x)"
      sql shouldContain "lower(y)"
      sql shouldContain trimmed
  }

  test("not take the type of a predicate, or of the inner arrays, for the elements") {
    for xs <- List("list_filter([1, 2], x -> x > 1)", "[[1, 2], [3]].flatten") do
      val y = compileLambdas(s"select ${xs}.transform(y -> y + 1) as a").last
      y.args.head.dataType match
        case DataType.BooleanType | _: DataType.ArrayType =>
          fail(s"${xs}: ${y.args.head.dataType}")
        case _ =>
  }

  test("type the elements of zip_with with the lambda's result") {
    val l =
      compileLambdas("select [1, 2].zip_with([3, 4], (a, b) -> a > b).filter(z -> z) as a").last
    l.args.head.dataType shouldBe DataType.BooleanType
  }

  test("type both parameters of reduce with the element type") {
    val List(l) = compileLambdas("select ['a', 'b'].reduce((acc, s) -> acc + s) as a"): @unchecked
    l.args.map(_.dataType) shouldBe List(DataType.StringType, DataType.StringType)
  }

  test("type the lambda parameter of a function-call form from its list argument") {
    val List(l) = compileLambdas("select list_filter(['a', 'bb'], w -> w = 'a') as a"): @unchecked
    l.args.head.dataType shouldBe DataType.StringType
    l.body.dataType shouldBe DataType.BooleanType
  }

  test("let a lambda parameter shadow a same-named input column") {
    val List(l) =
      compileLambdas("""from [[1, ['a', 'bb']]] as words_table(w, words)
        |select words.filter(w -> w.length > 1) as long_words""".stripMargin): @unchecked
    // The parameter is a string element, not the integer column w
    l.args.head.dataType shouldBe DataType.StringType
    l.body.dataType shouldBe DataType.BooleanType
  }

  test("type the accumulator of reduce with an initial value from that value") {
    val List(l) = compileLambdas("select [1, 2].reduce('', (acc, x) -> acc + 'a') as a"): @unchecked
    l.args.map(_.dataType) shouldBe List(DataType.StringType, DataType.IntType)
  }

  test("type the accumulator of DuckDB's list_reduce with an initial value") {
    val List(l) =
      compileLambdas("select list_reduce([1, 2], (acc, x) -> acc, 'a') as a"): @unchecked
    l.args.map(_.dataType) shouldBe List(DataType.StringType, DataType.IntType)
  }

  test("type the lambda parameter of exists and forall") {
    val lambdas = compileLambdas(
      "select ['a', 'bb'].exists(s -> s.length > 1) as e, [1].forall(x -> x > 0) as f"
    )
    lambdas.map(_.args.head.dataType) shouldBe List(DataType.StringType, DataType.IntType)
    lambdas.map(_.body.dataType) shouldBe List(DataType.BooleanType, DataType.BooleanType)
  }

  test("type the zip_with parameters with the element types of both lists") {
    // Trino keeps the lambda: its zip_with takes one
    val List(l) =
      compileLambdas(
        "select ['a'].zip_with([1], (s, n) -> s + n.to_string) as a",
        DBType.Trino
      ): @unchecked
    l.args.map(_.dataType) shouldBe List(DataType.StringType, DataType.IntType)
    l.body.dataType shouldBe DataType.StringType
  }

  test("apply the zip_with lambda to the elements in DuckDB SQL") {
    val sql = generateSQL("select [1, 2].zip_with([3, 4], (x, y) -> x * y) as a")
    // DuckDB has no lambda values: the body is inlined over the element positions
    sql shouldContain "lambda __wv_i:"
    sql.contains("lambda x") shouldBe false
  }

  test("keep a nested lambda's own parameter when applying a lambda") {
    val sql = generateSQL(
      "select [1, 2].zip_with([3, 4], (x, y) -> [x].transform(x -> x * 10)) as a"
    )
    // The outer x becomes an element access; the inner lambda keeps its parameter x
    sql shouldContain "lambda x:"
    sql shouldContain "[__wv_i]"
  }

  test("type nested lambdas with their own lists") {
    val lambdas = compileLambdas(
      "select [1, 2].transform(x -> ['a'].transform(s -> s + 'b').length + x) as a"
    )
    lambdas.size shouldBe 2
    lambdas.flatMap(_.args).forall(_.dataType.isResolved) shouldBe true
    lambdas.flatMap(_.args.map(_.leafName)).toSet shouldBe Set("x", "s")
  }

  test("choose the methods of a lambda in a def by the elements of the list it is called with") {
    val defs = "def f(a: array) = a.transform(x -> x.length)\n"
    generateSQL(s"${defs}select f(['ab', 'c']) as v", DBType.Trino) shouldContain "x -> length(x)"
    generateSQL(s"${defs}select f([[1, 2], [3]]) as v", DBType.Trino) shouldContain
      "x -> cardinality(x)"
    generateSQL("def f(a: array) = a.transform(x -> x.upper)\nselect f(['ab']) as v") shouldContain
      "upper(x)"
  }

  test("choose the methods of nested lambdas and reduce in a def") {
    generateSQL(
      "def f(a: array) = a.transform(x -> x.transform(y -> y.upper).length)\nselect f([['a']]) as v",
      DBType.Trino
    ) shouldContain "x -> cardinality(transform(x, y -> upper(y)))"
    generateSQL(
      "def f(a: array) = a.reduce(0, (acc, x) -> acc + x.length)\nselect f(['ab']) as v",
      DBType.Trino
    ) shouldContain "acc + length(x)"
  }

  test("choose the methods for each call of a def") {
    val defs = "def f(a: array) = a.transform(x -> x.length)\n"
    val sql  = generateSQL(s"${defs}select f(['ab']) as v, f([[1]]) as w", DBType.Trino)
    sql shouldContain "transform(ARRAY['ab'], x -> length(x))"
    sql shouldContain "transform(ARRAY[ARRAY[1]], x -> cardinality(x))"
  }

  test("choose the methods of a lambda in a def of a type") {
    val sql = generateSQL(
      """type array[A] = {
        |  def length: int = sql"cardinality(${this})"
        |  def transform(f: sql): array[any] = sql"transform(${this}, ${f})"
        |  def lens = this.transform(x -> x.length)
        |}
        |select ['ab'].lens as v, [[1]].lens as w""".stripMargin,
      DBType.Trino
    )
    sql shouldContain "transform(ARRAY['ab'], x -> length(x))"
    sql shouldContain "transform(ARRAY[ARRAY[1]], x -> cardinality(x))"
  }

  test("inline defs that call each other in lambdas") {
    val n    = 15
    val defs = (2 to n).map(i => s"def f${i}(a: array) = a.transform(x -> f${i - 1}([x]))")
    val sql  = generateSQL(
      s"def f1(a: array) = a.transform(x -> x.length)\n${defs.mkString(
          "\n"
        )}\nselect f${n}(['ab']) as v",
      DBType.Trino
    )
    sql.split("transform\\(").length - 1 shouldBe n
    sql shouldContain "length(x)"
  }

  test("inline nested calls that take a lambda once") {
    val calls = (1 to 25).foldLeft("a")((e, _) => s"g(${e}, x -> x + 1)")
    val sql   = generateSQL(
      s"def g(a: array, h: sql) = a.transform(h)\ndef f(a: array) = ${calls}\nselect f([1]) as v"
    )
    sql.split("list_transform\\(").length - 1 shouldBe 25
  }

  test("report defs that call themselves with a lambda or in one") {
    List(
      "def f(a: array) = a.transform(x -> f(x))\nselect f([[1]]) as v",
      "def f(a: array, g: sql) = f(a, x -> x + a.length)\nselect f([1], y -> y) as v",
      "def f(a: array) = g(a, x -> x + a.length)\ndef g(a: array, h: sql) = f(a)\nselect f([1]) as v",
      "def f(a: array, g: sql) = sql\"list_concat(${f(a, x -> x)}, ${f(a, x -> x)})\"\nselect f([1], y -> y) as v",
      "type string = { def g = f([this]) }\ndef f(a: array) = a.transform(x -> x.g + x.g)\nselect f(['a']) as v",
      "def c = [1].transform(x -> c)\nselect c as v",
      "def w(x: int): int = x\ndef g(x: int): int = w(x) over (order by g(x))\nselect g(1) as v"
    ).foreach { wv =>
      intercept[WvletLangException] {
        generateSQL(wv)
      }.statusCode shouldBe StatusCode.RECURSIVE_FUNCTION_REFERENCE
    }
  }

end LambdaTypingTest
