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
import wvlet.lang.api.{StatusCode, WvletLangException}
import wvlet.lang.compiler.{CompilationUnit, Compiler, CompilerOptions, DBType, WorkEnv}
import wvlet.lang.compiler.codegen.GenSQL

/**
  * Tests for the cycle/depth guarded inlining of function bodies and partial queries
  */
class FunctionInlineTest extends UniTest:

  private def generateSQL(wv: String, dbType: DBType = DBType.DuckDB): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context)

  test("inline function calls nested in a function body") {
    val sql = generateSQL("""def fn_double(x: int): int = x + x
        |def fn_quad(x: int): int = fn_double(x) + fn_double(x)
        |def fn_oct(x: int): int = fn_quad(x) + fn_quad(x)
        |
        |select fn_oct(2) as v
        |""".stripMargin)
    sql shouldNotContain "fn_oct"
    sql shouldNotContain "fn_quad"
    sql shouldNotContain "fn_double"
    sql shouldContain "2 + 2"
  }

  test("bind arguments of a member function call nested in a function body") {
    // obj.method(args) inside a body: the enclosing FunctionApply must be inlined before its
    // base DotRef, or the arguments would be dropped
    val sql = generateSQL("""def fn_safe(x: int): int = x.or_else(0) + 1
        |
        |select fn_safe(10) as v
        |""".stripMargin)
    sql shouldContain "coalesce(10,0)"
    sql shouldNotContain "other"
  }

  test("end a variable-length argument at the next named one") {
    val join = "def j(xs: string*, sep: string = ','): string = sql\"f(${xs}; ${sep})\"\n"
    val sql  = generateSQL(s"${join}select j('a', 'b', sep = ';') as v")
    sql shouldContain "'a'"
    sql shouldContain "'b'"
    sql shouldContain "; ';')"
    generateSQL(s"${join}select j(xs = 'a', 'b', sep = ';') as v") shouldBe sql
    generateSQL(s"${join}select j('a', 'b') as v") shouldContain "; ',')"
  }

  test("find the methods of a list whose elements have no known type") {
    val sql = generateSQL("""from [[1]] as t(id)
        |select [no_type(id)] as xs
        |where xs.size > 1
        |""".stripMargin)
    sql shouldNotContain "xs.size"
  }

  test("keep a lambda's parameter of an unknown type apart from a val of its name") {
    val sql = generateSQL("""val e = 1.7
        |def f(x: any) = (if x is null then x else x).to_int
        |from missing_table
        |select [a].transform(e -> f(e)) as xs
        |""".stripMargin)
    sql shouldNotContain "trunc"
  }

  test("report a user error for a self-recursive function reference") {
    val e = intercept[WvletLangException] {
      generateSQL("""def rec_f(x: int): int = rec_f(x)
          |
          |select rec_f(1)
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.RECURSIVE_FUNCTION_REFERENCE
    e.getMessage shouldContain "rec_f -> rec_f"
  }

  test("report a user error with the cycle path for mutually recursive functions") {
    val e = intercept[WvletLangException] {
      generateSQL("""def fun_a(x: int): int = fun_b(x)
          |def fun_b(x: int): int = fun_a(x)
          |
          |select fun_a(1)
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.RECURSIVE_FUNCTION_REFERENCE
    e.getMessage shouldContain "fun_a -> fun_b -> fun_a"
  }

  test("pass parameters through nested partial queries") {
    val sql = generateSQL("""def pq_older_than(min_age: int) = where age > min_age
        |def pq_names(bound: int) = where name is not null | pq_older_than(bound) | select name
        |
        |from [[10, 'a'], [25, 'b'], [30, 'c']] as person(age, name) | pq_names(18)
        |""".stripMargin)
    sql shouldContain "age > 18"
    sql shouldNotContain "min_age"
    sql shouldNotContain "bound"
  }

  test("report a user error for a self-recursive partial query reference") {
    val e = intercept[WvletLangException] {
      generateSQL("""def rec_pq = where age >= 18 | rec_pq
          |
          |from [[10], [25]] as person(age) | rec_pq
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.RECURSIVE_PARTIAL_QUERY_REFERENCE
    e.getMessage shouldContain "rec_pq -> rec_pq"
  }

  test("report a user error with the cycle path for mutually recursive partial queries") {
    val e = intercept[WvletLangException] {
      generateSQL("""def pq_a = where age >= 18 | pq_b
          |def pq_b = where age <= 60 | pq_a
          |
          |from [[10], [25]] as person(age) | pq_a
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.RECURSIVE_PARTIAL_QUERY_REFERENCE
    e.getMessage shouldContain "-> pq_a"
  }

  test("report a user error for an undefined partial query") {
    val e = intercept[WvletLangException] {
      generateSQL("from [[10], [25]] as person(age) | no_such_pq")
    }
    e.statusCode shouldBe StatusCode.PARTIAL_QUERY_NOT_FOUND
    e.getMessage shouldContain "no_such_pq"
  }

  test("suggest concat when union is used as a set operator") {
    val e = intercept[WvletLangException] {
      generateSQL("""val a(x) = [[1]]
          |val b(x) = [[2]]
          |from a union { from b }
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.PARTIAL_QUERY_NOT_FOUND
    e.getMessage shouldContain "concat"
  }

  test("suggest as when a select item has a SQL-style implicit alias") {
    for q <- List(
        "select c1 total",
        "select c1 + 1 total",
        "select distinct c1 total",
        "add c1 * 2 total",
        "add to left c1 * 2 total",
        "agg c1.sum total",
        "group by c1 agg c1.count total"
      )
    do
      val e = intercept[WvletLangException] {
        generateSQL(s"from [[1], [2]] as t(c1) | ${q}")
      }
      e.statusCode shouldBe StatusCode.PARTIAL_QUERY_NOT_FOUND
      e.getMessage shouldContain "`<expr> as total`"
      e.getMessage shouldContain "`total = <expr>`"
  }

  test("suggest as when an implicit alias matches an existing table name") {
    val e = intercept[WvletLangException] {
      generateSQL("""val region(r) = [[1]]
          |from [[1], [2]] as t(c1) | select c1 region
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.PARTIAL_QUERY_NOT_FOUND
    e.getMessage shouldContain "`<expr> as region`"
  }

  test("not suggest as for an undefined partial query after a non-column-list operator") {
    val e = intercept[WvletLangException] {
      generateSQL("from [[1], [2]] as t(c1) | where c1 > 1 | no_such_pq")
    }
    e.statusCode shouldBe StatusCode.PARTIAL_QUERY_NOT_FOUND
    e.getMessage.contains("as no_such_pq") shouldBe false
  }

  test("still resolve a partial query applied after select") {
    val sql = generateSQL("""def pq_big = where c1 > 1
        |from [[1], [2]] as t(c1) | select c1 pq_big
        |""".stripMargin)
    sql shouldContain "c1 > 1"
  }

  test("inline a long chain of calls without a definition") {
    val chain = (1 to 40).map(i => s".no_such_fn(${i})").mkString
    val sql   = generateSQL(s"""def f(x: string) = x${chain}
        |from [['a']] as t(c1) | select f(c1) as v
        |""".stripMargin)
    sql shouldContain "no_such_fn(40)"
  }

  test("not type a lambda parameter in a function body as a val of the same name") {
    val sql = generateSQL(
      """val x = 'abc'
        |def f(a: array) = a.transform(x -> x.length)
        |from [[[['ab', 'c']]]] as t(names) | select f(names) as v
        |""".stripMargin,
      DBType.Trino
    )
    sql shouldContain "cardinality(x)"
  }

  test("not type a lambda parameter as a model parameter of the same name") {
    val sql = generateSQL(
      """model m(x: int) = {
        |  from [[['ab', 'c']]] as t(names) | select names.transform(x -> x.length) as v
        |}
        |from m(1)
        |""".stripMargin,
      DBType.Trino
    )
    sql shouldContain "length(x)"
  }

  private val lists = "from [[[1, 2], 10]] as t(ys, x)"

  test("not read a lambda's parameter where an argument reads a column of the same name") {
    generateSQL(s"""def add_to(xs: array[int], n: int) = xs.transform(x -> x + n)
        |${lists} select add_to(ys, x) as v
        |""".stripMargin) shouldContain "lambda x_1: x_1 + x"
    generateSQL(s"""type array = {
        |  def add_this(o: array[int]) = o.transform(this_1 -> this_1 + this[1])
        |}
        |from [[[1, 2]]] as t(this_1) select this_1.add_this([1]) as v
        |""".stripMargin) shouldContain "lambda this_1_1: this_1_1 + "
    generateSQL(s"""def f(n: int) = select ys.transform(x -> x + n) as v
        |${lists} | f(x)
        |""".stripMargin) shouldContain "lambda x_1: x_1 + x"
    generateSQL(s"""def f(xs: any, n: int) = sql"list_transform($${xs}, lambda x: x + $${n})"
        |${lists} select f(ys, x) as v
        |""".stripMargin) shouldContain "lambda x_1: x_1 + x"
  }

  test("not replace a lambda's parameter with the argument of the same name") {
    generateSQL("""def f(xs: array[int], x: int) = xs.transform(x -> x + 1)
        |from [[[1, 2]]] as t(ys) select f(ys, 5) as v
        |""".stripMargin) shouldContain "lambda x_1: x_1 + 1"
  }

  test("keep the elements of nested calls of zip_with apart") {
    val sql = generateSQL(
      "select [[1]].zip_with([[10]], (a, b) -> a.zip_with(b, (c, d) -> c + d)) as v"
    )
    sql shouldContain "lambda __wv_i:"
    sql shouldContain "lambda __wv_i_1:"
    sql shouldContain "([[1]][__wv_i_1][__wv_i] + [[10]][__wv_i_1][__wv_i])"
  }

  test("rename a lambda's parameter in the SQL text that reads it") {
    def call(body: String): String = generateSQL(s"""def f(xs: any, n: int) = ${body}
         |${lists} select f(ys, x) as v
         |""".stripMargin)
    call("""xs.transform(x -> sql"abs(x) + ${n}")""") shouldContain "lambda x_1: abs(x_1) + x"
    val text = call(
      "sql\"${x} + x, list_transform(${xs}, lambda x: {x: x, 'x': x::x + ${n} + x(x) + t.x}," +
        " '${n} x ', x)\""
    )
    text shouldContain "x + x, list_transform("
    text shouldContain "lambda x_1: {x: x_1, 'x': x_1::x + x + x(x_1) + t.x}, 'x x ', x_1)"
    // The value of a string, not SQL
    call("""s"lambda x: x + ${n}"""") shouldContain "lambda x: x + "
  }

  test("find a new name that no lambda has") {
    generateSQL(s"""def f(xs: array[int], n: int) = xs.zip_with(xs, (x, x_1) -> x + n)
        |${lists} select f(ys, x) as v
        |""".stripMargin) shouldContain "+ x)"
    val nested = generateSQL(
      s"""def f(xs: array[int], n: int) = xs.transform(x -> xs.transform(x_1 -> x + n))
         |${lists} select f(ys, x) as v
         |""".stripMargin
    )
    nested shouldContain "lambda x_2:"
    nested shouldContain "lambda x_1:"
    nested shouldContain "x_2 + x)"
  }

  test("keep the names of lambdas that hide nothing") {
    generateSQL(s"""def inc(xs: array[int], n: int) = xs.transform(x -> x + n)
        |from [[[1, 2], 10]] as t(x, y) select inc(x, y) as v
        |""".stripMargin) shouldContain "lambda x: x + y"
    generateSQL(s"""def add_to(xs: array[int], n: int) = xs.transform(e -> e + n)
        |${lists} select add_to(ys, x) as v
        |""".stripMargin) shouldContain "lambda e: e + x"
  }

  // The definition has a text column n, whose methods aren't those of the number
  for definition <- List(
      "model u = { from [['x']] as t(n) }",
      "val u(n) = [['x']]",
      "def u(n: int): string = 'x'"
    )
  do
    test(s"find the methods of an alias's columns beside ${definition}") {
      for (query, call) <- List(
          "from [[1, -2]] as u(id, n) select u.n.abs as a" -> "abs(u.n)",
          "from [[1, -2]] as u(id, n) where u.n.abs > 1"   -> "abs(u.n)",
          """from [[1]] as t(id)
            |join { from [[1, -2]] as r(id, n) } as u on t.id = u.id
            |select u.n.abs as a""".stripMargin -> "abs(u.n)"
        )
      do
        generateSQL(s"${definition}\n${query}") shouldContain call
    }

  test("find the methods of an alias's columns in the body of a model of that name") {
    generateSQL("""model u = { from [[1, -2]] as u(id, n) select u.n.abs as a }
        |from u""".stripMargin) shouldContain "abs(u.n)"
  }

  test("read a lambda's parameter, not the alias of its name") {
    generateSQL("""from [[['a'], -2]] as u(xs, n)
        |select xs.transform(u -> u.length) as a, u.n.abs as b""".stripMargin) shouldContain
      "length(u)"
  }

  test("read the fields of a val beside a table of its name") {
    generateSQL("""table t = { n: int }
        |val t = {n: 'x'}
        |from t select t.n.length as a""".stripMargin) shouldContain "length("
  }

end FunctionInlineTest
