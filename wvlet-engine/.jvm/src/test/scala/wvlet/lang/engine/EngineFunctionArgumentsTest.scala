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
package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.engine.expr.RegexCases
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import java.sql.DriverManager
import java.sql.SQLException

/** Function arguments the engine used to drop: it returns DuckDB's rows, or fails */
class EngineFunctionArgumentsTest extends UniTest:
  private val conformance = EngineConformance.tpch(OptimizerOptions().withValidatePlans(true))
  private val duckdb      = DriverManager.getConnection("jdbc:duckdb:")

  override def afterAll: Unit =
    conformance.close()
    duckdb.close()

  private def literal(v: Any): String =
    v match
      case null =>
        "NULL"
      case s: String =>
        s"'${s.replace("'", "''")}'"
      case other =>
        other.toString

  private def duck(sql: String): Any =
    val st = duckdb.createStatement()
    try
      val rs = st.executeQuery(sql)
      rs.next()
      rs.getObject(1) match
        case a: java.sql.Array =>
          a.getArray.asInstanceOf[Array[AnyRef]].toSeq
        case v =>
          v
    finally
      st.close()

  test("the recorded results are DuckDB's") {
    val wrong = RegexCases
      .valid
      .flatMap { c =>
        val v = duck(s"select ${c.name}(${c.args.map(literal).mkString(", ")})")
        Option.when(v != c.expected)(s"${c.name}${c.args} is ${v} in DuckDB")
      }
    wrong shouldBe Nil
    for (name, args) <- RegexCases.failing do
      intercept[SQLException] {
        duck(s"select ${name}(${args.map(literal).mkString(", ")})")
      }
    for
      (name, args) <- RegexCases.withOptions
      options      <- RegexCases.invalidOptions.map(literal) ++ Seq("NULL", "o")
      // A third NULL of regexp_extract is a group
      if !(name == "regexp_extract" && args.size == 2 && options == "NULL")
    do
      intercept[SQLException] {
        duck(
          s"select ${name}(${args
              .map(literal)
              .mkString(", ")}, ${options}) from (values ('i')) t(o)"
        )
      }
  }

  private def sql(q: String)(body: Context ?=> wvlet.lang.model.plan.Relation => Unit): Unit =
    val unit     = CompilationUnit(SourceFile.fromString("q.sql", q))
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
    )
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    body(EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${q}")))

  private def check(q: String): Unit =
    sql(q) { rel =>
      val result =
        try
          conformance.compare(q, rel)
        catch
          case e: Exception =>
            fail(s"${e.getMessage}\n${q}")
      if !result.matched || result.message.startsWith("skipped") then
        fail(s"${result.message}\n${q}")
    }

  /** A call the engine rejects */
  private def rejected(q: String, message: String): Unit =
    sql(q) { rel =>
      intercept[Exception] {
        conformance.engine.execute(rel)
      }.getMessage shouldContain message
    }

  for options <- Seq("", "c", "i", "l", "m", "n", "p", "s", "ic", "ci", "li", "sm") do
    test(s"return DuckDB's rows with options '${options}'") {
      check(s"""select count(*) filter (where regexp_matches(o_clerk, 'clerk', '${options}')) as a,
           |count(*) filter (where regexp_matches(o_clerk, 'Clerk.0', '${options}')) as b,
           |count(*) filter (where regexp_matches(o_clerk, o_orderstatus, '${options}')) as c
           |from orders""".stripMargin)
      check(s"""select o_orderkey, regexp_replace(o_clerk, 'C', 'x', '${options}') as r,
           |regexp_replace(o_clerk, 'c', 'x', 'g${options}') as g,
           |regexp_extract(o_clerk, 'CLERK.(0+)', 1, '${options}') as e,
           |regexp_extract(o_clerk, 'CLERK', '${options}') as o,
           |regexp_extract_all(o_clerk, 'K', 0, '${options}') as x,
           |regexp_split_to_array(o_clerk, 'K', '${options}') as s
           |from orders where o_orderkey < 100""".stripMargin)
    }

  test("tell calls that differ in their options apart") {
    check(
      "select max(regexp_extract(o_clerk, 'clerk', 0, 'i')) as a, " +
        "max(regexp_extract(o_clerk, 'clerk', 0, 'c')) as b from orders"
    )
    check(
      "select regexp_matches(o_clerk, 'clerk', 'i') as a, " +
        "regexp_matches(o_clerk, 'clerk', 'c') as b, count(*) as n from orders group by 1, 2"
    )
  }

  test("reject options that DuckDB rejects, over zero rows too") {
    for
      (name, args) <- Seq(
        "regexp_matches" -> "o_clerk, 'a'",
        "regexp_replace" -> "o_clerk, 'a', 'b'"
      )
      (options, message) <- Seq(
        "'z'"           -> "Unrecognized",
        "NULL"          -> "must not be NULL",
        "o_orderstatus" -> "constant"
      )
    do
      rejected(s"select ${name}(${args}, ${options}) as r from orders where false", message)
    rejected(
      "select regexp_matches(o_clerk, 'a', 'g') as r from orders",
      "only valid for regexp_replace"
    )
  }

  for (call, name) <- Seq(
      "acos(0.5, 'a')"                              -> "acos",
      "upper(o_clerk, 'x')"                         -> "upper",
      "ltrim(o_clerk, 'C')"                         -> "ltrim",
      "trunc(o_totalprice, 1)"                      -> "trunc",
      "regexp_like(o_clerk, 'clerk', 'i')"          -> "regexp_like",
      "sum(o_custkey, 2)"                           -> "sum",
      "max(o_custkey, 2)"                           -> "max",
      "max_by(o_clerk, o_custkey, 2)"               -> "max_by",
      "count(o_custkey, o_clerk)"                   -> "count",
      "sum(o_custkey, 2) over ()"                   -> "sum",
      "lag(o_custkey, 1, 0, 2) over (order by 1)"   -> "lag",
      "first_value(o_custkey, 2) over (order by 1)" -> "first_value"
    )
  do
    test(s"reject the unread argument of ${call}") {
      rejected(s"select ${call} as r from orders", s"${name} expects")
    }

  for (call, message) <- Seq(
      "count(distinct o_custkey) over ()"                            -> "DISTINCT",
      "sum(o_custkey) filter (where o_orderkey < 100) over ()"       -> "FILTER",
      "upper(distinct o_clerk)"                                      -> "DISTINCT",
      "upper(o_clerk) filter (where o_orderkey < 100)"               -> "FILTER",
      "lag(o_custkey) ignore nulls over ()"                          -> "IGNORE NULLS",
      "trim(both from o_clerk)"                                      -> "trim(",
      "o_custkeyy.sum(o_orderkey)"                                   -> "o_custkeyy",
      "max(o_custkey, *)"                                            -> "max",
      "count(o_custkey, *)"                                          -> "count",
      "o_custkey.sum(o_orderkey)"                                    -> "sum",
      "o_custkey.first_value(o_orderkey) over (order by o_orderkey)" -> "first_value"
    )
  do
    test(s"reject the unread part of ${call}") {
      rejected(s"select ${call} as r from orders", message)
    }

  /** The only value of a query's rows, for calls whose SQL for DuckDB loses their argument names */
  private def engineValue(q: String): Any =
    var v: Any = null
    sql(q)(rel => v = conformance.engine.execute(rel).rows.next().head)
    v

  test("compare in an argument of the form x = 1") {
    engineValue("select count_if(o_orderstatus = 'F') as n from orders") shouldBe
      engineValue("select count(*) as n from orders where o_orderstatus = 'F'")
    engineValue("select count(*) as n from orders where coalesce(o_custkey = 1, false)") shouldBe
      engineValue("select count(*) as n from orders where o_custkey = 1")
    engineValue("select bool_and(o_custkey = 1) as b from orders") shouldBe false
  }

  test("read the receiver of a window call over aggregated rows") {
    val lag          = "lag(o.o_custkey, 1) over (order by o.o_custkey)"
    val receiver     = "o.o_custkey.lag(1) over (order by o.o_custkey)"
    def q(e: String) =
      s"select max(k) as k from (select ${e} as k from orders o group by o.o_custkey) t"
    engineValue(q(receiver)) shouldBe engineValue(q(lag))
  }

  test("trim the characters of TRIM(c FROM s)") {
    check("select o_orderkey, trim('C' from o_clerk) as t from orders where o_orderkey < 100")
  }

  private val byKey = "over (partition by o_orderstatus order by o_orderkey)"

  for call <- Seq(
      "lag(o_custkey, o_orderkey % 5)",
      "lead(o_custkey, o_orderkey % 5)",
      "lag(o_custkey, o_orderkey % 7 - 3)",
      "lead(o_custkey, o_orderkey % 7 - 3)",
      "lag(o_custkey, o_orderkey % 5, -o_custkey)",
      "lag(o_custkey, nullif(o_orderkey % 3, 1), 7)",
      "lead(o_custkey, nullif(o_orderkey % 3, 1), 7)",
      "lag(o_custkey, NULL, 7)",
      "lag(o_custkey, 4294967297, 7)",
      "lead(o_custkey, 9223372036854775807, 7)",
      "lead(o_custkey, -9223372036854775807, 7)",
      "lag(o_custkey, '2')",
      "lag(o_custkey, 1, 2.5)",
      "lag(o_custkey, 1, '7')",
      "lag(o_clerk, 1, o_custkey)",
      "lag(o_totalprice, 1, 2.555)",
      "ntile(o_orderkey % 5 + 1)",
      "ntile(nullif(o_orderkey % 5, 0))",
      "ntile(4294967297)",
      "ntile('3')",
      "nth_value(o_custkey, nullif(o_orderkey % 5, 0))",
      "nth_value(o_custkey, 4294967297)",
      "quantile_disc(o_custkey, -0.25)",
      "string_agg(o_orderstatus, '-')",
      "string_agg(o_orderstatus, NULL)"
    )
  do
    test(s"give DuckDB's rows of ${call}") {
      check(s"select o_orderkey, ${call} ${byKey} as r from orders where o_orderkey < 300")
    }

  end for

  test("read offsets per row in partitions of one row") {
    check(
      "select o_orderkey, lag(o_custkey, o_orderkey % 2, 7) over " +
        "(partition by o_orderkey order by o_custkey) as r from orders where o_orderkey < 300"
    )
  }

  test("count negative fractions from the largest value") {
    check(
      "select o_orderstatus, quantile_cont(o_custkey, -0.2) as a, " +
        "quantile_disc(o_custkey, -0.2) as b, quantile_cont(o_custkey, 0.1 + 0.4) as c, " +
        "quantile_cont(o_custkey, 1) as d from orders group by o_orderstatus"
    )
  }

  test("leave NULL with a NULL separator") {
    check("select o_orderstatus, string_agg(o_clerk, NULL) as r from orders group by 1")
  }

  for (call, message) <- Seq(
      "quantile_cont(o_custkey, o_orderkey / 1e9)"   -> "constant",
      "quantile_disc(o_custkey, o_orderkey / 1e9)"   -> "constant",
      "quantile(o_custkey, o_orderkey / 1e9)"        -> "constant",
      "approx_quantile(o_custkey, o_orderkey / 1e9)" -> "constant",
      "quantile_cont(o_custkey, random())"           -> "constant",
      "quantile_cont(o_custkey, NULL)"               -> "must not be NULL",
      "quantile_cont(o_custkey, 1.5)"                -> "between -1 and 1",
      "quantile_cont(o_custkey, '0.5')"              -> "fraction",
      "approx_quantile(o_custkey, -0.5)"             -> "between 0 and 1",
      "string_agg(o_clerk, o_orderstatus)"           -> "constant",
      "string_agg(o_clerk, 1)"                       -> "string"
    )
  do
    test(s"reject the argument of ${call}") {
      for over <- Seq("", " over (order by o_orderkey)") do
        rejected(s"select ${call}${over} as r from orders where o_orderkey < 0", message)
    }

  for (call, message) <- Seq(
      "lag(o_custkey, 1.5)"       -> "integer",
      "lag(o_custkey, o_clerk)"   -> "integer",
      "lead(o_custkey, true)"     -> "integer",
      "ntile(1.5)"                -> "integer",
      "nth_value(o_custkey, 1.5)" -> "integer",
      "ntile(0)"                  -> "greater than zero",
      "ntile(-1)"                 -> "greater than zero",
      "ntile(o_orderkey % 2)"     -> "greater than zero"
    )
  do
    test(s"reject the argument of ${call} over rows") {
      rejected(s"select ${call} over (order by o_orderkey) as r from orders", message)
    }

  test("fail for an argument of ntile only over rows") {
    check("select ntile(0) over (order by o_orderkey) as r from orders where o_orderkey < 0")
  }

  test("replace and match with $ in columns") {
    check(
      "select o_orderkey, regexp_replace(o_clerk, '0+', concat('$', o_orderstatus)) as r, " +
        "regexp_matches(concat(o_clerk, chr(10)), '[0-9]$') as m, " +
        "regexp_matches(concat(o_clerk, chr(10)), '(?m)[0-9]$') as l " +
        "from orders where o_orderkey < 100"
    )
  }

end EngineFunctionArgumentsTest
