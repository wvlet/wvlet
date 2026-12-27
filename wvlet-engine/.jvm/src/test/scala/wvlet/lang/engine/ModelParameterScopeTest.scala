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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.generated.Ran
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

import scala.util.control.NonFatal

/**
  * The body of a model reads its own parameters and the vals, but not the parameters of the models
  * that read it, on the engine and as generated SQL
  */
class ModelParameterScopeTest extends UniTest:

  // The models of r read the columns id, v, and s of their own rows
  private val defs =
    """model r = {
      |  from [[1, 10, 'x'], [2, 20, 'yy'], [3, 30, 'zzz']] as t(id, v, s)
      |  where v > 15
      |}
      |model r0 = {
      |  from [[1, 10, 'x'], [2, 20, 'yy'], [3, 30, 'zzz']] as t(id, v, s)
      |}
      |""".stripMargin

  private val cte = "with t(id, v, s) as (values (1, 10, 'x'), (2, 20, 'yy'), (3, 30, 'zzz')) "

  private def duckdb(sql: String): List[String] =
    val conn = DuckDB.connect()
    try
      DifferentialRunner.duckdb(conn, sql, 10000) match
        case Ran.Ok(r) =>
          r.rows.map(_.mkString(",")).sorted.toList
        case other =>
          fail(s"${other}\n${sql}")
    finally conn.close()

  private def compiled[A](lib: String, flow: String, db: DBType)(
      body: (CompilationUnit, Context) => A
  ): A =
    val unit = CompilationUnit.fromWvletString(flow)
    val libs =
      if lib.isEmpty then
        Nil
      else
        List(CompilationUnit.fromWvletString(lib))
    val r = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = db))
      .compileMultipleUnits(libs, unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    body(unit, r.context)

  private def engineRows(q: Relation)(using ctx: Context): List[String] =
    DifferentialRunner
      .engineRows(WvletEngine().execute(GenSQL.expand(q, ctx)))
      .rows
      .map(_.mkString(",").replaceAll("(\\d)L\\b", "$1"))
      .sorted
      .toList

  private def engine(lib: String, flow: String): List[String] =
    compiled(lib, flow, DBType.Wvlet) { (unit, context) =>
      given Context = context
      FlowRows.defineVals(ExecutionPlanner.plan(unit, context))
      engineRows(EngineTPCHBench.queryOf(unit).get)
    }

  private def generated(lib: String, flow: String): List[String] = duckdb(
    compiled(lib, flow, DBType.DuckDB)((u, c) => GenSQL.generateSQL(u)(using c))
  )

  private val routes = List[(String, (String, String) => List[String])](
    "engine"        -> engine,
    "generated SQL" -> generated
  )

  for (name, flow, sql) <- List(
      (
        "a column named like the caller's parameter",
        "model m(v: int) = { from r select id where id < v }\nfrom m(100)",
        "select id from t where v > 15"
      ),
      (
        "a column named like a named argument of the caller",
        "model m(v: int) = { from r select id where id < v }\nfrom m(v = 100)",
        "select id from t where v > 15"
      ),
      (
        "three levels",
        "model a = { from r select id }\nmodel b(v: int) = { from a where id < v }\nfrom b(100)",
        "select id from t where v > 15"
      ),
      (
        "three levels, with a parameter on each",
        """model a(id: int) = { from r select s.length as i, v }
          |model b(s: int) = { from a(1) where v > s }
          |model c(v: int) = { from b(25) select i where i < v }
          |from c(100)""".stripMargin,
        "select length(s) from t where v > 25"
      ),
      (
        "a parameter of one name on two levels",
        """model a(p: int) = { from r0 where v > p }
          |model b(p: int) = { from a(p + 10) where v > p select id }
          |from b(5)""".stripMargin,
        "select id from t where v > 15"
      ),
      (
        "parameters swapped on the way down",
        """model a(p: int, q: int) = { from r0 where v > p and v < q }
          |model b(p: int, q: int) = { from a(q, p) select id }
          |from b(25, 15)""".stripMargin,
        "select id from t where v > 15 and v < 25"
      ),
      (
        "a column as the argument, of the name of the caller's parameter",
        """model a(c: any) = { from r0 where c > 15 }
          |model b(c: any) = { from a(c) select id }
          |from b(v)""".stripMargin,
        "select id from t where v > 15"
      ),
      (
        "an argument of the callee that names the caller's column parameter",
        """model a(c: any) = { from r0 select id, c as x }
          |model b(id: int) = { from a(v) select x where x > id }
          |from b(15)""".stripMargin,
        "select v from t where v > 15"
      ),
      (
        "a model in exists",
        "model m(v: int) = { from r0 select id where id < v and exists { from r as y where y.id = 3 } }\nfrom m(3)",
        "select id from t where id < 3"
      ),
      (
        "a model in in",
        "model m(v: int) = { from r0 select id where id < v and id in (from r select id) }\nfrom m(100)",
        "select id from t where v > 15"
      ),
      (
        "a model in not in",
        "model m(v: int) = { from r0 select id where id < v and id not in (from r select id) }\nfrom m(100)",
        "select id from t where v <= 15"
      ),
      (
        "a model in a scalar subquery",
        "model m(v: int) = { from r0 select id, (from r agg _.count as n) as n where id < v }\nfrom m(100)",
        "select id, 2 from t"
      ),
      (
        "a model in a subquery of a model in a subquery",
        """model a = { from r0 where id in (from r select id) }
          |model m(v: int) = { from r0 select id where id < v and id in (from a select id) }
          |from m(100)""".stripMargin,
        "select id from t where v > 15"
      ),
      (
        "a model in a join",
        "model m(v: int) = { from r0 join r as y on r0.id = y.id select r0.id as o, y.id as i where o < v select i }\nfrom m(100)",
        "select id from t where v > 15"
      ),
      (
        "the same model twice",
        "model m(v: int) = { from r as a join r as b on a.id = b.id select a.id as i where i < v }\nfrom m(100)",
        "select id from t where v > 15"
      ),
      (
        "a model in a with query",
        "model m(v: int) = { with w as { from r } from w select id where id < v }\nfrom m(100)",
        "select id from t where v > 15"
      ),
      (
        "a model in a union",
        "model m(v: int) = { from r select id where id < v concat { from r select id } }\nfrom m(100)",
        "select id from t where v > 15 union all select id from t where v > 15"
      ),
      (
        "an output column named like the caller's parameter",
        "model a = { from r0 select id, id * 10 as v }\nmodel m(v: int) = { from a select id where id < v }\nfrom m(3)",
        "select id from t where id < 3"
      ),
      (
        "an alias named like the caller's parameter",
        "model a = { from r0 as v where v.id > 1 select v.id as i }\nmodel m(v: int) = { from a where i < v }\nfrom m(3)",
        "select id from t where id = 2"
      ),
      (
        "a group key named like the caller's parameter",
        "model a = { from r0 group by id % 2 as v agg _.count as c }\nmodel m(v: int) = { from a select c where c < v }\nfrom m(2)",
        "select 1"
      ),
      (
        "a column of another type than the caller's parameter",
        "model a = { from r0 select id, s + 'a' as x }\nmodel m(s: int) = { from a where id < s select x }\nfrom m(3)",
        "select s || 'a' from t where id < 3"
      ),
      (
        "a method on a column of another type than the caller's parameter",
        "model a = { from r0 select id, s.length as x }\nmodel m(s: int) = { from a where id < s select x }\nfrom m(3)",
        "select length(s) from t where id < 3"
      ),
      (
        "an integer method on a column when the caller's parameter is a string",
        "model a = { from r0 select id, v.to_double as x }\nmodel m(v: string) = { from a where id < 3 select id, v as y, x + 1 as z }\nfrom m('q')",
        "select id, 'q', v::double + 1 from t where id < 3"
      ),
      (
        "an untyped method on a column of another type, three levels down",
        """model a = { from r0 select id, s.length as x }
          |model b = { from a }
          |model m(s: int) = { from b where id < s select x }
          |from m(3)""".stripMargin,
        "select length(s) from t where id < 3"
      ),
      (
        "an integer division when the caller's parameter is a double",
        "model a = { from r0 select id, v / 4 as x }\nmodel m(v: double) = { from a where id < v select x }\nfrom m(100.0)",
        // The same model outside of the parameter's reach
        "select v / 4 from t"
      ),
      (
        "a val",
        "val n = 15\nmodel a = { from r0 where v > n }\nmodel m(v: int) = { from a select id where id < v }\nfrom m(100)",
        "select id from t where v > 15"
      ),
      (
        "a val named like the caller's parameter",
        "val n = 15\nmodel a = { from r0 where v > n }\nmodel m(n: int) = { from a where id < n select id }\nfrom m(3)",
        "select id from t where v > 15 and id < 3"
      ),
      (
        "a val named like the callee's parameter",
        "val n = 15\nmodel a(n: int) = { from r0 where v > n }\nmodel m(q: int) = { from a(q) where v > n select id }\nfrom m(5)",
        "select id from t where v > 15"
      ),
      (
        "a val as an argument on two levels",
        "val n = 15\nmodel a(p: int) = { from r0 where v > p }\nmodel m(n: int) = { from a(n) select id }\nfrom m(n + 10)",
        "select id from t where v > 25"
      ),
      (
        "a struct val named like the caller's parameter",
        "val p = {a: 1}\nmodel a = { from r0 where id = p.a }\nmodel m(p: int) = { from a where id < p select id }\nfrom m(100)",
        "select 1"
      ),
      (
        "a struct field named like the caller's parameter",
        "val p = {v: 1}\nmodel a = { from r0 where id = p.v }\nmodel m(v: int) = { from a select id where id < v }\nfrom m(100)",
        "select 1"
      ),
      (
        "a limit in the callee",
        "val n = 2\nmodel a = { from r0 order by id limit n }\nmodel m(n: int) = { from a where id < n select id }\nfrom m(100)",
        "select id from t where id <= 2"
      ),
      (
        "a limit by the callee's parameter",
        "model a(n: int) = { from r0 order by id limit n }\nmodel m(n: int) = { from a(n - 1) where id < n select id }\nfrom m(3)",
        "select id from t where id <= 2"
      ),
      (
        "a lambda parameter named like the caller's",
        "model a = { from r0 select id, [1, 2].transform(v -> v + 1) as x }\nmodel m(v: int) = { from a where id < v select x }\nfrom m(2)",
        "select [2, 3]"
      ),
      (
        "an interpolated name of a model",
        "model m_0 = { from r }\nmodel a(k: int) = { from s`m_${k}` }\nmodel m(k: int) = { from a(0) where id < k select id }\nfrom m(100)",
        "select id from t where v > 15"
      ),
      (
        "an omitted argument named like a column",
        "model a(v: int) = { from r0 where v > 15 }\nmodel m(v: int) = { from a select id where id < v }\nfrom m(100)",
        "select id from t where v > 15"
      ),
      (
        "an omitted argument named like a column, with parentheses",
        "model a(p: int, v: int) = { from r0 where v > p }\nmodel m(v: int) = { from a(15) select id where id < v }\nfrom m(100)",
        "select id from t where v > 15"
      ),
      (
        "a materialized model",
        "model a with { materialized: 'table' } = { from r0 where v > 15 }\nmodel m(v: int) = { from a select id where id < v }\nfrom m(100)",
        "select id from t where v > 15"
      ),
      (
        "a model named like the caller's parameter",
        "model a = { from r }\nmodel b = { from a }\nmodel m(a: int) = { from b where id < a select id }\nfrom m(100)",
        "select id from t where v > 15"
      ),
      (
        "a def that reads a column named like the caller's parameter",
        "def big = where v > 15\nmodel a = { from r0 | big }\nmodel m(v: int) = { from a select id where id < v }\nfrom m(100)",
        "select id from t where v > 15"
      ),
      (
        "a sort key and a window",
        "model a = { from r0 select id, row_number() over (order by v desc) as n }\nmodel m(v: int) = { from a where id < v select id, n }\nfrom m(100)",
        "select id, 4 - id from t"
      ),
      (
        "the body of the caller still reads its parameter after the model",
        "model m(v: int) = { from r select id where id < v select id, v as y }\nfrom m(3)",
        "select id, 3 from t where v > 15 and id < 3"
      ),
      (
        "a method on a column argument that the caller has a parameter of the name of",
        """model b(c: any) = { from r0 select id, c.length as x }
          |model m(c: any, s: int) = { from b(c) where id < s select x }
          |from m(s, 3)""".stripMargin,
        "select length(s) from t where id < 3"
      ),
      (
        "a method on a column argument, three levels down",
        """model a(c: any) = { from r0 select id, c.length as x }
          |model b(c: any) = { from a(c) }
          |model m(c: any, s: int) = { from b(c) where id < s select x }
          |from m(s, 3)""".stripMargin,
        "select length(s) from t where id < 3"
      ),
      (
        "a method on an output column whose source is named like the caller's parameter",
        """model a = { from r0 select id, s as x }
          |model m(c: any, s: int) = { from a where id < s select c.length as y }
          |from m(x, 3)""".stripMargin,
        "select length(s) from t where id < 3"
      ),
      (
        "a method on a column that the caller's string parameter is named like",
        """model b(c: any) = { from r0 select id, c.to_double as x }
          |model m(c: any, v: string) = { from b(c) select x / 4 as y, v as z }
          |from m(v, 'q')""".stripMargin,
        "select v::double / 4, 'q' from t"
      ),
      (
        "an operator on a column argument that the caller's string parameter is named like",
        """model b(c: any) = { from r0 select id, c + 1 as x }
          |model m(c: any, v: string) = { from b(c) select x, v as z }
          |from m(v, 'q')""".stripMargin,
        "select v + 1, 'q' from t"
      ),
      (
        "an aggregate of a column argument that the caller has a parameter of the name of",
        """model b(c: any) = { from r0 agg c.max as x, c.count as n }
          |model m(c: any, s: int) = { from b(c) select x, n, s as z }
          |from m(s, 3)""".stripMargin,
        "select max(s), count(s), 3 from t"
      ),
      (
        "a string method on a column that the caller's integer parameter is named like",
        """model b(c: any) = { from r0 select id, c.substring(1, 1) as x }
          |model m(c: any, s: int) = { from b(c) where id < s select x }
          |from m(s, 3)""".stripMargin,
        "select substring(s, 1, 1) from t where id < 3"
      ),
      (
        "a method on an output column whose source is an argument the caller has a parameter of the name of",
        """model b(c: any) = { from r0 select id, c as y }
          |model m(c: any, d: any, s: int) = { from b(c) where id < s select d.length as x }
          |from m(s, y, 3)""".stripMargin,
        "select length(s) from t where id < 3"
      ),
      (
        "a method called in the query on a column of such an argument",
        """model b(c: any) = { from r0 select id, c as y }
          |model m(c: any, s: int) = { from b(c) where id < s }
          |model q(d: any) = { from m(s, 3) select d.length as x }
          |from q(y)""".stripMargin,
        "select length(s) from t where id < 3"
      ),
      (
        "a method on a column of an interpolated model, that the caller has a parameter of the name of",
        """model m_0 = { from r0 }
          |model a(k: int) = { from s`m_${k}` select id, s.length as x }
          |model m(s: int) = { from a(0) where id < s select x }
          |from m(3)""".stripMargin,
        "select length(s) from t where id < 3"
      ),
      (
        "an aggregate of a column of an interpolated model",
        """model m_0 = { from r0 }
          |model a(k: int) = { from s`m_${k}` agg s.max as x, v.sum as y }
          |model m(s: int, v: string) = { from a(0) select x, y, s as z }
          |from m(3, 'q')""".stripMargin,
        "select max(s), sum(v), 3 from t"
      ),
      ("a call outside of any model", "from r\nselect id", "select id from t where v > 15")
    )
  do
    for (route, run) <- routes do
      // Generated SQL names the model itself, also without a parameter of the caller
      val known = name.contains("interpolated") && route == "generated SQL"
      test(s"${name}: ${route}") {
        if known then
          ignore("An interpolated name of a model isn't expanded in generated SQL")
        val rows =
          try
            run("", defs + flow)
          catch
            case NonFatal(e) =>
              fail(s"${e.getClass.getSimpleName}: ${e.getMessage}")
        rows shouldBe duckdb(cte + sql)
      }

  end for

  for (route, run) <- routes do
    test(s"a model of another file: ${route}") {
      run(defs, "model m(v: int) = { from r select id where id < v }\nfrom m(100)") shouldBe
        duckdb(cte + "select id from t where v > 15")
    }

    test(s"a caller of another file: ${route}") {
      run("model m(v: int) = { from r select id where id < v }\n", defs + "from m(100)") shouldBe
        duckdb(cte + "select id from t where v > 15")
    }

    test(s"reject a recursive model with parameters: ${route}") {
      val e = intercept[WvletLangException](
        run("", "model a(v: int) = { from b(v) }\nmodel b(v: int) = { from a(v) }\nfrom a(1)")
      )
      e.statusCode shouldBe StatusCode.RECURSIVE_MODEL_REFERENCE
    }

    test(s"don't read an omitted argument from the caller: ${route}") {
      val result =
        try
          s"returned ${run(
              "",
              defs +
                "model a(q0: int) = { from r0 where v > q0 }\nmodel m(q0: int) = { from a where id < q0 select id }\nfrom m(15)"
            )}"
        catch
          case NonFatal(e) =>
            e.getMessage
      val error =
        if route == "engine" then
          "Column not found: q0"
        else
          "Referenced column \"q0\" not found"
      result shouldContain error
    }

  end for

  test("a model called from a for-loop") {
    val sql =
      compiled(
        "",
        defs +
          "model m(v: int) = { from r select id where id < v }\nfor x in [100, 3] {\n  from m(x)\n}",
        DBType.DuckDB
      )((u, c) => GenSQL.generateSQL(u)(using c))
    sql.split(";").toList.filter(_.contains("select")).map(duckdb) shouldBe
      List(duckdb("select unnest([2, 3])"), duckdb("select 2"))
  }

  test("read a for-loop variable in the model that a model reads") {
    val sql =
      compiled(
        "",
        defs +
          "model a = { from r0 where v > x }\nmodel m(q: int) = { from a where id < q select id }\nfor x in [15] {\n  from m(100)\n}",
        DBType.DuckDB
      )((u, c) => GenSQL.generateSQL(u)(using c))
    duckdb(sql.split(";").find(_.contains("select")).get) shouldBe duckdb("select unnest([2, 3])")
  }

  // Both routes reject from_unixtime on the untyped column, each with its own exception
  private def fails(body: => List[String]): Unit =
    val e = intercept[Exception](body)
    e.getMessage shouldContain "from_unixtime"

  // An error that a test throws would end the class
  private def orFail[A](body: => A): A =
    try
      body
    catch
      case NonFatal(e) =>
        fail(s"${e.getClass.getSimpleName}: ${e.getMessage}")

  // The types of a model's columns are those of its rows, as if the parameters of the models that
  // read it had other names

  private def schema(flow: String): String =
    compiled("", defs + flow, DBType.DuckDB) { (unit, context) =>
      GenSQL
        .expand(EngineTPCHBench.queryOf(unit).get, context)
        .relationType
        .fields
        .map(f => s"${f.name.name}:${f.dataType}")
        .mkString(", ")
    }

  for (name, flow, expected) <- List(
      (
        "a column argument that the caller has a parameter of the name of",
        """model b(c: any) = { from r0 select id, c as y }
          |model m(c: any, s: int) = { from b(c) where id < s }
          |from m(s, 3)""".stripMargin,
        "id:int, y:string"
      ),
      (
        "a column argument, three levels down",
        """model a(c: any) = { from r0 select id, c as y }
          |model b(c: any) = { from a(c) }
          |model m(c: any, s: int) = { from b(c) where id < s }
          |from m(s, 3)""".stripMargin,
        "id:int, y:string"
      ),
      (
        "an integer column argument when the parameter is a string",
        """model b(c: any) = { from r0 select id, c as y }
          |model m(c: any, v: string) = { from b(c) select id, y, v as z }
          |from m(v, 'q')""".stripMargin,
        "id:int, y:int, z:string"
      ),
      (
        "a column argument of a model in a join",
        """model b(c: any) = { from r0 select id, c as y }
          |model m(c: any, s: int) = { from b(c) as x join r0 as z on x.id = z.id select x.id as id, x.y as y where id < s }
          |from m(s, 3)""".stripMargin,
        "id:int, y:string"
      ),
      (
        "a column of an interpolated model",
        """model m_0 = { from r0 }
          |model a(k: int) = { from s`m_${k}` select id, s as y }
          |model m(s: int) = { from a(0) where id < s }
          |from m(3)""".stripMargin,
        "id:int, y:string"
      ),
      (
        "a parameter of the model itself",
        """model b(c: any, w: any) = { from r0 select id, c as y, w as x }
          |model m(s: int) = { from b(s, v) select id, y, x }
          |from m(3)""".stripMargin,
        "id:int, y:int, x:int"
      ),
      (
        "arguments of other types than the parameters",
        """model b(p: string, q: long, w: double) = { from r0 select id, p as y, q as x, [w] as z, max(p) over (order by id) as o }
          |from b(id, s, 'a')""".stripMargin,
        "id:int, y:int, x:string, z:array(string), o:int"
      ),
      (
        "a val that the model reads",
        """val n = 'a'
          |model b(c: any) = { from r0 select id, n as y, c as x }
          |model m(c: any, s: int) = { from b(c) where id < s }
          |from m(s, 3)""".stripMargin,
        "id:int, y:string, x:string"
      )
    )
  do
    test(s"the type of ${name}") {
      orFail(schema(flow)) shouldBe expected
    }

  end for

  // p stands for the parameter of the caller
  for (name, flow, param) <- List(
      (
        "a method of a double column",
        "model b(c: any) = { from q0 select id, c.from_unixtime as x }\nmodel m(c: any, p: int) = { from b(c) where id < p select x }\nfrom m(d, 3)",
        "d"
      ),
      (
        "a method of a double column in the caller",
        "model b(c: any) = { from q0 select id, c as y }\nmodel m(c: any, p: int) = { from b(c) where id < p select y.from_unixtime as x }\nfrom m(d, 3)",
        "d"
      ),
      (
        "a method of a double column, of an interpolated model",
        "model m_0 = { from q0 }\nmodel a(k: int) = { from s`m_${k}` select id, d.from_unixtime as x }\nmodel m(p: int) = { from a(0) where id < p select x }\nfrom m(3)",
        "d"
      ),
      (
        "a method of an integer column when the parameter is a string",
        "model b(c: any) = { from q0 select id, c as y }\nmodel m(c: any, p: string) = { from b(c) select y.from_unixtime as x }\nfrom m(v, 'q')",
        "v"
      ),
      (
        "a method that a string doesn't have",
        "model b(c: any) = { from q0 select id, c as y }\nmodel m(c: any, p: string) = { from b(c) select y.truncate as x }\nfrom m(d, 'q')",
        "d"
      )
    )
  do
    val lib = "model q0 = {\n  from [[1, 7.5, 10], [2, 8.5, 20], [3, 9.5, 30]] as t(id, d, v)\n}\n"
    val clash     = lib + flow.replaceAll("\\bp\\b", param)
    val expected  = lib + flow.replaceAll("\\bp\\b", "other")
    val inSQLName = name.contains("interpolated")

    test(s"the rows of ${name}: engine") {
      val rows = orFail(engine("", clash))
      rows shouldBe orFail(engine("", expected))
      rows.exists(_.nonEmpty) shouldBe true
    }

    test(s"the rows of ${name}: generated SQL") {
      if inSQLName then
        ignore("An interpolated name of a model isn't expanded in generated SQL")
      val rows = orFail(generated("", clash))
      rows shouldBe orFail(generated("", expected))
      rows.exists(_.nonEmpty) shouldBe true
    }

    for db <- List(DBType.DuckDB, DBType.Trino, DBType.Hive, DBType.Snowflake, DBType.BigQuery) do
      test(s"the SQL of ${name}: ${db}") {
        def sql(flow: String) = compiled("", flow, db)((u, c) => GenSQL.generateSQL(u)(using c))
          .linesIterator
          .filterNot(_.startsWith("--"))
          .mkString("\n")
        orFail(sql(clash)) shouldBe orFail(sql(expected))
      }

  end for

  test("the rows of a method of a double column are those of its values") {
    val flow =
      """model q0 = {
        |  from [[1, 7.5], [2, 8.5]] as t(id, d)
        |}
        |model b(c: any) = { from q0 select id, c.from_unixtime as x }
        |model m(c: any, d: int) = { from b(c) where id < d select x }
        |from m(d, 2)""".stripMargin
    val expected = duckdb("select timestamp '1970-01-01 00:00:07.5'")
    orFail(engine("", flow)) shouldBe expected
    orFail(generated("", flow)) shouldBe expected
  }

  // What the parameter of the caller hid before stays hidden, and what the Typer can't know stays
  // as the parameter says

  private val q0 = "model q0 = {\n  from [[1, 7.5], [2, 8.5]] as t(id, d)\n}\n"

  // The method of a double column, read through a model that has a parameter d of type double
  private val doubleMethod =
    """model b(c: any) = { from q0 select id, c.from_unixtime as x }
      |model m(c: any, d: double) = { from b(c) where id < d select x }
      |from m(d, 1.5)""".stripMargin

  for
    (route, run)    <- routes
    (name, lib, dm) <- List(
      ("val of another file", "val d = 1\n", doubleMethod),
      ("string val of another file", "val d = 'x'\n", doubleMethod),
      ("val after the query", "", s"${doubleMethod}\nval d = 1"),
      ("model of another file", "model d = { from [[1]] as t(a) }\n", doubleMethod),
      ("model after the query", "", s"${doubleMethod}\nmodel d = { from [[1]] as t(a) }"),
      ("flow of another file", "flow d = {\n  stage a = from [[1]] as t(x)\n}\n", doubleMethod)
    )
  do
    test(s"a ${name}, named like the column and the caller's parameter: ${route}") {
      // The test defines every val before the query that the engine runs
      if route == "engine" && name.startsWith("val after") then
        ignore("The val is defined before the query here")
      orFail(run(lib, q0 + dm)) shouldBe duckdb("select timestamp '1970-01-01 00:00:07.5'")
    }

  for (route, run) <- routes do
    test(s"a column of unknown type doesn't take the type of the caller's parameter: ${route}") {
      fails(
        run(
          "",
          """model q0 = {
          |  from [[1, 7.5], [2, 8.5]] as t(id, d0)
          |  select id, sql"d0" as d
          |}
          |""".stripMargin + doubleMethod
        )
      )
    }

    test(
      s"an aggregate of unknown type doesn't take the type of the caller's parameter: ${route}"
    ) {
      fails(
        run(
          "",
          """model q0 = {
            |  from [[1, 7.5]] as t(id, d0)
            |  group by id
            |  agg sql"d0".max as d
            |}
            |""".stripMargin + doubleMethod
        )
      )
    }

    test(s"an array of any doesn't take the type of the caller's parameter: ${route}") {
      fails(
        run(
          "",
          """def anys(a: any): array[any] = sql"${a}"
            |model b(c: any) = {
            |  from [[1]] as t(id)
            |  select id, anys([2, 3]) as d
            |  select id, c[1].from_unixtime as x
            |}
            |model m(c: any, d: any) = { from b(c) where id < 9 select x }
            |from m(d, [1])""".stripMargin
        )
      )
    }

    test(s"an array of a lambda's results has their type: ${route}") {
      orFail(
        run(
          "",
          """model b(c: any) = {
            |  from [[1]] as t(id)
            |  select id, [1, 2].transform(e -> e + 1) as d
            |  select id, c[1].from_unixtime as x
            |}
            |model m(c: any, d: any) = { from b(c) where id < 9 select x }
            |from m(d, [1])""".stripMargin
        )
      ) shouldBe duckdb("select timestamp '1970-01-01 00:00:02'")
    }

    test(s"a lambda parameter named like a column and the caller's parameter: ${route}") {
      orFail(
        run(
          "",
          q0 +
            """model b(c: any) = { from q0 select id, [10, 20].transform(d -> d + 1) as x, c as y }
            |model m(c: any, d: double) = { from b(c) where id < d select x }
            |from m(d, 1.5)""".stripMargin
        )
      ) shouldBe duckdb("select [11, 21]")
    }

    test(s"an alias named like a column and the caller's parameter: ${route}") {
      orFail(
        run(
          "",
          q0 + """model b(c: any) = { from q0 as d select d.id as id, d.d as x }
            |model m(c: any, d: double) = { from b(c) where id < d select x }
            |from m(id, 1.5)""".stripMargin
        )
      ) shouldBe duckdb("select 7.5")
    }

  end for

  test("a null doesn't take the type of the caller's parameter") {
    fails(engine("", "model q0 = { from [[1, null]] as t(id, d) }\n" + doubleMethod))
  }

  test("a column of a table missing from the catalog takes the type of the caller's parameter") {
    def sql(db: DBType) =
      compiled("", "model q0 = { from no_such_table }\n" + doubleMethod, db)((u, c) =>
        GenSQL.generateSQL(u)(using c)
      )
    orFail(sql(DBType.DuckDB)) shouldContain "make_timestamp(cast(d * 1000000 as bigint))"
    orFail(sql(DBType.Trino)) shouldContain
      "cast(from_unixtime(d) AT TIME ZONE 'UTC' as timestamp(6))"
  }

end ModelParameterScopeTest
