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
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.compiler.transform.ExpressionEvaluator
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.generated.Ran
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

import scala.util.control.NonFatal

/**
  * Models in expression subqueries, parameters that stand for names, and vals beside relations of
  * their name return the rows that hand-written SQL returns, on the engine and as generated SQL. A
  * name that is also that of a val is rejected
  */
class ModelAndValNamesTest extends UniTest:

  private val defs =
    """val t(id, k, v) = [[1, 'a', 10], [2, 'b', 20], [3, 'c', 30], [4, null, 40]]
      |val u(k, w) = [['a', 1], ['b', 2], ['x', 3]]
      |val n = 20
      |model mu = {
      |  from [['a', 1], ['b', 2], ['x', 3]] as x(k, w)
      |}
      |model above(y: int) = {
      |  from [['a', 1], ['b', 2], ['x', 3]] as x(k, w)
      |  where w > y
      |}
      |model nested = {
      |  from [['a', 1], ['b', 2]] as x(k, w)
      |  where k in (from above(1) select k)
      |}
      |""".stripMargin

  private val cte =
    """with t(id, k, v) as (values (1, 'a', 10), (2, 'b', 20), (3, 'c', 30), (4, null, 40)),
      |u(k, w) as (values ('a', 1), ('b', 2), ('x', 3)) """.stripMargin

  private def duckdb(sql: String): List[String] =
    val conn = DuckDB.connect()
    try
      DifferentialRunner.duckdb(conn, sql, 10000) match
        case Ran.Ok(r) =>
          r.rows.map(_.mkString(",")).sorted.toList
        case other =>
          throw IllegalStateException(s"${other}\n${sql}")
    finally conn.close()

  private def defineVals(plan: ExecutionPlan)(using ctx: Context): Unit =
    plan match
      case ExecuteTasks(tasks) =>
        tasks.foreach(defineVals)
      case ExecuteValDef(v) =>
        val expr = ExpressionEvaluator.eval(v.expr)
        v.symbol.symbolInfo = ValSymbolInfo(
          ctx.owner,
          v.symbol,
          v.name,
          expr.dataType,
          expr,
          ctx.compilationUnit
        )
        ctx.enter(v.symbol)
      case _ =>

  private def compiled[A](flow: String, db: DBType)(body: (CompilationUnit, Context) => A): A =
    val unit = CompilationUnit.fromWvletString(defs + flow)
    val r    = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = db))
      .compileSingleUnit(unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    body(unit, r.context)

  private def engine(flow: String): List[String] =
    compiled(flow, DBType.Wvlet) { (unit, context) =>
      given Context = context
      defineVals(ExecutionPlanner.plan(unit, context))
      val q = EngineTPCHBench.queryOf(unit).get
      DifferentialRunner
        .engineRows(WvletEngine().execute(GenSQL.expand(q, context)))
        .rows
        .map(_.mkString(",").replaceAll("(\\d)L\\b", "$1"))
        .sorted
        .toList
    }

  private def generated(flow: String): List[String] = duckdb(
    compiled(flow, DBType.DuckDB)((u, c) => GenSQL.generateSQL(u)(using c))
  )

  for (name, flow, sql) <- List(
      (
        "a model in exists",
        "from t\nwhere exists { from mu where mu.k = t.k }\nselect id",
        "select id from t where exists (select 1 from u where u.k = t.k)"
      ),
      (
        "an aliased model in exists",
        "from t\nwhere exists { from mu as m where m.k = t.k }\nselect id",
        "select id from t where exists (select 1 from u where u.k = t.k)"
      ),
      (
        "a model in not exists",
        "from t\nwhere not exists { from mu where mu.k = t.k }\nselect id",
        "select id from t where not exists (select 1 from u where u.k = t.k)"
      ),
      (
        "a model in in",
        "from t\nwhere k in (from mu select k)\nselect id",
        "select id from t where k in (select k from u)"
      ),
      (
        "a model in not in",
        "from t\nwhere k not in (from mu select k)\nselect id",
        "select id from t where k not in (select k from u)"
      ),
      (
        "a model in a tuple in",
        "from t\nwhere (k, id) in (from mu select k, w)\nselect id",
        "select id from t where (k, id) in (select k, w from u)"
      ),
      (
        "a model in a scalar subquery",
        "from t\nselect id, (from mu agg w.max as m) as m",
        "select id, (select max(w) from u) from t"
      ),
      (
        "a model with an argument in exists",
        "from t\nwhere exists { from above(1) as m where m.k = t.k }\nselect id",
        "select id from t where exists (select 1 from u where u.k = t.k and w > 1)"
      ),
      (
        "a model in a subquery of a subquery",
        "from t\nwhere k in (from u where exists { from mu where mu.k = u.k and mu.w > 1 } select k)\nselect id",
        "select id from t where k in (select k from u where w > 1)"
      ),
      (
        "a model in a subquery of a select item",
        "from t\nselect id, exists { from mu where mu.k = t.k } as e",
        "select id, exists (select 1 from u where u.k = t.k) from t"
      ),
      ("a model that has a model in a subquery", "from nested", "select * from u where k = 'b'"),
      (
        "a model in a subquery of a join condition",
        "from t\njoin u on t.k = u.k and t.k in (from mu where w > 1 select k)\nselect t.id",
        "select t.id from t join u on t.k = u.k and w > 1"
      ),
      (
        "the same model twice in a subquery",
        "from t\nwhere k in (from mu as a join mu as b on a.k = b.k select a.k)\nselect id",
        "select id from t where k in (select k from u)"
      ),
      (
        "a val in a model argument in a subquery",
        "from t\nwhere exists { from above(n - 19) as m where m.k = t.k }\nselect id",
        "select id from t where exists (select 1 from u where u.k = t.k and w > 1)"
      ),
      (
        "a limit in a subquery with a model",
        "from t\nwhere k in (from mu order by w limit n - 19 select k)\nselect id",
        "select id from t where k = 'a'"
      ),
      (
        "a parameter that names an excluded column",
        "model drop_col(c: any) = { from t exclude c }\nfrom drop_col(v)",
        "select id, k from t"
      ),
      (
        "a parameter that names a selected column",
        "model pick(c: any) = { from t select c }\nfrom pick(v)",
        "select v from t"
      ),
      (
        "a parameter that names a join key",
        "model on_key(c: any) = { from t join u on c select id, w }\nfrom on_key(k)",
        "select id, w from t join u using (k)"
      ),
      (
        "a parameter that names a table",
        "model cnt(tbl: any) = { from tbl agg _.count as c }\nfrom cnt(mu)",
        "select count(*) from u"
      ),
      (
        "a parameter that names a qualified column",
        "model total(c: any) = { from t agg t.c.sum as s }\nfrom total(v)",
        "select sum(v) from t"
      ),
      (
        "a parameter that names a sort key",
        "model sorted(c: any) = { from t order by c desc limit 1 select id }\nfrom sorted(v)",
        "select 4"
      ),
      (
        "a val in a lambda body",
        "from t\nwhere id = 1\nselect [1, 2].transform(y -> y + n) as x",
        "select [21, 22]"
      ),
      (
        "a model parameter named like a column",
        "model over_n(v: int) = { from u where w > v select k }\nfrom over_n(1)",
        "select k from u where w > 1"
      ),
      (
        "an alias named like a parameter",
        "model f(c: any) = { from u as c where c.w > 1 select c.k }\nfrom f(k)",
        "select k from u where w > 1"
      ),
      (
        "a table parameter with an alias",
        "model f(tbl: any) = { from tbl as x select x.k }\nfrom f(mu)",
        "select k from u"
      ),
      (
        "a table parameter in a subquery",
        "model f(tbl: any) = { from t where k in (from tbl select k) select id }\nfrom f(mu)",
        "select id from t where k in (select k from u)"
      ),
      (
        "a table parameter for a model with a parameter",
        "model f(tbl: any) = { from tbl select k }\nfrom f(nested)",
        "select k from u where k <> 'x' and k in (select k from u where w > 1)"
      ),
      (
        "a table parameter joined with the same model",
        "model f(tbl: any) = { from mu join tbl as y on mu.k = y.k select mu.k }\nfrom f(mu)",
        "select u.k from u join u as y on u.k = y.k"
      ),
      (
        "a table parameter with its qualifier",
        "model f(tbl: any) = { from tbl select tbl.k }\nfrom f(mu)",
        "select k from u"
      ),
      (
        "a lambda parameter named like a model parameter",
        "model f(c: any) = { from t where id = 1 select [1, 2].transform(c -> c + 1) as x }\nfrom f(v)",
        "select [2, 3]"
      ),
      (
        "a method named like a parameter",
        "model top(max: any) = { from t agg v.max as m }\nfrom top(k)",
        "select max(v) from t"
      ),
      ("an aliased table val", "from t as z\nselect z.id", "select id from t"),
      (
        "an aliased table val in a join",
        "from t as z\njoin u as y on z.k = y.k\nselect z.id, y.w",
        "select id, w from t join u on t.k = u.k"
      ),
      (
        "a field of a subscript",
        "val xs = [{a: 1, v: 2}]\nmodel m(a: any) = { from t where id = xs[1].a select id }\nfrom m(v)",
        "select 1"
      ),
      (
        "a field of a parenthesized struct",
        "val p = ({a: 1, v: 2})\nmodel m(a: any) = { from t where id = p.a select id }\nfrom m(v)",
        "select 1"
      ),
      (
        "a field of a parenthesized struct in a struct",
        "val p = {b: ({a: 1, v: 2})}\nmodel m(a: any) = { from t where id = p.b.a select id }\nfrom m(v)",
        "select 1"
      ),
      (
        "a field of a parenthesized reference",
        "val p = {a: 1, v: 2}\nmodel m(a: any) = { from t where id = (p).a select id }\nfrom m(v)",
        "select 1"
      ),
      (
        "a field of a struct literal",
        "model m(a: any) = { from t where id = {a: 1, v: 2}.a select id }\nfrom m(v)",
        "select 1"
      ),
      (
        "a parameter that names a field",
        "val p = {a: 1, v: 2}\nmodel m(c: any) = { from t where id = p.c select id }\nfrom m(a)",
        "select 1"
      ),
      (
        "a parenthesized column as an argument",
        "model m(c: any) = { from t where c > 15 select id }\nfrom m((v))",
        "select id from t where v > 15"
      ),
      (
        "a struct field named like a parameter",
        "val p = {a: 1}\nmodel m(a: any) = { from t where id = p.a select id }\nfrom m(v)",
        "select 1"
      ),
      (
        "a struct field beside one named like the argument",
        "val p = {a: 1, v: 2}\nmodel m(a: any) = { from t where id = p.a select id }\nfrom m(v)",
        "select 1"
      ),
      (
        "a struct field and its parameter",
        "val p = {a: 1}\nmodel m(a: any) = { from t where id = p.a select a }\nfrom m(v)",
        "select 10"
      ),
      (
        "a field of a struct in a struct",
        "val p = {b: {a: 1}}\nmodel m(a: any) = { from t where id = p.b.a select id }\nfrom m(v)",
        "select 1"
      ),
      (
        "a struct field in a subquery",
        "val p = {a: 1}\nmodel m(a: any) = { from t where k in (from u where w = p.a select k) select id }\nfrom m(v)",
        "select 1"
      ),
      (
        "a struct field in an aggregate",
        "val p = {a: 1}\nmodel m(a: any) = { from t agg (id + p.a).sum as s }\nfrom m(v)",
        "select 14"
      ),
      (
        "a struct field named like a parameter with a value",
        "val p = {a: 1}\nmodel m(a: int) = { from t where id = p.a and v < a select id }\nfrom m(15)",
        "select 1"
      ),
      (
        "a struct field named like a val",
        "val p = {n: 1}\nfrom t where id = p.n select id",
        "select 1"
      ),
      (
        "a column of a relation named like a parameter",
        "model m(c: any) = { from t select t.c }\nfrom m(v)",
        "select v from t"
      ),
      (
        "a field of a struct val",
        "val p = {a: 5}\nfrom t\nselect id, p.a as x",
        "select id, 5 from t"
      ),
      ("a relation named like a table val", "from t as u\nselect u.id", "select id from t")
    )
  do
    for (route, run) <- List[(String, String => List[String])](
        "engine"        -> engine,
        "generated SQL" -> generated
      )
    do
      test(s"${name}: ${route}") {
        val rows =
          try
            run(flow)
          catch
            case NonFatal(e) =>
              fail(s"${e.getClass.getSimpleName}: ${e.getMessage}")
        rows shouldBe duckdb(cte + sql)
      }

  end for

  // A val's value would take the place of the name
  for (name, flow) <- List(
      "an alias named like a table val"     -> "from t\nselect id, v as u",
      "an alias named like a val"           -> "from t\nselect id, v as n",
      "a named item like a val"             -> "from t\nselect id, n = v + 1",
      "an aggregate named like a table val" -> "from t\nagg v.sum as u",
      "an added column named like a val"    -> "from t\nselect id\nadd id + n as n",
      "a val in an item named like it"      -> "from t\nselect id, n as n",
      "a parameter that names a group key"  ->
        "model by_key(c: any) = { from t group by c agg _.count as n }\nfrom by_key(k)",
      "a struct val beside a relation of its name" ->
        "val p = {a: 1}\nfrom t\nwhere id = p.a and exists { from u as p where p.k = t.k }\nselect id",
      "a val with a method beside a relation of its name" ->
        "from t\nwhere id = 1 and exists { from u as n where n.k = t.k }\nselect id, n.to_string as s",
      "a renamed column that a val names" -> "from t\nselect id, v as n\nrename n as m",
      "a pivot on a column like a val"    ->
        "from t\nselect v as n, id\npivot on n in (10)\nagg id.sum",
      "a correlated qualifier like a val" ->
        "from t as n\nwhere exists { from u where u.k = n.k }\nselect n.id",
      "a qualifier in a join condition like a val" ->
        "from t as n\njoin u on n.k = u.k\nselect n.id, u.w",
      "a window over a column like a val" ->
        "from t\nselect id, v as n\nselect id, row_number() over (order by id) as n",
      "a val used as a value of its own name"    -> "from t\nselect id, n + 1 as n",
      "an unnest of a relation named like a val" ->
        "from [[1, [5, 6]]] as n(id, xs)\ncross join unnest(n.xs) as e(x)\nselect n.id, e.x",
      "a with query read through its name" ->
        "with n as { from t where v > 15 }\nfrom n\nwhere n.id > 2\nselect n.id",
      "a qualifier over a filter and a sort" ->
        "from t as n\nwhere n.v > 15\norder by n.id\nlimit 5\nselect n.id",
      "a qualifier beside a subquery of its own" ->
        "from t as n\njoin { from u as n where n.w > 1 } as y on n.k = y.k\nselect n.id, y.w",
      "an excluded column like a val" -> "from t\nselect id, v as n\nexclude n",
      "a shifted column like a val"   -> "from t\nselect id, v as n\nshift n",
      "a join key like a val"         ->
        "from { from t select id as n, k }\njoin { from t select id as n, v } on n\nselect k, v",
      "a relation named like a val"   -> "from t as n\nselect n.id",
      "a with query named like a val" -> "with n as { from t where v > 15 }\nfrom n\nselect n.id",
      "a group key named like a val"  -> "from t\ngroup by id % 2 as n\nagg _.count as c"
    )
  do
    test(s"reject ${name}") {
      for run <- List[String => List[String]](engine, generated) do
        intercept[wvlet.lang.api.WvletLangException] {
          run(flow)
        }.getMessage shouldContain "is also the name of"
    }

  end for

  // A name in the body would be both the parameter and the column
  for (name, flow) <- List(
      "a parameter named like a column of the input" ->
        "model m(v: any) = { from t where v > 15 select id }\nfrom m((v))",
      "a parameter named like a column of a typed input" ->
        "model m(s: string) = { from [[12345]] as r(s) select s as o }\nfrom m('x')",
      "a parameter named like an aggregated column" ->
        "model m(v: int) = { from t group by id agg v.sum as s }\nfrom m(100)",
      "a parameter named like a column of a model it reads" ->
        "model r0 = { from t select v }\nmodel m(v: string) = { from r0 select v as o }\nfrom m('x')"
    )
  do
    test(s"reject ${name}") {
      for run <- List[String => List[String]](engine, generated) do
        intercept[wvlet.lang.api.WvletLangException] {
          run(flow)
        }.getMessage shouldContain "is also the name of a column of its input"
    }

  end for

  test("read a parameter named like a column of an input of unknown schema") {
    engine(
      "model m(s: string) = { from sql\"select 12345 as s\" select s.length as o }\nfrom m('xy')"
    ) shouldBe List("(exact,2,integer)")
  }

  test("keep names that are left alone") {
    // u qualifies a column, so it isn't replaced
    engine("from u\nselect u.k as u") shouldBe duckdb(cte + "select k from u")
  }

  test("end when names are bound to each other") {
    val rows = "[[1, {x: 1}], [2, {x: 2}]] as s(id, c)"
    for flow <- List(
        s"model m(c: any) = { from ${rows} where c.x = 1 select id }\nfrom m((c))",
        s"model m(c: any, d: any) = { from ${rows} where c.x = 1 select id }\nfrom m((d), (c))"
      )
    do
      // With or without rows, but not with a stack overflow
      try
        engine(flow)
      catch
        case NonFatal(_) =>
          ()
        case e: StackOverflowError =>
          // It is fatal, and would end the class
          fail("stack overflow")
  }

  test("read the names of an argument where it was written") {
    // e is a column of the rows, not the parameter e of the model
    val m =
      "model m(c: any, e: any, x: any) = { from [[1, {x: 1, v: 9}]] as s(id, e) select c.x as y }\n"
    for flow <- List(s"${m}from m((e), {x: 1}, v)", s"${m}from m(e, {x: 1}, v)") do
      engine(flow) shouldBe List("(exact,9,integer)")
  }

  // A def's parameter named like the field doesn't take the place of the field's name
  for (name, flow, sql) <- List(
      (
        "a struct field named like a def parameter",
        "val p = {a: 1, v: 2}\ndef f(a: int): int = p.a + a\nfrom t select id, f(v) as x",
        "select id, 1 + v as x from t"
      ),
      (
        "a struct field named like a def parameter in a model",
        "val p = {a: 1, v: 2}\ndef f(a: int): int = p.a + a\nmodel m(w: any) = { from t select f(w) as x }\nfrom m(id)",
        "select 1 + id as x from t"
      ),
      (
        "a struct field named like a def parameter, without the parameter",
        "val p = {a: 1, v: 2}\ndef f(a: int): int = p.a\nfrom t select id, f(v) as x",
        "select id, 1 as x from t"
      ),
      (
        "a column of a relation named like a def parameter",
        "def f(k: int): int = k + 1\nfrom t as r select r.id, f(v) as x",
        "select id, v + 1 as x from t"
      )
    )
  do
    test(s"read ${name}") {
      val expected = duckdb(cte + sql)
      engine(flow) shouldBe expected
      generated(flow) shouldBe expected
    }

  // A def and a model of another file, whose offsets are those of the query by chance
  private def withLibrary(lib: String, query: String): List[String] =
    val libUnit = CompilationUnit.fromWvletString(lib)
    val unit    = CompilationUnit.fromWvletString(query)
    val r       = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
    ).compileMultipleUnits(List(libUnit), unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    given Context = r.context
    defineVals(ExecutionPlanner.plan(unit, r.context))
    DifferentialRunner
      .engineRows(
        WvletEngine().execute(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, r.context))
      )
      .rows
      .map(_.mkString(","))
      .toList

  private val libraryVals = "val p = {a: 1, v: 2}\nval t(id, v) = [[1, 10]]\n"

  test("read a field named like the parameter of a def of another file") {
    val lib = "def f(a: int): int = p.a + a\n"
    withLibrary(lib, s"${libraryVals}from t select f(v) as x") shouldBe List("(exact,11,integer)")
  }

  test("read a field in a model of another file") {
    val lib =
      "model m(a: any) = {\n  from [[1, 10], [2, 20]] as r(id, v)\n  where id = p.a\n  select id\n}\n"
    withLibrary(lib, s"${libraryVals}from m(v)") shouldBe List("(exact,1,integer)")
  }

end ModelAndValNamesTest
