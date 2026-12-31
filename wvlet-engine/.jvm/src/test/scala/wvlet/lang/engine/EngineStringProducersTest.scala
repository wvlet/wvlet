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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.exec.ProjectOp
import wvlet.lang.engine.expr.AsciiBytesKernel
import wvlet.lang.engine.expr.RowFn
import wvlet.lang.engine.expr.SubstringKernel
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.Binder
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/**
  * `concat_bytes`, `substring_bytes`, and `case_map_bytes` write their results over ASCII bytes as
  * bytes; every combination returns the same rows. They apply only with `compiled_exprs` off, which
  * computes these calls in byte registers otherwise
  */
class EngineStringProducersTest extends UniTest:
  private val producers = Seq(
    Optimization.ConcatBytes,
    Optimization.SubstringBytes,
    Optimization.CaseMapBytes
  )

  private val options = OptimizerOptions()
    .withValidatePlans(true)
    .withDisabled(Optimization.CompiledExprs)

  private val on     = WvletEngine(optimizer = options)
  private val each   = producers.map(p => p -> on.withOptimizer(options.withDisabled(p))).toMap
  private val none   = on.withOptimizer(producers.foldLeft(options)(_.withDisabled(_)))
  private val noText = on.withOptimizer(options.withDisabled(Optimization.IntegerTextBytes))

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private val keys =
    """from [
      |  [1, 10, 7, 'x'], [2, -3, -3, null], [3, null, null, 'Ab'], [4, 10, 7, '日本'],
      |  [5, 9223372036854775807, 0, ''], [6, -9223372036854775808, 2147483647, 'Q'],
      |  [7, 0, -2147483648, 'z'], [8, -3, 7, 'x']
      |] as t(id, k0, i, w)
      |add k0::long as k""".stripMargin

  private val queries = Seq(
    // Wvlet's + skips NULLs, and groups by the concatenated key
    s"""${keys}
       |group by s = 'Id_' + k::string + '_' + i::string
       |agg _.count as n
       |order by s""".stripMargin,
    s"""${keys}
       |select id, concat(k::string, '-', i::string) as a, 'b' as b,
       |  s"v$${k::string}" as c, '日' + k::string as d, w + k::string as e,
       |  concat(k::string, null) as f
       |order by id""".stripMargin,
    // The engine's || (Binder.rewriteConcat): NULL when an argument is NULL
    """select id, __wv_concat(cast(k as varchar), '-', cast(i as varchar)) as b,
      |  __wv_concat(cast(k as varchar), null) as g
      |from (values (1, 10, 7), (2, -3, null), (3, null, 0), (4, -9223372036854775808, 1))
      |  as t(id, k, i)
      |order by id""".stripMargin,
    s"""${keys}
       |add k::string as s
       |select id, substring(s, 2, 3) as a, substring(s, 1, 0) as b, substring(s, -2, 5) as c,
       |  substring(s, 0, 2) as d, substring(s, 30, 2) as e, substring(w + s, 1, 2) as f
       |order by id""".stripMargin,
    s"""${keys}
       |group by s = substring(k::string, 1, 2)
       |agg _.count as n
       |order by s""".stripMargin,
    s"""${keys}
       |select id, lower('ID_' + k::string) as a, upper('id_' + k::string + 'x') as b,
       |  lower(w + k::string) as c, upper(substring('ab' + k::string, 1, 3)) as d
       |order by id""".stripMargin,
    s"""${keys}
       |add s = 'id_' + k::string
       |join {
       |  ${keys.replace(" t(", " t2(").replace("as k", "as k2")}
       |  add s2 = 'ID_' + k2::string
       |}
       |on s = lower(s2)
       |select t.id, s
       |order by t.id, s""".stripMargin
  )

  private def relation(query: String): (Relation, Context) =
    val unit =
      if query.startsWith("select") then
        CompilationUnit.fromSqlString(query)
      else
        CompilationUnit.fromWvletString(query)
    val r = compiler.compileSingleUnit(unit)
    val q = queryOf(unit.executionPlan).getOrElse(fail(s"No query in ${query}"))
    (q, r.context)

  private def queryOf(e: ExecutionPlan): Option[Relation] =
    e match
      case ExecuteQuery(q: Relation) =>
        Some(q)
      case ExecuteTasks(ts) =>
        ts.iterator.flatMap(queryOf).nextOption()
      case _ =>
        None

  private def rows(e: WvletEngine, query: String): Seq[String] =
    val (q, ctx)  = relation(query)
    given Context = ctx
    e.execute(q).rows.map(_.mkString(",")).toSeq

  private def physical(e: WvletEngine, query: String): Operator =
    val (q, ctx)  = relation(query)
    given Context = ctx
    e.physicalPlan(GenSQL.expand(q, ctx))

  private def operators(op: Operator): Seq[Operator] = op +: op.children.flatMap(operators)

  /** The functions of the row calls in the physical plan's projections */
  private def functions(e: WvletEngine, query: String): Seq[Array[Any] => Any] =
    def in(x: VExpr): Seq[Array[Any] => Any] =
      (
        x match
          case r: RowFn =>
            Seq(r.f)
          case _ =>
            Nil
      ) ++ x.children.flatMap(in)
    operators(physical(e, query)).flatMap {
      case p: ProjectOp =>
        p.exprs.flatMap(in)
      case _ =>
        Nil
    }

  test("return the same rows with each toggle on or off") {
    queries.foreach { q =>
      val expected = rows(none, q)
      expected.nonEmpty shouldBe true
      rows(on, q) shouldBe expected
      rows(noText, q) shouldBe expected
      producers.foreach(p => rows(each(p), q) shouldBe expected)
    }
  }

  test("write concatenations as bytes only with concat_bytes") {
    def ops(e: WvletEngine): Seq[AsciiBytesKernel.Op] =
      (functions(e, queries(1)) ++ functions(e, queries(2))).collect { case k: AsciiBytesKernel =>
        k.op
      }
    ops(on).toSet shouldBe Set(AsciiBytesKernel.Op.Concat, AsciiBytesKernel.Op.ConcatSkipNulls)
    ops(each(Optimization.ConcatBytes)) shouldBe Nil
  }

  test("cut substrings as bytes only with substring_bytes") {
    def flags(e: WvletEngine): Seq[Boolean] = functions(e, queries(3)).collect {
      case k: SubstringKernel =>
        k.bytes
    }
    flags(on).nonEmpty shouldBe true
    flags(on).forall(identity) shouldBe true
    flags(each(Optimization.SubstringBytes)).exists(identity) shouldBe false
  }

  test("map case as bytes only with case_map_bytes") {
    def ops(e: WvletEngine): Seq[AsciiBytesKernel.Op] = functions(e, queries(5)).collect {
      case k: AsciiBytesKernel =>
        k.op
    }
    ops(on) shouldContain AsciiBytesKernel.Op.Lower
    ops(on) shouldContain AsciiBytesKernel.Op.Upper
    ops(each(Optimization.CaseMapBytes)).toSet shouldBe Set(AsciiBytesKernel.Op.ConcatSkipNulls)
  }

  test("refuse arithmetic beside || in SQL text, whose operand || would take") {
    Seq("a + b || 'x'", "'x' || a - b", "a * b || c || 'x'", "f(a) / b || 'x'").foreach { sql =>
      intercept[WvletLangException](Binder.rewriteConcat(sql)).getMessage shouldContain "concat(a"
    }
    Binder.rewriteConcat("a || 'x' -- comment") shouldBe "__wv_concat(a, 'x') -- comment"
    Binder.rewriteConcat("/* c */ a || 'x' /* c */") shouldBe "/* c */ __wv_concat(a, 'x') /* c */"
    Binder.rewriteConcat("a = '+ || -' and b || c = d") shouldBe
      "a = '+ || -' and __wv_concat(b, c) = d"
  }

end EngineStringProducersTest
