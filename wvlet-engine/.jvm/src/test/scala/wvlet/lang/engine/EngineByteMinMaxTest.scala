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
import wvlet.lang.engine.exec.AggCall
import wvlet.lang.engine.exec.HashAggOp
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.exec.PartitionedAggOp
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/**
  * `byte_min_max`: MIN, MAX, and any_value over computed ASCII strings, non-ASCII strings, and
  * binary values return the same rows and plan with and without it, and with `compiled_exprs` off
  */
class EngineByteMinMaxTest extends UniTest:
  private val options = OptimizerOptions().withValidatePlans(true)
  private val on      = WvletEngine(optimizer = options)
  private val off     = on.withOptimizer(options.withDisabled(Optimization.ByteMinMax))
  private val noProg  = on.withOptimizer(options.withDisabled(Optimization.CompiledExprs))

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private val digits = "[[0], [1], [2], [3], [4], [5], [6], [7], [8], [9]]"

  private val keys =
    s"""from ${digits} as a(x)
       |cross join ${digits} as b(y)
       |cross join ${digits} as c(z)
       |add x + 10 * y + 100 * z as k""".stripMargin

  // q4h's and s2's shapes: ASCII text built from integers, and its UTF-8 bytes, with NULLs
  private val ascii =
    s"""${keys}
       |add (k % 37)::string + '-' + (k * 7 % 101)::string as s
       |add if k % 9 = 0 then null else s as sn
       |add s.to_utf8 as u
       |add k::string.to_utf8.sha256 as h
       |agg _.count as n, s.max as smx, s.min as smn, sn.max as nmx, sn.min as nmn,
       |  u.max as umx, u.min as umn, h.max as hmx, h.min as hmn""".stripMargin

  // Text with characters whose UTF-8 order differs from their UTF-16 order
  private val nonAscii =
    s"""${keys}
       |add case k % 4 when 0 then '\uffff' when 1 then '😀' when 2 then 'é' else 'z' as c
       |add c + (k % 13)::string as s
       |add s.to_utf8 as u
       |group by k % 5 as g
       |select g, s.max as smx, s.min as smn, u.max as umx, u.min as umn
       |order by g""".stripMargin

  private val grouped =
    s"""${keys}
       |add (k * 13 % 997)::string as s
       |add s.to_utf8 as u
       |group by k % 7 as g
       |select g, s.max as smx, s.min as smn, u.max as umx, u.min as umn
       |order by g""".stripMargin

  private val queries = Seq(ascii, nonAscii, grouped)

  private def runOf[A](query: String)(body: Relation => Context ?=> A): A =
    val unit           = CompilationUnit.fromWvletString(query)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    val q              = queryOf(unit.executionPlan).getOrElse(fail(s"No query in ${query}"))
    body(q)

  private def queryOf(e: ExecutionPlan): Option[Relation] =
    e match
      case ExecuteQuery(q: Relation) =>
        Some(q)
      case ExecuteTasks(ts) =>
        ts.iterator.flatMap(queryOf).nextOption()
      case _ =>
        None

  private def collect[A](op: Operator)(f: PartialFunction[Operator, Seq[A]]): Seq[A] =
    f.applyOrElse(op, _ => Nil) ++ op.children.flatMap(collect(_)(f))

  private def aggCalls(e: WvletEngine, query: String): Seq[AggCall] =
    runOf(query) { q =>
      collect(e.physicalPlan(q)) {
        case h: HashAggOp =>
          h.aggs
        case p: PartitionedAggOp =>
          p.aggs
      }
    }

  private def rows(e: WvletEngine, query: String): Seq[Seq[Any]] =
    runOf(query)(q => e.execute(q).rows.map(_.toSeq).toSeq)

  test("mark aggregate calls only with byte_min_max") {
    aggCalls(on, grouped).nonEmpty shouldBe true
    aggCalls(on, grouped).forall(_.byteMinMax) shouldBe true
    aggCalls(off, grouped).exists(_.byteMinMax) shouldBe false
  }

  test("print the same plan with and without byte_min_max") {
    for q <- queries do
      runOf(q)(r => on.explain(r)) shouldBe runOf(q)(r => off.explain(r))
  }

  test("return the same rows with and without byte_min_max and compiled_exprs") {
    for q <- queries do
      val r = rows(on, q)
      r.nonEmpty shouldBe true
      r shouldBe rows(off, q)
      r shouldBe rows(noProg, q)
  }

  test("order non-ASCII strings by their UTF-16 code units") {
    val r = rows(on, nonAscii)
    r.map(_(1).toString.head).distinct shouldBe Seq('\uffff')
  }

end EngineByteMinMaxTest
