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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.pipeline.ModelBuildPlanner
import wvlet.lang.compiler.pipeline.ModelTest
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.model.expr.ShouldExpr
import wvlet.lang.model.expr.TestType
import wvlet.lang.model.expr.LongLiteral
import wvlet.lang.model.plan.*

import java.util.concurrent.ConcurrentHashMap
import scala.util.control.NonFatal

/** Runs the data tests of a build on the rows it wrote, on any engine and platform */
class ModelTestRun(plan: ModelBuildPlan, workEnv: WorkEnv):
  import ModelTestRun.*

  private val warnings = ConcurrentHashMap[String, String]()
  private val rows     = ConcurrentHashMap[String, Long]()

  /** The failures of the tests that only warn, by test name */
  def warningOf(name: String): Option[String] = Option(warnings.get(name))

  /** The rows of the last query of a test that didn't pass */
  def rowsOf(name: String): Option[Long] =
    if rows.containsKey(name) then
      Some(rows.get(name))
    else
      None

  /**
    * Run the queries of a test with `query`, and check their results. A failed check is an error,
    * or a warning of a test that only warns. A query that can't run is always an error
    */
  def run(planned: ModelTest)(query: TestQuery): Unit =
    val (typed, test)  = plan.withRemoteTypes(planned).getOrElse(plan -> planned)
    given ctx: Context = typed
      .compileResult
      .context
      .withCompilationUnit(test.unit)
      .newContext(Symbol.NoSymbol)
      .withDebugRun(true)
    test
      .unit
      .resolvedPlan
      .traverse { case v: ValDef =>
        ValEvaluator.bind(v)(q => query(q, Int.MaxValue, ctx))
      }
    val failures          = List.newBuilder[String]
    var last: QueryResult = QueryResult.empty
    var steps             = stepsOf(ExecutionPlanner.plan(test.unit, test.statement))
    while steps.nonEmpty do
      steps.head match
        case ExecuteQuery(q: Relation) =>
          val checks = steps
            .tail
            .takeWhile(!_.isInstanceOf[ExecuteQuery])
            .collect { case ExecuteTest(t) =>
              t
            }
          val limit =
            if checks.exists(TestEvaluator.readsRows) then
              Int.MaxValue
            else
              ShownRows
          last =
            try
              query(ModelBuildPlanner.readPersisted(q, typed.graph), limit, ctx)
            catch
              case NonFatal(e)
                  if checks.exists(TestEvaluator.readsError) &&
                    TestedError.Sent.values.exists(TestedError.isDataError(_, e)) =>
                ErrorResult(e)
        case ExecuteTest(t) =>
          failures ++= failureOf(t, last)
        case _ =>
      steps = steps.tail
    val failed = failures.result()
    if failed.nonEmpty then
      val message = failed.mkString("; ")
      last match
        case r: TableRows =>
          rows.put(test.name, r.totalRows.toLong)
        case _ =>
      if test.warnOnly then
        workEnv.warn(s"Test ${test.name}: ${message}")
        warnings.put(test.name, message)
      else
        throw StatusCode.TEST_FAILED.newException(message)

  end run

  private def stepsOf(p: ExecutionPlan): List[ExecutionPlan] =
    p match
      case ExecuteTasks(tasks) =>
        tasks.flatMap(stepsOf)
      case other =>
        List(other)

  private def failureOf(t: TestRelation, result: QueryResult)(using Context): Option[String] =
    try
      TestEvaluator.evaluate(t, result, workEnv, ShownRows) match
        case f: TestFailure =>
          Some(s"${f.msg}${firstRow(t, result)}")
        case _ =>
          None
    catch
      case e: WvletLangException if e.statusCode == StatusCode.TEST_FAILED =>
        Some(e.getMessage)

  /** The first row of a query that should find none, which tells what is wrong */
  private def firstRow(t: TestRelation, result: QueryResult): String =
    (t.testExpr, result) match
      case (ShouldExpr(TestType.ShouldBe, _, n: LongLiteral, _), r: TableRows)
          if n.value == 0 && r.rows.nonEmpty =>
        val values = r.rows.head.take(ShownColumns).map((k, v) => s"${k} = ${v}").mkString(", ")
        s" (first row: ${values.take(ShownChars)})"
      case _ =>
        ""

end ModelTestRun

object ModelTestRun:
  /** Runs a query, returning at most the given number of rows and the count of all */
  type TestQuery = (Relation, Int, Context) => TableRows

  private val ShownRows    = 40
  private val ShownColumns = 8
  private val ShownChars   = 200

end ModelTestRun
