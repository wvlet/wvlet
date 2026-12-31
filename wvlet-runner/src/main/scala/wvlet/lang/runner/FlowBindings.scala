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

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.Query
import wvlet.lang.model.plan.RunFlow

import scala.util.control.NonFatal

/** The values that the parameters of a flow have in a run */
private[runner] object FlowBindings:

  /**
    * The implicit parameter bindings derived from the logical run time: `run_time` as a timestamp
    * literal and `run_date` as a `'yyyy-MM-dd'` string. `runTime` is `yyyy-MM-dd HH:mm:ss` in the
    * time zone of the flow
    */
  def runTimeBindings(runTime: String): Map[String, Expression] = Map(
    "run_time" ->
      GenericLiteral(
        DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = false),
        SingleQuoteString(runTime, Span.NoSpan),
        Span.NoSpan
      ),
    "run_date" -> SingleQuoteString(runTime.takeWhile(_ != ' '), Span.NoSpan)
  )

  /** The run time in `bindings`, as [[runTimeBindings]] takes it */
  def runTimeOf(bindings: Map[String, Expression]): String =
    bindings.get("run_time") match
      case Some(GenericLiteral(_, text, _)) =>
        text.unquotedValue
      case other =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"No run time is bound: ${other}")

  /**
    * Render resolved parameter bindings as wvlet expressions for persistence on the run record
    * (e.g. `segment -> 'a'`), so that `session show` can display the flow call form and resume can
    * re-bind the original values
    */
  def renderBindings(bindings: Map[String, Expression]): Map[String, String] = bindings.map(
    (name, value) => name -> textOf(value)
  )

  private def textOf(value: Expression): String =
    try
      WvletGenerator(withComments = false).printExpression(value)
    catch
      // Without a Wvlet form, such as a window with a range. It only runs in this process
      case e: WvletLangException if e.statusCode == StatusCode.NOT_IMPLEMENTED =>
        value.pp

  /**
    * Reconstruct the flow arguments persisted on a run record as named arguments, parsed with the
    * regular flow-call grammar, so that resuming a parameterized run re-binds exactly the values
    * its original invocation resolved. Recorded parameters that the flow no longer declares are
    * dropped; parameters added since the run follow the regular default/missing-argument rules
    */
  def recordedArgsOf(flow: FlowDef, record: FlowRunRecord): List[FunctionArg] = argsOf(
    flow,
    record.args,
    record.runId
  )

  /** The flow arguments that [[renderBindings]] rendered for run `runId` */
  def argsOf(flow: FlowDef, rendered: Map[String, String], runId: String): List[FunctionArg] =
    val recorded = flow
      .params
      .flatMap { p =>
        // After a colon, since `x = a > b` would compare `x = a` with b
        rendered.get(p.name.name).map(v => s"${NameExpr.quotedInWvlet(p.name.name)}: ${v}")
      }
    if recorded.isEmpty then
      Nil
    else
      val call = s"${NameExpr.quotedInWvlet(flow.name.name)}(${recorded.mkString(", ")})"
      try
        val unit                    = CompilationUnit.fromWvletString(s"run flow ${call}")
        val plan                    = ParserPhase.parseOnly(unit, isContextUnit = false)
        var args: List[FunctionArg] = Nil
        plan.traverse { case q: Query =>
          q.child match
            case r: RunFlow =>
              args = r.args
            case _ =>
        }
        args
      catch
        case NonFatal(e) =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Cannot re-bind the recorded arguments of run ${runId}: ${e.getMessage}",
              e
            )

  end argsOf

end FlowBindings
