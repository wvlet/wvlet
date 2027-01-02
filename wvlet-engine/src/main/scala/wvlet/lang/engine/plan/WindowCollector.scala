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
package wvlet.lang.engine.plan

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.exec.*
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*
import wvlet.lang.model.expr.*

import scala.collection.mutable

/**
  * Collects the window function calls of a projection over an input of schema `input`. The first
  * binding pass registers calls; a [[frozen]] collector maps each call to its column of the window
  * output (the input columns, then one column per call, [[schema]])
  */
class WindowCollector(
    input: Schema,
    isFrozen: Boolean = false,
    known: IndexedSeq[WindowCall] = IndexedSeq.empty
):
  private val calls = mutable.ArrayBuffer.from(known)
  // How many times a call of each signature over a volatile function was bound in this pass:
  // each such call has its own draws, so the n-th binding maps to the n-th registered call
  private val volatileSeen = mutable.Map.empty[ExprId, Int]

  /** The collector after the first pass: binding an unknown call fails */
  def frozen: WindowCollector = WindowCollector(input, true, calls.toIndexedSeq)

  /** The collected calls over another input (e.g., the aggregation built after the first pass) */
  def rebase(schema: Schema): WindowCollector = WindowCollector(schema, false, calls.toIndexedSeq)

  /** The registered calls, in the order of their output columns */
  def windowCalls: IndexedSeq[WindowCall] = calls.toIndexedSeq

  /** The output of the windows: the input columns, then one column per call */
  def schema: Schema = Schema(
    input.fields ++ calls.zipWithIndex.map((c, i) => Field(s"__wv_win${i}", c.ptype))
  )

  def ref(binder: Binder, e: Expression): VExpr =
    val call = toCall(binder, e)
    Binder
      .temporalAggregate(call.name, call.args)((name, args, ptype) =>
        columnOf(call.copy(name = name, args = args, ptype = ptype))
      )
      .getOrElse(columnOf(call))

  /** The column of a call, which the first pass registers */
  private def columnOf(call: WindowCall): VExpr =
    val id = call.id
    val i  =
      if (call.args ++ call.partitionBy ++ call.orderBy.map(_.expr)).exists(RowFn.callsVolatile)
      then
        val n = volatileSeen.getOrElse(id, 0)
        volatileSeen(id) = n + 1
        calls.indices.filter(calls(_).id == id).lift(n).getOrElse(-1)
      else
        calls.indexWhere(_.id == id)
    val idx =
      if i >= 0 then
        i
      else if isFrozen then
        throw StatusCode.INVALID_ARGUMENT.newException(s"Unknown window call: ${call.display}")
      else
        calls += call
        calls.size - 1
    ColRef(input.size + idx, call.ptype, s"__wv_win${idx}")

  /** The function call of a window base, expanding `sql"..."` templates (e.g., stdlib rank()) */
  private def baseFunction(e: Expression): Option[FunctionApply] =
    e match
      case f: FunctionApply =>
        Some(f)
      case t: TypedExpression =>
        baseFunction(t.child)
      case p: ParenthesizedExpression =>
        baseFunction(p.child)
      case s: InterpolatedString if Binder.isSqlTemplate(s) =>
        baseFunction(Binder.expandTemplates(s))
      case _ =>
        None

  private def toCall(binder: Binder, e: Expression): WindowCall =
    val (f, window, nullTreatment) =
      e match
        case w: WindowApply =>
          baseFunction(w.base) match
            case Some(f) =>
              (f, w.window, w.nullTreatment)
            case None =>
              val other = w.base
              throw StatusCode
                .NOT_IMPLEMENTED
                .newException(s"Unsupported window expression: ${other}")
        case f: FunctionApply =>
          (f, f.window.get, None)
        case other =>
          throw StatusCode.NOT_IMPLEMENTED.newException(s"Unsupported window expression: ${other}")
    // Bind against the window input (the first pass scope is the input schema). Over aggregated
    // rows, the aggregation binder maps keys and aggregate calls to the aggregation output
    val b =
      if binder.aggContext.isDefined then
        binder
      else
        Binder(binder.plannerRef, BindScope(input))
    val name                      = Binder.functionName(f)
    def unsupported(what: String) =
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"${what} is not supported in the window function ${name}")
    Binder.modifierOf(f).foreach(unsupported)
    val ignoreNulls = nullTreatment.contains(NullTreatment.IgnoreNulls)
    if ignoreNulls && !WindowCall.ignoreNullsFunctions.contains(name) then
      unsupported("IGNORE NULLS")
    if nullTreatment.contains(NullTreatment.RespectNulls) && Aggregates.isAggregate(name) &&
      !Set("first", "last").contains(name)
    then
      unsupported("RESPECT NULLS")
    if (b.receiver(f) ++ f.args ++ window.partitionBy ++ window.orderBy).exists(
        Binder.containsWindow
      )
    then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"The window function ${name} can't take the result of another window function: compute " +
            "the inner one in a query below"
        )
    val bound = (b.receiver(f) ++ Binder.callArgs(f)).map(b.bind)
    WindowCall.checkArgCount(name, bound.size)
    val args  = ArgumentRules.check(name, bound)
    val fname =
      if name == "count" && args.isEmpty then
        "count_star"
      else
        name
    val partitionBy = window.partitionBy.map(b.bind)
    val orderBy     = window
      .orderBy
      .map { s =>
        SortKey(
          b.bind(s.sortKey),
          !s.ordering.contains(SortOrdering.Descending),
          s.nullOrdering.contains(NullOrdering.NullIsFirst)
        )
      }
    val frame = window
      .frame
      .map { fr =>
        def bound(x: FrameBound): Option[Long] =
          x match
            case FrameBound.UnboundedPreceding | FrameBound.UnboundedFollowing =>
              None
            case FrameBound.CurrentRow =>
              Some(0L)
            case FrameBound.Preceding(n) =>
              Some(-n)
            case FrameBound.Following(n) =>
              Some(n)
        FrameSpec(fr.frameType == FrameType.RowsFrame, bound(fr.start), bound(fr.end))
      }
    frame
      .filter(_.valueOffsets)
      .foreach { _ =>
        if orderBy.size != 1 then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException("A RANGE frame with an offset must have exactly one ORDER BY expression")
        val t = orderBy.head.expr.ptype
        if !(t.isNumeric || t == PType.Date) then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"A RANGE frame with an offset can't order by ${t}")
      }
    WindowCall(
      fname,
      args,
      partitionBy,
      orderBy,
      frame,
      ignoreNulls,
      WindowCall.resultType(fname, args.map(_.ptype))
    )

  end toCall

end WindowCollector
