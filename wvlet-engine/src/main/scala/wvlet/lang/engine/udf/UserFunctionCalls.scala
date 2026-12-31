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
package wvlet.lang.engine.udf

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.exec.Operator

import wvlet.lang.engine.expr.ExprId
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.vector.*

import scala.util.control.NonFatal

/** Calling user-defined functions and checking what they return */
private[engine] object UserFunctionCalls:

  /** Run `body`, a call of the function `name`, failing with UDF_ERROR when it throws */
  def guarded[A](name: String)(body: => A): A =
    try
      body
    catch
      case e: WvletLangException =>
        throw e
      case e: InterruptedException =>
        throw e
      case NonFatal(e) =>
        throw StatusCode
          .UDF_ERROR
          .newException(s"User-defined function ${name} failed: ${messageOf(e)}", e)

  private def messageOf(e: Throwable): String = Option(e.getMessage)
    .filter(_.nonEmpty)
    .getOrElse(e.getClass.getSimpleName)

  def fail(name: String, msg: String): Nothing =
    throw StatusCode.UDF_ERROR.newException(s"User-defined function ${name} ${msg}")

  /** Check a vector that a function returned for `rows` rows of type `t` */
  def checkVec(name: String, what: String, v: Vec, rows: Int, t: PType): Vec =
    if v == null then
      fail(name, s"returned no ${what}")
    if v.size != rows then
      fail(name, s"returned ${v.size} ${what} values for ${rows} rows")
    if v.ptype != t then
      fail(name, s"returned ${what} values of type ${v.ptype} for ${t}")
    v

  /** The argument vectors of a batch */
  def argsOf(args: Seq[VExpr], b: Batch): IndexedSeq[Vec] = args.map(_.eval(b)).toIndexedSeq

end UserFunctionCalls

/**
  * A call of a user-defined scalar function, once per batch. It is never constant, so it is never
  * evaluated at plan time, and `PushDownFilters.isDeterministic` is false for it, so optimizers
  * neither move nor share it. Two calls have one value only when the function is declared
  * deterministic
  */
case class UserFunctionExpr(fn: UserScalarFunction, args: Seq[VExpr], ptype: PType) extends VExpr:
  override def children: Seq[VExpr] = args
  override def isConstant: Boolean  = false

  def id: ExprId = ExprId.of("udf", ptype, fn.name, args, hasValue = fn.deterministic)

  def display: String = s"${fn.name}(${args.map(_.display).mkString(",")})"

  def eval(b: Batch): Vec =
    val vs  = UserFunctionCalls.argsOf(args, b)
    val out = UserFunctionCalls.guarded(fn.name)(fn.eval(vs, b.size))
    UserFunctionCalls.checkVec(fn.name, "result", out, b.size, ptype)

/**
  * A user-defined table function over the rows of `child`: for each batch, the input columns of
  * each row the function returns, then its columns
  */
class UserTableFunctionOp(
    val child: Operator,
    fn: UserTableFunction,
    args: IndexedSeq[VExpr],
    val schema: Schema
) extends Operator:
  override def children: Seq[Operator] = Seq(child)

  /** The same call over another input with the columns of `child` */
  def withChild(c: Operator): UserTableFunctionOp = UserTableFunctionOp(c, fn, args, schema)

  override protected def details = s"${fn.name}(${args.map(_.display).mkString(", ")})"

  private val types = schema.types.takeRight(fn.columns.size)

  protected def nextBatch(): Batch =
    var out: Batch = null
    while out == null do
      val in = child.next()
      if in == null then
        return null
      out = expand(in)
    out

  private def expand(in: Batch): Batch =
    val vs   = UserFunctionCalls.argsOf(args, in)
    val rows = UserFunctionCalls.guarded(fn.name)(fn.eval(vs, in.size))
    if rows == null || rows.inputRows == null || rows.columns == null then
      UserFunctionCalls.fail(fn.name, "returned no rows")
    if rows.columns.size != types.size then
      UserFunctionCalls.fail(
        fn.name,
        s"returned ${rows.columns.size} columns for ${types.size} columns"
      )
    val idx  = rows.inputRows
    var prev = -1
    idx.foreach { i =>
      if i < prev || i < 0 || i >= in.size then
        UserFunctionCalls.fail(
          fn.name,
          s"returned input row ${i}, out of order or outside the ${in.size} rows of the batch"
        )
      prev = i
    }
    if idx.isEmpty then
      null
    else
      val cols = rows
        .columns
        .indices
        .map { j =>
          UserFunctionCalls.checkVec(
            fn.name,
            s"column ${fn.columns(j).name}",
            rows.columns(j),
            idx.length,
            types(j)
          )
        }
      Batch(in.gather(idx, idx.length).columns ++ cols, idx.length)

  end expand

end UserTableFunctionOp
