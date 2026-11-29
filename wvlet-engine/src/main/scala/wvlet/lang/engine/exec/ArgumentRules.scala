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
package wvlet.lang.engine.exec

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*

/**
  * The values and types that arguments of aggregate and window functions must have, checked when a
  * call is bound. They are DuckDB's
  */
object ArgumentRules:

  /** The arguments of a call, checked and cast as the function reads them */
  def check(name: String, args: Seq[VExpr]): Seq[VExpr] =
    name.toLowerCase match
      case "quantile_cont" | "quantile_disc" | "quantile" =>
        checkFraction(name, args(1), -1)
        args
      case "approx_quantile" =>
        checkFraction(name, args(1), 0)
        args
      case "string_agg" | "listagg" | "group_concat" =>
        args.drop(1).foreach(checkSeparator(name, _))
        args
      case "ntile" =>
        Seq(integer(name, "argument", args.head))
      case "nth_value" =>
        Seq(args.head, integer(name, "position", args(1)))
      case "lag" | "lead" =>
        args.take(1) ++ args.slice(1, 2).map(integer(name, "offset", _)) ++
          args.drop(2).map(default(name, _, args.head.ptype))
      case _ =>
        args

  private def invalid(message: String) = throw StatusCode.INVALID_ARGUMENT.newException(message)

  /** The value of an argument that must not depend on the rows */
  private[engine] def constant(name: String, what: String, e: VExpr): Any = Kernels
    .scalarOf(e)
    .getOrElse(invalid(s"The ${what} of ${name} must be a constant expression"))

  private def checkFraction(name: String, e: VExpr, min: Double): Unit =
    val v = constant(name, "fraction", e)
    if v == null then
      invalid(s"The fraction of ${name} must not be NULL")
    e.ptype match
      case PType.Int32 | PType.Int64 | PType.Float64 | _: PType.Decimal =>
        val d = ValueOps.toDouble(v)
        if !(d >= min && d <= 1) then
          invalid(s"The fraction of ${name} must be between ${min.toInt} and 1, but got ${v}")
      case other =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"${name} with a ${other
                .name} as its fraction is not supported in the engine; pass a number"
          )

  private def checkSeparator(name: String, e: VExpr): Unit =
    if constant(name, "separator", e) != null && e.ptype != PType.Str then
      invalid(s"The separator of ${name} must be a string")

  /** An integer argument, with a string literal cast */
  private[engine] def integer(name: String, what: String, e: VExpr): VExpr =
    e match
      case Const(_, PType.Str) =>
        // A string literal is cast, unlike other strings
        CastExpr(e, PType.Int64)
      case _ =>
        checkInteger(name, what, e)
        e

  private def checkInteger(name: String, what: String, e: VExpr): Unit =
    e.ptype match
      case PType.Int32 | PType.Int64 | PType.Null =>
      case other                                  =>
        invalid(s"The ${what} of ${name} must be an integer, but got ${other.name}")

  private def default(name: String, e: VExpr, t: PType): VExpr =
    if e.ptype == t then
      e
    else if t == PType.Null then
      invalid(s"The default of ${name} must have the type of its value, which is NULL")
    else
      // Not folded here: a cast that fails must fail only when rows exist
      CastExpr(e, t)

end ArgumentRules
