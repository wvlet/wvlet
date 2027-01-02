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
package wvlet.lang.compiler.fusion

import wvlet.lang.api.Span
import wvlet.lang.compiler.pipeline.IncrementalSources
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.LogicalPlan

/**
  * Structural keys of parsed expressions, equal for expressions that differ only in source spans,
  * types, and the letter case of unquoted names. Query fusion compares filters, group keys, and
  * select items of different queries by these keys.
  */
object ExprKey:
  /** Thrown inside [[of]] for an expression that has no key */
  private class NoKey extends Exception(null, null, false, false)

  // Not the stdlib's SQL text of them: the time is fixed within a statement, and a filter on it has
  // to move out of a join's way
  private val timeFunctions =
    IncrementalSources.volatileFunctions -- IncrementalSources.perCallFunctions

  /**
    * The key of `e`, or None when e holds a subquery, a call of a user-defined function or of one
    * whose value changes per call, or a reference to the current time
    */
  def of(e: Expression): Option[String] =
    try
      val sb = StringBuilder()
      write(e, sb)
      Some(sb.result())
    catch
      case _: NoKey =>
        None

  private def write(v: Any, sb: StringBuilder): Unit =
    v match
      case _: Span | _: DataType =>
      case _: LogicalPlan        =>
        throw NoKey()
      case _: CurrentTimeBase | _: UserFunctionCall =>
        throw NoKey()
      case f: FunctionApply if functionName(f).exists(timeFunctions.contains) =>
        throw NoKey()
      case e: Expression if IncrementalSources.callsPerCall(e) =>
        throw NoKey()
      case i: UnquotedIdentifier =>
        sb.append("id(").append(i.unquotedValue.toLowerCase).append(')')
      case i: Identifier =>
        sb.append("id(").append(i.unquotedValue).append(')')
      case p: ParenthesizedExpression =>
        write(p.child, sb)
      case c: Cast =>
        sb.append(s"Cast(${c.castType},${c.tryCast},")
        write(c.expr, sb)
        sb.append(')')
      // The type that the query names is a part of the value. Other types may be inferred ones
      case g: GenericLiteral =>
        sb.append(s"GenericLiteral(${g.literalType},")
        write(g.value, sb)
        sb.append(')')
      case j: JsonPathFunction =>
        sb.append(s"returning(${j.returning},")
        j.productIterator
          .foreach { x =>
            write(x, sb)
            sb.append(',')
          }
        sb.append(')')
      case p: Product =>
        sb.append(p.productPrefix).append('(')
        p.productIterator
          .foreach { x =>
            write(x, sb)
            sb.append(',')
          }
        sb.append(')')
      case it: Iterable[?] =>
        sb.append('[')
        it.foreach { x =>
          write(x, sb)
          sb.append(',')
        }
        sb.append(']')
      case other =>
        sb.append(String.valueOf(other))

  /** The lowercase name of a function called by its name, as in `sum(x)` */
  def functionName(f: FunctionApply): Option[String] =
    f.base match
      case i: Identifier =>
        Some(i.unquotedValue.toLowerCase)
      case _ =>
        None

  /** The conjuncts of `e`, split at top-level `and` */
  def conjuncts(e: Expression): List[Expression] =
    e match
      case And(l, r, _) =>
        conjuncts(l) ++ conjuncts(r)
      case p: ParenthesizedExpression =>
        p.child match
          case a: And =>
            conjuncts(a)
          case _ =>
            List(e)
      case _ =>
        List(e)

  /** `es` joined with `and`, or None when es is empty */
  def andAll(es: Seq[Expression]): Option[Expression] = es.reduceOption((a, b) => And(a, b, a.span))

end ExprKey
