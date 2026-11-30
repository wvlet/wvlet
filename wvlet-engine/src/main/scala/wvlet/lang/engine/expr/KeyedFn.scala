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
package wvlet.lang.engine.expr

import wvlet.lang.api.Span
import wvlet.lang.engine.vector.PType

/**
  * The function of a [[RowFn]] that reads values besides the row (a unit, an interval, a lambda),
  * as a key of those values. The binder matches expressions by [[VExpr.sig]], which holds the key,
  * and binds an expression more than once, so the key must be equal for equal values and different
  * for others. `==` still compares functions by reference, unless a function defines it
  * ([[DateBucket]])
  */
trait KeyedFn extends (Array[Any] => Any):
  def key: String

  /**
    * Whether a call may return another value for the same arguments (a lambda that calls
    * `random()`), so that it must not be folded, shared, or moved
    */
  def isVolatile: Boolean = false

  /**
    * Whether the function reads what the key doesn't identify: the rows of a subquery, whose text
    * reads others under another WITH, or each time it runs (a limit), or the query's clock. Such a
    * call has an [[ExprId]] but no [[ValueId]]. Read only when the id is
    */
  def readsContext: Boolean = false

  /** The type of the elements of the list a call returns, or Any when it isn't known */
  def elementType: PType = PType.AnyT

object KeyedFn:
  /** The function `f` of the row and of the values `values`, which `f` holds */
  def apply(values: Any*)(f: Array[Any] => Any): KeyedFn = Fn(
    values.map(ValueText.typed).mkString(","),
    f
  )

  /**
    * The function `f` that evaluates a lambda, keyed by the lambda's text. `isVolatile` tells
    * whether its body calls a volatile function, which `f` may bind only when it runs, and
    * `elementType` is the type of the elements of the list it returns
    */
  def ofLambda(
      text: String,
      isVolatile: Boolean,
      elementType: PType = PType.AnyT,
      readsContext: => Boolean = false
  )(f: Array[Any] => Any): KeyedFn = Fn(
    ValueText.typed(text),
    f,
    isVolatile,
    elementType,
    readsContext
  )

  /** The function `f` over the rows of the subquery of text `text` */
  def ofSubquery(text: String)(f: Array[Any] => Any): KeyedFn = Fn(
    ValueText.typed(text),
    f,
    context = true
  )

  private final class Fn(
      val key: String,
      f: Array[Any] => Any,
      override val isVolatile: Boolean = false,
      override val elementType: PType = PType.AnyT,
      context: => Boolean = false
  ) extends KeyedFn:
    override lazy val readsContext: Boolean   = context
    override def apply(args: Array[Any]): Any = f(args)

  /**
    * A compiler expression as key text, without source positions: bindings of one expression give
    * the same text. Strings are written with their lengths, so no two expressions share a text
    */
  def textOf(e: Any): String =
    val b                  = StringBuilder()
    def loop(x: Any): Unit =
      x match
        case null =>
          b.append("null")
        case _: Span   =>
        case s: String =>
          b.append(s.length).append(':').append(s)
        case xs: Iterable[?] =>
          b.append('[')
          xs.foreach { x =>
            loop(x)
            b.append(',')
          }
          b.append(']')
        case p: Product =>
          b.append(p.productPrefix).append('(')
          p.productIterator
            .foreach { x =>
              loop(x)
              b.append(',')
            }
          b.append(')')
        case other =>
          loop(String.valueOf(other))
    loop(e)
    b.toString

  /**
    * `e`, the expression a function of the arguments `args` is bound to, whose new row functions
    * carry the constant arguments they no longer have as arguments: the builders read constants
    * (units, digits, options) into closures
    */
  def withConstants(e: VExpr, args: Seq[VExpr]): VExpr =
    val constants = args
      .zipWithIndex
      .collect { case (c: Const, i) =>
        (c, i)
      }
    if constants.isEmpty then
      e
    else
      def holds(x: VExpr, c: Const): Boolean = (x eq c) || x.children.exists(holds(_, c))
      e match
        case f: RowFn if !args.exists(_ eq f) && !f.f.isInstanceOf[KeyedFn] =>
          val read = constants.filterNot((c, _) => f.args.exists(holds(_, c)))
          if read.isEmpty then
            f
          else
            f.copy(f = Fn(read.map((c, i) => s"${i}=${c.sig}").mkString(","), f.f))
        case c: CastExpr if !args.exists(_ eq c) =>
          c.copy(child = withConstants(c.child, args))
        case other =>
          other

end KeyedFn
