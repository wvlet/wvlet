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
package wvlet.lang.compiler.analyzer

import wvlet.lang.model.expr.*

/**
  * The names of the fields of structs (`p.a`). They aren't references, even when a val or a
  * parameter has the name: the field would be looked up by what replaced it
  */
private[compiler] object StructFields:

  // Vals and parameters may name each other
  private val MaxDepth = 16

  /** The value that an expression is bound to, if it is known */
  private def valueOf(
      e: Expression,
      bound: Identifier => Option[Expression],
      depth: Int = 0
  ): Option[Expression] =
    def next(x: Expression): Option[Expression] =
      if depth >= MaxDepth then
        None
      else
        valueOf(x, bound, depth + 1)
    e match
      case p: ParenthesizedExpression =>
        next(p.child)
      case s: StructValue =>
        Some(s)
      case a: ArrayConstructor =>
        Some(a)
      case i: Identifier =>
        bound(i).flatMap {
          case value: (StructValue | ArrayConstructor | ParenthesizedExpression) =>
            next(value)
          case _ =>
            None
        }
      case DotRef(q, name, _, _) =>
        next(q).flatMap(fieldOf(_, name)).flatMap(next)
      case a: ArrayAccess =>
        // Every element has the fields of the first
        next(a.arrayExpr).flatMap {
          case c: ArrayConstructor =>
            c.values.headOption.flatMap(next)
          case _ =>
            None
        }
      case _ =>
        None

  end valueOf

  private def fieldOf(value: Expression, name: NameExpr): Option[Expression] =
    value match
      case s: StructValue =>
        s.fields.find(_.name == name.leafName).map(_.value)
      case _ =>
        None

  /**
    * The name of a field that is written after its struct. One that inlining a def put there isn't:
    * it took the place of the name, so which field was meant isn't known any more
    */
  private def isWritten(d: DotRef): Boolean =
    d.span.exists && d.name.span.exists && d.span.start <= d.name.span.start &&
      d.name.span.end <= d.span.end

  /** Give each name of a field a node of its own, as names may be shared, and remember it */
  class Names(bound: Identifier => Option[Expression]):
    private val nodes = java.util.IdentityHashMap[Expression, Expression]()

    def contains(e: Expression): Boolean = nodes.containsKey(e)

    val rename: PartialFunction[Expression, Expression] =
      case d: DotRef
          if isWritten(d) && valueOf(d.qualifier, bound).flatMap(fieldOf(_, d.name)).isDefined =>
        val name =
          d.name match
            case u: UnquotedIdentifier =>
              u.copy()
            case b: BackQuotedIdentifier =>
              b.copy()
            case other =>
              other
        nodes.put(name, name)
        val renamed = d.copy(name = name)
        renamed.copyMetadataFrom(d)
        renamed

  end Names

end StructFields
