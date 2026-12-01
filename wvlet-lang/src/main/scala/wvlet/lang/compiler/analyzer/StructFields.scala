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

import wvlet.lang.api.Span
import wvlet.lang.model.expr.*

/**
  * The names of the fields of structs (`p.a`). They aren't references, even when a val or a
  * parameter has the name: the field would be looked up by what replaced it
  */
private[compiler] object StructFields:

  // What a name is bound to was written where the val or the argument was, so that names in it
  // aren't those of the query
  private val nothing: Identifier => Option[Expression] = _ => None

  /** The struct or array that an expression is bound to, if it is known */
  private def valueOf(e: Expression, bound: Identifier => Option[Expression]): Option[Expression] =
    e match
      case p: ParenthesizedExpression =>
        valueOf(p.child, bound)
      case _: (StructValue | ArrayConstructor) =>
        Some(e)
      case i: Identifier =>
        bound(i).flatMap(valueOf(_, nothing))
      case DotRef(q, name, _, _) =>
        valueOf(q, bound).flatMap(fieldOf(_, name)).flatMap(valueOf(_, nothing))
      case a: ArrayAccess =>
        // Every element has the fields of the first
        valueOf(a.arrayExpr, bound).flatMap {
          case c: ArrayConstructor =>
            c.values.headOption.flatMap(valueOf(_, nothing))
          case _ =>
            None
        }
      case _ =>
        None

  private def fieldOf(value: Expression, name: NameExpr): Option[Expression] =
    value match
      case s: StructValue =>
        s.fields.find(_.name == name.leafName).map(_.value)
      case _ =>
        None

  /**
    * Whether the name of a field is written right after its dot, where the span of the reference
    * starts. One that inlining a def put there isn't: it took the place of the name, so which field
    * was meant isn't known any more
    */
  private def isWritten(d: DotRef): Boolean =
    d.span.exists && d.name.span.exists && d.name.span.start == d.span.start + 1 &&
      d.name.span.end == d.span.end

  /** The reference with a name that is a node of its own, as names may be shared */
  private def withOwnName(d: DotRef, span: Span): DotRef =
    val name =
      d.name match
        case u: UnquotedIdentifier =>
          u.copy(span = span)
        case b: BackQuotedIdentifier =>
          b.copy(span = span)
        case other =>
          other
    val renamed = d.copy(name = name)
    renamed.copyMetadataFrom(d)
    renamed

  /** Mark a name that inlining put after the dot, so that it isn't taken for a written one */
  def markReplaced(d: DotRef): DotRef = withOwnName(d, Span.NoSpan)

  /** Give each name of a field a node of its own, as names may be shared, and remember it */
  class Names(bound: Identifier => Option[Expression]):
    private val nodes = java.util.IdentityHashMap[Expression, Expression]()

    def contains(e: Expression): Boolean = nodes.containsKey(e)

    val rename: PartialFunction[Expression, Expression] =
      case d: DotRef
          if isWritten(d) && valueOf(d.qualifier, bound).flatMap(fieldOf(_, d.name)).isDefined =>
        val renamed = withOwnName(d, d.name.span)
        nodes.put(renamed.name, renamed.name)
        renamed

  end Names

end StructFields
