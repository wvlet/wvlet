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
  * The names of fields (`p.a`) and of string interpolators (`s"..."`). They aren't references, even
  * when a val or a parameter has the name: the field would be looked up by what replaced it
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

  /** The reference with a name that is a node of its own, as names may be shared */
  private def withOwnName(d: DotRef): DotRef =
    val renamed = d.copy(name = ownName(d.name))
    renamed.copyMetadataFrom(d)
    renamed

  def ownName(name: NameExpr): NameExpr =
    name match
      case u: UnquotedIdentifier =>
        u.copy()
      case b: BackQuotedIdentifier =>
        b.copy()
      case other =>
        other

  /** The names in an expression that aren't references: fields, methods, and interpolators */
  def nonReferences(e: Expression): java.util.IdentityHashMap[Expression, Expression] =
    val names = java.util.IdentityHashMap[Expression, Expression]()
    e.traverseExpressions {
      case d: DotRef =>
        names.put(d.name, d.name)
      case s: InterpolatedString =>
        names.put(s.prefix, s.prefix)
    }
    names

  /** Give each name of a field a node of its own, as names may be shared, and remember it */
  class Names(bound: Identifier => Option[Expression]):
    private val nodes = java.util.IdentityHashMap[Expression, Expression]()

    def contains(e: Expression): Boolean = nodes.containsKey(e)

    val rename: PartialFunction[Expression, Expression] =
      case d: DotRef if valueOf(d.qualifier, bound).flatMap(fieldOf(_, d.name)).isDefined =>
        val renamed = withOwnName(d)
        nodes.put(renamed.name, renamed.name)
        renamed
      // A name bound to another name renames the column
      case d: DotRef if isBoundToValue(d.name) =>
        val renamed = withOwnName(d)
        nodes.put(renamed.name, renamed.name)
        renamed
      case s: InterpolatedString if isBoundToValue(s.prefix) =>
        val renamed = s.copy(prefix = ownName(s.prefix))
        renamed.copyMetadataFrom(s)
        nodes.put(renamed.prefix, renamed.prefix)
        renamed
      // A value isn't a function: year(ts) calls the function also where a val year is
      case f: FunctionApply if isBoundToValue(f.base) =>
        val renamed = f.copy(base = ownName(f.base.asInstanceOf[NameExpr]))
        renamed.copyMetadataFrom(f)
        nodes.put(renamed.base, renamed.base)
        renamed
      // The parameter of a lambda hides what its name is bound to outside
      case l: LambdaExpr if l.args.exists(bound(_).isDefined) =>
        val params = l.args.map(_.leafName).toSet
        l.transformUpExpression {
          case i: Identifier if params.contains(i.leafName) =>
            val renamed = ownName(i)
            renamed.copyMetadataFrom(i)
            nodes.put(renamed, renamed)
            renamed
        }

    end rename

    private def isBoundToValue(name: Expression): Boolean =
      name match
        case i: Identifier =>
          bound(i).exists {
            case _: NameExpr | _: LambdaExpr =>
              false
            case _ =>
              true
          }
        case _ =>
          false

  end Names

end StructFields
