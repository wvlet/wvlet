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

  /** The value that an expression is bound to, if it is known */
  private def valueOf(e: Expression, bound: Identifier => Option[Expression]): Option[Expression] =
    e match
      case p: ParenthesizedExpression =>
        valueOf(p.child, bound)
      case s: StructValue =>
        Some(s)
      case a: ArrayConstructor =>
        Some(a)
      case i: Identifier =>
        bound(i).flatMap {
          // A val isn't defined by itself
          case j: Identifier if j.leafName == i.leafName =>
            None
          case value: (StructValue | ArrayConstructor | ParenthesizedExpression) =>
            valueOf(value, bound)
          case _ =>
            None
        }
      case DotRef(q, name, _, _) =>
        valueOf(q, bound)
          .collect { case s: StructValue =>
            s
          }
          .flatMap(_.fields.find(_.name == name.leafName))
          .flatMap(f => valueOf(f.value, bound))
      case a: ArrayAccess =>
        // Every element has the fields of the first
        valueOf(a.arrayExpr, bound)
          .collect { case c: ArrayConstructor =>
            c
          }
          .flatMap(_.values.headOption)
          .flatMap(valueOf(_, bound))
      case _ =>
        None

  /**
    * Give each name of a field a node of its own, as inlining shares the nodes of arguments, and
    * remember it
    */
  class Names(bound: Identifier => Option[Expression]):
    private val nodes = java.util.IdentityHashMap[Expression, Expression]()

    def contains(e: Expression): Boolean = nodes.containsKey(e)

    val rename: PartialFunction[Expression, Expression] =
      case d: DotRef if valueOf(d.qualifier, bound).exists(_.isInstanceOf[StructValue]) =>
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
