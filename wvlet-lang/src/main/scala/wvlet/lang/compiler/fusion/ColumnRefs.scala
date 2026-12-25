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

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*

/**
  * A column that a parsed expression reads: `alias.name` or a bare `name`, lowercase
  */
case class ColumnRef(qualifier: Option[String], name: String):
  override def toString: String = qualifier.map(q => s"${q}.${name}").getOrElse(name)

/**
  * Finding and replacing the column references of parsed expressions. A name qualified by one of
  * the block's table aliases (`x.a`) is a column; a dotted name with another qualifier is a method
  * call or a field (`b.sum`), whose qualifier is searched instead. A function's own name is never a
  * column.
  */
object ColumnRefs:
  /** Raised for an expression whose names can't be told apart from columns, such as a lambda */
  class Opaque(msg: String) extends Exception(msg, null, false, false)

  /** The column that `e` itself is, if any */
  def refOf(e: Expression, aliases: Set[String]): Option[ColumnRef] =
    e match
      case d @ DotRef(q: Identifier, n: Identifier, _, _)
          if aliases.contains(q.unquotedValue.toLowerCase) =>
        Some(ColumnRef(Some(q.unquotedValue.toLowerCase), nameOf(n)))
      case _: Wildcard | _: DigitIdentifier | _: ContextInputRef =>
        None
      case i: Identifier =>
        Some(ColumnRef(None, nameOf(i)))
      case _ =>
        None

  /** The columns `e` reads; throws [[Opaque]] for a lambda */
  def collect(e: Expression, aliases: Set[String]): List[ColumnRef] =
    val b                       = List.newBuilder[ColumnRef]
    def go(x: Expression): Unit =
      refOf(x, aliases) match
        case Some(r) =>
          b += r
        case None =>
          x match
            case _: LambdaExpr =>
              throw Opaque("a lambda")
            case f: FunctionApply =>
              f.base match
                case _: Identifier      =>
                case DotRef(q, _, _, _) =>
                  go(q)
                case other =>
                  go(other)
              f.args.foreach(go)
              f.window.foreach(go)
              f.filter.foreach(go)
            case d: DotRef =>
              go(d.qualifier)
            case SingleColumn(_, _: ContextInputRef, _) =>
              throw Opaque("the rows of a group")
            case s: SingleColumn =>
              go(s.expr)
            case a: Alias =>
              go(a.expr)
            case k: UnresolvedGroupingKey =>
              go(k.child)
            case other =>
              other.children.foreach(go)
    go(e)
    b.result()

  end collect

  /**
    * `e` with each column replaced by `f`'s expression for it, or kept when f gives None; throws
    * [[Opaque]] for a lambda
    */
  def map(e: Expression, aliases: Set[String])(f: ColumnRef => Option[Expression]): Expression =
    def go(x: Expression): Expression =
      refOf(x, aliases).flatMap(f) match
        case Some(replaced) =>
          replaced
        case None =>
          x match
            case _ if refOf(x, aliases).isDefined =>
              x
            case _: LambdaExpr =>
              throw Opaque("a lambda")
            case fa: FunctionApply =>
              val base =
                fa.base match
                  case i: Identifier =>
                    i
                  case d: DotRef =>
                    d.copy(qualifier = go(d.qualifier))
                  case other =>
                    go(other)
              fa.copy(
                base = base,
                args = fa
                  .args
                  .map(a => a.copy(value = go(a.value), orderBy = a.orderBy.map(goSort))),
                window = fa.window.map(w => go(w).asInstanceOf[Window]),
                filter = fa.filter.map(go)
              )
            case d: DotRef =>
              d.copy(qualifier = go(d.qualifier))
            case s: SingleColumn =>
              s.copy(expr = go(s.expr))
            case a: Alias =>
              a.copy(expr = go(a.expr))
            case k: UnresolvedGroupingKey =>
              k.copy(child = go(k.child))
            case other =>
              other.mapChildExpressions(go)
    def goSort(s: SortItem): SortItem = go(s).asInstanceOf[SortItem]
    go(e)

  end map

  /** `e` with the qualifiers renamed by `aliasMap` */
  def requalify(e: Expression, aliases: Set[String], aliasMap: Map[String, String]): Expression =
    map(e, aliases) {
      case ColumnRef(Some(q), n) if aliasMap.get(q).exists(_ != q) =>
        Some(
          DotRef(
            UnquotedIdentifier(aliasMap(q), NoSpan),
            UnquotedIdentifier(n, NoSpan),
            DataType.UnknownType,
            NoSpan
          )
        )
      case _ =>
        None
    }

  /** A column's name: lowercase when unquoted, as engines fold it, and as written when quoted */
  private def nameOf(i: Identifier): String =
    i match
      case u: UnquotedIdentifier =>
        u.unquotedValue.toLowerCase
      case other =>
        other.unquotedValue

  /** An identifier for `name`, quoted unless it is a lowercase plain name */
  def ident(name: String): Identifier =
    if name.matches("[a-z_][a-z0-9_]*") then
      UnquotedIdentifier(name, NoSpan)
    else
      BackQuotedIdentifier(name, DataType.UnknownType, NoSpan)

end ColumnRefs
