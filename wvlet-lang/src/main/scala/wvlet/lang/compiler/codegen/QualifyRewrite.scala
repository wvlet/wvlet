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
package wvlet.lang.compiler.codegen

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.fusion.ExprKey
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * SQL's QUALIFY for targets that don't have the clause: the condition becomes a column of the
  * SELECT, which a filter around it reads and then leaves out
  */
object QualifyRewrite:
  private val Condition = "__wv_qualify"
  private val SortKey   = "__wv_sort"

  /** The condition of `q` over the input of its SELECT */
  def conditionOverInput(q: Qualify): Expression = overInput(q.cond, q.child)

  // The columns that a name over the input of `select` can read: over groups, only the keys
  private def inputColumns(select: Project): Set[String] =
    def columns(r: Relation): Set[String] =
      r match
        case g: GroupBy =>
          g.groupingKeys
            .flatMap { k =>
              (k.name, k.child) match
                case (n, _) if !n.isEmpty =>
                  Some(n.leafName.toLowerCase)
                case (_, n: NameExpr) =>
                  Some(n.leafName.toLowerCase)
                case _ =>
                  None
            }
            .toSet
        case f: FilteringRelation =>
          columns(f.child)
        case other =>
          other.relationType.fields.map(_.name.name.toLowerCase).toSet
    columns(select.child)

  /**
    * `e` over the input of `select`: a name reads the input's column, or else the select item with
    * that alias
    */
  private def overInput(e: Expression, select: Project): Expression =
    val input                              = inputColumns(select)
    def readsInput(x: Expression): Boolean =
      x match
        case DotRef(q: Identifier, _, _, _) =>
          RelationType.findRelation(select.child.relationType, q.leafName).nonEmpty
        case _ =>
          SqlGenerator.isAggregateCall(x)
    SqlGenerator.readComputedColumns(
      e,
      select
        .selectItems
        .filterNot(i => SqlGenerator.outputName(i).exists(n => input.contains(n.toLowerCase))),
      isOwned = readsInput,
      readsWindows = true
    )

  /**
    * The key of SQL's ORDER BY after `select`, over its input, when the key is an expression that
    * reads an input column of the same name as an alias. A bare name means the alias
    */
  def shadowedSortKey(key: Expression, select: Project): Option[Expression] =
    def isName(e: Expression): Boolean =
      e match
        case p: ParenthesizedExpression =>
          isName(p.child)
        case _ =>
          e.isInstanceOf[Identifier]
    lazy val input     = inputColumns(select)
    lazy val alsoInput = select
      .selectItems
      .filter(i => SqlGenerator.outputName(i).exists(n => input.contains(n.toLowerCase)))
    Option.when(!isName(key) && !SqlGenerator.scopeSafe(key, alsoInput))(overInput(key, select))

  /**
    * A key of the ORDER BY after SELECT DISTINCT ... QUALIFY, as the position of the select item
    * that it repeats: the sort is over a subquery, which only has the output columns
    */
  def distinctSortKey(key: Expression, q: Qualify): Expression =
    val items                         = q.child.selectItems
    def isStar(i: Attribute): Boolean =
      i match
        case SingleColumn(_, _: Wildcard, _) | _: AllColumns =>
          true
        case _ =>
          SqlGenerator.outputName(i).contains("*")
    // Databases without QUALIFY ignore the case of quoted names too
    def keyOf(e: Expression): Option[String] = ExprKey.of(
      e.transformExpression { case i: Identifier =>
        UnquotedIdentifier(i.unquotedValue, i.span)
      }
    )
    def repeats(e: Expression): Boolean =
      (key, e) match
        case (a: Identifier, b: QualifiedName) =>
          a.leafName.equalsIgnoreCase(b.leafName)
        case (a: QualifiedName, b: Identifier) =>
          a.leafName.equalsIgnoreCase(b.leafName)
        case (a, b) =>
          (keyOf(a), keyOf(b)) match
            case (Some(x), Some(y)) =>
              x == y
            case _ =>
              // A subquery or a volatile call
              LogicalPlanPrinter.printExpr(a).equalsIgnoreCase(LogicalPlanPrinter.printExpr(b))
    val isOutputName =
      key match
        case id: Identifier =>
          items.exists(i => SqlGenerator.outputName(i).exists(_.equalsIgnoreCase(id.leafName)))
        case _ =>
          false
    if isOutputName || items.exists(isStar) then
      key
    else
      items.indexWhere {
        case SingleColumn(_, e, _) =>
          repeats(e)
        case _ =>
          false
      } match
        case -1 =>
          key
        case i =>
          LongLiteral(i + 1, (i + 1).toString, key.span)

  end distinctSortKey

  /** `q`, sorted by `sort` when an ORDER BY follows it, as a filter over a SELECT */
  def apply(q: Qualify, sort: Option[Sort], sortsInside: Boolean)(using ctx: Context): Relation =
    val names                                             = outputNames(q)
    def ref(name: String)                                 = UnquotedIdentifier(name, NoSpan)
    def hidden(name: String, e: Expression): SingleColumn = SingleColumn(ref(name), e, NoSpan)
    // A sort key other than a bare output name reads the input of the SELECT
    val keys = sort
      .toList
      .flatMap(_.orderBy)
      .zipWithIndex
      .map { (k, i) =>
        k.sortKey match
          case _: LongLiteral =>
            (k, None)
          case id: Identifier if names.exists(_.leafName.equalsIgnoreCase(id.leafName)) =>
            (k, None)
          case e =>
            val name = s"${SortKey}${i + 1}"
            (k.copy(sortKey = ref(name)), Some(hidden(name, overInput(e, q.child))))
      }
    val select = q
      .child
      .copy(selectItems =
        q.child.selectItems ++ keys.flatMap(_._2) :+ hidden(Condition, conditionOverInput(q))
      )
    val filtered = Filter(select, ref(Condition), q.span)
    val outputs  = names.map(n => SingleColumn(n, n, NoSpan))
    sort match
      case None =>
        Project(filtered, outputs, q.span)
      case Some(s) if sortsInside =>
        Project(Sort(filtered, keys.map(_._1), s.span), outputs, q.span)
      case Some(s) =>
        Sort(Project(filtered, outputs, q.span), keys.map(_._1), s.span, readsInput = true)

  end apply

  private def outputNames(q: Qualify)(using ctx: Context): List[NameExpr] =
    def unsupported(msg: String): Nothing =
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"QUALIFY can't be converted for this target: ${msg}",
          ctx.sourceLocationAt(q.span)
        )
    def allColumns: List[NameExpr] =
      val input = q.child.child.relationType
      if input.hasOpenColumns then
        unsupported("the columns of * are not known. List them")
      input.fields.map(f => NameExpr.fromString(f.name.name)).toList
    val names: List[NameExpr] = q
      .child
      .selectItems
      .flatMap {
        case _: AllColumns | SingleColumn(_, _: Wildcard, _) =>
          allColumns
        case item =>
          SqlGenerator.outputName(item) match
            case Some("*") =>
              unsupported("the columns of * are not known. List them")
            case Some(n) =>
              List(NameExpr.fromString(n))
            case None =>
              unsupported("a select item has no name. Add an alias to it")
      }
    names
      .groupBy(_.leafName.toLowerCase)
      .find(_._2.size > 1)
      .foreach { (n, _) =>
        unsupported(s"two columns are named ${n}. Add an alias to one of them")
      }
    names

  end outputNames

end QualifyRewrite
