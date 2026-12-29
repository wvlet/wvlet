/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.compiler.analyzer

import wvlet.lang.api.Span
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.model.DataType.UnknownType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * A selection with a sort, a limit, or a later filter between it and the `group by` whose groups
  * it reads, as in `group by k | limit 10 | select k, price.sum`. Those operators keep the rows of
  * a group as they are, so the values that the selection reads are computed where the groups are,
  * and the operators pass them on
  */
object SelectOverGroups:

  /**
    * `s` with its values computed at the `group by`, or None if it can read them as it is
    *
    * @param textOf
    *   the text of an expression, which names a key or an item without a name
    * @param returnsRows
    *   whether a grouping without a selection can return its rows. If not, a selection that reads
    *   only the keys needs them computed too
    */
  def rewrite(s: Relation, textOf: Expression => String, returnsRows: Boolean): Option[Relation] =
    def rewriter = Rewriter(textOf, returnsRows)
    s match
      case c: Count if !returnsRows =>
        rewriter.over(c.child, Nil).map((r, _) => c.copy(child = r))
      case a: AddColumnsToRelation =>
        addToGroups(a.child, a.newColumns, prepend = false, a.span, textOf)
      case a: PrependColumnsToRelation =>
        addToGroups(a.child, a.newColumns, prepend = true, a.span, textOf)
      case s: Selection if isGrouping(s.child) =>
        None
      case a: Agg if !a.child.isPivot =>
        rewriter.over(a.child, a.selectItems).map((r, items) => Project(r, items, a.span))
      case p: Project =>
        rewriter
          .over(p.child, p.selectItems)
          .map((r, items) => p.copy(child = r, selectItems = items))
      case _ =>
        None

  /**
    * New columns that read values of a group, as in `group by k | add _.count as n`, in the
    * selection of the groups
    */
  private def addToGroups(
      child: Relation,
      columns: List[Attribute],
      prepend: Boolean,
      span: Span,
      textOf: Expression => String
  ): Option[Project] = groupingBelow(child)
    .filter { g =>
      !g.isSql && {
        val keys = GroupedRows.GroupKeys(g, textOf)
        columns.exists {
          case c: SingleColumn =>
            readsRows(c.expr, keys)
          case _ =>
            false
        }
      }
    }
    .map { g =>
      def nameOf(c: Attribute): Option[String] = SqlGenerator.outputName(c).map(_.toLowerCase)
      // As in any `add`, a column with the name of a key takes its place
      val keys                = GroupedRows.keyItems(g, textOf)
      val keyNames            = keys.flatMap(nameOf).toSet
      val (replacing, others) = columns.partition(c => nameOf(c).exists(keyNames.contains))
      val star: Attribute     = AllColumns(Wildcard(NoSpan), None, NoSpan)
      val existing            =
        if replacing.isEmpty then
          List(star)
        else
          GroupedRows.expandStars(
            List(star),
            keys.map(k => replacing.find(nameOf(_) == nameOf(k)).getOrElse(k))
          )
      val items =
        if prepend then
          others ++ existing
        else
          existing ++ others
      Project(child, items, span)
    }

  /** Whether a selection over `r` shares the SELECT of a grouping */
  private def isGrouping(r: Relation): Boolean =
    r match
      case _: GroupBy | Filter(_: GroupBy, _, _) =>
        true
      case _ =>
        false

  /**
    * A select of some columns of `child`, the groups of a flow `group by` with a sort, a limit, or
    * another operator over them. None if `child` is something else
    *
    * @param select
    *   the positions of the columns to select, with a new name if any, from the names of all
    */
  def selectColumns(
      child: Relation,
      textOf: Expression => String,
      returnsRows: Boolean,
      span: Span
  )(select: List[NameExpr] => List[(Int, Option[NameExpr])]): Option[Project] =
    if isGrouping(child) then
      None
    else
      groupingBelow(child)
        .filterNot(_.isSql)
        .map(g => Rewriter(textOf, returnsRows).selectColumns(child, g, select, span))

  @scala.annotation.tailrec
  private def groupingBelow(r: Relation): Option[GroupBy] =
    r match
      case g: GroupBy =>
        Some(g)
      case _: Filter | _: Limit | _: Offset =>
        groupingBelow(r.children.head.asInstanceOf[Relation])
      case s: Sort if !s.readsInput =>
        groupingBelow(s.child)
      case _ =>
        None

  private class Rewriter(textOf: Expression => String, returnsRows: Boolean):
    private var values = List.empty[SingleColumn]
    // Whether a key is read by the name of its table, which only the grouping can read
    private var readsTables = false

    def over(child: Relation, items: List[Attribute]): Option[(Relation, List[Attribute])] =
      groupingBelow(child)
        .filterNot(_.isSql)
        .flatMap { g =>
          val keys = GroupedRows.GroupKeys(g, textOf)
          // A window reads the rows that the operators below it leave
          if items.exists(readsOtherRows) then
            None
          else
            val ofStar   = keys.outputItems
            val selected = GroupedRows
              .expandStars(items, ofStar)
              .map { item =>
                if ofStar.exists(_ eq item) then
                  item
                else
                  readItem(item, keys)
              }
            val replaced = operators(child, keys)
            Option.when(values.nonEmpty || readsTables || !returnsRows) {
              (replaced(r => Project(r, keys.columnItems ++ values, g.span)), selected)
            }
        }

    def selectColumns(
        child: Relation,
        g: GroupBy,
        select: List[NameExpr] => List[(Int, Option[NameExpr])],
        span: Span
    ): Project =
      val keys     = GroupedRows.GroupKeys(g, textOf)
      val outputs  = keys.outputItems
      val rowsName = NameExpr.fromString(GroupedRows.ColumnName)
      val selected = select(outputs.map(_.nameExpr) :+ rowsName).map { (i, to) =>
        val column = outputs
          .lift(i)
          .getOrElse(SingleColumn(rowsName, valueOf(ContextInputRef(UnknownType, NoSpan)), NoSpan))
        to.fold(column)(name => column.copy(nameExpr = name))
      }
      val replaced = operators(child, keys)
      Project(replaced(r => Project(r, keys.columnItems ++ values, g.span)), selected, span)

    /** The name of the column that computes `e` at the grouping */
    private def valueOf(e: Expression): NameExpr =
      val name = NameExpr.fromString(s"__wv_value${values.size + 1}")
      values = values :+ SingleColumn(name, e, NoSpan)
      name

    /** The operators over the grouping, as a function of what computes the values at it */
    private def operators(
        r: Relation,
        keys: GroupedRows.GroupKeys
    ): (Relation => Relation) => Relation =
      r match
        case _ if isGrouping(r) =>
          compute => compute(r)
        case f: Filter =>
          val cond  = readValue(f.filterExpr, keys)
          val below = operators(f.child, keys)
          compute => f.copy(child = below(compute), filterExpr = cond)
        case s: Sort =>
          val order = s.orderBy.map(k => k.copy(sortKey = readValue(k.sortKey, keys)))
          val below = operators(s.child, keys)
          compute => s.copy(child = below(compute), orderBy = order)
        case l: Limit =>
          val below = operators(l.child, keys)
          compute => l.copy(child = below(compute))
        case o: Offset =>
          val below = operators(o.child, keys)
          compute => o.copy(child = below(compute))
        case _ =>
          _ => r

    private def readItem(item: Attribute, keys: GroupedRows.GroupKeys): Attribute =
      item match
        case c: SingleColumn =>
          val value = readValue(c.expr, keys)
          if value eq c.expr then
            c
          else
            val name =
              if c.nameExpr.isEmpty && c.expr.isInstanceOf[ContextInputRef] then
                GroupedRows.ColumnName
              else
                SqlGenerator.outputName(c).getOrElse(textOf(c.expr))
            c.copy(nameExpr = NameExpr.fromString(name), expr = value)
        case _ =>
          item

    private def readValue(e: Expression, keys: GroupedRows.GroupKeys): Expression =
      if readsRows(e, keys) then
        keys.nameOf(e).getOrElse(valueOf(e))
      else
        e.transformExpression {
          case d: DotRef if keys.nameOf(d).isDefined =>
            readsTables = true
            keys.nameOf(d).get
        }

  end Rewriter

  private def readsOtherRows(e: Expression): Boolean =
    e match
      case _: WindowApply | _: SubQueryExpression =>
        true
      case f: FunctionApply if f.window.isDefined =>
        true
      case _ =>
        e.children.exists(readsOtherRows)

  /** Whether `e` reads more of a group than its keys */
  private def readsRows(e: Expression, keys: GroupedRows.GroupKeys): Boolean =
    e match
      case _: ContextInputRef =>
        true
      case _ if SqlGenerator.isAggregateCall(e) =>
        true
      case d: DotRef =>
        keys.nameOf(d).isEmpty && readsRows(d.qualifier, keys)
      case i: Identifier =>
        i.nonEmpty && keys.nameOf(i).isEmpty
      case f: FunctionApply =>
        val receiver =
          f.base match
            case d: DotRef =>
              Some(d.qualifier)
            case _ =>
              None
        (receiver ++ f.args.map(_.value)).exists(readsRows(_, keys))
      case _ =>
        e.children.exists(readsRows(_, keys))

end SelectOverGroups
