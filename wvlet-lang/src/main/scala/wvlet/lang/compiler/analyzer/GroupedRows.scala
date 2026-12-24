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

import wvlet.lang.api.StatusCode
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * The rows of each group that a `group by` without a select returns next to its keys: a list of
  * structs with the columns of the input, or, over a join, with one struct per input
  */
object GroupedRows:
  /** The column with the rows, a placeholder until it has a name */
  val ColumnName: String = "_"

  /**
    * An input of a join whose rows are grouped
    *
    * @param name
    *   the name that the columns of the input are qualified with
    */
  case class GroupedInput(name: String, relationType: RelationType)

  /**
    * The rows below a `group by`, as `child` with a name for each input of a join, and those inputs
    * (none unless `child` is a join, possibly filtered). A sort of the rows is taken out of `child`
    * into `order`, which the rows of each group keep
    */
  case class Source(child: Relation, joinInputs: List[GroupedInput], order: List[SortItem])

  /** The source of the rows that a `group by` over `child` returns */
  def sourceOf(sorted: Relation, inSql: Boolean): Source =
    val (child, order)                   = withoutSort(sorted, inSql)
    val inputs                           = List.newBuilder[GroupedInput]
    var position                         = 0
    def nameInput(r: Relation): Relation =
      r match
        case _: Join =>
          nameInputs(r)
        case f: Filter if joins(f) =>
          nameInputs(f)
        case _ =>
          position += 1
          val name = JoinInput.visibleName(r)
          inputs += GroupedInput(name.getOrElse(s"input${position}"), r.relationType)
          if name.isDefined then
            r
          else
            AliasedRelation(r, NameExpr.fromString(s"input${position}"), None, r.span)
    def nameInputs(r: Relation): Relation =
      r match
        case f: Filter =>
          f.copy(child = nameInputs(f.child))
        case j: Join =>
          j.copy(left = nameInput(j.left), right = nameInput(j.right))
        case _ =>
          r
    if joins(child) then
      val named = nameInputs(child)
      Source(named, inputs.result(), order)
    else
      Source(child, Nil, order)

  end sourceOf

  /**
    * Whether a select item is the rows of the group: `_` or `_ as items`
    */
  def isRows(item: Attribute): Boolean =
    item match
      case SingleColumn(_, _: ContextInputRef, _) =>
        true
      case _ =>
        false

  /**
    * `r` without the sort of its rows, and the keys of that sort, as read over the result. A sort
    * below a limit stays, since it also chooses the rows, and so does one in SQL (`inSql`), where
    * the fold model gives it a SELECT of its own, unless that would hide the inputs of a join
    */
  private def withoutSort(r: Relation, inSql: Boolean): (Relation, List[SortItem]) =
    def outside(order: List[SortItem], input: Relation): List[SortItem] =
      val names = sourceNames(input)
      order.map(s => s.copy(sortKey = unqualified(s.sortKey, names, r)))
    r match
      case s: Sort if keepsOrder(s) =>
        val order = s.orderBy.map(k => k.copy(sortKey = namedKey(k.sortKey, r)))
        if inSql && !joins(s.child) then
          (s, outside(order, s.child))
        else
          (s.child, order)
      case f: Filter =>
        val (child, order) = withoutSort(f.child, inSql)
        (f.copy(child = child), order)
      case l: Limit =>
        val (below, order) = withoutSort(l.child, inSql)
        (l, outside(order, below))
      case _ =>
        (r, Nil)

  /** A sort of groups (`group by k | order by _.count`) reads aggregates, not columns */
  private def keepsOrder(s: Sort): Boolean =
    def isGrouping(r: Relation): Boolean =
      r match
        case _: GroupBy =>
          true
        case f: Filter =>
          isGrouping(f.child)
        case _ =>
          false
    !s.readsInput && !isGrouping(s.child)

  /** The column that `order by 1` stands for */
  private def namedKey(key: Expression, r: Relation): Expression =
    key match
      case l: LongLiteral =>
        r.relationType
          .fields
          .lift(l.value.toInt - 1)
          .map(f => NameExpr.fromString(f.name.name, l.span))
          .getOrElse(key)
      case _ =>
        key

  private def sourceNames(r: Relation): Set[String] =
    r match
      case f: FilteringRelation =>
        sourceNames(f.child)
      case j: Join =>
        sourceNames(j.left) ++ sourceNames(j.right)
      case _ =>
        JoinInput.visibleName(r).map(_.toLowerCase).toSet

  /** `key` without the names of the tables, which a subquery around them hides */
  private def unqualified(key: Expression, tables: Set[String], r: Relation): Expression = key
    .transformExpression {
      case d @ DotRef(q: Identifier, column, _, _) if tables.contains(q.leafName.toLowerCase) =>
        if r.relationType.fields.count(_.name.name.equalsIgnoreCase(column.leafName)) > 1 then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"Can't keep the order by ${d.fullName} in each group, since two columns are named " +
                s"${column.leafName}: rename one before the limit"
            )
        column
    }

  /** The keys of a grouping, with those of ROLLUP, CUBE, and GROUPING SETS listed one by one */
  def keysOf(keys: List[GroupingKey]): List[GroupingKey] = keys.flatMap {
    case r: Rollup =>
      keysOf(r.groupingKeys)
    case c: Cube =>
      keysOf(c.groupingKeys)
    case g: GroupingSets =>
      g.groupingSets.flatMap(keysOf)
    case k =>
      k.child match
        case FunctionApply(f: Identifier, args, None, None, _, _)
            if f.leafName.equalsIgnoreCase("rollup") || f.leafName.equalsIgnoreCase("cube") =>
          args.map(a => UnresolvedGroupingKey(NameExpr.EmptyName, a.value, a.span))
        case _ =>
          List(k)
  }

  /** The columns of `r` when each has a name of its own, so that a struct can list them */
  def namedColumns(r: RelationType): Option[List[String]] =
    val names = r.fields.map(_.name.name)
    Option.when(
      !r.hasUnknownColumns && names.nonEmpty &&
        names.forall(n => n.nonEmpty && !n.startsWith("<") && !n.contains("*")) &&
        names.map(_.toLowerCase).distinct.size == names.size
    )(names)

  /**
    * `plan` for display only: a `group by` whose groups are its result shows any value of each
    * column next to the keys, without building the rows
    */
  def preview(plan: LogicalPlan): LogicalPlan =
    plan match
      case q: Query =>
        preview(q.body) match
          case r: Relation if !(r eq q.body) =>
            q.copy(body = r)
          case _ =>
            q
      case g: GroupBy =>
        g.copy(isPreview = true)
      case r @ (_: Filter | _: Sort | _: Limit) =>
        r.mapChildren(preview)
      case other =>
        other

  private def joins(r: Relation): Boolean =
    r match
      case _: Join =>
        true
      case f: Filter =>
        joins(f.child)
      case _ =>
        false

end GroupedRows
