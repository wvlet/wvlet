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

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.model.DataType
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

  /** The columns that only carry a value to a `group by`, which the engine hides by this prefix */
  private val HiddenPrefix = "__wv_"

  /**
    * The rows below a `group by`, which `child` returns
    *
    * @param joinRow
    *   the structs of a row, over a join
    * @param carried
    *   the columns of `child` with those structs, by the name of the input. Empty if `child` is the
    *   join itself, possibly filtered, whose inputs can be read by name
    * @param order
    *   the sort keys that the rows of each group are in the order of, as read over `child`
    */
  case class Source(
      child: Relation,
      joinRow: Option[JoinRow],
      carried: Map[String, String],
      order: List[SortItem]
  ):
    /** Whether `child` has columns that aren't the rows' */
    def hasHiddenColumns: Boolean = order.exists(k => isHidden(k.sortKey))

  /** How SQL writes the columns that carry values to a `group by` */
  trait SqlColumns:
    /** `s` over the input `child`, with `columns` next to those it returns */
    def selectWith(s: Selection, child: Relation, columns: List[Attribute]): Relation

    /** A row of an input of a join as a struct, in the SELECT of the join */
    def structOf(input: JoinRow.Input, columns: List[JoinRow.Column]): Expression

  /** The source of the rows, for the engine, where columns keep the names of the join inputs */
  def sourceOf(rows: Relation): Source =
    val (unsorted, order) = withoutSort(rows).getOrElse((rows, Nil))
    val named             = withNamedInputs(unsorted)
    if order.nonEmpty then
      Source(named, JoinRow.of(rows), Map.empty, order)
    else
      val carrier            = OrderCarrier(None, hasStructs = false)
      val (carrying, sorted) = carrier.carry(named)
      Source(carrying, JoinRow.of(rows), Map.empty, sorted)

  /**
    * The source of the rows, for SQL, where a subquery hides the names of the join inputs and the
    * columns that it drops
    */
  def sourceOf(rows: Relation, sql: SqlColumns): Source =
    val joinRow = JoinRow.of(rows)
    withoutSort(rows) match
      case Some((join, order)) if JoinRow.isJoin(join) =>
        Source(JoinRow.withNamedInputs(join), joinRow, Map.empty, order)
      case _ if JoinRow.isJoin(rows) =>
        Source(JoinRow.withNamedInputs(rows), joinRow, Map.empty, Nil)
      case _ =>
        val structs        = joinRow.map(StructCarrier(rows, _, sql))
        val carrier        = OrderCarrier(Some(sql), hasStructs = structs.isDefined)
        val (child, order) = carrier.carry(structs.fold(rows)(_.carry))
        Source(
          child,
          joinRow,
          structs.map(_.rowColumns).getOrElse(Map.empty),
          structs.fold(order)(c => order.map(c.readInputs))
        )

  /** The filters and the sort of `rows` without the sort, and its keys, if it has one */
  private def withoutSort(rows: Relation): Option[(Relation, List[SortItem])] =
    rows match
      case s: Sort if keepsOrder(s) =>
        Some((s.child, sortKeysOf(s)))
      case f: Filter =>
        withoutSort(f.child).map((child, order) => (f.copy(child = child), order))
      case _ =>
        None

  private def withNamedInputs(rows: Relation): Relation =
    if JoinRow.isJoin(rows) then
      JoinRow.withNamedInputs(rows)
    else
      childOf(rows).fold(rows)(c => withChild(rows, withNamedInputs(c)))

  /** The operators that keep the order of their input */
  private def childOf(r: Relation): Option[Relation] =
    r match
      case p: Project
          if p.child.relationType.isInstanceOf[DataType.AggregationType] ||
            p.selectItems.exists(aggregates) =>
        None
      case _: Filter | _: Sort | _: Limit | _: Offset | _: BracedRelation | _: Project |
          _: AddColumnsToRelation | _: PrependColumnsToRelation | _: ExcludeColumnsFromRelation |
          _: RenameColumnsFromRelation | _: ShiftColumns =>
        r.children
          .collectFirst { case c: Relation =>
            c
          }
      case _ =>
        None

  private def withChild(r: Relation, child: Relation): Relation =
    r match
      case x: Filter =>
        x.copy(child = child)
      case x: Sort =>
        x.copy(child = child)
      case x: Limit =>
        x.copy(child = child)
      case x: Offset =>
        x.copy(child = child)
      case x: BracedRelation =>
        x.copy(child = child)
      case x: Project =>
        x.copy(child = child)
      case x: AddColumnsToRelation =>
        x.copy(child = child)
      case x: PrependColumnsToRelation =>
        x.copy(child = child)
      case x: ExcludeColumnsFromRelation =>
        x.copy(child = child)
      case x: RenameColumnsFromRelation =>
        x.copy(child = child)
      case x: ShiftColumns =>
        x.copy(child = child)
      case _ =>
        r

  private def aggregates(e: Expression): Boolean =
    e match
      case _: WindowApply | _: SubQueryExpression =>
        false
      case f: FunctionApply if f.window.isDefined =>
        false
      case _ =>
        SqlGenerator.isAggregateCall(e) || e.children.exists(aggregates)

  /**
    * Carries the structs of a join out of its SELECT, as extra columns of `rows`. The struct of an
    * input has the name of the input, so that `a.k` reads the same column as in the join
    */
  private class StructCarrier(rows: Relation, row: JoinRow, sql: SqlColumns):
    /**
      * Whether a selection over `r` shares the SELECT of the join, which reads the inputs by name
      */
    private def sharesSelect(r: Relation): Boolean =
      r match
        case l: Limit =>
          JoinRow.isJoin(l.child)
        case _ =>
          JoinRow.isJoin(r)

    @scala.annotation.tailrec
    private def firstSelection(r: Relation, found: Option[Selection] = None): Option[Selection] =
      childOf(r) match
        case Some(c) if !JoinRow.isJoin(r) =>
          val next =
            r match
              case s: Selection =>
                Some(s)
              case _ =>
                found
          firstSelection(c, next)
        case _ =>
          found

    private val isInSelection = firstSelection(rows).exists(s => sharesSelect(childOf(s).get))

    /** The columns of an input in the join, before a selection drops or renames some */
    private def inputColumns(in: JoinRow.Input): List[JoinRow.Column] = in
      .relationType
      .fields
      .map(f => JoinRow.Column(Some(in.name), f.name.name, f.name.name, f.dataType))

    private def isEdited(in: JoinRow.Input): Boolean =
      !isInSelection && row.columnsOf(in).map(_.name) != inputColumns(in).map(_.name)

    private def isTaken(name: String): Boolean =
      row.columns.exists(_.name.equalsIgnoreCase(name)) ||
        row.inputs.flatMap(inputColumns).exists(_.name.equalsIgnoreCase(name))

    /** The columns with the structs of the row, by the name of the input */
    val rowColumns: Map[String, String] =
      row
        .inputs
        .map { in =>
          in.name -> (
            if isEdited(in) || isTaken(in.name) then
              s"${HiddenPrefix}${in.name}"
            else
              in.name
          )
        }
        .toMap

    /** The columns that `a` of `a.k` reads, by the name of the input */
    private val inputNames: Map[String, String] =
      row
        .inputs
        .map { in =>
          in.name -> (
            if isTaken(in.name) then
              s"${HiddenPrefix}input_${in.name}"
            else
              in.name
          )
        }
        .toMap

    private val structs: List[(String, Expression)] = row
      .inputs
      .flatMap { in =>
        val ofRow   = rowColumns(in.name) -> sql.structOf(in, row.columnsOf(in))
        val ofInput = inputNames(in.name) -> sql.structOf(in, inputColumns(in))
        if isInSelection || !isEdited(in) && !isTaken(in.name) then
          List(ofRow)
        else
          List(ofRow, ofInput)
      }

    def carry: Relation =
      val added  = structs.map((name, e) => SingleColumn(NameExpr.fromString(name), e, NoSpan))
      val passed = structs.map((name, _) =>
        SingleColumn(NameExpr.EmptyName, NameExpr.fromString(name), NoSpan)
      )
      def go(r: Relation): Relation =
        r match
          case _ if JoinRow.isJoin(r) =>
            AddColumnsToRelation(JoinRow.withNamedInputs(r), added, r.span)
          case s: Selection if childOf(s).exists(sharesSelect) =>
            sql.selectWith(s, withNamedInputs(childOf(s).get), added)
          case s: Selection =>
            val child = go(childOf(s).get)
            sql.selectWith(withInputNames(s), child, passed)
          case _ =>
            val child = go(childOf(r).get)
            withChild(withInputNames(r), child)
      go(rows)

    /**
      * `r` over the columns with the structs, where a column of the join can have an input's name
      */
    private def withInputNames[R <: Relation](r: R): R =
      if isInSelection || inputNames.forall((in, name) => in == name) then
        r
      else
        r.transformChildExpressions { case e =>
            e.transformExpression(readInput)
          }
          .asInstanceOf[R]

    private val readInput: PartialFunction[Expression, Expression] = {
      case d @ DotRef(q: Identifier, _, _, _)
          if !isInSelection && inputNames.get(q.leafName).exists(_ != q.leafName) =>
        d.copy(qualifier = NameExpr.fromString(inputNames(q.leafName)))
    }

    def readInputs(key: SortItem): SortItem = key.copy(sortKey =
      key.sortKey.transformExpression(readInput)
    )

  end StructCarrier

  /**
    * Carries the keys of a sort to the `group by`, as extra columns where an operator in between
    * drops or changes a column that they read
    *
    * @param sql
    *   None for the engine, whose columns keep the names of their inputs
    * @param hasStructs
    *   whether the inputs of the join can be read by name through the selections
    */
  private class OrderCarrier(sql: Option[SqlColumns], hasStructs: Boolean):
    private var hiddenColumns = 0

    def carry(r: Relation): (Relation, List[SortItem]) =
      r match
        case s: Sort if keepsOrder(s) =>
          val keys = sortKeysOf(s)
          if sql.isEmpty || hasStructs || JoinRow.of(s.child).isDefined then
            (s, keys)
          else
            (s, unqualified(keys, s))
        case _: Sort =>
          (r, Nil)
        case s: Selection if childOf(s).isDefined =>
          val (child, keys) = carry(childOf(s).get)
          if keys.isEmpty then
            (s, Nil)
          else
            val (order, extra) = keys.map(through(s, _)).unzip
            (withColumns(s, child, extra.flatten), order)
        case _ =>
          childOf(r) match
            case Some(c) =>
              val (child, keys) = carry(c)
              if keys.isEmpty then
                (r, Nil)
              else
                (withChild(r, child), keys)
            case None =>
              (r, Nil)

    /** The key as read over `s`, and the column that `s` has to return for it, if any */
    private def through(s: Selection, key: SortItem): (SortItem, Option[SingleColumn]) =
      def reading(name: NameExpr) = key.copy(sortKey = name)
      val column                  =
        key.sortKey match
          case k: Identifier =>
            Some(k)
          // A field of a struct isn't the column of its name
          case d @ DotRef(q: Identifier, name, _, _)
              if (sql.isEmpty || hasStructs) && !FunctionInliner.isStructField(q, name) =>
            Some(d)
          case _ =>
            None
      column.flatMap(outputOf(s, _)) match
        case Some(name) =>
          (reading(name), None)
        case None if isHidden(key.sortKey) =>
          (key, Some(SingleColumn(NameExpr.EmptyName, key.sortKey, NoSpan)))
        case None =>
          hiddenColumns += 1
          val name = NameExpr.fromString(s"${HiddenPrefix}order${hiddenColumns}")
          (reading(name), Some(SingleColumn(name, key.sortKey, NoSpan)))

    /** The name of the column of `s` that has the values of the column `c` of its input */
    private def outputOf(s: Selection, c: NameExpr): Option[NameExpr] =
      def isNamed(n: NameExpr)                          = n.leafName.equalsIgnoreCase(c.leafName)
      def keptUnless(changed: Iterable[NameExpr])       = Option.when(!changed.exists(isNamed))(c)
      def namesOf(items: List[Attribute], in: Relation) = items.map(i =>
        NameExpr.fromString(Project.columnName(i, in.relationType))
      )
      s match
        case _ if isHidden(c) =>
          None
        case p: Project =>
          val sameColumn = p
            .selectItems
            .collectFirst {
              case SingleColumn(name, i: Identifier, _) if i.leafName == c.leafName =>
                if name.isEmpty then
                  i
                else
                  name
            }
          sameColumn.orElse {
            Option
              .when(p.selectItems.exists(isStar) && c.isInstanceOf[Identifier])(c)
              .filter(_ => !namesOf(p.selectItems, p.child).exists(isNamed))
          }
        case a: AddColumnsToRelation =>
          keptUnless(namesOf(a.newColumns, a.child))
        case a: PrependColumnsToRelation =>
          keptUnless(namesOf(a.newColumns, a.child))
        case e: ExcludeColumnsFromRelation =>
          keptUnless(e.columnNames)
        case r: RenameColumnsFromRelation =>
          keptUnless(r.renames.flatMap((from, to) => List(from, to)))
        case _: ShiftColumns =>
          Some(c)
        case _ =>
          None
      end match

    end outputOf

    private def withColumns(s: Selection, child: Relation, columns: List[SingleColumn]): Relation =
      sql match
        case Some(sql) =>
          sql.selectWith(s, child, columns)
        case None =>
          s match
            case p: Project =>
              // A star of the engine leaves the hidden columns out
              p.copy(child = child, selectItems = p.selectItems ++ columns)
            case _ =>
              // The engine's operators keep the columns that they don't name
              val added = columns.filter(_.nameExpr.nonEmpty)
              if added.isEmpty then
                withChild(s, child)
              else
                withChild(s, AddColumnsToRelation(child, added, s.span))

  end OrderCarrier

  /** `items` and those of `columns` that a star in them doesn't include */
  def selectAlso(items: List[Attribute], columns: List[Attribute]): List[Attribute] =
    if items.exists(isStar) then
      items ++
        columns.filter {
          case SingleColumn(name, _, _) =>
            name.nonEmpty
          case _ =>
            true
        }
    else
      items ++ columns

  private def isStar(item: Attribute): Boolean =
    item match
      case _: AllColumns | _: AllColumnsWithModifiers =>
        true
      case SingleColumn(_, _: Wildcard, _) =>
        true
      case _ =>
        false

  private def isHidden(e: Expression): Boolean =
    e match
      case i: Identifier =>
        i.leafName.startsWith(s"${HiddenPrefix}order")
      case _ =>
        false

  /** Fail if a row over a join has two fields with one name, which a struct can't have */
  def checkFieldNames(row: JoinRow, at: SourceLocation): Unit = row
    .fieldNames
    .groupBy(_.toLowerCase)
    .collectFirst { case (_, name :: _ :: _) =>
      name
    }
    .foreach { name =>
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"The rows of each group have two fields named ${name}: give the input of the join, or " +
            "the column added after it, another name",
          at
        )
    }

  /** Whether a select item is the rows of the group: `_` or `_ as items` */
  def isRows(item: Attribute): Boolean =
    item match
      case SingleColumn(_, _: ContextInputRef, _) =>
        true
      case _ =>
        false

  /** A sort of groups by an aggregate (`group by k | order by _.count`) has no column for it */
  private def keepsOrder(s: Sort): Boolean =
    def isGrouping(r: Relation): Boolean =
      r match
        case _: GroupBy =>
          true
        case f: Filter =>
          isGrouping(f.child)
        case _ =>
          false
    !s.readsInput && (!isGrouping(s.child) || s.orderBy.forall(_.sortKey.isInstanceOf[Identifier]))

  /** The keys of `s`, with the columns that positions (`order by 1`) stand for */
  private def sortKeysOf(s: Sort): List[SortItem] = s
    .orderBy
    .map { k =>
      k.sortKey match
        case l: LongLiteral =>
          s.relationType
            .fields
            .lift(l.value.toInt - 1)
            .map(f => k.copy(sortKey = NameExpr.fromString(f.name.name, l.span)))
            .getOrElse(k)
        case _ =>
          k
    }

  private def sourceNames(r: Relation): Set[String] =
    r match
      case f: FilteringRelation =>
        sourceNames(f.child)
      case j: Join =>
        sourceNames(j.left) ++ sourceNames(j.right)
      case _ =>
        JoinInput.visibleName(r).map(_.toLowerCase).toSet

  /** The keys of `s` without the names of the tables, which a subquery around them hides */
  private def unqualified(keys: List[SortItem], s: Sort): List[SortItem] =
    val tables = sourceNames(s.child)
    keys.map { k =>
      k.copy(sortKey =
        k.sortKey
          .transformExpression {
            case DotRef(q: Identifier, column, _, _) if tables.contains(q.leafName.toLowerCase) =>
              column
          }
      )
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

  /** Whether `e` over a grouping reads the rows of the group (`_`), outside of its aggregates */
  def readsRowList(e: Expression): Boolean =
    e match
      case _: ContextInputRef =>
        true
      case _: WindowApply | _: SubQueryExpression =>
        false
      case _ if SqlGenerator.isAggregateCall(e) =>
        false
      case _ =>
        e.children.exists(readsRowList)

  /**
    * `e` over a grouping, with `rowsOf` in place of `_`, `listOf` of each column that isn't a key,
    * and `aggregateOf` of each aggregate. A function that the engine doesn't have may be an
    * aggregate of the target, so the columns that it takes stay as they are
    */
  def readGroup(
      e: Expression,
      isKey: Expression => Boolean,
      isColumn: NameExpr => Boolean,
      rowsOf: () => Expression,
      listOf: Expression => Expression,
      aggregateOf: Expression => Expression
  ): Expression =
    def read(x: Expression, variables: Set[String]): Expression =
      def go(y: Expression): Expression = read(y, variables)
      x match
        case _: ContextInputRef =>
          rowsOf()
        case _: SubQueryExpression | _: GroupingKey =>
          x
        case _: WindowApply =>
          aggregateOf(x)
        case f: FunctionApply if f.window.isDefined =>
          aggregateOf(f)
        case _ if SqlGenerator.isAggregateCall(x) =>
          aggregateOf(x)
        case _ if SqlGenerator.callsUnknownFunction(x) && !readsRowList(x) =>
          aggregateOf(x)
        case i: Identifier if variables.contains(i.leafName) =>
          i
        case _ if isKey(x) =>
          x
        case i: Identifier =>
          if isColumn(i) then
            listOf(i)
          else
            i
        case d @ DotRef(q, name, _, _) =>
          q match
            case i: Identifier
                if !variables.contains(i.leafName) && !isColumn(i) && isColumn(name) =>
              listOf(d)
            case _ =>
              d.copy(qualifier = go(q))
        case l: LambdaExpr =>
          l.copy(body = read(l.body, variables ++ l.args.map(_.leafName)))
        case f: FunctionApply =>
          val base =
            f.base match
              case d: DotRef =>
                d.copy(qualifier = go(d.qualifier))
              case other =>
                other
          val args = f.args.map(a => a.copy(value = go(a.value)))
          if (base eq f.base) && args.zip(f.args).forall((a, b) => a.value eq b.value) then
            f
          else
            f.copy(base = base, args = args)
        case _ =>
          x.mapChildExpressions(go)
      end match
    end read
    read(e, Set.empty)

  end readGroup

  /** The keys of `g` as columns, where `nameOf` names those that the query doesn't */
  def keyItems(g: GroupBy, nameOf: Expression => String): List[Attribute] = distinctKeys(g, nameOf)
    .map(k => SingleColumn(keyName(k, nameOf), k.child, NoSpan))

  private def distinctKeys(g: GroupBy, textOf: Expression => String): List[GroupingKey] = keysOf(
    g.groupingKeys
  ).distinctBy(k =>
    k.child match
      case q: QualifiedName =>
        q.fullName
      case other =>
        textOf(other)
  )

  /**
    * The keys of `g`, found by the expressions that read them above it
    *
    * @param textOf
    *   the text of an expression, which names a key without a name
    */
  class GroupKeys(g: GroupBy, textOf: Expression => String):
    private val columns  = g.child.relationType.fields.map(_.name.name.toLowerCase).toSet
    private lazy val all =
      val keys  = distinctKeys(g, textOf)
      val names = keys.map(keyName(_, textOf))
      keys
        .zip(names)
        .zipWithIndex
        .map { case ((k, name), i) =>
          val isUnique = names.count(isSame(_, name)) == 1
          Key(
            k,
            textOf(k.child),
            name,
            if isUnique then
              name
            else
              NameExpr.fromString(s"__wv_key${i + 1}")
          )
        }

    /** A key with its text, its name, and the column that has it below other operators */
    private case class Key(key: GroupingKey, text: String, name: NameExpr, column: NameExpr)

    /**
      * The keys as columns that each have a name of their own. As a [[GroupingKey]], `k` is the
      * column of the input also when another key has that name: `group by k + 1 as k, k as orig`
      */
    def columnItems: List[SingleColumn] = all.map(k => SingleColumn(k.column, k.key, NoSpan))

    /** The keys by their names, read from [[columnItems]] */
    def outputItems: List[SingleColumn] = all.map(k => SingleColumn(k.name, k.column, NoSpan))

    private def isColumn(e: Expression): Boolean =
      e match
        case i: Identifier =>
          columns.contains(i.leafName.toLowerCase)
        case _ =>
          false

    private def isSame(a: NameExpr, b: NameExpr): Boolean = a.leafName.equalsIgnoreCase(b.leafName)

    /** The column of [[columnItems]] that has the key `e`, if it is one */
    def nameOf(e: Expression): Option[NameExpr] =
      def reads(k: GroupingKey, text: String): Boolean =
        (k.child, e) match
          case (_, i: Identifier) if k.name.nonEmpty && isSame(k.name, i) =>
            true
          case (key: Identifier, i: Identifier) =>
            isSame(key, i)
          case (key: DotRef, i: Identifier) =>
            // `k` is the key `a.k` of a table a, but not the field of a column a when k is a column
            isSame(key.name, i) && !(isColumn(key.qualifier) && isColumn(i))
          case (key: Identifier, DotRef(q: Identifier, name, _, _)) =>
            isSame(key, name) && !isColumn(q)
          case (DotRef(q1: Identifier, key, _, _), DotRef(q2: Identifier, name, _, _)) =>
            isSame(q1, q2) && isSame(key, name)
          case (_, _: Identifier) =>
            false
          case _ =>
            text == textOf(e)
      all.collectFirst {
        case k if reads(k.key, k.text) =>
          k.column
      }

    /** Whether a key is the name that a select gives a column: `group by x select x = n` */
    def isSelectAlias(name: String): Boolean = all.exists { k =>
      k.key.child match
        case i: Identifier =>
          !isColumn(i) && i.leafName.equalsIgnoreCase(name)
        case _ =>
          false
    }

  end GroupKeys

  private def keyName(k: GroupingKey, textOf: Expression => String): NameExpr =
    if k.name.nonEmpty && !k.name.leafName.startsWith("<") then
      k.name
    else
      k.child match
        case i: Identifier =>
          i
        case d: DotRef =>
          d.name
        case other =>
          NameExpr.fromString(textOf(other), k.span)

  /** `items` over `g`, where a star is all that `g` returns: the keys and the rows */
  def expandStars(
      items: List[Attribute],
      g: GroupBy,
      nameOf: Expression => String
  ): List[Attribute] =
    if g.isSql || !items.exists(isStar) then
      items
    else
      expandStars(items, keyItems(g, nameOf))

  def expandStars(items: List[Attribute], keys: List[Attribute]): List[Attribute] = items.flatMap {
    case _: AllColumns | SingleColumn(_, _: Wildcard, _) =>
      keys :+
        SingleColumn(NameExpr.EmptyName, ContextInputRef(DataType.UnknownType, NoSpan), NoSpan)
    case item =>
      List(item)
  }

  /** The columns of `r` when each has a name of its own, so that a struct can list them */
  def namedColumns(r: RelationType): Option[List[String]] =
    val names = r.fields.map(_.name.name).filterNot(FileScan.isText)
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

end GroupedRows
