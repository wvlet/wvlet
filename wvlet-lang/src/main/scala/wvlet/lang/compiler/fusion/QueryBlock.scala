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

import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * A query given to model extraction
  *
  * @param name
  *   where the query comes from, e.g. `q1.sql` or `report.wv:3`
  * @param query
  *   the parsed query
  * @param file
  *   the file, when it holds this query alone
  * @param localNames
  *   the lowercase names of the models, values, and functions its file defines, which a rewrite
  *   elsewhere can't read
  * @param isSQL
  *   whether the query is SQL; otherwise Wvlet
  * @param unsupported
  *   why the query can't be rewritten on its own, if so
  */
case class QuerySource(
    name: String,
    query: Query,
    file: Option[String] = None,
    localNames: Set[String] = Set.empty,
    isSQL: Boolean = false,
    unsupported: Option[String] = None
):
  /** The query as Wvlet */
  def print: String = printed(query)

  /** Whether the query is SQL if it adds to a text, which means something else in Wvlet */
  private[fusion] def textAdditionLanguage: Option[Boolean] =
    Option.when(
      query
        .collectAllNodes
        .exists {
          case a: ArithmeticBinaryExpr =>
            WvletGenerator.isTextAddition(a)
          case _ =>
            false
        }
    )(isSQL)

  /** A plan made of this query, as Wvlet */
  def printed(plan: LogicalPlan): String = WvletGenerator(fromSQL = isSQL).print(plan)

/**
  * A table that a query block reads
  *
  * @param name
  *   the table's name, lowercase
  * @param alias
  *   the name the block's columns qualify it by, lowercase: its alias, or its leaf name
  */
case class BaseTable(name: String, alias: String)

/** A select item of a query block: its output name, when the query gives one, and value */
case class BlockItem(name: Option[String], expr: Expression):
  /** The output name, or a name derived from the value */
  def outputName(i: Int): String = name.getOrElse(BlockItem.derivedName(expr, i))

object BlockItem:
  /** A name for an unnamed item: a column's name, or a call's name and its column */
  def derivedName(e: Expression, i: Int): String =
    e match
      case n: Identifier if !n.isInstanceOf[Wildcard] =>
        n.leafName.toLowerCase
      case d: DotRef =>
        d.name.leafName.toLowerCase
      case f: FunctionApply =>
        val fn   = ExprKey.functionName(f).getOrElse("f")
        val args = f.args.map(_.value).filterNot(_.isInstanceOf[Wildcard])
        if args.isEmpty then
          s"${fn}_all"
        else if args.forall(_.isInstanceOf[Identifier]) then
          (fn :: args.map(_.asInstanceOf[Identifier].leafName.toLowerCase)).mkString("_")
        else
          s"${fn}_${i + 1}"
      case _ =>
        s"col${i + 1}"

/**
  * The aggregation of a query block
  *
  * @param keys
  *   the grouping keys; empty for an aggregation over all rows
  * @param keyNames
  *   the output name of each key
  * @param having
  *   the conjuncts of SQL's HAVING, over aggregate calls and keys
  */
case class BlockAgg(keys: List[Expression], keyNames: List[String], having: List[Expression])

/**
  * A query in the normal form that query fusion compares: tables joined by inner joins, filtered,
  * then optionally aggregated and projected. `.wv` and `.sql` queries of the same meaning reach the
  * same form: `group by ... agg ...`, `group by ... select ...`, and SQL's GROUP BY with a select
  * list are all a [[BlockAgg]] with items.
  *
  * The nodes above the block (`order by`, `limit`, `add`, ...) are its tail, which a rewrite keeps
  * as it is over the restored rows.
  *
  * @param source
  *   the query
  * @param base
  *   the joined tables, as parsed
  * @param tables
  *   the tables of `base`
  * @param joinConds
  *   the conjuncts of the joins' conditions
  * @param where
  *   the conjuncts of the filters over the joined rows
  * @param agg
  *   the aggregation, if any
  * @param items
  *   the select items, or None for all columns
  * @param itemsNode
  *   the node that computes the items (a projection or `agg`), replaced by a rewrite that reads an
  *   aggregated model
  * @param rowsNode
  *   the topmost filter over `base`, or `base`, replaced by a rewrite that reads a row model
  */
case class QueryBlock(
    source: QuerySource,
    base: Relation,
    tables: List[BaseTable],
    joinConds: List[Expression],
    where: List[Expression],
    agg: Option[BlockAgg],
    items: Option[List[BlockItem]],
    itemsNode: Option[Relation],
    rowsNode: Relation
):
  /** The aliases that qualify the block's columns */
  def aliases: Set[String] = tables.map(_.alias).toSet

  /** The tables' names, sorted: equal for blocks that read the same tables */
  def tableKey: List[String] = tables.map(_.name).sorted

  def hasJoin: Boolean = tables.size > 1

end QueryBlock

object QueryBlock:
  /**
    * The block of a query, or the reason it has none: a set operation, an outer join, a subquery in
    * its source, a file scan, or a grouping set
    */
  def of(src: QuerySource): Either[String, QueryBlock] =
    try
      Right(extract(src))
    catch
      case e: Unsupported =>
        Left(e.getMessage)

  private class Unsupported(msg: String) extends Exception(msg, null, false, false)

  private def unsupported(msg: String): Nothing = throw Unsupported(msg)

  private def extract(src: QuerySource): QueryBlock =
    src.unsupported.foreach(unsupported(_))
    val itemsNode = findItemsNode(src.query.body)
    // The node below the items, or the top of the rows when the query has no projection
    var n: Relation =
      itemsNode match
        case Some(p: Project) =>
          p.child
        case Some(a: Agg) =>
          a.child
        case Some(other) =>
          other
        case None =>
          skipTail(src.query.body)

    var having: List[Expression]       = Nil
    var groupBy: Option[GroupBy]       = None
    var items: Option[List[BlockItem]] = None

    itemsNode match
      case Some(p: Project) =>
        n match
          case Filter(g: GroupBy, cond, _) =>
            having = ExprKey.conjuncts(cond)
            groupBy = Some(g)
          case g: GroupBy =>
            groupBy = Some(g)
          case _ =>
        items = Some(p.selectItems.map(itemOf))
      case Some(a: Agg) =>
        n match
          case g: GroupBy =>
            groupBy = Some(g)
          case _ =>
        val keyItems = groupBy
          .toList
          .flatMap(_.groupingKeys)
          .map(k => BlockItem(keyName(k), k.child))
        items = Some(keyItems ++ a.aggExprs.map(itemOf))
      case _ =>

    groupBy.foreach { g =>
      if g.distinct then
        unsupported("group by distinct")
      n = g.child
    }

    val rowsNode = n
    var where    = List.empty[Expression]
    while n.isInstanceOf[Filter] do
      val f = n.asInstanceOf[Filter]
      where = ExprKey.conjuncts(f.filterExpr) ++ where
      n = f.child

    val (tables, joinConds) = baseOf(n)
    if tables.map(_.alias).distinct.size != tables.size then
      unsupported("a table read twice under one name")
    if tables.map(_.name).distinct.size != tables.size then
      unsupported("a self join")
    tables
      .find(t => src.localNames.contains(t.name))
      .foreach(t => unsupported(s"reads ${t.name}, which its file defines"))
    val aliases = tables.map(_.alias).toSet
    checkLocalNames(src, aliases)
    val aggregated =
      groupBy.isDefined || itemsNode.exists(_.isInstanceOf[Agg]) ||
        items.getOrElse(Nil).exists(i => hasAggregateCall(i.expr, aliases))

    val agg =
      if !aggregated then
        None
      else
        val keys = groupBy
          .toList
          .flatMap(_.groupingKeys)
          .map {
            case _: GroupingSets =>
              unsupported("grouping sets")
            case k =>
              val ordinal =
                k.child match
                  case d: DigitIdentifier =>
                    Some(d.unquotedValue.toInt)
                  case l: LongLiteral =>
                    Some(l.value.toInt)
                  case _ =>
                    None
              ordinal match
                case Some(o) =>
                  // SQL's GROUP BY <ordinal>
                  items
                    .flatMap(_.lift(o - 1))
                    .map(_.expr)
                    .getOrElse(unsupported(s"group by ordinal ${o}"))
                case None =>
                  if src.isSQL then
                    checkKey(k.child, items.getOrElse(Nil), aliases)
                  k.child
          }
        val keyNames = keys
          .zipWithIndex
          .map { (k, i) =>
            items
              .getOrElse(Nil)
              .find(it => it.name.isDefined && ExprKey.of(it.expr) == ExprKey.of(k))
              .flatMap(_.name)
              .getOrElse(BlockItem.derivedName(k, i))
          }
        Some(BlockAgg(keys, keyNames, having))

    QueryBlock(src, n, tables, joinConds, where, agg, items, itemsNode, rowsNode)

  end extract

  /**
    * Refuse a SQL key that is the alias of another value in the select list: engines differ on
    * whether it names that value or a column of the tables
    */
  private def checkKey(key: Expression, items: List[BlockItem], aliases: Set[String]): Unit =
    ColumnRefs
      .refOf(key, Set.empty)
      .foreach { k =>
        val isAlias = items.exists { i =>
          i.name.exists(_.equalsIgnoreCase(k.name)) && !(
            i.expr match
              case c: Identifier =>
                c.leafName.equalsIgnoreCase(k.name)
              case DotRef(q: Identifier, c, _, _) =>
                // Of several tables, more than one may have the column
                aliases == Set(q.unquotedValue.toLowerCase) && c.leafName.equalsIgnoreCase(k.name)
              case _ =>
                false
          )
        }
        if isAlias then
          unsupported(s"group by the alias ${k.name}")
      }

  /** Refuse a query that reads a value or calls a function that its file defines */
  private def checkLocalNames(src: QuerySource, aliases: Set[String]): Unit =
    if src.localNames.nonEmpty then
      val nodes = src.query.collectAllNodes
      // Names of tables, columns, and aliases
      val others = nodes
        .collect {
          case t: TableRef =>
            List(t.name)
          case a: AliasedRelation =>
            List(a.alias)
          case c: SingleColumn =>
            List(c.nameExpr)
          case a: Alias =>
            List(a.nameExpr)
          case d: DotRef if ColumnRefs.refOf(d, aliases).isDefined =>
            List(d.qualifier, d.name)
        }
        .flatten
        .flatMap(_.collectAllNodes)
      nodes.foreach {
        case i: Identifier
            if src.localNames.contains(i.unquotedValue.toLowerCase) && !others.exists(_ eq i) =>
          unsupported(s"uses ${i.unquotedValue}, which its file defines")
        case _ =>
      }

  /** The first projection or aggregation below the tail of the query, if any */
  private def findItemsNode(r: Relation): Option[Relation] =
    r match
      case p: Project =>
        Some(p)
      case a: Agg =>
        Some(a)
      case t if isTail(t) =>
        findItemsNode(t.asInstanceOf[UnaryRelation].child)
      case _ =>
        None

  /** The node below the tail of a query that has no projection */
  private def skipTail(r: Relation): Relation =
    r match
      case _: Filter =>
        r
      case t if isTail(t) =>
        skipTail(t.asInstanceOf[UnaryRelation].child)
      case _ =>
        r

  /** Nodes that only reorder, cut, or reshape the rows of the block below them */
  private def isTail(r: Relation): Boolean =
    r match
      case _: Sort | _: Limit | _: Offset | _: Distinct | _: Dedup | _: AddColumnsToRelation |
          _: ExcludeColumnsFromRelation | _: RenameColumnsFromRelation | _: ShiftColumns =>
        true
      case f: Filter =>
        // A filter over the output of a projection, as in `select ... where ...`
        findItemsNode(f.child).isDefined
      case _ =>
        false

  private def keyName(k: GroupingKey): Option[String] =
    if k.name.isEmpty then
      None
    else
      Some(k.name.leafName.toLowerCase)

  /** The select item of a parsed attribute */
  def itemOf(a: Attribute): BlockItem =
    a match
      case _: AllColumns =>
        BlockItem(None, Wildcard(NoSpan))
      case s: SingleColumn =>
        val name =
          if s.nameExpr.isEmpty then
            None
          else
            Some(s.nameExpr.leafName.toLowerCase)
        s.expr match
          case _: Wildcard =>
            BlockItem(None, s.expr)
          case _ =>
            BlockItem(name, s.expr)
      case al: Alias =>
        BlockItem(Some(al.nameExpr.leafName.toLowerCase), al.expr)
      case u: UnresolvedAttribute =>
        BlockItem(Some(u.nameExpr.leafName.toLowerCase), u.nameExpr)
      case other =>
        unsupported(s"select item ${other.nodeName}")

  /** Tables joined by inner joins, with the conjuncts of their join conditions */
  private def baseOf(r: Relation): (List[BaseTable], List[Expression]) =
    r match
      case t: TableRef =>
        (List(BaseTable(t.name.fullName.toLowerCase, t.name.leafName.toLowerCase)), Nil)
      case AliasedRelation(t: TableRef, alias, None, _) =>
        (List(BaseTable(t.name.fullName.toLowerCase, alias.leafName.toLowerCase)), Nil)
      case j: Join
          if !j.asof && (
            j.joinType == JoinType.InnerJoin || j.joinType == JoinType.ImplicitJoin ||
              j.joinType == JoinType.CrossJoin
          ) =>
        val (lt, lc) = baseOf(j.left)
        val (rt, rc) = baseOf(j.right)
        val cond     =
          j.cond match
            case JoinOn(e, _) =>
              ExprKey.conjuncts(e)
            case NoJoinCriteria =>
              Nil
            case other =>
              unsupported(s"join ${other.nodeName}")
        (lt ++ rt, lc ++ rc ++ cond)
      case j: Join =>
        unsupported(s"${j.joinType} join")
      case other =>
        unsupported(s"reading ${other.nodeName}")

  /**
    * Whether e calls an aggregate function that fusion knows over the rows of a group. `aliases`
    * are the names of the tables, as `p.max` may be a column
    */
  private def hasAggregateCall(e: Expression, aliases: Set[String]): Boolean =
    // A call over a window gives a value per row, but its arguments and window may aggregate
    def windowed(call: Expression): Boolean =
      call match
        case f: FunctionApply =>
          f.args.exists(go) || windowed(f.base)
        case d: DotRef =>
          go(d.qualifier)
        case _ =>
          false
    def go(x: Expression): Boolean =
      x match
        case _ if ColumnRefs.refOf(x, aliases).isDefined =>
          false
        case f: FunctionApply if f.window.isDefined =>
          windowed(f) || f.window.exists(go)
        case w: WindowApply =>
          windowed(w.base) || go(w.window)
        case _ =>
          isAggregateCall(x) || x.children.exists(go)
    go(e)

  end hasAggregateCall

  /**
    * The aggregate function that `e` calls, when fusion knows it ([[AggregateMask.callOf]]): sum,
    * avg, min, max, count, and count_if, as `sum(x)`, `count(distinct x)`, or `x.sum`
    */
  def aggregateCall(e: Expression): Option[(String, List[Expression])] = AggregateMask
    .callOf(e)
    .map(c => (c.name, c.args))

  def isAggregateCall(e: Expression): Boolean = aggregateCall(e).isDefined

  /** Any function call: an unknown one may be an aggregate */
  def isCall(e: Expression): Boolean =
    e match
      case _: FunctionApply | _: WindowApply =>
        true
      case _ =>
        false

end QueryBlock
