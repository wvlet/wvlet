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
package wvlet.lang.compiler.pipeline

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.analyzer.AggregationFunctions
import wvlet.lang.compiler.parser.WvletParser
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/** How a column of an aggregation's rows merges with the rows an insert-only change aggregates */
enum MergeKind:
  /** A group key, equal in both */
  case Key

  /** count, count_if, and sum: added, NULL counting as no value */
  case Sum

  /** min: the smaller non-NULL value */
  case Min

  /** max: the larger non-NULL value */
  case Max

/**
  * A model whose query ends in a key-local operator: an aggregation, whose rows of a group depend
  * only on the input rows of that group, `distinct`, whose rows are their own keys, or window
  * functions, whose values depend only on the input rows of their partition, followed by filters
  * and projections that keep the key columns (`formal/WvletFormal/Incremental/ Aggregate.lean`).
  * Its change is the operator's rows of the keys whose input rows changed, recomputed from the
  * current sources, minus the model's stored rows of those keys. With an insert-only change and
  * aggregates that all merge, the stored rows are merged with the aggregates of the inserted rows
  * instead, without rereading the sources
  *
  * @param input
  *   The operator's input, a query with a delta rule
  * @param keyed
  *   The operator's input with the key of each row as its first columns: its delta terms give the
  *   keys of the changed input rows
  * @param keyNames
  *   The output columns holding the keys, in key order. Empty for an aggregation without `group
  *   by`, whose one row changes with any change
  * @param merges
  *   How each output column merges, when the model's query is the aggregation itself and every
  *   aggregate merges
  * @param keepsRows
  *   Whether the operator gives a row for each input row, as window functions do, so that a
  *   declared primary key is the key of those rows rather than of the groups
  */
case class KeyedDelta(
    input: Relation,
    keyed: Relation,
    keyNames: List[String],
    merges: Option[List[MergeKind]],
    keepsRows: Boolean = false
):
  def keyCount: Int = keyNames.size

object KeyedDelta:

  /**
    * The key-local operator `body` ends in, if any, or why it has no delta rule: an operator over
    * it that doesn't keep its keys, or keys the output doesn't hold
    */
  def of(body: Relation): Option[Either[String, KeyedDelta]] =
    // `post`: whether operators run over the key-local one, so its rows aren't the model's rows
    def find(r: Relation, post: Boolean): Option[Either[String, KeyedDelta]] =
      r match
        case w @ (_: Query | _: BracedRelation | _: NamedRelation) =>
          find(w.asInstanceOf[UnaryRelation].child, post)
        // The name of a subquery or an inlined CTE changes neither its rows nor its columns
        case a: AliasedRelation if a.columnNames.isEmpty =>
          find(a.child, post)
        case Agg(g: GroupBy, keys, aggExprs, _) =>
          Some(aggregation(g, g.child, keys, keys ++ aggExprs, post))
        case Project(g: GroupBy, items, _) =>
          Some(sqlAggregation(g, g.child, items, post))
        // SQL's `having`: a filter of the groups under the projection of their aggregates
        case Project(f @ Filter(g: GroupBy, cond, _), items, _) =>
          Some(
            IncrementalDelta
              .exprRule(cond, allowAggregates = true)
              .toLeft(())
              .flatMap(_ => sqlAggregation(g, g.child, items, post = true))
          )
        case p: Project if windowsOf(p.selectItems).nonEmpty =>
          Some(windowed(p.child, p.selectItems, p.span))
        case a: AddColumnsToRelation if windowsOf(a.newColumns).nonEmpty =>
          Some(windowed(a.child, a.selectItems, a.span))
        // `select ... group by` in Wvlet: the projection's items are the aggregation's
        case g @ GroupBy(p: Project, _, _, _, _, _) if p.selectItems.exists(isAggregate) =>
          Some(sqlAggregation(g, p.child, p.selectItems, post))
        case p: Project if p.selectItems.exists(isAggregate) =>
          // An aggregation without `group by`: one group
          Some(merges(Nil, p.selectItems, post).map(KeyedDelta(p.child, p.child, Nil, _)))
        case d @ Distinct(p: Project, _) =>
          Some(distinct(p))
        case d: Dedup =>
          Some(distinct(d.child))
        case f: Filter =>
          find(f.child, post = true).map(
            _.flatMap { k =>
              // Aggregates in a filter over the aggregation (`having`) read the group's rows only
              IncrementalDelta
                .exprRule(f.filterExpr, allowAggregates = true)
                .toLeft(k.copy(merges = None))
            }
          )
        case p: Project =>
          find(p.child, post = true).map(_.flatMap(k => keepsKeys(k, p.child, p.selectItems)))
        case a: AddColumnsToRelation =>
          find(a.child, post = true).map(
            _.flatMap { k =>
              if a.newColumns.exists(c => k.keyNames.contains(c.nameExpr.leafName)) then
                Left("a projection that drops or changes group keys")
              else
                a.newColumns
                  .flatMap(IncrementalDelta.exprRule(_))
                  .headOption
                  .toLeft(k.copy(merges = None))
            }
          )
        case _ =>
          None

    find(body, post = false)

  end of

  /**
    * Whether a declared primary key of a model of `body` is checked, and its changes applied by
    * that key: not when the model's rows are those of an aggregation or `distinct`
    */
  def usesDeclaredKey(body: Relation): Boolean =
    of(body) match
      case None =>
        true
      case Some(Right(k)) =>
        k.keepsRows
      case Some(Left(_)) =>
        var windows = false
        body.traverseExpressions { case _: Window =>
          windows = true
        }
        windows

  private def keyColumn(i: Int): String = s"__wvlet_key_${i}"

  private def isAggregate(a: Attribute): Boolean =
    var found = false
    a.traverseExpressions {
      case e if AggregationFunctions.operandsOf(e).isDefined =>
        found = true
      case s: InterpolatedString if aggregateCall(s).nonEmpty =>
        found = true
    }
    found

  private def sqlAggregation(
      g: GroupBy,
      input: Relation,
      items: List[Attribute],
      post: Boolean
  ): Either[String, KeyedDelta] = sqlKeys(g, items).flatMap(keys =>
    aggregation(g, input, keys, items, post)
  )

  private def aggregation(
      g: GroupBy,
      input: Relation,
      keys: List[Attribute],
      items: List[Attribute],
      post: Boolean
  ): Either[String, KeyedDelta] =
    if g.groupingKeys.exists(k => !k.isInstanceOf[UnresolvedGroupingKey]) then
      Left("grouping sets")
    else if keys.size != g.groupingKeys.size then
      Left("aggregation")
    else
      val keyed = withKeys(input, g.groupingKeys.map(_.child), g.span)
      val names = keys.map(outputName)
      if names.exists(_.isEmpty) || names.distinct.size != names.size then
        Left("aggregation")
      else
        merges(keys, items, post).map(m => KeyedDelta(input, keyed, names, m))

  // The name of an output column: its alias, or the text of the column it reads, e.g. `t.x`
  private def outputName(a: Attribute): String =
    def textOf(e: Expression): String =
      e match
        case g: GroupingKey =>
          textOf(g.child)
        case n: NameExpr if !n.isEmpty =>
          n.fullName
        case _ =>
          ""
    if !a.nameExpr.isEmpty then
      a.nameExpr.leafName
    else
      a match
        case s: SingleColumn =>
          textOf(s.expr)
        case _ =>
          ""

  // The output columns of a SQL aggregation's group keys: a select item reading the key's column
  private def sqlKeys(g: GroupBy, items: List[Attribute]): Either[String, List[Attribute]] =
    val found = g
      .groupingKeys
      .map { k =>
        columnName(k.child).flatMap { name =>
          items.find {
            case s: SingleColumn =>
              columnName(s.expr).contains(name) && s.nameExpr.leafName == name
            case _ =>
              false
          }
        }
      }
    if found.forall(_.isDefined) then
      Right(found.flatten)
    else
      Left("aggregation without its group keys in the output")

  private def columnName(e: Expression): Option[String] =
    e match
      case i: Identifier if !i.isInstanceOf[Wildcard] =>
        Some(i.leafName)
      case d: DotRef =>
        Some(d.name.leafName)
      case s: SingleColumn =>
        columnName(s.expr)
      case _ =>
        None

  // The windows of the window functions in `items`
  private def windowsOf(items: List[Attribute]): List[Window] =
    val windows = List.newBuilder[Window]
    items.foreach(
      _.traverseExpressions { case w: Window =>
        windows += w
      }
    )
    windows.result()

  /**
    * A projection with window functions, keyed by the columns that every window is partitioned by
    * and that the projection keeps: each partition lies in one group of those columns
    */
  private def windowed(
      input: Relation,
      items: List[Attribute],
      span: Span
  ): Either[String, KeyedDelta] =
    val fields                                  = input.relationType.fields.map(_.name.name)
    def columnOf(e: Expression): Option[String] =
      e match
        case i: Identifier if !i.isInstanceOf[Wildcard] =>
          Some(i.leafName)
        // Not a field of a struct column
        case d @ DotRef(q: Identifier, _, _, _)
            if LeftJoinRestriction.isNamed(input, q.leafName) &&
              !LeftJoinRestriction.hasField(input, q.leafName) =>
          Some(d.name.leafName)
        case p: ParenthesizedExpression =>
          columnOf(p.child)
        case _ =>
          None
    // An item without an alias has the name of the column it reads, as in `select t.x`
    def nameOf(s: SingleColumn): Option[String] =
      if s.nameExpr.isEmpty then
        columnOf(s.expr)
      else
        Some(s.nameExpr.leafName)
    // Whether the projection gives the column that `key` reads under its own name. Another input
    // column of that name would make it a different one
    def kept(name: String, key: Expression): Boolean =
      fields.count(_.equalsIgnoreCase(name)) <= 1 && {
        val explicitly = items.collect {
          case s: SingleColumn if nameOf(s).exists(_.equalsIgnoreCase(name)) =>
            s
        }
        val byWildcard = items.exists(_.isInstanceOf[AllColumns]) && fields.contains(name)
        explicitly match
          case Nil =>
            byWildcard
          case s :: Nil =>
            !byWildcard && columnOf(s.expr).contains(name)
          case _ =>
            false
      }
    val partitions = windowsOf(items).map(_.partitionBy.flatMap(e => columnOf(e).map(_ -> e)).toMap)
    val keys       = partitions
      .headOption
      .toList
      .flatMap(_.toList)
      .filter((name, e) => partitions.forall(_.contains(name)) && kept(name, e))
      .sortBy(_._1)
    items.flatMap(IncrementalDelta.exprRule(_, allowWindows = true)).headOption match
      case Some(reason) =>
        Left(reason)
      case None if partitions.exists(_.isEmpty) =>
        Left("a window function")
      case None if keys.isEmpty =>
        Left("a window function without its partition keys in the output")
      case None =>
        Right(
          KeyedDelta(
            input,
            withKeys(input, keys.map(_._2), span),
            keys.map(_._1),
            None,
            keepsRows = true
          )
        )

  end windowed

  // `input` with the values of `keys` as its first columns
  private def withKeys(input: Relation, keys: List[Expression], span: Span): Relation = Project(
    input,
    keys
      .zipWithIndex
      .map((k, i) => SingleColumn(NameExpr.fromString(keyColumn(i), span), k, span)) :+
      AllColumns(Wildcard(span), None, span),
    span
  )

  private def distinct(input: Relation): Either[String, KeyedDelta] =
    val names = input.relationType.fields.map(_.name.name)
    if names.isEmpty || names.exists(_.isEmpty) || names.distinct.size != names.size then
      Left("distinct")
    else
      Right(KeyedDelta(input, input, names, None))

  // The aggregates' merges, when the aggregation's rows are the model's and every aggregate merges
  private def merges(
      keys: List[Attribute],
      items: List[Attribute],
      post: Boolean
  ): Either[String, Option[List[MergeKind]]] =
    items.flatMap(IncrementalDelta.exprRule(_, allowAggregates = true)).headOption match
      case Some(reason) =>
        Left(reason)
      case None =>
        val kinds = items.map { a =>
          if keys.contains(a) then
            Some(MergeKind.Key)
          else
            a match
              case s: SingleColumn =>
                mergeOf(s.expr)
              case _ =>
                None
        }
        Right(Option.when(!post && kinds.forall(_.isDefined))(kinds.flatten))

  private val mergeable = Map(
    "count"    -> MergeKind.Sum,
    "count_if" -> MergeKind.Sum,
    "sum"      -> MergeKind.Sum,
    "min"      -> MergeKind.Min,
    "max"      -> MergeKind.Max
  )

  private def mergeOf(e: Expression): Option[MergeKind] =
    e match
      case f: FunctionApply
          if f.window.isEmpty && f.filter.isEmpty && f.args.forall(a => !a.isDistinct) =>
        f.base match
          case i: Identifier =>
            mergeable.get(i.leafName.toLowerCase)
          case _ =>
            None
      case s: InterpolatedString =>
        aggregateCall(s).flatMap(mergeable.get)
      case _ =>
        None

  // The function of an aggregate call template with one operand, e.g. sql"sum(${x})"
  private val callTemplate = "(?i)^\\s*([a-z_]+)\\($".r

  private def aggregateCall(s: InterpolatedString): Option[String] =
    s.parts match
      case List(StringPart(open, _), _, StringPart(close, _)) if close.trim == ")" =>
        callTemplate
          .findFirstMatchIn(open)
          .map(_.group(1).toLowerCase)
          .filter(AggregationFunctions.isAggregateCall)
      case _ =>
        None

  // A projection over the key-local operator keeps each key column as it is
  private def keepsKeys(
      k: KeyedDelta,
      input: Relation,
      items: List[Attribute]
  ): Either[String, KeyedDelta] =
    val names                                 = k.keyNames.toSet
    def isStructField(e: Expression): Boolean =
      e match
        case DotRef(q: Identifier, _, _, _) =>
          LeftJoinRestriction.hasField(input, q.leafName)
        case _: DotRef =>
          true
        case _ =>
          false
    val kept = items.forall {
      case s: SingleColumn if names.contains(s.nameExpr.leafName) =>
        columnName(s.expr).contains(s.nameExpr.leafName) && !isStructField(s.expr)
      case _: SingleColumn =>
        true
      case _ =>
        false
    }
    val out = items.collect { case s: SingleColumn =>
      s.nameExpr.leafName
    }
    if kept && k.keyNames.forall(out.contains) then
      items.flatMap(IncrementalDelta.exprRule(_)).headOption.toLeft(k.copy(merges = None))
    else
      Left("a projection that drops or changes group keys")

  /**
    * The filter of the model's rows whose key is one of the rows of table `keys` (columns
    * `__wvlet_key_<i>`), matching NULL keys too, or None for a model without keys. Column `i`
    * matches NULL when a key has NULL there (`nullKeys`), and the table's values when a key has a
    * value there (`valueKeys`). Each column is matched separately, and columns named by a qualified
    * reference aren't, so the filter can match more rows than the keys: its result is filtered by
    * key again. The keys repeat a column's values (one per key, however few distinct ones there
    * are), so each `in` reads them once each: a join walks every copy for every row
    */
  def keyFilter(
      keyNames: List[String],
      keys: String,
      nullKeys: Set[Int],
      valueKeys: Set[Int],
      span: Span
  ): Option[Expression] =
    val conds = keyNames
      .zipWithIndex
      // A column named by a qualified reference, e.g. `t.x`, isn't filtered here
      .filterNot((name, _) => name.contains('.'))
      .map { (name, i) =>
        val col = UnquotedIdentifier(name, span)
        val in  =
          Option.when(valueKeys.contains(i)) {
            InRelation(
              col,
              Dedup(
                Project(
                  TableRef(DoubleQuotedIdentifier(keys, span), span),
                  List(
                    SingleColumn(
                      NameExpr.fromString(keyColumn(i), span),
                      UnquotedIdentifier(keyColumn(i), span),
                      span
                    )
                  ),
                  span
                ),
                span
              ),
              span
            )
          }
        val isNull = Option.when(nullKeys.contains(i))(IsNull(col, span))
        (in, isNull) match
          case (Some(a), Some(b)) =>
            Or(a, b, span)
          case (Some(a), None) =>
            a
          case (None, Some(b)) =>
            b
          case (None, None) =>
            FalseLiteral(span)
      }
    conds.reduceOption((a, b) => And(a, b, span))

  end keyFilter

  /** A query of one key of table `name` that has more than one row, over columns `keyNames` */
  def repeatedKey(keyNames: List[String], name: String, span: Span): Relation =
    // Placeholders keep the names out of the text, so no name needs quoting
    val names = keyNames.zipWithIndex.map((n, i) => keyColumn(i) -> n).toMap
    val cols  = names.keys.toList.sorted.mkString(", ")
    val text  =
      s"""from __wvlet_keyed
         |group by ${cols}
         |select ${cols}, count(*) as __wvlet_rows
         |where __wvlet_rows > 1
         |select ${cols}
         |limit 1""".stripMargin
    val parsed = WvletParser(CompilationUnit.fromWvletString(text)).parse()
    parsed
      .children
      .collectFirst { case q: Query =>
        q.body
      }
      .getOrElse(throw StatusCode.UNEXPECTED_STATE.newException(s"Can't parse ${text}"))
      .transformUp {
        case t: TableRef if t.name.leafName == "__wvlet_keyed" =>
          scanOf(name, span)
      }
      .transformUpExpressions {
        case UnquotedIdentifier(n, sp) if names.contains(n) =>
          UnquotedIdentifier(names(n), sp)
      }
      .asInstanceOf[Relation]

  /** The rows of `r` the filter matches, or all of them without a filter */
  def filtered(r: Relation, filter: Option[Expression]): Relation =
    filter.fold(r)(f => Filter(r, f, r.span))

  /** A scan of table `name` */
  def scanOf(name: String, span: Span): Relation = TableRef(
    DoubleQuotedIdentifier(name, span),
    span
  )

  /** The name of the `i`-th key column of the keys table */
  def keyColumnName(i: Int): String = keyColumn(i)

end KeyedDelta
