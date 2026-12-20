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
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.fusion.ColumnRefs.ident
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.collection.mutable

/** How a fused model shares the work of its queries */
enum FusionKind:
  /** The model aggregates once for all queries, by the same keys, with masked aggregates */
  case Aggregate

  /** The model joins and filters once; each query aggregates or projects its own rows */
  case Rows

/**
  * A query of a fused model, rewritten to read the model
  *
  * @param block
  *   the query's block
  * @param rewritten
  *   the query reading the model: `from <model> | where <restore filter> | ...`
  */
case class FusedQuery(block: QueryBlock, rewritten: Query)

/**
  * A model that computes the shared work of several queries
  *
  * @param name
  *   the model's name
  * @param kind
  *   aggregate or row fusion
  * @param body
  *   the model's query
  * @param queries
  *   the queries rewritten to read it
  * @param warnings
  *   what to check before adopting the model
  * @param leftOut
  *   the queries considered but left out, by source name, with the reason
  */
case class FusedModel(
    name: String,
    kind: FusionKind,
    body: Query,
    queries: List[FusedQuery],
    warnings: List[String],
    leftOut: List[(String, String)] = Nil
):
  /** The model definition */
  def modelDef: ModelDef = ModelDef(TableName(name), Nil, None, body, NoSpan)

/**
  * Query fusion (Bruno et al., "Computation Reuse via Fusion in Amazon Athena", ICDE 2022): queries
  * that read the same tables with different filters, columns, or aggregates are computed by one
  * shared plan, and each query is restored from it by a compensating filter and projection.
  *
  * For blocks Q1..Qn whose filters share the conjuncts C and differ in the rest W1..Wn:
  *
  *   - The shared plan filters by `C and (W1 or ... or Wn)`, or by C alone when some Wi is empty.
  *   - Aggregate fusion (equal grouping keys): each aggregate of Qi is masked by Wi (`sum(x)`
  *     becomes `sum(if Wi then x else null)`, `count(*)` becomes `count_if(Wi)`), and a grouped Qi
  *     gets a count `count_if(Wi)`, whose being positive restores the groups Qi had: a masked
  *     aggregate would otherwise return groups that only the other queries' rows formed.
  *   - Row fusion: the plan outputs the columns all queries read and a flag `Wi` per query; Qi
  *     reads the rows where its flag is true and computes its own items from them.
  *
  * A `where` drops the rows whose flag is NULL, as the original filter did, so three-valued logic
  * is kept. Blocks must read the same tables, joined on the same conditions; aliases are matched by
  * table name. Volatile calls and subqueries never fuse.
  */
object QueryFusion:
  private class Refused(msg: String) extends Exception(msg, null, false, false)

  /** An item whose value masking would change: its query is left out of the model */
  private class Unmaskable(msg: String) extends Refused(msg)

  private def refuse(msg: String): Nothing = throw Refused(msg)

  /**
    * A block whose qualifiers are renamed to those of a reference block (`aliasMap`), with its
    * filters split into the conjuncts that join tables and the rest
    */
  private case class Member(
      block: QueryBlock,
      label: String,
      aliasMap: Map[String, String],
      joins: List[Expression],
      filters: List[Expression]
  ):
    /**
      * `e` over the reference block's names: qualifiers renamed by `aliasMap`, or dropped when the
      * block reads one table, where `x.a` and `a` are the same column
      */
    def canon(e: Expression): Expression =
      if block.hasJoin then
        ColumnRefs.requalify(e, block.aliases, aliasMap)
      else
        ColumnRefs.map(e, block.aliases) {
          case ColumnRef(Some(_), n) =>
            Some(ident(n))
          case _ =>
            None
        }

    def key(e: Expression): String = ExprKey.of(canon(e)).getOrElse(refuse("a volatile call"))

    def joinKeys: Set[String] = joins.map(key).toSet

  /** The members of `blocks`, aligned to the first, which reads the same tables */
  private def members(blocks: List[QueryBlock], labels: List[String]): List[Member] = blocks
    .zip(labels)
    .map((b, label) => member(b, blocks.head, label))

  private def member(b: QueryBlock, ref: QueryBlock, label: String): Member =
    val aliasMap = b.tables.map(t => t.alias -> ref.tables.find(_.name == t.name).get.alias).toMap
    // A conjunct of the filter over two tables joins them, as a join condition does
    val (joinFilters, filters) = b
      .where
      .partition(c =>
        b.hasJoin && ColumnRefs.collect(c, b.aliases).flatMap(_.qualifier).distinct.size > 1
      )
    Member(b, label, aliasMap, b.joinConds ++ joinFilters, filters)

  /**
    * The grouping keys of `b`, as keys over the aliases of `ref`, a block of the same tables; None
    * when a key has no key (a volatile call) or b doesn't aggregate
    */
  def groupingKeySet(b: QueryBlock, ref: QueryBlock): Option[Set[String]] =
    try
      val m = member(b, ref, "")
      b.agg.map(_.keys.map(m.key).toSet)
    catch
      case _: Refused | _: ColumnRefs.Opaque =>
        None

  /** The join conditions of `b`, as keys over the aliases of `ref`, a block of the same tables */
  def joinKeySet(b: QueryBlock, ref: QueryBlock): Option[Set[String]] =
    try
      Some(member(b, ref, "").joinKeys)
    catch
      case _: Refused | _: ColumnRefs.Opaque =>
        None

  /** Why `b` can't take part in row fusion, if it can't */
  def rowsRefusal(b: QueryBlock): Option[String] =
    try
      refsAbove(b)
      None
    catch
      case e: Refused =>
        Some(e.getMessage)
      case e: ColumnRefs.Opaque =>
        Some(e.getMessage)

  /**
    * Fuse aggregating blocks with equal grouping keys into one aggregated model. Blocks whose items
    * can't be masked (an unknown function over a non-key column) are left out of the model
    */
  def fuseAggregates(
      name: String,
      blocks: List[QueryBlock],
      labels: List[String]
  ): Either[String, FusedModel] =
    try
      val ms0       = members(blocks, labels)
      val ref       = ms0.head
      val keyExprs  = ref.block.agg.get.keys.map(ref.canon)
      val keyKeys   = keyExprs.map(ref.key)
      val scalarAgg = keyExprs.isEmpty
      ms0.foreach { m =>
        if m.joinKeys != ref.joinKeys then
          refuse("different join conditions")
        if m.block.agg.get.keys.map(m.key).toSet != keyKeys.toSet then
          refuse("different grouping keys")
      }
      val (common, residuals) = splitFilters(ms0)

      // The model's columns: the keys, then each query's masked items
      val names   = mutable.LinkedHashSet.empty[String]
      val columns = mutable.LinkedHashMap.empty[String, (String, Expression)]
      def uniqueName(base: String): String =
        var n = base
        var i = 2
        while names.contains(n) do
          n = s"${base}_${i}"
          i += 1
        names += n
        n
      val keyNames = keyExprs.zip(ref.block.agg.get.keyNames).map((_, n) => uniqueName(n))
      def column(e: Expression, preferred: String): String =
        val k = ExprKey.of(e).getOrElse(refuse("a volatile call"))
        columns.getOrElseUpdate(k, (uniqueName(preferred), e))._1

      val restores = List.newBuilder[(Member, Expression, List[Attribute])]
      val leftOut  = List.newBuilder[(String, String)]
      ms0
        .zip(residuals)
        .foreach { (m, w) =>
          val mask                       = ExprKey.andAll(w.map(m.canon))
          val keyIndex: Map[String, Int] = m.block.agg.get.keys.map(m.key).zipWithIndex.toMap
          val savedNames                 = names.clone()
          val savedColumns               = columns.clone()
          try
            checkTail(m.block)
            val outputs = m
              .block
              .items
              .get
              .zipWithIndex
              .map { (item, i) =>
                if item.expr.isInstanceOf[Wildcard] then
                  refuse("select *")
                val target =
                  ExprKey.of(m.canon(item.expr)).flatMap(keyIndex.get) match
                    case Some(ki) =>
                      keyNames(keyKeys.indexOf(m.key(m.block.agg.get.keys(ki))))
                    case None =>
                      column(masked(m, item.expr, mask, keyIndex.keySet), item.outputName(i))
                (item, i, target)
              }
            val having  = m.block.agg.get.having.map(h => masked(m, h, mask, keyIndex.keySet))
            val restore = List.newBuilder[Expression]
            if mask.isDefined && !scalarAgg then
              val rows = column(countIf(mask.get), s"rows_${m.label}")
              restore += GreaterThan(ident(rows), LongLiteral(0, "0", NoSpan), NoSpan)
            ExprKey
              .andAll(having)
              .foreach { h =>
                restore += ident(column(h, s"having_${m.label}"))
              }
            val items = outputs.map { (item, i, target) =>
              // An unnamed item takes the model column's unique name
              SingleColumn(ident(item.name.getOrElse(target)), ident(target), NoSpan): Attribute
            }
            restores += ((m, ExprKey.andAll(restore.result()).orNull, items))
          catch
            case e @ (_: ColumnRefs.Opaque | _: Unmaskable) =>
              leftOut += m.block.source.name -> s"unsupported: ${e.getMessage}"
              // Left out, with the columns it added: the model serves the other queries
              names.clear()
              names ++= savedNames
              columns.clear()
              columns ++= savedColumns
          end try
        }

      val used = restores.result()
      if used.size < 2 then
        Left("fewer than two queries can share the aggregation")
      else
        val usedResiduals = used.map(u => residuals(ms0.indexOf(u._1)))
        val where         = sharedFilter(ref, common, usedResiduals, used.map(_._1))
        val input         = filtered(ref.block.base, where)
        val grouped       =
          if scalarAgg then
            input
          else
            GroupBy(
              input,
              keyExprs.map(k => UnresolvedGroupingKey(NameExpr.EmptyName, k, NoSpan)),
              NoSpan
            )
        val keyItems = keyExprs.zip(keyNames).map((k, n) => SingleColumn(ident(n), k, NoSpan))
        val aggItems = columns.values.map((n, e) => SingleColumn(ident(n), e, NoSpan)).toList
        // Keys go in the select so they carry their names: `group by` prints only expressions
        val body =
          if scalarAgg then
            Query(Agg(grouped, Nil, aggItems, NoSpan), NoSpan)
          else
            Query(Project(grouped, keyItems ++ aggItems, NoSpan), NoSpan)
        val queries = used.map { (m, restore, items) =>
          val src: Relation = TableRef(ident(name), NoSpan)
          val restored      = Project(filtered(src, Option(restore)), items, NoSpan)
          FusedQuery(m.block, replace(m.block.source.query, m.block.itemsNode.get, restored))
        }
        Right(FusedModel(name, FusionKind.Aggregate, body, queries, Nil, leftOut.result()))
      end if
    catch
      case e: Refused =>
        Left(e.getMessage)
      case e: ColumnRefs.Opaque =>
        Left(e.getMessage)

  /**
    * Fuse blocks over the same joined tables into one model of their rows: the columns they read
    * and a flag per query for its filter
    */
  def fuseRows(
      name: String,
      blocks: List[QueryBlock],
      labels: List[String]
  ): Either[String, FusedModel] =
    try
      val ms  = members(blocks, labels)
      val ref = ms.head
      ms.foreach { m =>
        if m.joinKeys != ref.joinKeys then
          refuse("different join conditions")
      }
      val (common, residuals) = splitFilters(ms)

      // Columns by their canonical reference, named by their name unless two share it
      val columns                        = mutable.LinkedHashMap.empty[ColumnRef, String]
      val names                          = mutable.HashSet.empty[String]
      def columnOf(r: ColumnRef): String = columns.getOrElseUpdate(
        r, {
          var n = r.name
          if names.contains(n) then
            n = r.qualifier.map(q => s"${q}_${r.name}").getOrElse(n)
          var i = 2
          val b = n
          while names.contains(n) do
            n = s"${b}_${i}"
            i += 1
          names += n
          n
        }
      )
      def canonRef(m: Member, r: ColumnRef): ColumnRef = r.copy(qualifier =
        r.qualifier.map(m.aliasMap)
      )

      val flags = ms
        .zip(residuals)
        .map { (m, w) =>
          ExprKey.andAll(w.map(m.canon)).map(f => (s"in_${m.label}", f))
        }
      flags.flatten.foreach((n, _) => names += n)

      val rewrites = ms
        .zip(flags)
        .map { (m, flag) =>
          refsAbove(m.block).foreach(r => columnOf(canonRef(m, r)))
          val src: Relation = TableRef(ident(name), NoSpan)
          val rows          = filtered(src, flag.map((n, _) => ident(n)))
          val rewritten     =
            rewriteAbove(m.block, rows) { r =>
              Some(ident(columnOf(canonRef(m, r))))
            }
          FusedQuery(m.block, rewritten)
        }

      val where = sharedFilter(ref, common, residuals, ms)
      val items =
        columns
          .toList
          .map { (r, n) =>
            val e: Expression =
              r.qualifier match
                case Some(q) =>
                  DotRef(ident(q), ident(r.name), DataType.UnknownType, NoSpan)
                case None =>
                  ident(r.name)
            SingleColumn(ident(n), e, NoSpan)
          } ++ flags.flatten.map((n, f) => SingleColumn(ident(n), f, NoSpan))
      val body     = Query(Project(filtered(ref.block.base, where), items, NoSpan), NoSpan)
      val warnings =
        if where.isEmpty then
          List("the model has no filter: it holds every joined row")
        else
          Nil
      Right(FusedModel(name, FusionKind.Rows, body, rewrites, warnings))
    catch
      case e: Refused =>
        Left(e.getMessage)
      case e: ColumnRefs.Opaque =>
        Left(e.getMessage)

  /**
    * Refuse a block whose nodes above its items read anything but its output columns, such as SQL's
    * `order by sum(x.b)`: the model has no input columns to read
    */
  private def checkTail(b: QueryBlock): Unit =
    val outputs                  = b.items.get.zipWithIndex.map((it, i) => it.outputName(i)).toSet
    def go(p: LogicalPlan): Unit =
      if !b.itemsNode.exists(_ eq p) then
        p.childExpressions
          .foreach { e =>
            ColumnRefs
              .collect(e, b.aliases)
              .foreach { r =>
                if r.qualifier.isDefined || !outputs.contains(r.name) then
                  throw Unmaskable(s"${p.nodeName} reads input column ${r}")
              }
          }
        p.children.foreach(go)
    go(b.source.query.body)

  /** The filter conjuncts all members share (as the first member writes them), and each rest */
  private def splitFilters(ms: List[Member]): (List[Expression], List[List[Expression]]) =
    val keySets   = ms.map(m => m.filters.map(m.key).toSet)
    val commonSet = keySets.reduce(_ intersect _)
    val ref       = ms.head
    val common    = ref.filters.filter(f => commonSet.contains(ref.key(f)))
    val residuals = ms.map(m => m.filters.filterNot(f => commonSet.contains(m.key(f))))
    (common, residuals)

  /**
    * The model's filter: the first member's join conjuncts that its joins don't state, the common
    * conjuncts, and the disjunction of the members' rests, unless one has none
    */
  private def sharedFilter(
      ref: Member,
      common: List[Expression],
      residuals: List[List[Expression]],
      ms: List[Member]
  ): Option[Expression] =
    val joinFilters = ref.joins.drop(ref.block.joinConds.size)
    val disjunction =
      if residuals.exists(_.isEmpty) then
        None
      else
        val ors = ms.zip(residuals).map((m, w) => paren(ExprKey.andAll(w.map(m.canon)).get))
        Some(paren(ors.reduce((a, b) => Or(a, b, NoSpan))))
    ExprKey.andAll(joinFilters ++ common ++ disjunction.toList)

  private def paren(e: Expression): Expression =
    e match
      case _: And | _: Or =>
        ParenthesizedExpression(e, NoSpan)
      case _ =>
        e

  private def filtered(r: Relation, cond: Option[Expression]): Relation = cond
    .map(c => Filter(r, c, NoSpan))
    .getOrElse(r)

  private def countIf(cond: Expression): Expression = FunctionApply(
    ident("count_if"),
    List(FunctionArg(None, cond, span = NoSpan)),
    None,
    span = NoSpan
  )

  /**
    * An item of `m` over the model's input: its known aggregate calls masked by `mask`, if any.
    * Refused ("unmaskable") when masking would change a value it can't see into: a column outside
    * an aggregate that isn't a grouping key, or an unknown function, which may be an aggregate
    */
  private def masked(
      m: Member,
      e: Expression,
      mask: Option[Expression],
      keys: Set[String]
  ): Expression =
    val c = m.canon(e)
    mask match
      case None =>
        c
      case Some(w) =>
        def go(x: Expression): Expression =
          if ExprKey.of(x).exists(keys.contains) then
            x
          else
            QueryBlock.aggregateCall(x) match
              case Some((fn, args)) =>
                maskCall(fn, args, w)
              case None =>
                x match
                  case _ if ColumnRefs.refOf(x, m.block.aliases).isDefined =>
                    throw Unmaskable("a column outside an aggregate")
                  case _ if QueryBlock.isCall(x) =>
                    throw Unmaskable("an unknown function")
                  case _: LambdaExpr =>
                    throw Unmaskable("a lambda")
                  case _ =>
                    x.mapChildExpressions(go)
        go(c)

  private def maskCall(fn: String, args: List[Expression], w: Expression): Expression =
    def call(name: String, arg: Expression): Expression = FunctionApply(
      ident(name),
      List(FunctionArg(None, arg, span = NoSpan)),
      None,
      span = NoSpan
    )
    (fn, args) match
      case ("count", Nil) | ("count", List(_: Wildcard)) | ("count", List(_: ContextInputRef)) =>
        countIf(w)
      case ("count_if", List(c)) =>
        call("count_if", And(paren(c), paren(w), NoSpan))
      case (_, List(x)) =>
        call(fn, IfExpr(w, x, NullLiteral(NoSpan), NoSpan))
      case _ =>
        throw Unmaskable(s"${fn} with ${args.size} arguments")

  /**
    * Columns read above the block's rows: by its items, keys, and HAVING, and the qualified ones of
    * nodes above the items (SQL's ORDER BY), where a bare name is an output column
    */
  private def refsAbove(b: QueryBlock): List[ColumnRef] =
    b.items match
      case None =>
        refuse("no select over joined tables")
      case Some(items) if items.exists(_.expr.isInstanceOf[Wildcard]) =>
        refuse("select * over joined tables")
      case _ =>
    val refs = List.newBuilder[ColumnRef]
    walkAbove(b) { node =>
      val below = isBetweenItemsAndRows(b, node)
      node
        .childExpressions
        .foreach { e =>
          refs ++= ColumnRefs.collect(e, b.aliases).filter(r => below || r.qualifier.isDefined)
        }
    }
    refs.result().distinct

  private def isBetweenItemsAndRows(b: QueryBlock, node: LogicalPlan): Boolean =
    var found = false
    b.itemsNode
      .foreach { items =>
        items.traverse {
          case x if x eq node =>
            found = true
        }
      }
    found

  /** Visit the nodes from the query's top down to, but not including, the block's rows */
  private def walkAbove(b: QueryBlock)(f: LogicalPlan => Unit): Unit =
    def go(p: LogicalPlan): Unit =
      if !(p eq b.rowsNode) then
        p match
          case _: Query | _: Sort | _: Filter | _: GroupBy | _: Project | _: Agg =>
            f(p)
          case _ =>
        p.children.foreach(go)
    go(b.source.query)

  /**
    * The block's query with its rows replaced by `rows` and the columns read above them by `f`.
    * Select items keep their output names.
    */
  private def rewriteAbove(b: QueryBlock, rows: Relation)(
      f: ColumnRef => Option[Expression]
  ): Query =
    def mapExpr(e: Expression): Expression                = ColumnRefs.map(e, b.aliases)(f)
    def mapItems(items: List[Attribute]): List[Attribute] = items
      .zipWithIndex
      .map { (a, i) =>
        val item = QueryBlock.itemOf(a)
        val e    = mapExpr(item.expr)
        val name =
          item.name match
            case Some(n) =>
              ident(n)
            case None =>
              // An unnamed column keeps its engine-given name, unless it was a column
              item.expr match
                case _: NameExpr =>
                  ident(item.outputName(i))
                case _ =>
                  NameExpr.EmptyName
        SingleColumn(name, e, NoSpan)
      }
    def go(p: Relation): Relation =
      if p eq b.rowsNode then
        rows
      else
        p match
          case x: Project if isBetweenItemsAndRows(b, x) || b.itemsNode.exists(_ eq x) =>
            x.copy(child = go(x.child), selectItems = mapItems(x.selectItems))
          case x: Agg if b.itemsNode.exists(_ eq x) =>
            x.copy(child = go(x.child), aggExprs = mapItems(x.aggExprs))
          case x: GroupBy =>
            x.copy(
              child = go(x.child),
              groupingKeys = x
                .groupingKeys
                .map {
                  case k: UnresolvedGroupingKey =>
                    val name =
                      if k.name.isEmpty then
                        ident(BlockItem.derivedName(k.child, 0))
                      else
                        k.name
                    k.copy(name = name, child = mapExpr(k.child))
                  case other =>
                    other
                }
            )
          case x: Filter if isBetweenItemsAndRows(b, x) =>
            x.copy(child = go(x.child), filterExpr = mapExpr(x.filterExpr))
          case x: Sort =>
            x.copy(
              child = go(x.child),
              orderBy = x
                .orderBy
                .map(s =>
                  ColumnRefs
                    .map(s, b.aliases) {
                      case r @ ColumnRef(Some(_), _) =>
                        f(r)
                      case _ =>
                        None
                    }
                    .asInstanceOf[SortItem]
                )
            )
          case x: UnaryRelation =>
            x.mapChildren {
                case c: Relation =>
                  go(c)
                case other =>
                  other
              }
              .asInstanceOf[Relation]
          case other =>
            other
    Query(go(b.source.query.body), b.source.query.span)

  end rewriteAbove

  /** `q` with the node `target` (by reference) replaced */
  private def replace(q: Query, target: Relation, replacement: Relation): Query =
    def go(p: Relation): Relation =
      if p eq target then
        replacement
      else
        p.mapChildren {
            case c: Relation =>
              go(c)
            case other =>
              other
          }
          .asInstanceOf[Relation]
    Query(go(q.body), q.span)

end QueryFusion
