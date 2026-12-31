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
package wvlet.lang.engine.plan

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.expr.Selection
import wvlet.lang.engine.expr.ValueId
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.runtime.PushDownFilters
import wvlet.lang.engine.vector.Schema
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.uni.log.LogSupport

import scala.annotation.tailrec
import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Share the filtered scan of a table between an uncorrelated scalar subquery, which the planner
  * evaluates at plan time, and the rest of the query when both filter the table by the same
  * conjuncts (`share_subquery_scans`). TPC-H q22 reads `customer` filtered by its country codes
  * once for the `avg(c_acctbal)` subquery and once more for the main query; TPC-DS q44 reads
  * `store_sales` of one store for its HAVING subquery and twice more for its two rankings.
  *
  * The rewrite reads the table, filtered by the common conjuncts and cut to the columns the query
  * names, as one shared CTE: the subquery computes it at plan time, and the other reads scan its
  * rows instead of the table. Each read keeps its other conjuncts as a filter over the CTE. The
  * filters stay in the tree; the runtime binder binds each in its place ([[Planner.sharedScanOf]]).
  *
  * The CTE has only the columns the query names, so the rewrite applies only when no column can
  * reach the output unnamed: the query selects its output explicitly, and has no `*`, set
  * operations, natural joins, pivots, `dedup`, inspections (`describe`), or aggregations without a
  * selection (whose default output lists every input column)
  */
private[engine] object SharedScans extends LogSupport:

  /**
    * A filter over a catalog table
    *
    * @param table
    *   the table node under the filter's wrappers (braces, aliases)
    * @param conds
    *   the filter's conjuncts
    * @param canon
    *   each conjunct bound over the table's columns, without names, when it binds there and has no
    *   subquery: of the same value id for conjuncts that compare the same values ([[same]])
    * @param subs
    *   the scalar subqueries the filter is in, innermost first
    */
  private case class Site(
      filter: Filter,
      table: Relation,
      leafName: String,
      alias: Option[String],
      source: TableSource,
      conds: List[Expression],
      canon: List[Option[VExpr]],
      subs: List[Relation]
  )

  /** Whether two conjuncts compare the same values */
  private def same(a: VExpr, b: VExpr): Boolean = ValueId.same(a, b)

  /**
    * `r` under the CTEs of its shared scans, with the filters that read them registered in the
    * planner, or `r` itself when no scan is shared
    */
  def rewrite(planner: Planner, r: Relation): Relation =
    try
      rewriteSites(planner, r)
    catch
      case NonFatal(e) if !MemoryContext.exceededLimit(e) =>
        debug(s"Not sharing subquery scans: ${e.getMessage}")
        r

  private def rewriteSites(planner: Planner, r: Relation): Relation =
    val cteNames = planner.cteNamesIn(r)
    val sites    = mutable.ArrayBuffer.empty[Site]
    // Lower-case names the query refers to: the columns a shared CTE must keep
    val names = mutable.Set.empty[String]
    // Aggregations followed by a selection
    val selected = java.util.IdentityHashMap[GroupBy, Unit]()
    // Scalar subqueries of an aggregation's condition, with the filter of the aggregation's input
    val havingInputs = java.util.IdentityHashMap[Relation, Filter]()
    var unsafe       = false

    def markSelected(child: Relation): Unit =
      child match
        case g: GroupBy =>
          selected.put(g, ())
        case f: Filter =>
          markSelected(f.child)
        case _ =>

    def walk(x: Any, subs: List[Relation]): Unit =
      x match
        case s: SubQueryExpression =>
          walk(s.query, s.query :: subs)
        // count(*) reads no column
        case f: FunctionApply if isCountStar(f) =>
          (f.base, f.window, f.filter).productIterator.foreach(walk(_, subs))
        // A relation of its own, whose text isn't an expression
        case RawSQL(s: InterpolatedString, _, _) =>
          s.parts.foreach(walk(_, subs))
        // sql"count(*)", what _.count is inlined to
        case s: InterpolatedString if Binder.isSqlTemplate(s) =>
          walk(Binder.expandTemplates(s), subs)
        // These read the columns of a relation by position
        case a: AliasedRelation if a.columnNames.nonEmpty =>
          unsafe = true
        case s: Sort
            if s.orderBy.exists(_.sortKey.isInstanceOf[LongLiteral]) && !selectsOutput(s.child) =>
          unsafe = true
        case _: Wildcard | _: AllColumns | _: ContextInputRef | _: NaturalJoin =>
          unsafe = true
        case i: Identifier =>
          names += i.leafName.toLowerCase
        case e: Expression =>
          e.productIterator.foreach(walk(_, subs))
        case _: SetOperation | _: RelationInspector | _: Pivot | _: Unpivot | _: Dedup =>
          unsafe = true
        case g: GroupBy if !selected.containsKey(g) =>
          unsafe = true
        case f: Filter =>
          f.child match
            case GroupBy(in: Filter, _, _, _, _, _) =>
              f.filterExpr
                .traverseExpressions { case q: SubQueryExpression =>
                  havingInputs.put(q.query, in)
                }
            case _ =>
          site(planner, f, cteNames, subs).foreach(sites += _)
          f.productIterator.foreach(walk(_, subs))
        case p: LogicalPlan =>
          p match
            case a: Agg =>
              markSelected(a.child)
            case p: Project =>
              markSelected(p.child)
            case c: Count =>
              markSelected(c.child)
            case _ =>
          p match
            // All columns of a selection are named there
            case Project(child, items, _) if selectsOutput(child) =>
              walk(child, subs)
              items.filterNot(isStar).foreach(walk(_, subs))
            case _ =>
              p.productIterator.foreach(walk(_, subs))
        case Some(v) =>
          walk(v, subs)
        case s: Iterable[?] =>
          s.foreach(walk(_, subs))
        case _ =>

    walk(r, Nil)
    if unsafe || !selectsOutput(r) then
      r
    else
      // A filter in an uncorrelated scalar subquery (or in one nested in such) is evaluated at
      // plan time. Checked only for tables read more than once, since the check plans the subquery
      val uncorrelated               = java.util.IdentityHashMap[Relation, Boolean]()
      def planTime(s: Site): Boolean = s
        .subs
        .exists { q =>
          // The CTEs of the query aren't in scope yet, so a name of one could mean a table here
          if !uncorrelated.containsKey(q) then
            uncorrelated.put(q, !planner.readsCTE(q, cteNames) && planner.isUncorrelated(q))
          uncorrelated.get(q)
        }
      val reads = sites.groupMapReduce(_.source.key)(_ => 1)(_ + _)
      // having_totals_from_groups computes the groups once when a subquery of an aggregation's
      // condition reads the aggregation's own input: such a pair isn't shared
      // A filter in a correlated subquery is planned by `planCorrelated`, which reads the table
      def correlated(s: Site): Boolean       = s.subs.nonEmpty && !planTime(s)
      def totaled(s: Site, o: Site): Boolean =
        planner.enabled(Optimization.HavingTotalsFromGroups) &&
          s.subs.headOption.exists(q => havingInputs.get(q) eq o.filter) &&
          s.canon.forall(_.isDefined) && o.canon.forall(_.isDefined) &&
          s.canon.flatten.map(ValueId.key).toSet == o.canon.flatten.map(ValueId.key).toSet
      val shares = sharedGroups(
        sites.toList.filter(s => reads(s.source.key) > 1 && !correlated(s)),
        planTime,
        totaled
      )
      if shares.isEmpty then
        r
      else
        val built = shares.map { (members, common) =>
          val name = planner.hiddenName("scan")
          (
            cteDef(name, members.head, common, names),
            members.map(m => m.filter -> siteOverCTE(m, common, name))
          )
        }
        // Registered only once every CTE is built, so that a failure leaves the planner as it was
        built.foreach { (d, reads) =>
          reads.foreach(planner.readSharedScan)
          planner.addCTEReads(d.alias.leafName, reads.size)
          debug(s"Sharing ${reads.size} filtered scans as CTE ${d.alias.leafName}")
        }
        val defs = built.map(_._1)
        // The filters stay in place: the runtime binder reads each over its CTE
        // ([[Planner.sharedScanOf]]), since rewriting the tree would copy the subqueries
        WithQuery(false, defs, r, NoSpan)
    end if

  end rewriteSites

  private def isCountStar(f: FunctionApply): Boolean =
    f.base match
      case n: NameExpr if n.leafName.equalsIgnoreCase("count") =>
        f.args.size == 1 && (
          f.args.head.value match
            case _: AllColumns | _: Wildcard =>
              true
            case _ =>
              false
        )
      case _ =>
        false

  private def isStar(a: Attribute): Boolean =
    a match
      case _: AllColumns | SingleColumn(_, _: Wildcard, _) =>
        true
      case _ =>
        false

  /** Whether the output columns of `r` are a selection, so that each is named */
  private def selectsOutput(r: Relation): Boolean =
    r match
      case q: Query =>
        selectsOutput(q.body)
      case w: WithQuery =>
        selectsOutput(w.queryBody)
      case b: BracedRelation =>
        selectsOutput(b.child)
      case a: AliasedRelation =>
        selectsOutput(a.child)
      case s: Sort =>
        selectsOutput(s.child)
      case l: Limit =>
        selectsOutput(l.child)
      case o: Offset =>
        selectsOutput(o.child)
      case d: Distinct =>
        selectsOutput(d.child)
      case f: Filter =>
        selectsOutput(f.child)
      case _: Project | _: Agg | _: Count =>
        true
      case _ =>
        false

  /** The site of a filter directly over a catalog table (not a CTE), under braces and aliases */
  private def site(
      planner: Planner,
      f: Filter,
      cteNames: Set[String],
      subs: List[Relation]
  ): Option[Site] =
    def tableOf(r: Relation): Option[(Relation, String, String, Option[String])] =
      r match
        case b: BracedRelation =>
          tableOf(b.child)
        case q: Query =>
          tableOf(q.body)
        case a: AliasedRelation if a.columnNames.isEmpty =>
          tableOf(a.child).map(t => t.copy(_4 = Some(a.alias.leafName)))
        case t: TableRef if !Planner.cteNameOf(t).exists(cteNames) =>
          Some((t, t.name.leafName, t.name.fullName, None))
        case t: TableScan if !Planner.cteNameOf(t).exists(cteNames) =>
          Some((t, t.name.name, t.name.fullName, None))
        case _ =>
          None
    tableOf(f.child).flatMap { (table, leaf, fullName, alias) =>
      val source =
        try
          Some(planner.tableSource(leaf, fullName))
        catch
          case NonFatal(_) =>
            None
      source.map { src =>
        val schema = src.schema.withQualifier(alias.getOrElse(leaf))
        val conds  = planner.splitConjuncts(f.filterExpr)
        val canon  = conds.map { c =>
          if planner.hasSubquery(c) then
            None
          else
            try
              // A non-deterministic conjunct (random() < 0.1) draws its own values in each read
              Some(VExprs.mapRefs(Binder(planner, BindScope(schema)).bind(c), _.copy(name = "")))
                .filter(PushDownFilters.isDeterministic)
            catch
              case NonFatal(_) =>
                None
        }
        Site(f, table, leaf, alias, src, conds, canon, subs)
      }
    }

  end site

  /**
    * Groups of sites of the same table that share a scan, with their common conjuncts: each group
    * has a plan-time site and another, and its common conjuncts are estimated to keep at most
    * [[CardinalityEstimator.DefaultSelectivity]] of the table's rows, so that the CTE is small
    */
  private def sharedGroups(
      sites: List[Site],
      planTime: Site => Boolean,
      totaled: (Site, Site) => Boolean
  ): List[(List[Site], List[VExpr])] =
    val used   = mutable.Set.empty[Int]
    val result = List.newBuilder[(List[Site], List[VExpr])]
    sites
      .indices
      .foreach { i =>
        val s = sites(i)
        if !used.contains(i) && planTime(s) then
          var common  = s.canon.flatten.distinctBy(ValueId.key)
          val members = mutable.ArrayBuffer(i)
          sites
            .indices
            .foreach { j =>
              val o = sites(j)
              if j != i && !used.contains(j) && o.source.key == s.source.key && !totaled(s, o) then
                val c = withGuards(
                  common.filter(v => o.canon.flatten.exists(same(_, v))),
                  o :: members.map(sites).toList
                )
                if c.nonEmpty then
                  common = c
                  members += j
            }
          val group            = members.map(sites).toList
          lazy val selectivity = ScanFilters.estimatedSelectivity(
            common,
            s.source,
            k => s.source.schema(k).name,
            values = true
          )
          if group.exists(!planTime(_)) && common.nonEmpty &&
            selectivity <= CardinalityEstimator.DefaultSelectivity
          then
            used ++= members
            result += group -> common
      }
    result.result()

  end sharedGroups

  /**
    * The conjuncts of `common` that can't fail in the shared scan on a row that every member's
    * filter drops before, in the order for that scan: each is one that never fails, or comes after
    * all that some member evaluates before it
    */
  @tailrec
  private def withGuards(
      common: List[VExpr],
      members: List[Site],
      ordered: List[VExpr] = Nil
  ): List[VExpr] =
    def isPlaced(e: VExpr) = ordered.exists(same(_, e))
    val next               = common.find(v =>
      !isPlaced(v) && (
        Selection.isSafe(v) ||
          members.exists(_.canon.takeWhile(!_.exists(same(_, v))).forall(_.exists(isPlaced)))
      )
    )
    next match
      case Some(v) =>
        withGuards(common, members, ordered :+ v)
      case None =>
        ordered

  /**
    * The CTE of the shared scan: the table under `first`'s alias, filtered by `first`'s conjuncts
    * in `common`, in its order, with the table's columns the query names (`names`)
    */
  private def cteDef(
      name: String,
      first: Site,
      common: List[VExpr],
      names: collection.Set[String]
  ): AliasedRelation =
    val conds = commonConds(first, common)
    val table =
      first.alias match
        case Some(a) =>
          AliasedRelation(first.table, UnquotedIdentifier(a, NoSpan), None, NoSpan)
        case None =>
          first.table
    val fields = first.source.schema.fields
    val kept   = fields.filter(f => names.contains(f.name.toLowerCase))
    val cols   =
      if kept.isEmpty then
        fields.take(1)
      else
        kept
    val items =
      cols
        .map(f => SingleColumn(NameExpr.EmptyName, UnquotedIdentifier(f.name, NoSpan), NoSpan))
        .toList
    AliasedRelation(
      Project(Filter(table, conds.reduce((a, b) => And(a, b, NoSpan)), NoSpan), items, NoSpan),
      UnquotedIdentifier(name, NoSpan),
      None,
      NoSpan
    )

  end cteDef

  /** The conditions of `s` in `common`, in the order of `common` */
  private def commonConds(s: Site, common: List[VExpr]): List[Expression] = s
    .conds
    .zip(s.canon)
    .collect {
      case (c, Some(v)) if common.exists(same(_, v)) =>
        (c, v)
    }
    .distinctBy(c => ValueId.key(c._2))
    .sortBy(c => common.indexWhere(same(_, c._2)))
    .map(_._1)

  /**
    * The site's filter over the CTE `name` in place of its table, read under the table's name, with
    * the site's conjuncts not in `common`
    */
  private def siteOverCTE(s: Site, common: List[VExpr], name: String): Relation =
    val cte = AliasedRelation(
      TableRef(UnquotedIdentifier(name, NoSpan), NoSpan),
      UnquotedIdentifier(s.leafName, NoSpan),
      None,
      NoSpan
    )
    val child = s
      .filter
      .child
      .transform {
        case t if t eq s.table =>
          cte
      }
      .asInstanceOf[Relation]
    val rest = s
      .conds
      .zip(s.canon)
      .collect {
        case (c, v) if !v.exists(x => common.exists(same(_, x))) =>
          c
      }
    if rest.isEmpty then
      child
    else
      Filter(child, rest.reduce((a, b) => And(a, b, NoSpan)), s.filter.span)

end SharedScans
