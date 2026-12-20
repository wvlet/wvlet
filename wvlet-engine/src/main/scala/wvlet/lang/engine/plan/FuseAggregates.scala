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
import wvlet.lang.compiler.fusion.AggregateMask
import wvlet.lang.compiler.fusion.ExprKey
import wvlet.lang.engine.catalog.ColumnPartRange
import wvlet.lang.engine.exec.Aggregates
import wvlet.lang.engine.expr.Compare
import wvlet.lang.engine.expr.CmpOp
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.runtime.BExpr
import wvlet.lang.engine.runtime.ColumnId
import wvlet.lang.engine.runtime.JoinCondition
import wvlet.lang.engine.runtime.RangeSelectivity
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.runtime.Stats
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.uni.log.LogSupport

/**
  * Aggregate fusion inside one query (`fuse_aggregates`, after Athena's fusion and the PVLDB 2026
  * approximate common subexpressions): uncorrelated scalar subqueries that aggregate the same input
  * under different filters (TPC-DS q09's buckets) are evaluated as one aggregation over the `or` of
  * their filters, each aggregate masked by its own filter ([[AggregateMask]], whose laws the Lean
  * model `formal/WvletFormal/Fusion/` proves). The inputs of a cross join that are each a global
  * aggregation over the same input (TPC-DS q28, q88, q90) become one-row selects of scalar
  * subqueries first ([[crossJoinLeaves]]), so the same evaluation fuses them.
  *
  * Fusion trades n reads of the input for one read that evaluates every mask on every row of the
  * wider filter. A group of subqueries joins a fused set only while the estimated cost doesn't grow
  * ([[Cost]]): a filter that prunes most row groups of a sorted table stays a separate read.
  *
  * With `fuse_joined_aggregates`, inputs that differ by an extra inner join to a table on a unique
  * key of that table (TPC-DS q61's `promotion`) fuse too ([[Extra]]).
  */
private[engine] object FuseAggregates extends LogSupport:

  /**
    * Estimated cost weights, per row: reading a row of the input (its scan and joins), updating an
    * aggregate, and evaluating an aggregate's FILTER, which runs on every row of the fused `or`
    */
  private val ReadCost       = 1.0
  private val AggregateCost  = 0.1
  private val FilterCost     = 0.1
  private val MaxFusedGroups = 64

  /** Scalar subqueries over the same input (same filter), with the input split at its filters */
  private case class Group(
      members: List[Project],
      base: Relation,
      conjuncts: List[Expression],
      keys: List[String],
      cost: Cost,
      allAggregates: Boolean,
      extra: Option[Extra] = None,
      // The arguments of its DISTINCT calls, as keys: at most one
      distinctArgs: Set[String] = Set.empty
  )

  /**
    * An inner join to a table that a group's input has on top of its base, which the fused read
    * takes as a left join: the table, the conjuncts that read it (the ON clause), and `k is not
    * null` for a key column k of the table that the ON clause compares by `=`, TRUE on the rows the
    * table matched. One of the ON clause's `=` covers a unique key of the table, so the left join
    * repeats no row of the base (Lean `leftJoin_restrict`), and the masked rows are the inner
    * join's (`leftJoin_matched`)
    */
  private case class Extra(
      table: Relation,
      on: List[Expression],
      matched: Expression,
      key: (Any, List[String])
  )

  /**
    * The estimated work of a group read on its own: the rows it reads after row-group pruning, the
    * rows its filter keeps, and the parts (of a column) it reads, to estimate a union's reads
    */
  private case class Cost(
      baseRows: Double,
      readRows: Double,
      passRows: Double,
      parts: Option[(IndexedSeq[ColumnPartRange], Set[Int])]
  )

  /** The estimated cost of a group read alone */
  private def separateCost(g: Group): Double =
    g.cost.readRows * ReadCost + g.cost.passRows * g.members.size * AggregateCost

  /**
    * The fused groups of scalar subqueries: each entry is the one query to evaluate and the
    * subqueries whose values are its columns, in order. Groups of the same exact input, which
    * [[Planner.prefetchScalarSubqueries]] merges without masks, come as one entry; groups over the
    * same base with different filters are fused when the guard allows
    */
  def fuse(planner: Planner, exact: List[List[Project]]): List[(Project, List[Project])] =
    val groups = exact.map(ps => ps -> groupOf(planner, ps))
    val plain  = groups.collect {
      case (ps, None) if ps.size > 1 =>
        merged(ps)
    }
    val byBase = withExtras(
      planner,
      groups.collect { case (_, Some(g)) =>
        g
      }
    ).groupBy(g => planner.inputKey(g.base))
      .toList
      .flatMap {
        case (None, gs) =>
          gs.filter(_.members.size > 1).map(g => merged(g.members))
        case (Some(_), gs) =>
          clusters(gs.take(MaxFusedGroups)).map(fused) ++
            gs.drop(MaxFusedGroups).filter(_.members.size > 1).map(g => merged(g.members))
      }
    plain ++ byBase

  /** The subqueries over one exact input as one query of their items */
  def merged(ps: List[Project]): (Project, List[Project]) =
    Project(ps.head.child, ps.map(_.selectItems.head), NoSpan) -> ps

  /** A group with its input split into base and conjuncts, or None when it can't fuse */
  private def groupOf(planner: Planner, ps: List[Project]): Option[Group] =
    val (base, conds) = split(ps.head.child)
    val keys          = conds.map(ExprKey.of)
    val all           = allAggregates(planner)
    // DISTINCT calls over the same arguments, with FILTERs, run in parallel
    // (`parallel_distinct_aggs`)
    val parallelDistinct =
      all && planner.enabled(Optimization.FuseDistinctAggregates) &&
        planner.enabled(Optimization.ParallelDistinctAggs)
    val distinct = ps.flatMap(p => distinctArgs(p.selectItems.head))
    // An aggregate that can't run in two phases (`TwoPhaseAgg.supportsCalls`) runs on one thread:
    // fused, the other groups' rows would reach it too (TPC-DS q28's DISTINCT)
    if grouped(base) || keys.exists(_.isEmpty) || !ps.forall(maskable(_, all)) ||
      ps.exists(p => serial(p.selectItems.head, parallelDistinct)) || distinct.exists(_.isEmpty) ||
      distinct.distinct.size > 1
    then
      None
    else
      costOf(planner, ps.head.child).map(c =>
        Group(ps, base, conds, keys.flatten, c, all, distinctArgs = distinct.flatten.toSet)
      )

  /** The relation under the filters at the top of `r`, and their conjuncts */
  private def split(r: Relation): (Relation, List[Expression]) =
    r match
      case f: Filter if !grouped(f.child) =>
        val (b, cs) = split(f.child)
        (b, cs ++ ExprKey.conjuncts(f.filterExpr))
      case other =>
        (other, Nil)

  /** Greedy clusters of groups: a group joins a cluster while the fused cost doesn't grow */
  private def clusters(gs: List[Group]): List[List[Group]] =
    var pending = gs.sortBy(g => -g.cost.readRows)
    val out     = List.newBuilder[List[Group]]
    while pending.nonEmpty do
      var cluster = List(pending.head)
      var cost    = separateCost(pending.head)
      pending
        .tail
        .foreach { g =>
          val next = fusedCost(cluster :+ g)
          if compatible(cluster :+ g) && next <= cost + separateCost(g) then
            cluster = cluster :+ g
            cost = next
        }
      out += cluster
      pending = pending.filterNot(g => cluster.exists(_ eq g))
    out.result().filter(c => c.size > 1 || c.head.members.size > 1)

  /**
    * Groups that left-join at most one extra table, with the same conditions, and when they do, a
    * group reads the base without it: groups that all join it read their inner join as it was
    */
  private def compatible(gs: List[Group]): Boolean =
    val extras = gs.flatMap(_.extra).map(_.key)
    // The fused DISTINCT calls must share their arguments to run in parallel
    gs.flatMap(_.distinctArgs).distinct.size <= 1 &&
    (extras.isEmpty || (extras.distinct.size == 1 && gs.exists(_.extra.isEmpty)))

  /** The estimated cost of reading the groups' base once and masking each group's aggregates */
  private def fusedCost(gs: List[Group]): Double =
    if gs.size == 1 then
      separateCost(gs.head)
    else
      val baseRows = gs.map(_.cost.baseRows).max
      val readRows =
        val parts = gs.map(_.cost.parts)
        if parts.forall(_.isDefined) && parts.map(_.get._1).distinct.size == 1 then
          // Every group prunes the parts of the same column: the fused read keeps their union
          val ranges = parts.head.get._1
          parts.flatMap(_.get._2).distinct.map(ranges(_).rows).sum.toDouble
        else
          // Pruning by different columns, or none: the fused `or` is taken to prune nothing
          baseRows
      val passRows = math.min(readRows, gs.map(_.cost.passRows).sum)
      // Every aggregate's FILTER runs on the rows of the `or`; the aggregate on its own rows
      val filters    = passRows * gs.map(_.members.size).sum * FilterCost
      val aggregates = gs.map(g => g.cost.passRows * g.members.size * AggregateCost).sum
      readRows * ReadCost + filters + aggregates

  /**
    * The estimated cost of a group's input read alone: the rows of its base, the rows that
    * row-group pruning by its range conjuncts leaves to read, and the rows its filter keeps
    */
  private def costOf(planner: Planner, input: Relation): Option[Cost] = planner
    .boundInput(input)
    .map { p =>
      val (base, conds) = peel(p)
      val baseRows      = Stats.rows(base)
      val passRows      = Stats.filteredRows(
        base,
        conds.map(c => JoinCondition(BExpr(c))),
        planner.options
      )
      val parts = prunedParts(base, conds)
      val read  = parts
        .map((ranges, kept) => kept.toSeq.map(ranges(_).rows).sum.toDouble)
        .getOrElse(baseRows)
      Cost(baseRows, read, math.min(passRows, read), parts)
    }

  /** The plan under the filters at the top of a bound plan, and their conjuncts */
  private def peel(p: RuntimePlan): (RuntimePlan, List[VExpr]) =
    p match
      case RuntimePlan.Filter(child, cond, _) =>
        val (b, cs) = peel(child)
        (b, cs ++ ScanFilters.conjuncts(cond.expr))
      case other =>
        (other, Nil)

  /**
    * The parts that range conjuncts over one column keep, with the rows of each part, when the
    * column's source has per-part ranges: the ranges, which tell columns apart, and the indexes of
    * the parts kept
    */
  private def prunedParts(
      base: RuntimePlan,
      conds: List[VExpr]
  ): Option[(IndexedSeq[ColumnPartRange], Set[Int])] =
    val bounds = conds.flatMap(c => RangeSelectivity.bounds(c).orElse(equality(c)).toList.flatten)
    // The column whose bounds leave the fewest rows to read
    bounds
      .groupBy(_.column)
      .toList
      .flatMap { (col, bs) =>
        Stats
          .partRanges(base, ColumnId(col))
          .filter(_.size > 1)
          .map { parts =>
            val kept = parts.indices.filter(i => overlaps(bs, parts(i).min, parts(i).max)).toSet
            (parts, kept)
          }
      }
      .minByOption((parts, kept) => kept.toSeq.map(parts(_).rows).sum)

  /** `column = value` over an integer column, as the bounds `>= value` and `<= value` */
  private def equality(e: VExpr): Option[Seq[RangeSelectivity.Bound]] =
    e match
      case Compare(CmpOp.Eq, l, r) =>
        RangeSelectivity.bound(Compare(CmpOp.Le, l, r)).map(b => Seq(b, b.copy(op = CmpOp.Ge)))
      case _ =>
        None

  /** Whether the interval the bounds leave meets [min, max] */
  private def overlaps(bs: Seq[RangeSelectivity.Bound], min: Long, max: Long): Boolean =
    var lo = min
    var hi = max
    bs.foreach { b =>
      b.op match
        case CmpOp.Lt =>
          hi = math.min(hi, b.value - 1)
        case CmpOp.Le =>
          hi = math.min(hi, b.value)
        case CmpOp.Gt =>
          lo = math.max(lo, b.value + 1)
        case CmpOp.Ge =>
          lo = math.max(lo, b.value)
        case _ =>
          ()
    }
    lo <= hi

  /**
    * One query over the groups' base, filtered by their common conjuncts and the `or` of the rest,
    * whose columns are the groups' aggregates, each masked by its group's other conjuncts
    */
  private def fused(gs: List[Group]): (Project, List[Project]) =
    if gs.size == 1 then
      merged(gs.head.members)
    else
      val common    = gs.map(_.keys.toSet).reduce(_ intersect _)
      val residuals = gs.map(g => g.conjuncts.zip(g.keys).filterNot((_, k) => common(k)).map(_._1))
      val head      = gs.head
      val shared    = head.conjuncts.zip(head.keys).filter((_, k) => common(k)).map(_._1)
      val union     =
        if residuals.exists(_.isEmpty) then
          None
        else
          Some(
            residuals
              .map(r => paren(ExprKey.andAll(r).get))
              .reduce((a, b) => Or(a, b, NoSpan): Expression)
          )
      val input =
        gs.flatMap(_.extra).headOption match
          case None =>
            val filter = ExprKey.andAll(shared ++ union.map(paren))
            filter.map(f => Filter(head.base, f, NoSpan)).getOrElse(head.base)
          case Some(e) =>
            // The shared conjuncts filter the base below the left join; `k is not null`, when
            // every group has it, and the `or` filter its rows
            val matchedKey     = ExprKey.of(e.matched)
            val (above, below) = shared.partition(c => ExprKey.of(c) == matchedKey)
            val base           = ExprKey
              .andAll(below)
              .map(f => Filter(head.base, f, NoSpan))
              .getOrElse(head.base)
            val joined = Join(
              JoinType.LeftOuterJoin,
              base,
              e.table,
              JoinOn(ExprKey.andAll(e.on).get, NoSpan),
              asof = false,
              NoSpan
            )
            ExprKey
              .andAll(above ++ union.map(paren))
              .map(f => Filter(joined, f, NoSpan))
              .getOrElse(joined)
      val items = gs
        .zip(residuals)
        .flatMap { (g, r) =>
          g.members
            .map { p =>
              ExprKey.andAll(r) match
                case None =>
                  p.selectItems.head
                case Some(w) =>
                  maskItem(p.selectItems.head, w, gs.head.allAggregates)
            }
        }
      Project(input, items, NoSpan) -> gs.flatMap(_.members)

  private def maskItem(a: Attribute, w: Expression, all: Boolean): Attribute =
    def m(e: Expression): Expression =
      AggregateMask.filter(e, w, name => all && filterable(name))(
        keep = _ => false,
        isColumn = {
          case _: Identifier | _: DotRef =>
            true
          case _ =>
            false
        }
      )
    a match
      case s: SingleColumn =>
        s.copy(expr = m(s.expr))
      case s: Alias =>
        s.copy(expr = m(s.expr))
      case other =>
        throw AggregateMask.Unmaskable(s"a ${other.nodeName} item")

  /**
    * `r` with each input of a cross join that is a global aggregation over the same base as another
    * input (TPC-DS q28's buckets) turned into a one-row select of scalar subqueries, one per item,
    * which [[fuse]] evaluates together. A global aggregation returns exactly one row, and so does
    * the select, so the cross join keeps its rows. `r` is returned as it is when no cross join has
    * two such inputs
    */
  def crossJoinLeaves(planner: Planner, r: Relation): Relation =
    val joins = List.newBuilder[Join]
    r.traverse {
      case j: Join if isCross(j) =>
        joins += j
    }
    val targets  = java.util.IdentityHashMap[Project, Unit]()
    val cteNames = planner.cteNamesIn(r)
    joins
      .result()
      .foreach { j =>
        // Each input as the group of its items' scalar subqueries, as prefetch would see them
        val found = crossInputs(j)
          .flatMap(globalAggregate(planner, _))
          .filterNot(p => planner.readsCTE(p.child, cteNames))
          .flatMap { p =>
            groupOf(planner, p.selectItems.map(s => Project(p.child, List(s), NoSpan))).map(p -> _)
          }
        val leaves = found.map(_._1).zip(withExtras(planner, found.map(_._2)))
        leaves
          .groupBy((_, g) => planner.inputKey(g.base))
          .foreach {
            case (Some(_), ls) if ls.size > 1 =>
              val fusedGroups = clusters(ls.map(_._2)).filter(_.size > 1).flatten
              ls.foreach((p, g) =>
                if fusedGroups.exists(_ eq g) then
                  targets.put(p, ())
              )
            case _ =>
          }
      }
    if targets.isEmpty then
      r
    else
      def rebuild(x: Relation): Relation =
        x match
          case j: Join if isCross(j) =>
            j.copy(left = rebuild(j.left), right = rebuild(j.right))
          case a: AliasedRelation =>
            a.copy(child = rebuild(a.child))
          case b: BracedRelation =>
            b.copy(child = rebuild(b.child))
          case p: Project if targets.containsKey(p) =>
            scalars(p)
          case other =>
            other
      r.transform {
          case j: Join if isCross(j) =>
            rebuild(j)
        }
        .asInstanceOf[Relation]

  end crossJoinLeaves

  /**
    * The groups, each whose base is another group's base plus an inner join to one more table on a
    * unique key of that table taken as a group over that other base with an [[Extra]] join
    * (`fuse_joined_aggregates`)
    */
  private def withExtras(planner: Planner, gs: List[Group]): List[Group] =
    if !planner.enabled(Optimization.FuseJoinedAggregates) || gs.size < 2 then
      gs
    else
      val keys = gs.map(g => planner.inputKey(g.base))
      // One base (q88, q90): no group has another's base plus a join
      if keys.flatten.distinct.size < 2 then
        gs
      else
        gs.indices
          .map { i =>
            val others = keys.indices.filter(_ != i).flatMap(keys(_)).toSet
            extended(planner, gs(i), others).getOrElse(gs(i))
          }
          .toList

  /** The group as one over a base of `others` and an extra join to one of its tables */
  private def extended(planner: Planner, g: Group, others: Set[Any]): Option[Group] =
    val leaves = joinLeaves(g.base)
    if leaves.size < 2 then
      None
    else
      leaves
        .iterator
        .flatMap { t =>
          val core = without(g.base, t)
          planner.inputKey(core).filter(others).flatMap(_ => extraOf(planner, g, core, t))
        }
        .nextOption()

  /**
    * The group over `core` with `t` as its extra join, when every column a conjunct names is a
    * column of only one of them, and the conjuncts that read t (its ON clause) compare a unique key
    * of t with columns of core
    */
  private def extraOf(planner: Planner, g: Group, core: Relation, t: Relation): Option[Group] =
    for
      pt <- planner.boundInput(t)
      pc <- planner.boundInput(core)
      sides = g.conjuncts.map(readsTable(_, pt, pc))
      if sides.forall(_.isDefined)
      (tConds, rest) =
        g.conjuncts.zip(sides).partition(_._2.get) match
          case (a, b) =>
            (a.map(_._1), b.map(_._1))
      keys = tConds.flatMap(keyColumn(_, pt, pc))
      if keys.nonEmpty
      cover = Stats.keyCoverage(
        pt,
        keys.map((_, i) => ColRef(pt.output(i).id.value, pt.output(i).ptype, pt.output(i).name))
      )
      if cover.isInstanceOf[KeyCoverage.Unique]
      matched  = IsNotNull(keys.head._1, NoSpan)
      conds    = rest :+ matched
      condKeys = conds.map(ExprKey.of)
      if condKeys.forall(_.isDefined)
      tKey <- planner.inputKey(t)
      onKeys = tConds.flatMap(ExprKey.of).sorted
    yield g.copy(
      base = core,
      conjuncts = conds,
      keys = condKeys.flatten,
      extra = Some(Extra(t, tConds, matched, (tKey, onKeys)))
    )

  /** Whether `c` reads columns of t (Some(true)) or only of core (Some(false)); None when unsure */
  private def readsTable(c: Expression, pt: RuntimePlan, pc: RuntimePlan): Option[Boolean] =
    val refs = columnRefs(c)
    refs.flatMap(r => owner(r, pt, pc)) match
      case owners if owners.size != refs.size =>
        None
      case owners =>
        Some(owners.contains(true))

  /** Some(true) when the column is t's alone, Some(false) when core's alone */
  private def owner(ref: List[String], pt: RuntimePlan, pc: RuntimePlan): Option[Boolean] =
    (columnIndex(pt, ref).isDefined, columnIndex(pc, ref).isDefined) match
      case (true, false) =>
        Some(true)
      case (false, true) =>
        Some(false)
      case _ =>
        None

  /** `a = b`, where one side is a column of t and the other reads columns of core */
  private def keyColumn(
      c: Expression,
      pt: RuntimePlan,
      pc: RuntimePlan
  ): Option[(Expression, Int)] =
    def tColumn(e: Expression, other: Expression): Option[(Expression, Int)] =
      val otherRefs = columnRefs(other)
      columnRef(e)
        .flatMap(r => columnIndex(pt, r).filter(_ => owner(r, pt, pc).contains(true)))
        .filter(_ => otherRefs.nonEmpty && otherRefs.forall(r => owner(r, pt, pc).contains(false)))
        .map(e -> _)
    c match
      case Eq(l, r, _) =>
        tColumn(l, r).orElse(tColumn(r, l))
      case _ =>
        None

  /** The index of the one output column of p that the name parts (qualifiers, then name) name */
  private def columnIndex(p: RuntimePlan, ref: List[String]): Option[Int] =
    val out  = p.output
    val name = ref.last
    val qual = ref.init.lastOption
    val js   = out
      .indices
      .filter { j =>
        out(j).name.equalsIgnoreCase(name) &&
        qual.forall(q => out(j).qualifiers.exists(_.equalsIgnoreCase(q)))
      }
    Option.when(js.size == 1)(js.head)

  private def columnRef(e: Expression): Option[List[String]] =
    e match
      case i: Identifier =>
        Some(List(i.unquotedValue))
      case d: DotRef =>
        Some(d.nameParts)
      case _ =>
        None

  /** The column references of a condition, as name parts; a function's name is not one */
  private def columnRefs(e: Expression): List[List[String]] =
    columnRef(e) match
      case Some(r) =>
        List(r)
      case None =>
        e match
          case f: FunctionApply =>
            f.args.flatMap(a => columnRefs(a.value)) ++ f.filter.toList.flatMap(columnRefs)
          case other =>
            other.children.toList.flatMap(columnRefs)

  /** The inputs of a tree of implicit or cross joins */
  private def joinLeaves(r: Relation): List[Relation] =
    r match
      case j: Join if isCross(j) =>
        joinLeaves(j.left) ++ joinLeaves(j.right)
      case other =>
        List(other)

  /** The tree of cross joins without the input t */
  private def without(r: Relation, t: Relation): Relation =
    r match
      case j: Join if isCross(j) =>
        if j.left eq t then
          j.right
        else if j.right eq t then
          j.left
        else
          j.copy(left = without(j.left, t), right = without(j.right, t))
      case other =>
        other

  /** A grouping, whose filter above is a HAVING and whose aggregates return a row per group */
  private def grouped(r: Relation): Boolean =
    r match
      case _: GroupBy | _: Agg =>
        true
      case _ =>
        false

  private def isCross(j: Join): Boolean =
    j.joinType == JoinType.CrossJoin ||
      (j.joinType == JoinType.ImplicitJoin && j.cond == NoJoinCriteria)

  /** The inputs of a tree of cross joins, under their aliases and braces */
  private def crossInputs(r: Relation): List[Relation] =
    r match
      case j: Join if isCross(j) =>
        crossInputs(j.left) ++ crossInputs(j.right)
      case a: AliasedRelation =>
        crossInputs(a.child)
      case b: BracedRelation =>
        crossInputs(b.child)
      case other =>
        List(other)

  /**
    * The relation as a global aggregation: a select whose every item is a named, maskable aggregate
    * over its input, without windows or volatile calls
    */
  private def globalAggregate(planner: Planner, r: Relation): Option[Project] =
    r match
      case p: Project
          if p.selectItems.nonEmpty &&
            p.selectItems
              .forall {
                case s: SingleColumn =>
                  !s.nameExpr.isEmpty && Binder.containsAggregate(s.expr) &&
                  !Binder.containsWindow(s.expr) && !planner.callsVolatile(s.expr) &&
                  maskable(Project(p.child, List(s), NoSpan), allAggregates(planner))
                case _ =>
                  false
              } =>
        Some(p)
      case _ =>
        None

  /** A one-row select of `p`'s items, each a scalar subquery over p's input */
  private def scalars(p: Project): Relation = Project(
    EmptyRelation(NoSpan),
    p.selectItems
      .map {
        case s: SingleColumn =>
          s.copy(expr = SubQueryExpression(Project(p.child, List(s), NoSpan), NoSpan))
        case other =>
          other
      },
    NoSpan
  )

  private def allAggregates(planner: Planner): Boolean = planner.enabled(
    Optimization.FuseAllAggregates
  )

  /** Aggregates that take a FILTER over the fused rows: every aggregate the engine binds */
  private def filterable(name: String): Boolean = Aggregates.isAggregate(name)

  /** Aggregates whose partial results combine, as `TwoPhaseAgg.supportsCalls` allows */
  private val twoPhase = Set("count", "count_if", "countif", "sum", "min", "max", "avg", "mean")

  /**
    * Whether `e` calls an aggregate that runs on one thread: ordered, not two-phase, or DISTINCT
    * unless `parallelDistinct`
    */
  private def serial(e: Expression, parallelDistinct: Boolean): Boolean =
    var found = false
    e.traverseExpressions {
      case x if !parallelDistinct && AggregateMask.callOf(x).exists(_.distinct) =>
        found = true
      case f: FunctionApply
          if f.args.exists(a => a.isDistinct && !parallelDistinct || a.orderBy.nonEmpty) =>
        found = true
      case f @ FunctionApply(i: Identifier, _, None, _, _, _)
          if Aggregates.isAggregate(i.unquotedValue) &&
            !twoPhase.contains(i.unquotedValue.toLowerCase) =>
        found = true
    }
    found

  /** The arguments of each DISTINCT call in `e`, as a key (None when one has no key) */
  private def distinctArgs(e: Expression): List[Option[String]] =
    val out = List.newBuilder[Option[String]]
    e.traverseExpressions {
      case f: FunctionApply if f.args.exists(_.isDistinct) =>
        val keys = f.args.map(a => ExprKey.of(a.value))
        out += (
          if keys.forall(_.isDefined) then
            Some(keys.flatten.mkString(","))
          else
            None
        )
    }
    out.result()

  /** Whether every select item can be masked: maskable aggregates over columns, and constants */
  def maskable(p: Project, all: Boolean): Boolean =
    try
      maskItem(p.selectItems.head, TrueLiteral(NoSpan), all)
      true
    catch
      case _: AggregateMask.Unmaskable =>
        false

  private def paren(e: Expression): Expression =
    e match
      case _: And | _: Or =>
        ParenthesizedExpression(e, NoSpan)
      case _ =>
        e

end FuseAggregates
