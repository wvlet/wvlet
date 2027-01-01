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
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.*
import wvlet.lang.engine.exec.*
import wvlet.lang.engine.expr.Selection
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.runtime.FactorOr
import wvlet.lang.engine.vector.*
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * The filters and subqueries of [[Planner]]: conjunct splitting and OR factoring, IN / EXISTS /
  * scalar subqueries bound at plan time, and their decorrelation into joins ([[correlatedJoin]],
  * `decorrelateExists`, `decorrelateScalar`)
  */
trait PlannerSubqueries:
  this: Planner =>

  private[engine] def conjuncts(e: Expression): List[Expression] = factorOrs(splitConjuncts(e))

  /** Factor the common conjuncts out of the `or`s among conjuncts, when FactorOr is enabled */
  private[engine] def factorOrs(
      conds: List[Expression],
      isSafe: Expression => Boolean = cannotFail
  ): List[Expression] =
    if enabled(Optimization.FactorOr) then
      conds.flatMap(factorOr(_, isSafe))
    else
      conds

  /** The conjuncts of a condition, without factoring common conjuncts out of `or`s */
  private[engine] def splitConjuncts(e: Expression): List[Expression] = splitAnd(
    Binder.expandTemplates(e)
  )

  private[plan] def splitOr(e: Expression): List[Expression] =
    e match
      case o: Or =>
        splitOr(o.left) ++ splitOr(o.right)
      case p: ParenthesizedExpression =>
        splitOr(p.child)
      case other =>
        List(other)

  /** (a and b) or (a and c) => a and (b or c), so join keys inside OR branches become usable */
  private[plan] def factorOr(
      e: Expression,
      isSafe: Expression => Boolean = cannotFail
  ): List[Expression] =
    e match
      case o: Or =>
        FactorOr.takeOut(splitOr(o).map(splitAnd))(SourceKey.of, isSafe) match
          case None =>
            List(e)
          case Some((taken, rest)) if rest.exists(_.isEmpty) =>
            taken
          case Some((taken, rest)) =>
            taken :+
              rest.map(_.reduce((a, b) => And(a, b, NoSpan))).reduce((a, b) => Or(a, b, NoSpan))
      case other =>
        List(other)

  /**
    * Whether an unbound condition can't fail on any row: comparisons of columns and literals of one
    * type, which need no cast, and AND, OR, and NOT of them. `Selection.isSafe` tells it for bound
    * ones
    */
  private def cannotFail(e: Expression): Boolean =
    def comparable(es: Expression*): Boolean =
      val types = es.map(_.dataType)
      es.forall {
        case _: NameExpr | _: Literal =>
          true
        case _ =>
          false
      } && types.forall(_.isResolved) &&
      (types.forall(_.isNumeric) || types.map(_.typeName).distinct.size == 1)
    e match
      case c @ (
            _: Eq | _: NotEq | _: LessThan | _: LessThanOrEq | _: GreaterThan | _: GreaterThanOrEq |
            _: Between | _: NotBetween | _: In | _: NotIn
          ) =>
        comparable(
          c.children
            .collect { case x: Expression =>
              x
            }*
        )
      case IsNull(c, _) =>
        comparable(c)
      case IsNotNull(c, _) =>
        comparable(c)
      case c @ (_: And | _: Or | _: Not | _: ParenthesizedExpression) =>
        c.children
          .forall {
            case x: Expression =>
              cannotFail(x);
            case _ =>
              false
          }
      case _ =>
        false

  end cannotFail

  private[plan] def splitAnd(e: Expression): List[Expression] =
    e match
      case a: And =>
        splitAnd(a.left) ++ splitAnd(a.right)
      case p: ParenthesizedExpression =>
        splitAnd(p.child)
      case other =>
        List(other)

  /**
    * Bind one conjunct over `input`, whose correlated scalar subqueries ([[decorrelateScalar]]) and
    * EXISTS under OR / NOT / CASE ([[decorrelateExists]]) become left joins extending it, with
    * their bodies planned by `plan` and `filtered` as in [[planCorrelated]]. Returns the extended
    * input and the condition bound over it
    */
  private[engine] def bindWithSubqueries[P](
      b: JoinPlanBuilder[P] & AggPlanBuilder[P],
      input: P,
      cond: Expression,
      plan: Relation => P,
      filtered: Filter => P
  ): (P, VExpr) =
    val (p, rewritten) = rewriteSubqueries(b, input, cond, plan, filtered)
    (p, Binder(this, BindScope(b.op(p).schema)).bind(rewritten))

  /**
    * Rewrite the correlated scalar subqueries ([[decorrelateScalar]]) and EXISTS
    * ([[decorrelateExists]]) of `expr` over `input` into references to columns of left joins
    * extending it. Returns the extended input and the rewritten expression, which binds over the
    * extended input's schema
    */
  private[engine] def rewriteSubqueries[P](
      b: JoinPlanBuilder[P] & AggPlanBuilder[P],
      input: P,
      expr: Expression,
      plan: Relation => P,
      filtered: Filter => P
  ): (P, Expression) =
    var p                                  = input
    def rewrite(e: Expression): Expression =
      e match
        case s: SubQueryExpression if isCorrelated(s.query, b.op(p).schema) =>
          val (joined, column) = decorrelateScalar(b, p, s.query, plan, filtered)
          p = joined
          UnquotedIdentifier(column, NoSpan)
        case s: SubQueryExpression if joinsScalarSubquery(s.query) =>
          val (joined, column) = joinScalar(b, p, s.query, plan)
          p = joined
          UnquotedIdentifier(column, NoSpan)
        case ex: Exists if isCorrelated(subqueryRelation(ex.child), b.op(p).schema) =>
          // EXISTS under OR / NOT / CASE: a match flag column
          val (joined, column) = decorrelateExists(b, p, subqueryRelation(ex.child), plan, filtered)
          p = joined
          UnquotedIdentifier(column, NoSpan)
        case _: In | _: NotIn | _: InRelation | _: NotInRelation
            if correlatedIn(e, b.op(p).schema).isDefined =>
          // [NOT] IN as a value: a CASE over correlated EXISTS flags (NotIn/Rule.lean, inMark)
          val (target, sub, negate) = correlatedIn(e, b.op(p).schema).get
          val saved                 = p
          try
            val targetName = hiddenName("in")
            val outer      = b.op(p).schema
            val bound      = Binder(this, BindScope(outer)).bind(target)
            p = b.project(
              p,
              outer
                .fields
                .indices
                .map(i => ColRef(i, outer.fields(i).ptype, outer.fields(i).name)) :+ bound,
              Schema(outer.fields :+ Field(targetName, bound.ptype))
            )
            val mark = rewrite(inMark(sub, UnquotedIdentifier(targetName, NoSpan)))
            if negate then
              Not(mark, NoSpan)
            else
              mark
          catch
            case NonFatal(_) =>
              p = saved
              // As before this rewrite: IN over a list is rewritten inside, InRelation is kept
              e match
                case _: InRelation | _: NotInRelation =>
                  e
                case _ =>
                  e.mapChildExpressions(rewrite)
        case _: SubQueryExpression | _: Exists | _: InRelation | _: NotInRelation =>
          e
        case other =>
          // Top-down, so that subqueries are rewritten as a whole, not from their insides
          other.mapChildExpressions(rewrite)
    val rewritten = rewrite(expr)
    (p, rewritten)

  end rewriteSubqueries

  /**
    * The target, the subquery, and whether it is negated, of `x [NOT] IN (subquery)` whose subquery
    * is correlated to `outer` and selects one plain value over its WHERE: the shape [[inMark]]
    * rewrites
    */
  private def correlatedIn(e: Expression, outer: Schema): Option[(Expression, Relation, Boolean)] =
    val parsed =
      Binder.expandTemplates(e) match
        case in: InRelation =>
          Some((in.a, in.in, false))
        case in: NotInRelation =>
          Some((in.a, in.in, true))
        case _ =>
          None
    parsed.filter((_, sub, _) => inValue(sub).isDefined && isCorrelated(sub, outer))

  /** The select item and its input of a subquery `select [distinct] v from ... [where ...]` */
  private def inValue(sub: Relation): Option[(Expression, Relation)] =
    val project =
      stripWrappers(sub) match
        case p: Project =>
          Some(p)
        case d: Distinct =>
          Some(d.child)
        case _ =>
          None
    project.flatMap { p =>
      val value =
        p.selectItems match
          case List(s: SingleColumn) =>
            Some(s.expr)
          case List(a: Alias) =>
            Some(a.expr)
          case _ =>
            None
      value
        .filter(v =>
          !Binder.containsAggregate(v) && !Binder.containsWindow(v) && !hasSubquery(v) &&
            !isStar(v) && !isGrouped(p.child) && !limitsOrSorts(p.child) &&
            !callsVolatile(SubQueryExpression(sub, NoSpan))
        )
        .map(v => (v, p.child))
    }

  private def limitsOrSorts(r: Relation): Boolean =
    stripWrappers(r) match
      case _: Limit | _: Sort =>
        true
      case f: Filter =>
        limitsOrSorts(f.child)
      case _ =>
        false

  /**
    * `target IN (sub)` as a CASE over three EXISTS: a value equal to the target, a NULL value, or
    * any row for a NULL target. `target` names a column of the outer query that the subquery can't
    * hide
    */
  private def inMark(sub: Relation, target: Expression): Expression =
    val (value, input)                               = inValue(sub).get
    def exists(cond: Option[Expression]): Expression =
      val filtered =
        cond match
          case None =>
            input
          case Some(c) =>
            input match
              case f: Filter =>
                Filter(f.child, And(f.filterExpr, c, NoSpan), f.span)
              case other =>
                Filter(input, c, NoSpan)
      val one = SingleColumn(NameExpr.fromString("one"), LongLiteral(1, "1", NoSpan), NoSpan)
      Exists(SubQueryExpression(Project(filtered, List(one), NoSpan), NoSpan), NoSpan)
    CaseExpr(
      None,
      List(
        WhenClause(exists(Some(Eq(value, target, NoSpan))), TrueLiteral(NoSpan), NoSpan),
        WhenClause(exists(Some(IsNull(value, NoSpan))), NullLiteral(NoSpan), NoSpan),
        WhenClause(And(IsNull(target, NoSpan), exists(None), NoSpan), NullLiteral(NoSpan), NoSpan)
      ),
      Some(FalseLiteral(NoSpan)),
      NoSpan
    )

  /**
    * Whether to join scalar subquery `sub` to its one-row result instead of computing it now: with
    * an accelerator that [[PlanAccelerator.joinsScalarSubqueries]] and
    * `distributed_scalar_subquery_joins`, an uncorrelated global aggregate not computed yet
    */
  private[engine] def joinsScalarSubquery(sub: Relation): Boolean =
    !noScalarJoins && accelerator.exists(_.joinsScalarSubqueries) &&
      enabled(Optimization.GpuOffload) && enabled(Optimization.DistributedScalarSubqueryJoins) &&
      !scalarResults.containsKey(sub) && (
        sub match
          case p: Project =>
            p.selectItems.size == 1 && Binder.containsAggregate(p.selectItems.head) &&
            !callsVolatile(p.selectItems.head) && !isGrouped(p.child) &&
            joinsOrAggregates(p.child) && !isCorrelated(sub, Schema.empty)
          case _ =>
            false
      )

  // A subquery over a plain filtered scan stays a constant, which may prune the scan it compares
  private def joinsOrAggregates(r: LogicalPlan): Boolean =
    r match
      case _: Join | _: GroupBy | _: Agg =>
        true
      case other =>
        other.children.exists(joinsOrAggregates)

  /**
    * `outer` left-joined (on no keys) to the one row of global aggregate `sub`, and the name of the
    * column holding its value
    */
  private def joinScalar[P](
      b: JoinPlanBuilder[P] & AggPlanBuilder[P],
      outer: P,
      sub: Relation,
      plan: Relation => P
  ): (P, String) =
    scalarJoins = true
    val inner = plan(sub)
    val field = b.op(inner).schema(0)
    requireOneColumn(b.op(inner).schema.size)
    val name  = hiddenName("sq")
    val named = b.project(
      inner,
      IndexedSeq(ColRef(0, field.ptype, field.name)),
      Schema(IndexedSeq(Field(name, field.ptype)))
    )
    (b.join(outer, named, JoinKind.Left, IndexedSeq.empty, IndexedSeq.empty, None, false), name)

  /** Whether a subquery references columns of the enclosing schema */
  private[plan] def isCorrelated(sub: Relation, outer: Schema): Boolean =
    def check(): Boolean =
      correlationChecks += 1
      try
        Planner.nested(this).planRelation(sub)
        false
      catch
        case e: ColumnNotFound =>
          true
    if enabled(Optimization.PlanningMemo) then
      // Asked several times per subquery while planning a query (`planning_memo`)
      val known = correlatedSubqueries.get(sub)
      if known != null then
        known
      else
        val c = check()
        correlatedSubqueries.put(sub, c)
        c
    else
      check()

  // Whether each subquery planned so far is correlated, by identity
  private[plan] val correlatedSubqueries = java.util.IdentityHashMap[Relation, java.lang.Boolean]()

  /** How many times this planner planned a subquery to tell whether it is correlated (for tests) */
  private[engine] var correlationChecks: Int = 0

  /**
    * A filter conjunct that is EXISTS, NOT EXISTS, IN, or NOT IN over a subquery (correlated or
    * not), which the runtime binder turns into a join
    */
  private[engine] def subqueryConjunct(c: Expression): Option[SubqueryConjunct] =
    c match
      case e: Exists =>
        Some(SubqueryConjunct.Exists(subqueryRelation(e.child), negate = false))
      case Not(e: Exists, _) =>
        Some(SubqueryConjunct.Exists(subqueryRelation(e.child), negate = true))
      case in: InRelation =>
        Some(SubqueryConjunct.In(in.a, in.in, negate = false))
      case in: NotInRelation =>
        Some(SubqueryConjunct.In(in.a, in.in, negate = true))
      case Not(in: InRelation, _) =>
        Some(SubqueryConjunct.In(in.a, in.in, negate = true))
      case _ =>
        None

  /** Whether a subquery reads no column of an enclosing relation */
  private[engine] def isUncorrelated(sub: Relation): Boolean = !isCorrelated(sub, Schema.empty)

  private[plan] def subqueryRelation(e: Expression): Relation =
    e match
      case s: SubQueryExpression =>
        s.query
      case p: ParenthesizedExpression =>
        subqueryRelation(p.child)
      case r: Relation =>
        r
      case other =>
        throw StatusCode.NOT_IMPLEMENTED.newException(s"Unsupported EXISTS argument: ${other}")

  /** Peel wrappers that don't change the rows of a subquery */
  private[plan] def stripWrappers(r: Relation): Relation =
    r match
      case q: Query =>
        stripWrappers(q.body)
      case b: BracedRelation =>
        stripWrappers(b.child)
      case s: SelectAsAlias =>
        stripWrappers(s.child)
      case other =>
        other

  /**
    * Plan a correlated subquery body `[Project] Filter(child, cond)`: conjuncts referencing only
    * the child stay as a filter (`filtered`, or `plan` of the child when there are none); the rest
    * are returned as correlated conditions, with the select items
    */
  private[plan] def planCorrelated[P](
      sub: Relation,
      outer: Schema,
      plan: Relation => P,
      filtered: Filter => P
  ): (P, List[Expression], Option[List[Attribute]]) =
    val (items, body) =
      stripWrappers(sub) match
        case p: Project =>
          (Some(p.selectItems), stripWrappers(p.child))
        case d: Distinct =>
          (Some(d.child.selectItems), stripWrappers(d.child.child))
        case other =>
          (None, other)
    body match
      case f: Filter =>
        // Planning is lazy, so planning the child only to learn its schema is cheap
        val childSchema = namedColumns(f.child)
        // The subquery's expressions don't know the types of outer columns
        def isSafe(c: Expression): Boolean =
          cannotFail(c) ||
            !hasSubquery(c) && (
              try
                Selection.isSafe(residualBinder(outer, childSchema).bind(c))
              catch
                case _: ColumnNotFound =>
                  false
            )
        val (local, correlated) = factorOrs(splitConjuncts(f.filterExpr), isSafe).partition(c =>
          bindsIn(c, childSchema)
        )
        val body =
          if local.isEmpty then
            plan(f.child)
          else
            filtered(Filter(f.child, local.reduce((a, b) => And(a, b, NoSpan)), f.span))
        (body, correlated, items)
      case other =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"Unsupported correlated subquery shape: ${other.nodeName}")

  end planCorrelated

  /**
    * The error of a correlated scalar subquery over rows of `outer`, which failed with `alone` when
    * planned alone and with `joined` when joined to the rows: `alone` if it misses a column that
    * isn't of `outer` either, such as one of an enclosing query further out
    */
  private[engine] def correlationError(
      alone: ColumnNotFound,
      joined: Throwable,
      outer: Schema
  ): ColumnNotFound =
    def outerColumn(e: ColumnNotFound): Option[String] = e
      .column
      .collect {
        case (qualifier, name) if BindScope(outer).find(qualifier, name).isDefined =>
          (qualifier.toList :+ name).mkString(".")
      }
    (outerColumn(alone), joined) match
      case (None, _) =>
        alone
      case (_, e: ColumnNotFound) if outerColumn(e).isEmpty =>
        e
      case (Some(column), e) =>
        val unsupported = UnsupportedCorrelation(
          e match
            case w: WvletLangException =>
              w.message
            case _ =>
              s"Unsupported correlated scalar subquery: it can read ${column} of the outer row only in equalities of its filter, such as x = ${column}"
        )
        alone.errorNodes.foreach(unsupported.addErrorNode)
        unsupported

  private[engine] def bindsIn(e: Expression, schema: Schema): Boolean =
    try
      Binder(Planner.nested(this), BindScope(schema)).bind(e)
      true
    catch
      case _: ColumnNotFound =>
        false

  /** Split correlated conditions into (inner key, outer key) equalities and the rest */
  private[plan] def correlationKeys(
      conds: List[Expression],
      inner: Schema,
      outer: Schema
  ): (List[(Expression, Expression)], List[Expression]) =
    val keys  = List.newBuilder[(Expression, Expression)]
    val other = List.newBuilder[Expression]
    conds.foreach {
      // Wvlet's `x = null` (and `x is null`) is a null check (see Binder), not a key
      case c @ Eq(_, _: NullLiteral, _) =>
        other += c
      case eq: Eq
          if bindsIn(eq.left, inner) && !bindsIn(eq.right, inner) && bindsIn(eq.right, outer) =>
        keys += ((eq.left, eq.right))
      case eq: Eq
          if bindsIn(eq.right, inner) && !bindsIn(eq.left, inner) && bindsIn(eq.left, outer) =>
        keys += ((eq.right, eq.left))
      case c =>
        other += c
    }
    (keys.result(), other.result())

  /** Equi-join keys bound on both sides and cast to common types */
  private[plan] def joinKeys(
      lb: Binder,
      rb: Binder,
      pairs: Seq[(Expression, Expression)]
  ): (IndexedSeq[VExpr], IndexedSeq[VExpr]) =
    val bound = pairs.map { (l, r) =>
      val le = lb.bind(l)
      val re = rb.bind(r)
      val t  = PType.compared(le.ptype, re.ptype)
      (comparedIn(le, t), comparedIn(re, t))
    }
    (bound.map(_._1).toIndexedSeq, bound.map(_._2).toIndexedSeq)

  /** `e` in the type [[PType.compared]] gave: a boolean beside a number is an integer first */
  private[engine] def comparedIn(e: VExpr, t: PType): VExpr =
    if e.ptype == PType.Bool && t.isNumeric then
      castExpr(castExpr(e, PType.Int32), t)
    else
      castExpr(e, t)

  private[engine] def castExpr(e: VExpr, t: PType): VExpr =
    if e.ptype == t then
      e
    else
      CastExpr(e, t)

  /** Residual condition over (outer ++ inner) with inner-first name resolution */
  private[plan] def residualBinder(outer: Schema, inner: Schema): Binder = Binder(
    this,
    BindScope(inner, offset = outer.size, parent = Some(BindScope(outer)))
  )

  /**
    * A correlated [NOT] EXISTS / [NOT] IN filter conjunct over `p` as a semi or anti join with the
    * decorrelated subquery body, which `plan` and `filtered` plan as in [[planCorrelated]]. The
    * correlation equalities are hash keys (a nested loop join without any), the other correlated
    * conditions a residual over p ++ body, with inner names resolving first. An IN also joins on
    * the target and the select item.
    *
    * NOT IN keeps SQL semantics: a row passes when no body row of its correlation group makes
    * `target <> value` other than TRUE, that is, an anti join on the correlation keys with the
    * residual `rest and (target = value or target is null or value is null)`
    */
  private[engine] def correlatedJoin[P](
      b: JoinPlanBuilder[P] & AggPlanBuilder[P],
      p: P,
      s: SubqueryConjunct,
      plan: Relation => P,
      filtered: Filter => P
  ): P =
    val outer                      = b.op(p).schema
    val (inner, correlated, items) = planCorrelated(s.sub, outer, plan, filtered)
    val innerSchema                = b.op(inner).schema
    val (pairs, rest)              = correlationKeys(correlated, innerSchema, outer)
    val lb                         = Binder(this, BindScope(outer))
    val (lk, rk) = joinKeys(lb, Binder(this, BindScope(innerSchema)), pairs.map(p => (p._2, p._1)))
    def residual(body: Schema): List[VExpr] = rest.map(residualBinder(outer, body).bind)
    def join(
        body: P,
        kind: JoinKind,
        lk: IndexedSeq[VExpr],
        rk: IndexedSeq[VExpr],
        res: List[VExpr]
    ) =
      // Build on the body unless it is larger than p
      val buildLeft =
        lk.nonEmpty &&
          swapSemiBuild(
            b.buildRows(body),
            b.buildRows(p),
            CardinalityEstimator.aggregates(b.op(body))
          )
      b.join(p, body, kind, lk, rk, res.reduceOption((x, y) => AndExpr(x, y)), buildLeft)
    s match
      case SubqueryConjunct.Exists(sub, _) =>
        checkExistsItems(sub, items, outer)
      case _ =>
    s match
      case SubqueryConjunct.Exists(sub, negate)
          if alwaysExists(sub, items, correlated, outer, innerSchema) =>
        if negate then
          b.filter(p, Const(false, PType.Bool))
        else
          p
      case SubqueryConjunct.Exists(_, negate) =>
        val kind =
          if negate then
            JoinKind.Anti
          else
            JoinKind.Semi
        join(inner, kind, lk, rk, residual(innerSchema))
      case SubqueryConjunct.In(a, _, negate) =>
        // The compared value: the single select item, after the body's columns
        val (valued, valueIdx) =
          items match
            case Some(its) =>
              val (exprs, fields) = bindItems(Binder(this, BindScope(innerSchema)), its)
              val proj            = b.project(
                inner,
                innerSchema
                  .fields
                  .indices
                  .map(i => ColRef(i, innerSchema(i).ptype, innerSchema(i).name)) ++ exprs,
                Schema(innerSchema.fields ++ fields.map(f => f.withName(hiddenName("in"))))
              )
              (proj, innerSchema.size)
            case None =>
              (inner, 0)
        val vs = b.op(valued).schema
        requireOneColumn(
          if items.isDefined then
            vs.size - valueIdx
          else
            vs.size
        )
        val target = lb.bind(a)
        val t      = PType.compared(target.ptype, vs(valueIdx).ptype)
        val x      = comparedIn(target, t)
        if !negate then
          val y = comparedIn(ColRef(valueIdx, vs(valueIdx).ptype, vs(valueIdx).name), t)
          join(valued, JoinKind.Semi, x +: lk, y +: rk, residual(vs))
        else
          // The value over p ++ body, as the residual reads it
          val y = comparedIn(
            ColRef(outer.size + valueIdx, vs(valueIdx).ptype, vs(valueIdx).name),
            t
          )
          val same = OrExpr(
            OrExpr(Compare(CmpOp.Eq, x, y), IsNullExpr(x, negate = false)),
            IsNullExpr(y, negate = false)
          )
          join(valued, JoinKind.Anti, lk, rk, residual(vs) :+ same)
    end match

  end correlatedJoin

  /**
    * A correlated scalar subquery `[Project(agg)] Filter(child, k_inner = k_outer and ...)` as an
    * aggregation grouped by the inner keys, left-joined to the outer input. Returns the joined plan
    * and the name of the column holding the subquery value.
    *
    * An outer row without a group gets the subquery's value over no rows: NULL for most aggregates,
    * but 0 for `count`. When that value is not NULL, it is projected for the rows whose (never NULL
    * when matched) joined key is NULL. A select item without an aggregate call (`42`, `coalesce(c,
    * 0)`) has no row to evaluate on there, so its value is the left join's NULL; a matched outer
    * row whose group has several rows fails, as in SQL
    */
  private[plan] def decorrelateScalar[P](
      b: JoinPlanBuilder[P] & AggPlanBuilder[P],
      outer: P,
      sub: Relation,
      plan: Relation => P,
      filtered: Filter => P
  ): (P, String) =
    val outerSchema = b.op(outer).schema
    if isGroupedBody(sub) then
      // Its value is per group, and a HAVING condition isn't a WHERE: a decorrelation would
      // aggregate the groups instead of their rows
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException("Unsupported correlated scalar subquery with GROUP BY or HAVING")
    val (inner, correlated, items) = planCorrelated(sub, outerSchema, plan, filtered)
    val innerSchema                = b.op(inner).schema
    val (pairs, rest)              = correlationKeys(correlated, innerSchema, outerSchema)
    if rest.nonEmpty || pairs.isEmpty then
      // A column of neither side is the error to report
      rest.foreach(residualBinder(outerSchema, innerSchema).bind)
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          "Unsupported correlated scalar subquery: its filter can read the outer row only in equalities, such as inner_column = outer_column"
        )
    val ib       = Binder(this, BindScope(innerSchema))
    val ob       = Binder(this, BindScope(outerSchema))
    val keyNames = pairs.indices.map(_ => hiddenName("k"))
    // Rows whose keys are equal once compared ('1' and '01' with a number) are one group
    val (outerKeys, bodyKeys) = joinKeys(ob, ib, pairs.map(_.swap))
    items.foreach(its => requireOneColumn(its.size))
    val bodyItem = items
      .flatMap(_.headOption)
      .getOrElse {
        throw StatusCode.NOT_IMPLEMENTED.newException("A scalar subquery needs a select item")
      }
    val distinct =
      stripWrappers(sub) match
        case _: Distinct =>
          !Binder.containsAggregate(bodyItem)
        case _ =>
          false
    val (rows, innerKeys, item) =
      if distinct then
        // The distinct values of each group, NULL among them, are its rows
        val v      = ib.bind(bodyItem)
        val name   = hiddenName("v")
        val schema = Schema(
          keyNames.zip(bodyKeys).map((n, k) => Field(n, k.ptype)) :+ Field(name, v.ptype)
        )
        val values = b.aggregate(inner, bodyKeys :+ v, IndexedSeq.empty, schema)
        val refs   = bodyKeys.indices.map(i => ColRef(i, bodyKeys(i).ptype, keyNames(i)))
        (values, refs, UnquotedIdentifier(name, bodyItem.span))
      else
        (inner, bodyKeys, bodyItem)
    val rowsSchema = b.op(rows).schema
    val aggCtx     = AggContext(BindScope(rowsSchema), keyNames, innerKeys, singleRow = true)
    val value      = Binder(this, BindScope(aggCtx.outputSchema), Some(aggCtx)).bind(item)
    // An item without an aggregate call reads the group's only row, and SQL fails for an outer
    // row whose group has several: the groups' row counts are checked above the join
    val rowCount =
      Option.unless(aggCtx.callsAggregate)(
        aggCtx.addCall(
          AggCall(
            "count_star",
            Nil,
            distinct = false,
            filter = None,
            Aggregates.resultType("count_star", Nil)
          )
        )
      )
    val calls     = aggCtx.calls.toIndexedSeq
    val agg       = b.aggregate(rows, innerKeys, calls, aggCtx.outputSchema)
    val valueName = hiddenName("sq")
    val proj      = b.project(
      agg,
      innerKeys.indices.map(i => aggCtx.keyRef(i)).toIndexedSeq ++ (value +: rowCount.toSeq),
      Schema(
        keyNames.indices.map(i => Field(keyNames(i), innerKeys(i).ptype)).toIndexedSeq ++ (
          Field(valueName, value.ptype) +: rowCount.map(n => Field(hiddenName("n"), n.ptype)).toSeq
        )
      )
    )
    val joined = b.join(
      outer,
      proj,
      JoinKind.Left,
      outerKeys,
      innerKeys.indices.map(aggCtx.keyRef),
      None,
      buildLeft = false
    )
    val empty =
      if aggCtx.callsAggregate then
        emptyGroupValue(
          rowsSchema,
          innerKeys,
          calls,
          aggCtx.outputSchema,
          value,
          perRow = callsVolatile(item)
        )
      else
        None
    val valueIdx = outerSchema.size + innerKeys.size
    (empty, rowCount) match
      case (None, Some(_)) =>
        val js      = b.op(joined).schema
        val v       = ColRef(valueIdx, js(valueIdx).ptype, js(valueIdx).name)
        val n       = ColRef(valueIdx + 1, js(valueIdx + 1).ptype, js(valueIdx + 1).name)
        val checked = RowFns("single_row", Seq(n, v), v.ptype, nullSafe = true)("single_row")
        val exprs   = (0 until valueIdx).map(i => ColRef(i, js(i).ptype, js(i).name)) :+ checked
        (b.project(joined, exprs, Schema(js.fields.take(valueIdx + 1))), valueName)
      case (None, None) =>
        (joined, valueName)
      case (Some(empty), _) =>
        val js        = b.op(joined).schema
        val keyIdx    = outerSchema.size
        val unmatched = IsNullExpr(
          ColRef(keyIdx, js(keyIdx).ptype, js(keyIdx).name),
          negate = false
        )
        val v     = ColRef(valueIdx, js(valueIdx).ptype, js(valueIdx).name)
        val exact = CaseWhen(Seq(unmatched -> empty), Some(v), v.ptype)
        val exprs = js
          .fields
          .indices
          .map(i =>
            if i == valueIdx then
              exact
            else
              ColRef(i, js(i).ptype, js(i).name)
          )
        (b.project(joined, exprs, js), valueName)

  end decorrelateScalar

  /**
    * The value of an aggregating scalar subquery over a group without rows: None when it is NULL.
    * It is a constant computed at plan time, or, with `perRow` (the item calls `random()`) and when
    * computing it fails (no row may need it), the item over the calls' values, evaluated per row
    */
  private[plan] def emptyGroupValue(
      inputSchema: Schema,
      keys: IndexedSeq[VExpr],
      calls: IndexedSeq[AggCall],
      aggSchema: Schema,
      value: VExpr,
      perRow: Boolean
  ): Option[VExpr] =
    val callFields = aggSchema.fields.drop(keys.size)
    val global     = HashAggOp(
      BatchesOp(inputSchema, Seq.empty),
      IndexedSeq.empty,
      calls,
      Schema(callFields)
    )
    // The aggregation's layout (keys, then calls), with NULL keys. A constant key (`1 = outer.a`)
    // keeps its value: the item's own `1` reads it
    val row = ProjectOp(
      global,
      keys.map { k =>
        if k.isConstant then
          k
        else
          Const(null, k.ptype)
      } ++ callFields.indices.map(i => ColRef(i, callFields(i).ptype, callFields(i).name)),
      aggSchema
    )
    val input              = Operator.materialize(row)
    def substituted: VExpr = VExprs.mapRefs(
      value,
      c => Const(input.columns(c.index).get(0), c.ptype)
    )
    if perRow then
      Some(substituted)
    else
      try
        val result = Operator.materialize(
          ProjectOp(
            BatchesOp(aggSchema, Seq(input)),
            IndexedSeq(value),
            Schema(IndexedSeq(Field("v", value.ptype)))
          )
        )
        val v = result.columns(0)
        if v.isNull(0) then
          None
        else
          Some(Const(v.get(0), value.ptype))
      catch
        case NonFatal(_) =>
          Some(substituted)

  end emptyGroupValue

  /**
    * Whether a correlated EXISTS is over an aggregation without GROUP BY, which returns one row
    * also over no rows. HAVING is a filter like WHERE here: over a GROUP BY the subquery returns
    * the groups that pass, and without one a HAVING can't be told from a WHERE, except that it
    * reads no column of the subquery outside aggregates. A condition that could be either is
    * rejected
    */
  private def alwaysExists(
      sub: Relation,
      items: Option[List[Attribute]],
      correlated: List[Expression],
      outer: Schema,
      inner: Schema
  ): Boolean =
    val grouped = isGroupedBody(sub)
    // `unnest(array_agg(c))` returns no rows over no rows
    val aggregates = items.exists(its =>
      its.exists(Binder.containsAggregate) && its.forall(i => unnestArg(i).isEmpty)
    )
    if !aggregates || grouped then
      false
    else
      // Binding the conditions also rejects unknown columns
      correlated.foreach { c =>
        val refs = mutable.BitSet.empty
        VExprs.collectRefs(residualBinder(outer, inner).bind(c), refs)
        if !refs.exists(_ >= outer.size) then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"Unsupported correlated EXISTS over an aggregate: a condition over outer columns only: ${c}"
            )
      }
      true

  end alwaysExists

  /** Whether the select of a subquery reads a GROUP BY (or a HAVING, which is one without keys) */
  private def isGroupedBody(sub: Relation): Boolean =
    stripWrappers(sub) match
      case p: Project =>
        isGrouped(p.child)
      case d: Distinct =>
        isGrouped(d.child.child)
      case _ =>
        false

  /**
    * Check the select items of a correlated EXISTS, which its plan doesn't read: an item without
    * aggregates binds over the subquery's input and the outer row (inner names first), and an
    * aggregate reads a column of the subquery: one over outer columns only belongs to the outer
    * query, which SQL rejects here
    */
  private def checkExistsItems(sub: Relation, items: Option[List[Attribute]], outer: Schema): Unit =
    items.foreach { its =>
      lazy val binder = residualBinder(outer, namedColumns(selectInput(sub)))
      def checkAggregates(e: Expression): Unit =
        Binder.expandTemplates(e) match
          case _: SubQueryExpression | _: Exists | _: InRelation | _: NotInRelation =>
          case f: FunctionApply
              if f.window.isEmpty && Aggregates.isAggregate(Binder.functionName(f)) =>
            val refs = mutable.BitSet.empty
            Binder.callArgs(f).foreach(a => VExprs.collectRefs(binder.bind(a), refs))
            if refs.nonEmpty && refs.forall(_ < outer.size) then
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(
                  s"An aggregate in a correlated EXISTS reads only columns of the outer query: ${f}"
                )
          case other =>
            other.children.foreach(checkAggregates)
      its.foreach {
        case _: AllColumns                                    =>
        case item if isStar(item)                             =>
        case SingleColumn(_, e, _) if isStar(e)               =>
        case SingleColumn(_, DotRef(_, _: Wildcard, _, _), _) =>
        case SingleColumn(_, _: Literal, _)                   =>
        case item if Binder.containsAggregate(item)           =>
          checkAggregates(item)
        case item if hasSubquery(item) || Binder.containsWindow(item) =>
        case item                                                     =>
          binder.bind(item)
      }
    }

  /** The input of a subquery's select: below its WHERE, GROUP BY, and HAVING */
  private def selectInput(sub: Relation): Relation =
    def below(r: Relation): Relation =
      stripWrappers(r) match
        case f: Filter =>
          below(f.child)
        case g: GroupBy =>
          below(g.child)
        case other =>
          other
    stripWrappers(sub) match
      case p: Project =>
        below(p.child)
      case d: Distinct =>
        below(d.child.child)
      case other =>
        below(other)

  private def isGrouped(r: Relation): Boolean =
    stripWrappers(r) match
      case f: Filter =>
        isGrouped(f.child)
      case _: GroupBy =>
        true
      case _ =>
        false

  /** A scalar subquery, or one compared by IN, returns one column */
  private[engine] def requireOneColumn(n: Int): Unit =
    if n > 1 then
      throw SubqueryColumnCount(n)

  /** `outer` with a column that is true, for an EXISTS that holds for every row */
  private def alwaysMarked[P](b: AggPlanBuilder[P], outer: P): (P, String) =
    val schema   = b.op(outer).schema
    val markName = hiddenName("exists")
    val marked   = b.project(
      outer,
      schema.fields.indices.map(i => ColRef(i, schema(i).ptype, schema(i).name)) :+
        Const(true, PType.Bool),
      Schema(schema.fields :+ Field(markName, PType.Bool))
    )
    (marked, markName)

  /**
    * A correlated EXISTS as a boolean column (never NULL): left join `outer` with the distinct
    * correlation keys of the subquery and flag the matched rows. With a correlated condition other
    * than a key equality, [[numberedMark]] flags them instead
    */
  private[plan] def decorrelateExists[P](
      b: JoinPlanBuilder[P] & AggPlanBuilder[P],
      outer: P,
      sub: Relation,
      plan: Relation => P,
      filtered: Filter => P
  ): (P, String) =
    val outerSchema                = b.op(outer).schema
    val (inner, correlated, items) = planCorrelated(sub, outerSchema, plan, filtered)
    val innerSchema                = b.op(inner).schema
    checkExistsItems(sub, items, outerSchema)
    if alwaysExists(sub, items, correlated, outerSchema, innerSchema) then
      return alwaysMarked(b, outer)
    val (pairs, rest) = correlationKeys(correlated, innerSchema, outerSchema)
    if rest.nonEmpty || pairs.isEmpty then
      return numberedMark(b, outer, inner, pairs, rest)
    val (lk, rk) = joinKeys(
      Binder(this, BindScope(outerSchema)),
      Binder(this, BindScope(innerSchema)),
      pairs.map(p => (p._2, p._1))
    )
    val keyFields = rk.map(k => Field(hiddenName("k"), k.ptype))
    val distinct  = b.aggregate(inner, rk, IndexedSeq.empty, Schema(keyFields))
    val keyRefs   = keyFields.indices.map(i => ColRef(i, keyFields(i).ptype, keyFields(i).name))
    val joined    = b.join(outer, distinct, JoinKind.Left, lk, keyRefs, None, buildLeft = false)
    val markName  = hiddenName("exists")
    val marked    = b.project(
      joined,
      outerSchema.fields.indices.map(i => ColRef(i, outerSchema(i).ptype, outerSchema(i).name)) :+
        IsNullExpr(ColRef(outerSchema.size, keyFields(0).ptype, keyFields(0).name), negate = true),
      Schema(outerSchema.fields :+ Field(markName, PType.Bool))
    )
    (marked, markName)

  end decorrelateExists

  /**
    * A correlated EXISTS as a boolean column, for any correlated conditions (Decorrelate/Rule.lean,
    * markNumbered): number the rows of `outer`, semi join them with `inner` on the correlation keys
    * and the other conditions, and left join the numbered rows with the numbers that matched
    */
  private def numberedMark[P](
      b: JoinPlanBuilder[P] & AggPlanBuilder[P],
      outer: P,
      inner: P,
      pairs: List[(Expression, Expression)],
      rest: List[Expression]
  ): (P, String) =
    val outerSchema = b.op(outer).schema
    val innerSchema = b.op(inner).schema
    val n           = outerSchema.size
    val row         = Field(hiddenName("row"), PType.Int64)
    val numbered    = b.window(
      outer,
      IndexedSeq(WindowCall("row_number", Nil, Nil, Nil, None, ignoreNulls = false, PType.Int64)),
      Schema(outerSchema.fields :+ row)
    )
    val rows     = b.sharedInput(numbered, (0 to n), "ExistsMarkRows")
    val rowsRead = rows()
    val (lk, rk) = joinKeys(
      Binder(this, BindScope(b.op(rowsRead).schema)),
      Binder(this, BindScope(innerSchema)),
      pairs.map(p => (p._2, p._1))
    )
    val residual = rest
      .map(residualBinder(b.op(rowsRead).schema, innerSchema).bind)
      .reduceOption((x, y) => AndExpr(x, y))
    val matched = b.join(rowsRead, inner, JoinKind.Semi, lk, rk, residual, buildLeft = false)
    val numbers = b.project(
      matched,
      IndexedSeq(ColRef(n, PType.Int64, row.name)),
      Schema(IndexedSeq(row))
    )
    val joined = b.join(
      rows(),
      numbers,
      JoinKind.Left,
      IndexedSeq(ColRef(n, PType.Int64, row.name)),
      IndexedSeq(ColRef(0, PType.Int64, row.name)),
      None,
      buildLeft = false
    )
    val markName = hiddenName("exists")
    val marked   = b.project(
      joined,
      outerSchema.fields.indices.map(i => ColRef(i, outerSchema(i).ptype, outerSchema(i).name)) :+
        IsNullExpr(ColRef(n + 1, PType.Int64, row.name), negate = true),
      Schema(outerSchema.fields :+ Field(markName, PType.Bool))
    )
    (marked, markName)

  end numberedMark

  /**
    * Whether `e` calls a non-deterministic function (`random()`), whose calls each draw their own
    * values: merged into one query, equal calls would be computed once
    */
  private[plan] def callsVolatile(e: Expression): Boolean = Binder.callsVolatile(e)

  /** Uncorrelated scalar subquery as a constant */
  def bindScalarSubquery(binder: Binder, sub: Relation): VExpr =
    val cached = scalarResults.get(sub)
    if cached != null then
      cached
    else
      val v = evalScalarSubquery(sub)
      scalarResults.put(sub, v)
      v

  private[plan] def evalScalarSubquery(sub: Relation): VExpr =
    val op = Planner.nested(this).plan(sub)
    requireOneColumn(op.schema.size)
    val b = Operator.materialize(op)
    if b.size > 1 then
      throw RowFns.severalRows()
    val t = op.schema.fields.headOption.map(_.ptype).getOrElse(PType.Null)
    val v =
      if b.size == 0 || b.numColumns == 0 then
        null
      else
        b.columns(0).get(0)
    Const(v, t)

  /**
    * The rows of an uncorrelated IN subquery, computed once per query: the binder binds window
    * calls and group keys twice, and both bindings must hold the same rows to be found again
    */
  private def subqueryRows(sub: Relation, op: => Operator): (Schema, Batch) =
    val cached = inSubqueryRows.get(sub)
    if cached != null then
      cached
    else
      val o    = op
      val rows = (o.schema, Operator.materialize(o))
      inSubqueryRows.put(sub, rows)
      rows

  /** IN (subquery) in a non-filter position: an uncorrelated value set */
  def bindInSubquery(binder: Binder, a: Expression, sub: Relation, negate: Boolean): VExpr =
    val (schema, b) = subqueryRows(sub, Planner.nested(this).plan(sub))
    requireOneColumn(schema.size)
    val target = binder.bind(a)
    val t      = PType.compared(target.ptype, schema(0).ptype)
    val col    = Kernels.comparedIn(b.columns(0), t)
    val values = (0 until b.size).map(col.get)
    InList(comparedIn(target, t), values.filter(_ != null).toSet, values.contains(null), negate)

  /** (a, b) [NOT] IN (subquery) over an uncorrelated subquery, with SQL NULL semantics */
  def bindTupleInSubquery(
      binder: Binder,
      tuple: List[Expression],
      sub: Relation,
      negate: Boolean
  ): VExpr =
    val (schema, b) = subqueryRows(sub, Planner.nested(this).planRelation(sub))
    if schema.size != tuple.size then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Tuple size mismatch: ${tuple.size} vs ${schema.size} subquery columns")
    val targets = tuple.map(binder.bind)
    val types   = targets.indices.map(i => PType.compared(targets(i).ptype, schema(i).ptype))
    val cols    = types.indices.map(i => Kernels.comparedIn(b.columns(i), types(i)))
    val rows    = (0 until b.size).map(r => cols.map(_.get(r)))
    // The subquery's text, as bindings of it may read other rows (random(), a limit)
    val key = Encoding.md5(KeyedFn.textOf(sub))
    RowFns(
      if negate then
        "tuple_not_in"
      else
        "tuple_in"
      ,
      targets.indices.map(i => comparedIn(targets(i), types(i))),
      PType.Bool,
      nullSafe = true
    )("tuple_in", key, negate, rows)

  end bindTupleInSubquery

  def bindExists(binder: Binder, e: Exists): VExpr = Const(
    Planner.nested(this).hasRows(subqueryRelation(e.child)),
    PType.Bool
  )

  /** Whether an uncorrelated subquery has a row, reading no more batches than it takes to know */
  private[engine] def hasRows(sub: Relation): Boolean =
    val op = plan(sub)
    try Iterator.continually(op.next()).takeWhile(_ != null).exists(_.size > 0)
    finally op.close()

end PlannerSubqueries
