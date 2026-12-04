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
package wvlet.lang.runner.federation

import wvlet.lang.api.Span
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.expr.And
import wvlet.lang.model.expr.ContextInputRef
import wvlet.lang.model.expr.DotRef
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.FunctionApply
import wvlet.lang.model.expr.Identifier
import wvlet.lang.model.expr.JoinOn
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.expr.This
import wvlet.lang.model.expr.Wildcard
import wvlet.lang.model.plan.AliasedRelation
import wvlet.lang.model.plan.Filter
import wvlet.lang.model.plan.Join
import wvlet.lang.model.plan.JoinType
import wvlet.lang.model.plan.Limit
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.Sort
import wvlet.lang.model.plan.TableScan

/**
  * The filter movement of a federated statement (toggle `federation_filter_pushdown`), as
  * `formal/WvletFormal/Federation/Split.lean` states it. Before the cut, each conjunct of a filter
  * directly over a join moves to the join input whose columns it reads: over an inner join to the
  * left input when it reads only left columns, else to the right input when it reads only right
  * columns; over a LEFT join only to the left (preserved) input. A conjunct reading both inputs, or
  * over a RIGHT, FULL, or asof join, stays above. Stacked filters merge, and the pass repeats below
  * each join. Semi and anti joins are `exists`/`in` conjuncts in the runner's plans: a conjunct
  * next to them already filters their left input, and a conjunct holding a subquery stays where it
  * is.
  */
object FederationPushdown:

  /** Where a conjunct over a join goes */
  enum Side:
    case Left
    case Right
    case Above

  /** A column a conjunct reads: `qualifier.name`, or a bare `name` */
  case class Ref(qualifier: Option[String], name: String)

  /**
    * The columns an expression reads, or None when it holds a subquery or a reference other than a
    * column name (`*`, `_`, `this`)
    */
  def refs(e: Expression): Option[Set[Ref]] =
    var hasPlan = false
    e.traversePlan { case _ =>
      hasPlan = true
    }
    if hasPlan then
      None
    else
      def loop(x: Expression): Option[List[Ref]] =
        x match
          case _: Wildcard =>
            None
          case DotRef(q: NameExpr, n, _, _) =>
            Some(List(Ref(Some(q.fullName), n.leafName)))
          case _: DotRef =>
            None
          case i: Identifier =>
            Some(List(Ref(None, i.leafName)))
          // The function name isn't a column
          case f: FunctionApply =>
            all(f.children.filterNot(_ eq f.base))
          case _: ContextInputRef | _: This =>
            None
          case other =>
            all(other.children)
      def all(xs: Seq[Expression]): Option[List[Ref]] =
        xs.foldLeft(Option(List.empty[Ref])) { (acc, c) =>
          for
            a <- acc
            b <- loop(c)
          yield a ++ b
        }
      loop(e).map(_.toSet)

  end refs

  /**
    * The row sources of a relation, by the qualifier that names their columns, when the relation is
    * a join tree of tables or aliased relations under filters, sorts, and limits. None for any
    * other relation, whose columns have only bare names
    */
  def sources(r: Relation): Option[List[(String, Relation)]] =
    r match
      case a: AliasedRelation =>
        Some(List(a.alias.leafName -> a))
      case t: TableScan =>
        Some(List(t.name.name -> t))
      case f: Filter =>
        sources(f.child)
      case s: Sort =>
        sources(s.child)
      case l: Limit =>
        sources(l.child)
      case j: Join =>
        for
          l <- sources(j.left)
          r <- sources(j.right)
        yield l ++ r
      case _ =>
        None

  private def columnNames(r: Relation): Set[String] = r.relationType.fields.map(_.name.name).toSet

  private def qualifiers(r: Relation): Set[String] = sources(r).toList.flatten.map(_._1).toSet

  /**
    * The type of `e` read over `r`: a column reference takes its column's type in `r`, since inside
    * an aggregation's sql template it is typed as the array of the group's values
    */
  def typeIn(r: Relation)(e: Expression): DataType =
    val column: Option[NamedType] =
      e match
        case DotRef(q: NameExpr, n, _, _) =>
          sources(r)
            .flatMap(_.find(_._1 == q.fullName))
            .flatMap((_, src) => src.relationType.fields.find(_.name.name == n.leafName))
        case i: Identifier =>
          r.relationType.fields.find(_.name.name == i.leafName)
        case _ =>
          None
    column.map(_.dataType).getOrElse(e.dataType)

  /** Whether every column `rs` names is a column of `r` */
  def resolves(rs: Set[Ref], r: Relation): Boolean =
    lazy val srcs = sources(r).getOrElse(Nil).toMap
    lazy val cols = columnNames(r)
    rs.forall {
      case Ref(Some(q), n) =>
        srcs.get(q).exists(s => columnNames(s).contains(n))
      case Ref(None, n) =>
        cols.contains(n)
    }

  /** Whether `e` reads only columns of `r`, so that it can run over `r` alone */
  def resolvesIn(e: Expression, r: Relation): Boolean = refs(e).exists(resolves(_, r))

  // Reads only columns of `side`, none of which `other` could also supply
  private def readsOnly(rs: Set[Ref], side: Relation, other: Relation): Boolean = rs.forall {
    case Ref(Some(q), n) =>
      qualifiers(side).contains(q) && !qualifiers(other).contains(q)
    case Ref(None, n) =>
      columnNames(side).contains(n) && !columnNames(other).contains(n)
  }

  /** The side of a join a conjunct moves to. A conjunct reading no column reads only the left */
  def side(j: Join, conjunct: Expression): Side =
    refs(conjunct) match
      case None =>
        Side.Above
      case Some(rs) =>
        if j.asof then
          Side.Above
        else
          j.joinType match
            case JoinType.InnerJoin | JoinType.CrossJoin | JoinType.ImplicitJoin =>
              if readsOnly(rs, j.left, j.right) then
                Side.Left
              else if readsOnly(rs, j.right, j.left) then
                Side.Right
              else
                Side.Above
            case JoinType.LeftOuterJoin =>
              if readsOnly(rs, j.left, j.right) then
                Side.Left
              else
                Side.Above
            case JoinType.RightOuterJoin | JoinType.FullOuterJoin =>
              Side.Above

  private def conjunction(ps: List[Expression], span: Span): Expression = ps.reduceLeft(
    And(_, _, span)
  )

  /** A filter of `ps` over `c`, merged into `c` when `c` is a filter, and none for no conjuncts */
  private def mkFilter(ps: List[Expression], c: Relation, span: Span): Relation =
    c match
      case Filter(child, e, s) =>
        Filter(child, conjunction(ps ++ FederationSplit.conjuncts(e), s), s)
      case _ if ps.isEmpty =>
        c
      case _ =>
        Filter(c, conjunction(ps, span), span)

  /** Move filter conjuncts toward the joins' inputs, keeping the rows of the plan */
  def pushFilters(p: LogicalPlan): LogicalPlan =
    p match
      case Filter(Filter(c, inner, _), outer, span) =>
        pushFilters(
          Filter(
            c,
            conjunction(FederationSplit.conjuncts(outer) ++ FederationSplit.conjuncts(inner), span),
            span
          )
        )
      case Filter(j: Join, e, span) =>
        val ps          = FederationSplit.conjuncts(e)
        val sides       = ps.map(c => c -> side(j, c))
        def to(s: Side) = sides.collect { case (c, `s`) =>
          c
        }
        val left  = pushFilters(mkFilter(to(Side.Left), j.left, span)).asInstanceOf[Relation]
        val right = pushFilters(mkFilter(to(Side.Right), j.right, span)).asInstanceOf[Relation]
        mkFilter(to(Side.Above), j.copy(left = left, right = right), span)
      case Filter(c, e, span) =>
        mkFilter(FederationSplit.conjuncts(e), pushFilters(c).asInstanceOf[Relation], span)
      // The join condition stays as it is
      case j: Join =>
        j.copy(
          left = pushFilters(j.left).asInstanceOf[Relation],
          right = pushFilters(j.right).asInstanceOf[Relation]
        )
      case other =>
        other.mapChildren(pushFilters)

end FederationPushdown
