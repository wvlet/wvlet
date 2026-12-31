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

import wvlet.lang.compiler.udf.UdfCalls
import wvlet.lang.model.expr.Alias
import wvlet.lang.model.expr.AllColumns
import wvlet.lang.model.expr.And
import wvlet.lang.model.expr.Attribute
import wvlet.lang.model.expr.ContextInputRef
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.InterpolatedString
import wvlet.lang.model.expr.JoinOn
import wvlet.lang.model.expr.SingleColumn
import wvlet.lang.model.expr.StringPart
import wvlet.lang.model.expr.UnresolvedGroupingKey
import wvlet.lang.model.expr.Wildcard
import wvlet.lang.model.plan.Agg
import wvlet.lang.model.plan.AliasedRelation
import wvlet.lang.model.plan.Filter
import wvlet.lang.model.plan.GroupBy
import wvlet.lang.model.plan.Join
import wvlet.lang.model.plan.JoinType
import wvlet.lang.model.plan.Limit
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.CallTool
import wvlet.lang.model.plan.ModelScan
import wvlet.lang.model.plan.Project
import wvlet.lang.model.plan.RawSQL
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.RunFlow
import wvlet.lang.model.plan.TableFunctionCall
import wvlet.lang.model.plan.TableRef
import wvlet.lang.model.plan.TableScan

import java.util.IdentityHashMap

/**
  * Site labeling and the cut of a federated statement, as `formal/WvletFormal/Federation/Cut.lean`
  * states them. Every leaf gets a site; bottom-up, a node takes its inputs' common site when that
  * site can run the node, else it is mixed. The engine runs every node. The cut replaces each
  * maximal subtree whose site is a SQL connector with a remote part; the nodes above the parts run
  * on the engine.
  */
object FederationSplit:

  /** The site of the in-process wvlet engine, which coordinates mixed statements */
  val engine: String = "engine"

  /** Where a subtree can run whole */
  enum Label:
    case Site(site: String)
    case Mixed

  /**
    * The rules of one statement's split
    *
    * @param leafSite
    *   the site of a leaf relation
    * @param portable
    *   whether a SQL connector's site evaluates a filter conjunct, join condition, or projected
    *   expression over a relation with the engine's meaning
    * @param aggregatable
    *   whether a SQL connector's site evaluates an aggregate expression over a relation with the
    *   engine's meaning
    * @param filters
    *   whether filters may run inside remote parts (`federation_filter_pushdown`)
    * @param limits
    *   whether a `limit` may run inside a remote part (`federation_limit_pushdown`)
    * @param joinable
    *   whether a join may run inside a remote part, beside its condition's portability
    * @param partialAgg
    *   whether a partial aggregation of an input is worth running in its remote part
    *   (`federation_partial_agg`), given the aggregation it runs
    * @param engineOnly
    *   whether an expression runs only on the engine whatever its portability: calls of
    *   user-defined functions, which only the engine's process holds
    */
  case class Sites(
      leafSite: Relation => String,
      portable: (String, Expression, Relation) => Boolean,
      aggregatable: (String, Expression, Relation) => Boolean = (_, _, _) => false,
      filters: Boolean = true,
      limits: Boolean = false,
      joinable: Join => Boolean = _ => true,
      partialAgg: (FederationAggregation.Eager, Relation) => Boolean = (_, _) => false,
      engineOnly: Expression => Boolean = UdfCalls.in
  ):
    /** Whether a SQL connector's site `s` evaluates `e` over `input` with the engine's meaning */
    def runsCond(s: String, e: Expression, input: Relation): Boolean =
      !engineOnly(e) && portable(s, e, input)

    /** Whether site `s` evaluates the aggregate expression `e` over `input` */
    def runsAggregate(s: String, e: Expression, input: Relation): Boolean =
      !engineOnly(e) && aggregatable(s, e, input)

  /**
    * The site of a leaf: raw SQL and models pinned with `in <connector>`, and tables resolved
    * through a profile connector, the site of that connector (`connectorSite`, the engine for
    * source connectors); other tables, raw SQL, and table functions the active site; `values` and
    * files the engine
    */
  def leafSite(activeSite: String, connectorSite: String => String)(r: Relation): String =
    r match
      case _ if pinnedConnector(r).isDefined =>
        connectorSite(pinnedConnector(r).get)
      case t: TableScan =>
        t.connectorName.map(connectorSite).getOrElse(activeSite)
      case _ if readsConnector(r) =>
        activeSite
      case _ =>
        engine

  /** The connector of `sql"..." in <connector>` or of a `model <name> in <connector>` scan */
  def pinnedConnector(r: Relation): Option[String] =
    r match
      case s: RawSQL =>
        s.connector
      case m: ModelScan =>
        m.connector
      case _ =>
        None

  /** Whether a plan reads raw SQL or a model pinned with `in <connector>` */
  def hasPinned(p: LogicalPlan): Boolean =
    var pinned = false
    p.traverse {
      case r: Relation if pinnedConnector(r).isDefined =>
        pinned = true
    }
    pinned

  /** Whether a leaf reads a connector's data, rather than `values` or files */
  def readsConnector(r: Relation): Boolean =
    r match
      case _: TableScan | _: TableRef | _: RawSQL | _: TableFunctionCall | _: ModelScan |
          _: RunFlow | _: CallTool =>
        true
      case _ =>
        false

  /** The conjuncts of a predicate */
  def conjuncts(e: Expression): List[Expression] =
    e match
      case And(l, r, _) =>
        conjuncts(l) ++ conjuncts(r)
      case other =>
        List(other)

  /** The plans a node reads: its child plans, and the subqueries in its expressions */
  private def inputs(p: LogicalPlan): List[LogicalPlan] =
    val b = List.newBuilder[LogicalPlan]
    p.mapChildren { c =>
      b += c
      c
    }
    b.result()

  /** Every leaf of a plan that reads a connector's data, also in its subqueries */
  def connectorReads(p: LogicalPlan): List[Relation] =
    p match
      case r: Relation if readsConnector(r) =>
        List(r)
      case other =>
        inputs(other).flatMap(connectorReads)

  private def pushableKind(t: JoinType): Boolean =
    t match
      case JoinType.InnerJoin | JoinType.LeftOuterJoin =>
        true
      case _ =>
        false

  /** A column name that a part's SQL can return and the engine read: not `<empty>`, no dots */
  def plainName(n: String): Boolean = n.nonEmpty && !n.contains('.') && !n.startsWith("<")

  private def plainNames(r: Relation): Boolean =
    val names = r.relationType.fields.map(_.name.name)
    names.forall(plainName) && names.distinct.size == names.size

  private def exprOf(a: Attribute): Option[Expression] =
    val e =
      a match
        case c: SingleColumn =>
          Some(c.expr)
        case c: Alias =>
          Some(c.expr)
        case _ =>
          None
    e.map {
      case k: UnresolvedGroupingKey =>
        k.child
      case other =>
        other
    }

  private def aggregateResolves(e: Expression, input: Relation): Boolean =
    e match
      case s: InterpolatedString =>
        s.parts
          .forall {
            case _: StringPart | _: Wildcard | _: AllColumns | _: ContextInputRef =>
              true
            case x =>
              FederationPushdown.resolvesIn(x, input)
          }
      case other =>
        FederationPushdown.resolvesIn(other, input)

  /** Whether a SQL connector's site `s` runs node `p` once its inputs are there */
  private def runsOn(p: LogicalPlan, s: String, sites: Sites): Boolean =
    p match
      case _: AliasedRelation =>
        true
      case f: Filter =>
        sites.filters &&
        conjuncts(f.filterExpr).forall { c =>
          sites.runsCond(s, c, f.child) && FederationPushdown.resolvesIn(c, f.child)
        }
      case j: Join =>
        !j.asof && pushableKind(j.joinType) && sites.joinable(j) && (
          j.cond match
            case JoinOn(e, _) =>
              conjuncts(e).forall(c =>
                sites.runsCond(s, c, j) && FederationPushdown.resolvesIn(c, j)
              )
            case _ =>
              false
        )
      case _: Limit =>
        sites.limits
      case p: Project =>
        plainNames(p) &&
        p.selectItems
          .forall { a =>
            exprOf(a).exists(e =>
              sites.runsCond(s, e, p.child) && FederationPushdown.resolvesIn(e, p.child)
            )
          }
      case g: GroupBy =>
        g.groupingKeys
          .forall {
            case k: UnresolvedGroupingKey =>
              sites.runsCond(s, k.child, g.child) && FederationPushdown.resolvesIn(k.child, g.child)
            case _ =>
              false
          }
      case a: Agg =>
        val input =
          a.child match
            case g: GroupBy =>
              g.child
            case c =>
              c
        plainNames(a) &&
        a.keys
          .forall { k =>
            exprOf(k).exists(e =>
              sites.runsCond(s, e, input) && FederationPushdown.resolvesIn(e, input)
            )
          } &&
        a.aggExprs
          .forall { k =>
            exprOf(k).exists(e => sites.runsAggregate(s, e, input) && aggregateResolves(e, input))
          }
      case _ =>
        false

  /** Labels of a plan's nodes, computed once per node */
  private class Labeling(sites: Sites):
    private val memo = IdentityHashMap[LogicalPlan, Label]()

    def apply(p: LogicalPlan): Label =
      val known = memo.get(p)
      if known != null then
        known
      else
        val l = compute(p)
        memo.put(p, l)
        l

    // `mapChildren` re-applies the cut to what it returned inside expressions (subqueries), so a
    // part's replacement must read as the engine's, or it would be cut again
    def markEngine(p: LogicalPlan): Unit = p.traverse { case n: LogicalPlan =>
      memo.put(n, Label.Site(engine))
    }

    private def compute(p: LogicalPlan): Label =
      inputs(p) match
        case Nil =>
          p match
            case r: Relation =>
              Label.Site(sites.leafSite(r))
            case _ =>
              Label.Site(engine)
        case ins =>
          ins.map(apply).distinct match
            case List(Label.Site(s)) if s == engine || runsOn(p, s, sites) =>
              Label.Site(s)
            case _ =>
              Label.Mixed

  end Labeling

  /** Labels of plans and their subtrees, each node labeled once */
  def labeler(sites: Sites): LogicalPlan => Label =
    val labels = Labeling(sites)
    labels(_)

  /** The label of a plan's root */
  def label(p: LogicalPlan, sites: Sites): Label = Labeling(sites)(p)

  /** Whether the rows of `r` are still groups, which an aggregation above it reads */
  private def isGrouping(r: Relation): Boolean =
    r match
      case _: GroupBy =>
        true
      case f: Filter =>
        isGrouping(f.child)
      case l: Limit =>
        isGrouping(l.child)
      case a: AliasedRelation =>
        isGrouping(a.child)
      case _ =>
        false

  /**
    * Replace every maximal subtree whose site is a SQL connector with `remote(site, subtree)`. A
    * subtree on the engine's site stays as it is
    */
  def cut(p: LogicalPlan, sites: Sites)(remote: (String, Relation) => Relation): LogicalPlan =
    val labels                            = Labeling(sites)
    def loop(t: LogicalPlan): LogicalPlan =
      labels(t) match
        case Label.Site(s) if s == engine =>
          t
        case Label.Site(s) =>
          t match
            // Without its aggregation, a grouping has no SQL of its own
            case r: Relation if isGrouping(r) =>
              r.mapChildren(loop)
            case r: Relation =>
              val replaced = remote(s, r)
              labels.markEngine(replaced)
              replaced
            case other =>
              other.mapChildren(loop)
        case Label.Mixed =>
          t.mapChildren(loop)
    loop(p)

end FederationSplit
