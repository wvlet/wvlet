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
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.codegen.FragmentPortability
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.expr.AllColumns
import wvlet.lang.model.expr.AllColumnsWithModifiers
import wvlet.lang.model.expr.Attribute
import wvlet.lang.model.expr.DotRef
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.Identifier
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.expr.NaturalJoin
import wvlet.lang.model.expr.SingleColumn
import wvlet.lang.model.expr.UnquotedIdentifier
import wvlet.lang.model.expr.UnresolvedGroupingKey
import wvlet.lang.model.expr.Wildcard
import wvlet.lang.model.plan.Agg
import wvlet.lang.model.plan.AggSelect
import wvlet.lang.model.plan.AliasedRelation
import wvlet.lang.model.plan.BracedRelation
import wvlet.lang.model.plan.Filter
import wvlet.lang.model.plan.FilteringRelation
import wvlet.lang.model.plan.GroupBy
import wvlet.lang.model.plan.Join
import wvlet.lang.model.plan.Limit
import wvlet.lang.model.plan.ModelScan
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.Project
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.Sort
import wvlet.lang.model.plan.TableScan
import wvlet.lang.model.plan.Values

import java.util.IdentityHashMap
import java.util.Locale
import scala.jdk.CollectionConverters.*

/**
  * One remote part of a federated statement: the connector it runs on, the plan it runs there, and
  * the columns it returns
  */
case class FederationPart(site: String, body: Relation, fields: Seq[NamedType]):
  /**
    * The names that `dbType` stores for output columns whose names it changes. The part's SQL
    * writes most of its own names without quotes, while columns it passes on keep the catalog's
    * names
    */
  def storedNames(dbType: DBType): Map[String, String] =
    def items(r: Relation): List[Attribute] =
      r match
        case s: AggSelect =>
          s.selectItems
        case f: FilteringRelation =>
          items(f.child)
        case _ =>
          Nil
    if !dbType.storesNamesInUpperCase then
      Map.empty
    else
      items(body)
        .collect { case s: SingleColumn =>
          if s.nameExpr.isEmpty then
            s.expr
          else
            s.nameExpr
        }
        .collect {
          case n: NameExpr if !n.toSQLAttributeName(dbType.identifierQuote).endsWith("\"") =>
            n.leafName -> n.leafName.toUpperCase(Locale.ROOT)
        }
        .toMap

end FederationPart

/**
  * Splits a federated statement into remote parts and the plan the wvlet engine runs over them:
  * filter movement ([[FederationPushdown]]), small-side shipping ([[FederationShipping]]), partial
  * aggregation ([[FederationAggregation]]), the cut ([[FederationSplit]]), then column pruning,
  * which makes each part select only the columns the rest of the statement reads.
  *
  * A part of one table (under filters and limits) is read on the engine under that table's alias. A
  * part joining several tables of its connector returns their columns under distinct names, and the
  * references above it are rewritten to read them from the part.
  */
object FederationParts:

  /** Engines match names in any case, unlike the typer, which leaves them as written */
  private def fold(name: String): String = name.toLowerCase

  private def refKey(qualifier: String, name: String): (String, String) =
    (fold(qualifier), fold(name))

  /**
    * The split rules of statements and flow stages: a part carries what is portable to its
    * connector's dialect (`dialectOf` a connector site), and limits
    */
  def sitesOf(leafSite: Relation => String, dialectOf: String => DBType): FederationSplit.Sites =
    FederationSplit.Sites(
      leafSite = leafSite,
      portable =
        (site, e, input) =>
          FragmentPortability.expr(dialectOf(site), e, FederationPushdown.typeIn(input)),
      aggregatable =
        (site, e, input) =>
          FragmentPortability.aggregate(dialectOf(site), e, FederationPushdown.typeIn(input)),
      limits = true
    )

  /**
    * The engine's plan of `plan`, where `read(part)` reads each remote part
    *
    * @param sites
    *   the split rules of the statement
    * @param options
    *   the pushdowns that run
    * @param shipper
    *   how small join inputs ship into remote parts, when `federation_ship_small_side` is on
    */
  def split(
      plan: LogicalPlan,
      sites: FederationSplit.Sites,
      options: FederationOptions,
      shipper: Option[FederationShipping.Shipper] = None
  )(read: FederationPart => Relation): LogicalPlan =
    val moved =
      if options.isEnabled(FederationOption.FilterPushdown) then
        FederationPushdown.pushFilters(plan)
      else
        plan

    // A join may run in a part only when the names it qualifies columns by name nothing else in
    // the statement, so that the references above it can be rewritten
    val declared = scala.collection.mutable.Map.empty[String, Int].withDefaultValue(0)
    def countDeclared(p: LogicalPlan): Unit =
      declared.clear()
      p.traverse {
        case a: AliasedRelation =>
          declared(fold(a.alias.leafName)) += 1
        case t: TableScan =>
          declared(fold(t.name.name)) += 1
      }
    def joinable(j: Join): Boolean =
      FederationPushdown.sources(j).exists(_.forall((q, _) => declared(fold(q)) == 1)) &&
        List(j.left, j.right).forall(joinInput(_).isDefined)

    val rules = sites.copy(
      filters = sites.filters && options.isEnabled(FederationOption.FilterPushdown),
      limits = sites.limits && options.isEnabled(FederationOption.LimitPushdown),
      joinable = j => sites.joinable(j) && joinable(j)
    )

    countDeclared(moved)
    val (shipped, shippedRules) =
      shipper match
        case Some(s) if options.isEnabled(FederationOption.ShipSmallSide) =>
          val r = FederationShipping.ship(moved, rules, s)
          (r.plan, r.sites)
        case _ =>
          (moved, rules)

    val aggregated =
      if options.isEnabled(FederationOption.PartialAgg) then
        val label  = FederationSplit.labeler(shippedRules)
        val pushed =
          FederationAggregation.pushPartialAggregations(
            shipped,
            r =>
              label(r) match
                case FederationSplit.Label.Site(s) if s != FederationSplit.engine =>
                  Some(s)
                case _ =>
                  None
          )(sites.partialAgg)
        // A partial aggregation declares its input's name again
        countDeclared(pushed)
        pushed
      else
        shipped

    val fragments = IdentityHashMap[LogicalPlan, (String, Relation)]()
    val cut       =
      FederationSplit.cut(aggregated, shippedRules) { (site, fragment) =>
        val placeholder = Values(Nil, EmptyRelationType, fragment.span)
        fragments.put(placeholder, (site, fragment))
        placeholder
      }

    val wholeParts = IdentityHashMap[LogicalPlan, Boolean]()
    val names      = scala.collection.mutable.Set.empty[String]
    if options.isEnabled(FederationOption.ColumnPruning) then
      cut.traverseExpressions {
        case i: Identifier =>
          names += fold(i.leafName)
        case d: DotRef =>
          names += fold(d.name.leafName)
      }
      markWholeParts(cut, all = true, fragments, wholeParts)
    else
      fragments.keySet.asScala.foreach(wholeParts.put(_, true))

    val renames  = scala.collection.mutable.Map.empty[(String, String), (String, String)]
    var nextPart = 0
    def replace(p: LogicalPlan): LogicalPlan =
      if fragments.containsKey(p) then
        val (site, fragment) = fragments.get(p)
        val whole            = wholeParts.containsKey(p)
        nextPart += 1
        partOf(site, fragment, whole, names.toSet, s"_wv_part${nextPart}", renames)(read)
      else
        p.mapChildren(replace)
    val replaced = replace(cut)

    def renamed(e: Expression): Option[String] =
      e match
        case DotRef(q: NameExpr, n, _, _) if renames.contains(refKey(q.fullName, n.leafName)) =>
          Some(n.leafName)
        case k: UnresolvedGroupingKey =>
          renamed(k.child)
        case _ =>
          None
    if renames.isEmpty then
      replaced
    else
      replaced
        .transformUpExpressions {
          case c: SingleColumn if c.nameExpr.isEmpty =>
            renamed(c.expr).fold(c)(n => c.copy(nameExpr = UnquotedIdentifier(n, c.span)))
          case k: UnresolvedGroupingKey if k.name.isEmpty =>
            renamed(k.child).fold(k)(n => k.copy(name = UnquotedIdentifier(n, k.span)))
        }
        .transformUpExpressions {
          case d @ DotRef(q: NameExpr, n, _, _)
              if renames.contains(refKey(q.fullName, n.leafName)) =>
            val (alias, name) = renames(refKey(q.fullName, n.leafName))
            d.copy(
              qualifier = UnquotedIdentifier(alias, q.span),
              name = UnquotedIdentifier(name, n.span)
            )
        }

  end split

  /**
    * A join input as a part's SQL reads it: a filtered or limited table becomes an aliased
    * subquery, so that the join can name its columns. None for an input that can't be named so (a
    * filter over a join)
    */
  private def joinInput(r: Relation): Option[Relation] =
    r match
      case j: Join =>
        for
          l  <- joinInput(j.left)
          rr <- joinInput(j.right)
        yield j.copy(left = l, right = rr)
      case _: AliasedRelation | _: TableScan =>
        Some(r)
      case other =>
        FederationPushdown.sources(other) match
          case Some(List((q, _))) =>
            Some(
              AliasedRelation(
                BracedRelation(other, other.span),
                UnquotedIdentifier(q, other.span),
                None,
                other.span
              )
            )
          case _ =>
            None

  /**
    * Mark the parts whose every column the statement may need: those reached from the root, or from
    * a subquery, through nodes that pass their input's columns on, without a projection or an
    * aggregation that names the columns it reads
    */
  // `select *` and `select o.*` parse as a wildcard column, not as AllColumns
  private def readsAll(item: Attribute): Boolean =
    item match
      case _: AllColumns | _: AllColumnsWithModifiers =>
        true
      case SingleColumn(_, _: Wildcard, _) | SingleColumn(_, DotRef(_, _: Wildcard, _, _), _) =>
        true
      case _ =>
        false

  private def markWholeParts(
      p: LogicalPlan,
      all: Boolean,
      fragments: IdentityHashMap[LogicalPlan, (String, Relation)],
      whole: IdentityHashMap[LogicalPlan, Boolean]
  ): Unit =
    if fragments.containsKey(p) then
      if all then
        whole.put(p, true)
    else
      val childAll =
        p match
          case p: Project if p.selectItems.exists(readsAll) =>
            all
          case _: Project | _: Agg =>
            false
          // The names of the alias stand for the columns by their position
          case a: AliasedRelation if a.columnNames.isDefined =>
            true
          // Joins on the columns that both inputs have, which nothing names
          case j: Join if j.cond.isInstanceOf[NaturalJoin] =>
            true
          case _: Filter | _: Join | _: AliasedRelation | _: Sort | _: Limit | _: GroupBy =>
            all
          case _ =>
            true
      p.mapChildren { c =>
        val isChild = p.children.exists(_ eq c)
        markWholeParts(
          c,
          if isChild then
            childAll
          else
            true
          ,
          fragments,
          whole
        )
        c
      }

  private def partOf(
      site: String,
      fragment: Relation,
      whole: Boolean,
      needed: Set[String],
      partAlias: String,
      renames: scala.collection.mutable.Map[(String, String), (String, String)]
  )(read: FederationPart => Relation): Relation =
    // An alias stays on the engine, where the statement's columns refer to it
    val (outer, inner) =
      fragment match
        case a: AliasedRelation =>
          (Some(a), a.child)
        case other =>
          (None, other)
    // Filtered join inputs become aliased subqueries, so that the join can name their columns
    val body = inner
      .transformUp { case j: Join =>
        joinInput(j).getOrElse(j)
      }
      .asInstanceOf[Relation]
    val outerAlias = outer.map(_.alias)
    // Renamed columns (`as t(x, y)`) are read above by their new names
    val all = whole || outer.exists(_.columnNames.isDefined)
    def aliased(part: Relation, alias: NameExpr): Relation =
      outer match
        case Some(a) =>
          a.copy(child = part)
        case None =>
          AliasedRelation(part, alias, None, part.span)
    def keep(fields: Seq[NamedType]): Seq[NamedType] =
      if all then
        fields
      else
        fields.filter(f => needed.contains(fold(f.name.name))) match
          case Nil =>
            // A part read only for its row count still returns one column
            fields.take(1)
          case kept =>
            kept
    def column(name: String, expr: wvlet.lang.model.expr.Expression, span: Span) = SingleColumn(
      UnquotedIdentifier(name, span),
      expr,
      span
    )
    val span = body.span
    FederationPushdown.sources(body) match
      case Some(List((qualifier, _))) =>
        val fields = body.relationType.fields
        val kept   = keep(fields)
        val pruned =
          if kept.size == fields.size then
            body
          else
            Project(
              body,
              kept
                .map(f => column(f.name.name, UnquotedIdentifier(f.name.name, span), span))
                .toList,
              span
            )
        aliased(
          read(FederationPart(site, pruned, kept)),
          outerAlias.getOrElse(UnquotedIdentifier(qualifier, span))
        )
      case Some(sources) =>
        val qualified = sources.flatMap((q, r) => r.relationType.fields.map(f => (q, f)))
        val counts    = qualified.groupBy((_, f) => fold(f.name.name)).view.mapValues(_.size).toMap
        // A generated name never takes the name of a column that keeps its own
        val used = scala
          .collection
          .mutable
          .Set
          .from(qualified.map((_, f) => fold(f.name.name)).filter(counts(_) == 1))
        val named = qualified.map { (q, f) =>
          val base =
            if counts(fold(f.name.name)) == 1 then
              f.name.name
            else
              s"${q}_${f.name.name}"
          var name = base
          var i    = 1
          while counts(fold(f.name.name)) > 1 && used.contains(fold(name)) do
            name = s"${base}_${i}"
            i += 1
          used += fold(name)
          (q, f, name)
        }
        val kept =
          named.filter((_, f, _) => all || needed.contains(fold(f.name.name))) match
            case Nil =>
              named.take(1)
            case k =>
              k
        val projected = Project(
          body,
          kept.map { (q, f, name) =>
            column(
              name,
              DotRef(
                UnquotedIdentifier(q, span),
                UnquotedIdentifier(f.name.name, span),
                f.dataType,
                span
              ),
              span
            )
          },
          span
        )
        val fields = kept.map((_, f, name) => NamedType(Name.termName(name), f.dataType))
        if outerAlias.isEmpty then
          // Engines read the first of the columns whose names differ only in case
          named.foreach((q, f, name) =>
            renames.getOrElseUpdate(refKey(q, f.name.name), (partAlias, name))
          )
        aliased(
          read(FederationPart(site, projected, fields)),
          outerAlias.getOrElse(UnquotedIdentifier(partAlias, span))
        )
      case None =>
        // A pinned part's columns are what its connector returns
        val fields =
          if FederationSplit.hasPinned(body) then
            Nil
          else
            body.relationType.fields
        val part = read(FederationPart(site, body, fields))
        (outerAlias, body) match
          case (Some(a), _) =>
            aliased(part, a)
          case (None, m: ModelScan) =>
            aliased(part, UnquotedIdentifier(m.name.name, span))
          case _ =>
            part
    end match

  end partOf

end FederationParts
