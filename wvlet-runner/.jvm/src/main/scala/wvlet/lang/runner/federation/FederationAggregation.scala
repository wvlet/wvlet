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
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.AllColumns
import wvlet.lang.model.expr.ArithmeticBinaryExpr
import wvlet.lang.model.expr.Attribute
import wvlet.lang.model.expr.BinaryExprType
import wvlet.lang.model.expr.Cast
import wvlet.lang.model.expr.ContextInputRef
import wvlet.lang.model.expr.DecimalLiteral
import wvlet.lang.model.expr.DotRef
import wvlet.lang.model.expr.Eq
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.FunctionApply
import wvlet.lang.model.expr.Identifier
import wvlet.lang.model.expr.InterpolatedString
import wvlet.lang.model.expr.JoinOn
import wvlet.lang.model.expr.LongLiteral
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.expr.NoJoinCriteria
import wvlet.lang.model.expr.ParenthesizedExpression
import wvlet.lang.model.expr.SingleColumn
import wvlet.lang.model.expr.StringPart
import wvlet.lang.model.expr.This
import wvlet.lang.model.expr.UnquotedIdentifier
import wvlet.lang.model.expr.UnresolvedGroupingKey
import wvlet.lang.model.expr.Wildcard
import wvlet.lang.model.plan.Agg
import wvlet.lang.model.plan.AliasedRelation
import wvlet.lang.model.plan.Filter
import wvlet.lang.model.plan.GroupBy
import wvlet.lang.model.plan.Join
import wvlet.lang.model.plan.JoinType
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.Project
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.TableScan

import java.util.IdentityHashMap
import scala.collection.mutable.ListBuffer

/** Estimated rows and groups of a remote part's input under a partial aggregation */
case class PartEstimate(rows: Double, groups: Double)

/** Estimates of remote parts, from connector statistics; none when a connector has none */
trait PartEstimator:
  /**
    * The estimate of `input` on `site` grouped by the columns `keys`, or None when there is no
    * estimate
    */
  def estimate(site: String, input: Relation, keys: Seq[String]): Option[PartEstimate]

object PartEstimator:
  /** No estimates: the push decision falls back to the connector's dialect */
  val none: PartEstimator = (_, _, _) => None

/**
  * Eager partial aggregation into remote parts (toggle `federation_partial_agg`), as
  * `formal/WvletFormal/Federation/Eager.lean` states it. An aggregation with `group by` over inner
  * joins spanning sites, whose aggregates all read one input that runs on a SQL connector, runs a
  * partial aggregation of that input inside its remote part, grouped by that input's columns that
  * the join conditions compare (`=`) and that the grouping keys and select items read. The engine
  * folds the partial values: sums and partial counts are summed, minimums and maximums kept, and an
  * average is the sum of partial sums over the sum of partial counts.
  *
  * Nothing is pushed for `count(distinct)` or other aggregates, an aggregate reading another input,
  * only `count(*)`, an outer join on the way, no `group by`, or a condition reading a column of the
  * input that isn't grouped (other than an equality between columns).
  */
object FederationAggregation:

  /** The most groups per input row for which a partial aggregation is worth pushing */
  val MaxGroupRatio: Double = 0.5

  /**
    * Whether a partial aggregation is worth running in a part: when its estimated groups are at
    * most [[MaxGroupRatio]] of its rows, or, with no estimate, on Trino and Snowflake, where every
    * fetched row costs more than grouping it there
    */
  def worthPushing(dbType: DBType, estimate: Option[PartEstimate]): Boolean =
    estimate match
      case Some(e) =>
        e.groups <= e.rows * MaxGroupRatio
      case None =>
        dbType == DBType.Trino || dbType == DBType.Snowflake

  /** A decomposable aggregate of a select item */
  enum Fn:
    case Sum,
      Count,
      Min,
      Max,
      Avg

  private case class Aggregate(template: InterpolatedString, fn: Fn, arg: Expression)

  /**
    * The input of an aggregation to aggregate first, and its partial grouping columns
    *
    * @param input
    *   a subtree on a SQL connector's site under the aggregation's inner joins
    * @param qualifier
    *   the name its columns are read by
    * @param keys
    *   its columns to group by, in its column order
    */
  case class Eager(input: Relation, site: String, qualifier: String, keys: List[String])

  private def innerKind(j: Join): Boolean =
    !j.asof && (
      j.joinType match
        case JoinType.InnerJoin | JoinType.ImplicitJoin | JoinType.CrossJoin =>
          true
        case _ =>
          false
    )

  private def groupingOf(top: Relation): Option[(GroupBy, Option[Filter])] =
    top match
      case p: Project =>
        p.child match
          case g: GroupBy =>
            Some((g, None))
          case f @ Filter(g: GroupBy, _, _) =>
            Some((g, Some(f)))
          case _ =>
            None
      case a: Agg =>
        a.child match
          case g: GroupBy =>
            Some((g, None))
          case f @ Filter(g: GroupBy, _, _) =>
            Some((g, Some(f)))
          case _ =>
            None
      case _ =>
        None

  private def items(top: Relation): List[Attribute] =
    top match
      case p: Project =>
        p.selectItems
      case a: Agg =>
        a.keys ++ a.aggExprs
      case _ =>
        Nil

  private def nonEmpty(parts: List[Expression]): List[Expression] = parts.filterNot {
    case StringPart("", _) =>
      true
    case _ =>
      false
  }

  private def aggregateOf(s: InterpolatedString): Option[Aggregate] =
    nonEmpty(s.parts) match
      case List(StringPart(f, _), arg, StringPart(")", _)) =>
        val fn =
          f match
            case "sum(" =>
              Some(Fn.Sum)
            case "count(" =>
              Some(Fn.Count)
            case "min(" =>
              Some(Fn.Min)
            case "max(" =>
              Some(Fn.Max)
            case "avg(" =>
              Some(Fn.Avg)
            case _ =>
              None
        fn.map(Aggregate(s, _, arg))
      case _ =>
        None

  private def countsRows(arg: Expression): Boolean =
    arg match
      case _: Wildcard | _: AllColumns | _: ContextInputRef =>
        true
      case _ =>
        false

  /**
    * The aggregates of expressions, and their other column references; None when an expression
    * holds another template, a function call, or a subquery
    */
  private def split(es: Seq[Expression]): Option[(List[Aggregate], Set[FederationPushdown.Ref])] =
    val aggs                      = ListBuffer.empty[Aggregate]
    val refs                      = Set.newBuilder[FederationPushdown.Ref]
    var ok                        = true
    def loop(e: Expression): Unit =
      e match
        case s: InterpolatedString =>
          aggregateOf(s) match
            case Some(a) =>
              aggs += a
            case None =>
              ok = false
        case _: FunctionApply | _: Wildcard | _: ContextInputRef | _: This =>
          ok = false
        case DotRef(q: NameExpr, n, _, _) =>
          refs += FederationPushdown.Ref(Some(q.fullName), n.leafName)
        case _: DotRef =>
          ok = false
        case i: Identifier =>
          refs += FederationPushdown.Ref(None, i.leafName)
        case other =>
          other.children.foreach(loop)
    es.foreach { e =>
      e.traversePlan { case _ =>
        ok = false
      }
      loop(e)
    }
    Option.when(ok)((aggs.toList, refs.result()))

  /**
    * The columns an expression reads from outside its subqueries: a name inside a subquery is the
    * subquery's own when one of its relations has a column, or is named, by it
    */
  private def outerRefs(e: Expression): Option[Set[FederationPushdown.Ref]] = FederationPushdown
    .refs(e)
    .orElse {
      val out                  = Set.newBuilder[FederationPushdown.Ref]
      var ok                   = true
      def walk(arg: Any): Unit =
        arg match
          case p: LogicalPlan =>
            val local = scala.collection.mutable.Set.empty[String]
            p.traverse { case r: Relation =>
              r.relationType.fields.foreach(f => local += f.name.name)
              r match
                case a: AliasedRelation =>
                  local += a.alias.leafName
                case t: TableScan =>
                  local += t.name.name
                case _ =>
            }
            p.traverseExpressions {
              case DotRef(q: NameExpr, n, _, _) if !local.contains(q.fullName) =>
                out += FederationPushdown.Ref(Some(q.fullName), n.leafName)
              case i: Identifier if !local.contains(i.leafName) =>
                out += FederationPushdown.Ref(None, i.leafName)
            }
          case _: Wildcard | _: ContextInputRef =>
            ok = false
          case DotRef(q: NameExpr, n, _, _) =>
            out += FederationPushdown.Ref(Some(q.fullName), n.leafName)
          case i: Identifier =>
            out += FederationPushdown.Ref(None, i.leafName)
          case f: FunctionApply =>
            f.children.filterNot(_ eq f.base).foreach(walk)
          case x: Expression =>
            x.productIterator.foreach(walk)
          case Some(x) =>
            walk(x)
          case s: Seq[?] =>
            s.foreach(walk)
          case _ =>
      walk(e)
      Option.when(ok)(out.result())
    }

  private def columnPair(e: Expression): Boolean =
    e match
      case ParenthesizedExpression(c, _) =>
        columnPair(c)
      case Eq(l, r, _) =>
        List(l, r).forall {
          case _: Identifier | DotRef(_: NameExpr, _, _, _) =>
            true
          case _ =>
            false
        }
      case _ =>
        false

  /**
    * Which input of an aggregation to aggregate first, as `eagerSide` of the Lean model decides it
    *
    * @param top
    *   a `select` or `agg` over a `group by`
    * @param siteOf
    *   the SQL connector's site of a subtree that runs whole on one, else None
    */
  def plan(top: Relation, siteOf: Relation => Option[String]): Option[Eager] =
    for
      (g, having) <- groupingOf(top)
      // Without this, the partial aggregation it builds would be rewritten again inside subqueries
      if g.groupingKeys.nonEmpty && siteOf(g.child).isEmpty
      (inputs, conds)  <- region(g.child, siteOf)
      (aggs, itemRefs) <- split(
        items(top).map {
          case c: SingleColumn =>
            c.expr
          case other =>
            other
        } ++ having.map(_.filterExpr)
      )
      if aggs.nonEmpty
      args = aggs.filterNot(a => countsRows(a.arg))
      if args.nonEmpty
      argRefs <-
        args.foldLeft(Option(Set.empty[FederationPushdown.Ref])) { (acc, a) =>
          for
            s <- acc
            r <- FederationPushdown.refs(a.arg)
          yield s ++ r
        }
      input <-
        inputs.filter(i => FederationPushdown.resolves(argRefs, i)) match
          case List(i) =>
            Some(i)
          case _ =>
            None
      (qualifier, site) <-
        FederationPushdown.sources(input) match
          case Some(List((q, _))) =>
            siteOf(input).map(q -> _)
          case _ =>
            None
      columns = input.relationType.fields.map(_.name.name)
      ofInput =
        (rs: Set[FederationPushdown.Ref]) =>
          rs.collect {
            case FederationPushdown.Ref(Some(`qualifier`), n) if columns.contains(n) =>
              n
            case FederationPushdown.Ref(None, n) if columns.contains(n) =>
              n
          }
      keyRefs <-
        g.groupingKeys
          .foldLeft(Option(itemRefs)) { (acc, k) =>
            for
              s <- acc
              r <- FederationPushdown.refs(k.child)
            yield s ++ r
          }
      if !nested(qualifier, keyRefs)
      condRefs <-
        conds.foldLeft(Option(List.empty[(Expression, Set[String])])) { (acc, c) =>
          for
            s <- acc
            r <- outerRefs(c)
            if !nested(qualifier, r)
          yield (c, ofInput(r)) :: s
        }
      keys =
        ofInput(keyRefs) ++
          condRefs
            .collect {
              case (c, ns) if columnPair(c) =>
                ns
            }
            .flatten
      if keys.nonEmpty && condRefs.forall((c, ns) => columnPair(c) || ns.subsetOf(keys))
    yield Eager(input, site, qualifier, columns.filter(keys.contains).toList)

  private def nested(qualifier: String, refs: Set[FederationPushdown.Ref]): Boolean = refs.exists(
    _.qualifier.exists(_.startsWith(s"${qualifier}."))
  )

  /** The inputs on SQL connectors under inner joins and filters, and the conditions above them */
  private def region(
      r: Relation,
      siteOf: Relation => Option[String]
  ): Option[(List[Relation], List[Expression])] =
    val inputs                  = ListBuffer.empty[Relation]
    val conds                   = ListBuffer.empty[Expression]
    var ok                      = true
    def loop(r: Relation): Unit =
      if siteOf(r).isDefined then
        inputs += r
      else
        r match
          case f: Filter =>
            conds ++= FederationSplit.conjuncts(f.filterExpr)
            loop(f.child)
          case j: Join =>
            if !innerKind(j) then
              ok = false
            else
              j.cond match
                case JoinOn(e, _) =>
                  conds ++= FederationSplit.conjuncts(e)
                case NoJoinCriteria =>
                case _              =>
                  ok = false
              loop(j.left)
              loop(j.right)
          case _ =>
    loop(r)
    Option.when(ok && inputs.nonEmpty)((inputs.toList, conds.toList))

  end region

  /**
    * Push a partial aggregation into one input of each aggregation where [[plan]] finds one and
    * `push` accepts it. `push` sees the partial aggregation, which must run whole on the input's
    * site
    */
  def pushPartialAggregations(p: LogicalPlan, siteOf: Relation => Option[String])(
      push: (Eager, Relation) => Boolean
  ): LogicalPlan =
    var next                                 = 0
    def rewrite(p: LogicalPlan): LogicalPlan =
      p.mapChildren(rewrite) match
        case top: Relation =>
          plan(top, siteOf)
            .flatMap { e =>
              next += 1
              eager(top, e, next)
            }
            .filter((e, partial, _) => siteOf(partial).contains(e.site) && push(e, partial))
            .map(_._3)
            .getOrElse(top)
        case other =>
          other
    rewrite(p)

  private def isInteger(t: DataType): Boolean =
    t match
      case DataType.ByteType | DataType.ShortType | DataType.IntType | DataType.LongType =>
        true
      case _ =>
        false

  private def scaleOf(t: DataType): Option[Int] =
    t match
      case DataType.DecimalType(_, DataType.IntConstant(s)) =>
        Some(s)
      case _ if isInteger(t) =>
        Some(0)
      case _ =>
        None

  /**
    * The type of an exact numeric aggregate argument as the connector computes it: integers stay
    * integers, and decimal arithmetic keeps every digit of scale (a product adds its operands'
    * scales). None for anything else, which is never partially summed: a smaller scale than the
    * connector's would round the partial sums read back as text
    */
  private def numericType(input: Relation)(e: Expression): Option[DataType] =
    e match
      case _: Identifier | _: DotRef =>
        Some(FederationPushdown.typeIn(input)(e)).filter(t => scaleOf(t).isDefined)
      case _: LongLiteral =>
        Some(DataType.LongType)
      case d: DecimalLiteral =>
        val digits = d.stringValue.dropWhile(_ != '.').drop(1).takeWhile(_.isDigit).length
        Some(DataType.DecimalType.of(38, digits))
      case ParenthesizedExpression(c, _) =>
        numericType(input)(c)
      case ArithmeticBinaryExpr(op, l, r, _) =>
        for
          lt    <- numericType(input)(l)
          rt    <- numericType(input)(r)
          ls    <- scaleOf(lt)
          rs    <- scaleOf(rt)
          scale <-
            op match
              case BinaryExprType.Add | BinaryExprType.Subtract =>
                Some(ls.max(rs))
              case BinaryExprType.Multiply =>
                Some(ls + rs)
              case _ =>
                None
          if scale <= 18
        yield
          if isInteger(lt) && isInteger(rt) then
            DataType.LongType
          else
            DataType.DecimalType.of(38, scale)
      case _ =>
        None

  private def sumType(t: DataType): Option[DataType] = scaleOf(t).map { s =>
    if isInteger(t) then
      DataType.LongType
    else
      DataType.DecimalType.of(38, s)
  }

  /**
    * An aggregate argument with its arithmetic typed as [[numericType]] types it, so that its
    * portability can be checked
    */
  private def typedArg(input: Relation)(arg: Expression): Expression =
    val typed =
      arg match
        case p: ParenthesizedExpression =>
          p.copy(child = typedArg(input)(p.child))
        case a: ArithmeticBinaryExpr =>
          a.copy(left = typedArg(input)(a.left), right = typedArg(input)(a.right))
        case other =>
          other
    if !(typed eq arg) then
      numericType(input)(arg).foreach(t => typed.tpe = t)
    typed

  // As the engine's planner names a select item without a name
  private def engineName(e: Expression): String = SqlGenerator(
    CodeFormatterConfig(sqlDBType = DBType.DuckDB, fitToLine = true, maxLineWidth = 10000)
  ).print(e).replaceAll("\\s+", " ").replace("count(*)", "count_star()")

  private def template(
      prefix: NameExpr,
      fn: String,
      arg: Expression,
      dataType: DataType,
      span: Span
  ): InterpolatedString = InterpolatedString(
    prefix,
    List(StringPart(s"${fn}(", span), arg, StringPart(")", span)),
    dataType,
    isTripleQuote = false,
    span
  )

  /** The partial aggregation of `e` and the aggregation `top` rewritten over it */
  private def eager(top: Relation, e: Eager, id: Int): Option[(Eager, Relation, Relation)] =
    val (g, having) = groupingOf(top).get
    val span        = e.input.span
    val types       = e.input.relationType.fields.map(f => f.name.name -> f.dataType).toMap
    def col(q: String, name: String, dataType: DataType): DotRef = DotRef(
      UnquotedIdentifier(q, span),
      UnquotedIdentifier(name, span),
      dataType,
      span
    )
    val (aggs, _) =
      split(
        items(top).map {
          case c: SingleColumn =>
            c.expr
          case other =>
            other
        } ++ having.map(_.filterExpr)
      ).get
    val partials     = ListBuffer.empty[SingleColumn]
    val replacements = IdentityHashMap[Expression, Expression]()
    var ok           = true
    aggs
      .zipWithIndex
      .foreach { (a, i) =>
        val s                                              = a.template
        def partial(suffix: String)                        = s"_wv_agg${id}_${i}${suffix}"
        def add(name: String, t: InterpolatedString): Unit =
          partials += SingleColumn(UnquotedIdentifier(name, span), t, span)
        def fold(fn: String, name: String, dataType: DataType, columnType: DataType) = template(
          s.prefix,
          fn,
          col(e.qualifier, name, columnType),
          dataType,
          s.span
        )
        val argType =
          if countsRows(a.arg) then
            None
          else
            numericType(e.input)(a.arg).orElse(
              Some(FederationPushdown.typeIn(e.input)(a.arg)).filter(_ =>
                a.arg.isInstanceOf[Identifier] || a.arg.isInstanceOf[DotRef]
              )
            )
        def partialOf(fn: String, t: DataType) = template(
          s.prefix,
          fn,
          typedArg(e.input)(a.arg),
          t,
          span
        )
        (a.fn, argType.flatMap(sumType)) match
          case (Fn.Sum, Some(t)) =>
            add(partial(""), partialOf("sum", t))
            replacements.put(s, fold("sum", partial(""), s.dataType, t))
          case (Fn.Min | Fn.Max, _) if argType.isDefined =>
            val fn =
              if a.fn == Fn.Min then
                "min"
              else
                "max"
            add(partial(""), partialOf(fn, argType.get))
            replacements.put(s, fold(fn, partial(""), s.dataType, argType.get))
          case (Fn.Count, _) =>
            add(partial(""), partialOf("count", DataType.LongType))
            replacements.put(s, fold("sum", partial(""), s.dataType, DataType.LongType))
          case (Fn.Avg, Some(t)) =>
            add(partial("_sum"), partialOf("sum", t))
            add(partial("_count"), partialOf("count", DataType.LongType))
            replacements.put(
              s,
              ArithmeticBinaryExpr(
                BinaryExprType.Divide,
                Cast(fold("sum", partial("_sum"), t, t), DataType.DoubleType, false, s.span),
                fold("sum", partial("_count"), DataType.LongType, DataType.LongType),
                s.span
              )
            )
          case _ =>
            ok = false
      }
    if !ok then
      None
    else
      val keyCols = e.keys.map(k => col(e.qualifier, k, types(k)))
      val partial = AliasedRelation(
        Agg(
          GroupBy(
            e.input,
            keyCols.map(c =>
              UnresolvedGroupingKey(UnquotedIdentifier(c.name.leafName, span), c, span)
            ),
            span
          ),
          keyCols.map(c => SingleColumn(UnquotedIdentifier(c.name.leafName, span), c, span)),
          partials.toList,
          span
        ),
        UnquotedIdentifier(e.qualifier, span),
        None,
        span
      )
      def replaceInput(r: Relation): Relation =
        if r eq e.input then
          partial
        else
          r match
            case f: Filter =>
              f.copy(child = replaceInput(f.child))
            case j: Join =>
              j.copy(left = replaceInput(j.left), right = replaceInput(j.right))
            case other =>
              other
      val rule: PartialFunction[Expression, Expression] = {
        case x if replacements.containsKey(x) =>
          replacements.get(x)
      }
      def rewriteItem(a: Attribute): Attribute =
        a.transformExpression(rule) match
          case c: SingleColumn
              if !(c eq a) && (c.nameExpr.isEmpty || c.nameExpr.leafName.startsWith("<")) =>
            val original = a.asInstanceOf[SingleColumn].expr
            c.copy(nameExpr = UnquotedIdentifier(engineName(original), c.span))
          case other =>
            other.asInstanceOf[Attribute]
      val grouped = g.copy(child = replaceInput(g.child))
      val below   = having
        .map(f => f.copy(child = grouped, filterExpr = f.filterExpr.transformExpression(rule)))
        .getOrElse(grouped)
      val newTop =
        top match
          case p: Project =>
            p.copy(child = below, selectItems = p.selectItems.map(rewriteItem))
          case a: Agg =>
            a.copy(
              child = below,
              keys = a.keys.map(rewriteItem),
              aggExprs = a.aggExprs.map(rewriteItem)
            )
          case other =>
            other
      Some((e, partial.child, newTop))
    end if

  end eager

end FederationAggregation
