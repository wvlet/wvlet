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
package wvlet.lang.compiler.analyzer

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.SourceLocator
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.ContextLogSupport
import wvlet.lang.compiler.MethodSymbolInfo
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.TypeSymbolInfo
import wvlet.lang.compiler.ContextUtil.*
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.VarArgType
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * Resolution of aggregation expressions and grouping-key indexes.
  */
object AggregationResolver extends ContextLogSupport:

  /**
    * Aggregation functions (members of the array type) that can be applied to a column or
    * expression via dot syntax, e.g. {{{(l_extendedprice * l_discount).sum}}}
    */
  private def aggregationFunctions(ctx: Context): List[Symbol] = ctx
    .findSymbolByName(Name.typeName("array"))
    .map(_.symbolInfo)
    .collect { case t: TypeSymbolInfo =>
      t.members
    }
    .getOrElse(Nil)

  /**
    * Select an aggregation-shorthand definition for the member reference `d` with the given call
    * arguments: the name must be a member of the array type, and must not be a member of the
    * qualifier's own type (e.g. map.size, string.split, or a struct's field), which resolves
    * through the typed member path with dialect selection instead. `knownArgs` is None for a bare
    * member, which resolves only to a no-arg variant.
    */
  private def findAggShorthand(
      aggFunctions: => List[Symbol],
      d: DotRef,
      knownArgs: Option[List[FunctionArg]]
  )(using ctx: Context): Option[MethodSymbolInfo] =
    val nme = d.name.toTermName

    def hasOwnMember: Boolean =
      val qualType = d.qualifier.dataType
      knownArgs.isEmpty && FunctionInliner.isStructField(d.qualifier, d.name) ||
      qualType.isResolved &&
      ctx
        .findSymbolByName(qualType.typeName)
        .exists(sym => !sym.symbolInfo.findMember(nme).isNoSymbol)

    aggFunctions
      .find(_.name == nme)
      .filterNot(_ => hasOwnMember)
      .flatMap { sym =>
        knownArgs match
          case Some(args) =>
            FunctionInliner.selectMethodVariant(List(sym.symbolInfo), args, ctx)
          case None =>
            FunctionInliner.selectBareMethodVariant(List(sym.symbolInfo), ctx)
      }
      .map(bindElementType(_, d.qualifier))

  /**
    * Whether [[resolveAggregations]] will replace `e` by an aggregation of the rows of its relation
    */
  def isAggregationShorthand(e: Expression)(using ctx: Context): Boolean =
    def isShorthand(d: DotRef, args: Option[List[FunctionArg]]): Boolean =
      AggregationFunctions.isMember(d.name.leafName) &&
        // `p.first` may be a column of a table p
        !(Set("first", "last").contains(d.name.leafName) && !d.qualifier.dataType.isResolved) &&
        findAggShorthand(aggregationFunctions(ctx), d, args).isDefined
    e match
      case FunctionApply(d: DotRef, args, _, _, _, _) =>
        isShorthand(d, Some(args))
      case d: DotRef =>
        isShorthand(d, None)
      case _ =>
        false

  /**
    * `t.count` of a relation t counts its rows, as `_.count` does. A column of the name comes first
    */
  private def rowCounts(input: Relation, e: Expression): Expression =
    lazy val relations = relationNames(input) -- columnsOf(input)

    def unwrap(e: Expression): Expression =
      e match
        case p: ParenthesizedExpression =>
          unwrap(p.child)
        case other =>
          other

    e.transformUpExpression {
      case d @ DotRef(qualifier, name, _, _) if name.leafName == "count" =>
        unwrap(qualifier) match
          case c: ContextInputRef if !(c eq qualifier) =>
            d.copy(qualifier = c)
          case i: Identifier if relations.contains(i.leafName) =>
            d.copy(qualifier = ContextInputRef(input.relationType, i.span))
          case _ =>
            d
    }

  end rowCounts

  private def relationNames(input: Relation): Set[String] =
    def names(p: LogicalPlan): List[String] =
      p match
        case a: AliasedRelation =>
          List(a.alias.leafName)
        case t: TableRef =>
          List(t.name.leafName)
        case t: TableScan =>
          List(t.name.name)
        case m: ModelScan =>
          List(m.name.name)
        case other =>
          other.children.flatMap(names)
    names(input).toSet

  /** The columns that an operator above `input` reads, also those of grouped rows */
  private def columnsOf(input: Relation): Set[String] =
    input match
      case g: GroupBy =>
        columnsOf(g.child)
      case f: FilteringRelation =>
        columnsOf(f.child)
      case other =>
        other.relationType.fields.map(_.name.name).toSet

  /**
    * Bind the array's element type (A in array[A]) to the type of the aggregated expression.
    * Without a group by, the receiver is the row value itself rather than an array of it, and an
    * unbound return type would leave the next method of a chain (e.g. {{{x.sum.sqrt}}}) unresolved
    */
  private def bindElementType(m: MethodSymbolInfo, qualifier: Expression)(using
      ctx: Context
  ): MethodSymbolInfo =
    val elemType: Option[DataType] =
      qualifier.dataType match
        case t if !t.isResolved =>
          None
        case DataType.BooleanType =>
          // The sum of booleans is a number
          None
        case t =>
          Some(AggregationFunctions.elementTypeFor(m.name.name, t))
    (elemType, ctx.findSymbolByName(Name.typeName("array")).map(_.symbolInfo)) match
      case (Some(elem), Some(t: TypeSymbolInfo)) =>
        m.bind(
          t.typeParams
            .collect { case p: DataType.TypeParameter =>
              p.typeName -> elem
            }
            .toMap
        )
      case _ =>
        m

  /**
    * True if `e` aggregates rows in this relation, i.e. outside of a window call or a subquery
    */
  private def containsAggregation(e: Expression): Boolean =
    e match
      case _: WindowApply | _: SubQueryExpression =>
        false
      case f: FunctionApply if f.window.isDefined =>
        false
      case _ =>
        AggregationFunctions.operandsOf(e).isDefined || e.children.exists(containsAggregation)

  /** True if `e` contains an aggregation, and reads no column outside of one */
  private def isAggregated(e: Expression): Boolean =
    def readsRow(x: Expression): Boolean =
      x match
        case _ if AggregationFunctions.operandsOf(x).isDefined =>
          false
        case _: WindowApply | _: SubQueryExpression | _: InterpolatedString | _: Identifier =>
          true
        case f: FunctionApply =>
          val receiver =
            f.base match
              case d: DotRef =>
                List(d.qualifier)
              case _: Identifier =>
                // The function name
                Nil
              case other =>
                List(other)
          f.window.isDefined || (receiver ++ f.args ++ f.filter).exists(readsRow)
        case a: FunctionArg =>
          readsRow(a.value)
        case d: DotRef =>
          readsRow(d.qualifier)
        case other =>
          other.children.exists(readsRow)
    containsAggregation(e) && !readsRow(e)

  /**
    * `concat` with a string argument is the string method when the type of its receiver is unknown:
    * the array method of the same name would not take a string. A column of grouped rows is left
    * out unless it is aggregated, since the engine would return the value of an arbitrary row.
    * `receiver` is the qualifier of `d` with its aggregations inlined
    */
  private def findStringConcat(
      d: DotRef,
      receiver: Expression,
      args: List[FunctionArg],
      grouped: Boolean
  )(using ctx: Context): Option[MethodSymbolInfo] =
    // An aggregation of an untyped column (x.max) has an unbound type parameter (A) as its type
    def isUnknown: Boolean =
      val t = receiver.dataType
      !t.isResolved || ctx.findSymbolByName(t.typeName).isEmpty
    // array[A] of an unknown element type (x.to_array) is not a resolved type, but is an array
    def isArray: Boolean =
      val arrayName = Name.typeName("array")
      receiver.dataType.typeName == arrayName || (
        receiver.tpe match
          case t: DataType =>
            t.typeName == arrayName
          case _ =>
            false
      )
    args match
      case List(arg)
          if d.name.leafName == "concat" && isUnknown && !isArray &&
            arg.value.dataType == DataType.StringType &&
            (!grouped || isAggregated(d.qualifier)) =>
        ctx
          .findSymbolByName(DataType.StringType.typeName)
          .map(_.symbolInfo.findMember(d.name.toTermName))
          .filterNot(_.isNoSymbol)
          .flatMap(m => FunctionInliner.selectMethodVariant(List(m.symbolInfo), args, ctx))
      case _ =>
        None

  end findStringConcat

  /**
    * Resolve aggregation shorthands in a single-visit recursion. A FunctionApply and its base
    * DotRef are handled as one unit so that a no-arg variant never shadows an arg-taking overload
    * of the same member (e.g. lag and lag(offset)); parameterized members (count_if, min_by,
    * lag(offset)) bind their arguments here. Each node is visited exactly once — re-traversing
    * subtrees would be exponential on deeply nested expressions (e.g. TPC-DS q4 never finishes)
    */
  private def resolveAggregationExpr(
      aggFunctions: => List[Symbol],
      grouped: Boolean,
      e: Expression,
      relations: => Set[String],
      windowBase: Boolean = false
  )(using ctx: Context): Expression =
    // The operands of an aggregation are evaluated for each row. A window call reads the rows after
    // the aggregation instead
    val inner = grouped && (windowBase || AggregationFunctions.operandsOf(e).isEmpty)
    e match
      case f @ FunctionApply(d: DotRef, _, _, _, _, _) =>
        // Resolve the apply and its base member as a unit; only the qualifier is a free
        // expression
        val q       = resolveAggregationExpr(aggFunctions, inner, d.qualifier, relations)
        val newBase =
          if q eq d.qualifier then
            d
          else
            d.copy(qualifier = q)
        val newArgs = f
          .args
          .map { a =>
            resolveAggregationExpr(aggFunctions, inner, a, relations) match
              case fa: FunctionArg =>
                fa
              case _ =>
                a
          }
        val newWindow = f
          .window
          .map { w =>
            resolveAggregationExpr(aggFunctions, inner, w, relations) match
              case nw: Window =>
                nw
              case _ =>
                w
          }
        val changed =
          !(newBase eq d) || newArgs.lazyZip(f.args).exists(_ ne _) ||
            newWindow.lazyZip(f.window).exists(_ ne _)
        val nf =
          if changed then
            f.copy(base = newBase, args = newArgs, window = newWindow)
          else
            f
        findStringConcat(d, newBase.qualifier, nf.args, grouped).orElse(
          findAggShorthand(aggFunctions, newBase, Some(nf.args))
        ) match
          case Some(m)
              if nf.args.size <= m.ft.args.size ||
                m.ft.args.exists(_.dataType.isInstanceOf[VarArgType]) =>
            FunctionInliner.inlineFunctionApply(nf, m)
          case _ =>
            nf
      case d: DotRef =>
        val q  = resolveAggregationExpr(aggFunctions, inner, d.qualifier, relations)
        val nd =
          if q eq d.qualifier then
            d
          else
            d.copy(qualifier = q)
        // `p.first` of a table p whose columns aren't known is more likely a column than its first row
        def isColumnOfRelation: Boolean =
          (nd.name.leafName == "first" || nd.name.leafName == "last") && (
            nd.qualifier match
              case i: Identifier =>
                relations.contains(i.leafName)
              case _ =>
                false
          )
        findAggShorthand(aggFunctions, nd, None)
          .filterNot(_ => isColumnOfRelation)
          .map(m => FunctionInliner.inlineFunctionBody(nd, m, Nil))
          .getOrElse(nd)
      case l: LambdaExpr if !FunctionInliner.isTyped(l) =>
        // A lambda of a def inlined in this round: its methods depend on the parameters' types
        l
      case w: WindowApply =>
        w.mapChildExpressions(c =>
          resolveAggregationExpr(aggFunctions, inner, c, relations, windowBase = c eq w.base)
        )
      case other =>
        other.mapChildExpressions(e => resolveAggregationExpr(aggFunctions, inner, e, relations))
    end match
  end resolveAggregationExpr

  /**
    * Resolve aggregation expressions in a single traversal: inline aggregation functions applied
    * without an explicit GroupBy node (e.g. {{{expr.sum}}}) in selection expressions, and expand
    * grouping-key indexes (_1, _2, ...) in select clauses
    */
  def resolveAggregations(q: Relation)(using ctx: Context): Relation =
    // Lazy, as queries without a method call then need no array functions of the standard library
    lazy val aggFunctions = aggregationFunctions(ctx)
    q.transformUp { case r: Relation =>
        // A node can be both a GeneralSelection and an AggSelect (e.g. Agg), so apply both
        // rewrites in sequence
        val withAgg =
          r match
            case s: GeneralSelection =>
              // agg without group by, or a select with an aggregation, aggregates all rows
              val grouped =
                s.isInstanceOf[Agg] ||
                  s.child.relationType.isInstanceOf[DataType.AggregationType] || (
                    s match
                      case p: Selection =>
                        p.selectItems.exists(containsAggregation)
                      case _ =>
                        false
                  )
              // Resolve within each direct expression of this node only; nested relations are
              // rewritten by their own transformUp visit, and test expressions stay as written
              // because TestRelation is not a GeneralSelection
              lazy val relations = relationNames(s.child) -- columnsOf(s.child)
              s.transformChildExpressions { case e: Expression =>
                  resolveAggregationExpr(aggFunctions, grouped, rowCounts(s.child, e), relations)
                }
                .asInstanceOf[Relation]
            case _ =>
              r
        withAgg match
          case p: AggSelect =>
            resolveGroupingKeyIndexes(p)
          case _ =>
            withAgg
      }
      .asInstanceOf[Relation]

  end resolveAggregations

  // Find the first Aggregate node
  private def findAggregate(r: Relation): Option[GroupBy] =
    r match
      case a: GroupBy =>
        Some(a)
      case f: FilteringRelation =>
        findAggregate(f.child)
      case p: Project =>
        findAggregate(p.child)
      case _ =>
        None

  /**
    * Whether the names of the grouping keys are known before method calls are inlined: `s.length`
    * is a call, whose key has no name, or a column `length` of a relation `s`
    */
  def hasNamedGroupingKeys(p: AggSelect): Boolean =
    def isNamed(input: RelationType)(k: GroupingKey): Boolean =
      k.name.nonEmpty || (
        k.child match
          case DotRef(relation: Identifier, _, _, _) =>
            RelationType.findRelation(input, relation.unquotedValue).isDefined
          case _: DotRef =>
            false
          case _ =>
            true
      )
    findAggregate(p.child).exists(g => g.groupingKeys.forall(isNamed(g.child.relationType)))

  /** Whether the item is a grouping key index (`_1`), not another expression named `_1` */
  def isGroupingKeyIndex(item: Attribute): Boolean =
    item match
      case SingleColumn(name, i: Identifier, _) =>
        name.isGroupingKeyIndex && i.fullName == name.fullName
      case _ =>
        false

  /** Whether a select above the group by has a column of the name, such as `v.sum as _1` */
  private def isSelected(r: Relation, name: String): Boolean =
    r match
      case p: Project =>
        p.relationType.fields.exists(_.name.name == name) || isSelected(p.child, name)
      case f: FilteringRelation =>
        isSelected(f.child, name)
      case _ =>
        false

  /**
    * Replace grouping key indexes (_1, _2, ...) in select clauses with the referenced grouping keys
    */
  def resolveGroupingKeyIndexes(p: AggSelect)(using ctx: Context): Relation =
    if !p.selectItems.exists(isGroupingKeyIndex) then
      p
    else
      findAggregate(p.child) match
        case Some(agg) =>
          // Those of a rollup, a cube, or grouping sets are the expressions in it
          val groupingKeys = GroupedRows.keysOf(agg.groupingKeys)
          val resolved     = p.transformChildExpressions {
            case attr: SingleColumn
                if isGroupingKeyIndex(attr) && !isSelected(p.child, attr.nameExpr.fullName) =>
              val index = attr.nameExpr.fullName.stripPrefix("_").toIntOption.getOrElse(0) - 1
              if !groupingKeys.isDefinedAt(index) then
                throw StatusCode
                  .SYNTAX_ERROR
                  .newException(
                    s"Invalid grouping key index: ${attr.nameExpr.fullName}",
                    SourceLocator.locationOf(attr)
                  )

              val referencedGroupingKey = groupingKeys(index)
              // A qualified key (group by l.node) is named by its column, as in SQL
              val name =
                (referencedGroupingKey.name, referencedGroupingKey.child) match
                  case (n, d: DotRef) if n.isEmpty =>
                    d.name
                  case (n, _) =>
                    n
              SingleColumn(name, expr = referencedGroupingKey, attr.span)
          }
          resolved.asInstanceOf[Relation]
        case None =>
          p

end AggregationResolver
