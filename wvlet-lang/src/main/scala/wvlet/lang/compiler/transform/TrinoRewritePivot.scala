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
package wvlet.lang.compiler.transform

import wvlet.lang.compiler.RewriteRule.PlanRewriter
import wvlet.lang.compiler.*
import wvlet.lang.compiler.DBType.Trino
import wvlet.lang.compiler.analyzer.AggregationFunctions
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.compiler.fusion.AggregateMask
import wvlet.lang.api.LinePosition
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * Rewrite pivot relations to group by queries for engines not supporting pivot function (e.g.,
  * Trino). A pivot key without values has no group-by form, as its columns are known only once the
  * query runs, so its pivot stays for SqlGenerator to report, as one without a group by over an
  * input of unknown columns does. The Lean model `formal/WvletFormal/Pivot/` proves that the group
  * by keeps the rows of the pivot. It doesn't cover the SQL templates of inlined functions, nor
  * columns outside every aggregate call
  */
object TrinoRewritePivot extends Phase("rewrite-pivot"):
  private def rewriteRules: List[RewriteRule] = List(rewritePivotAggForTrino, rewritePivotForTrino)

  override def run(unit: CompilationUnit, context: Context): CompilationUnit =
    val resolvedPlan = unit.resolvedPlan
    val newPlan      =
      if context.dbType != Trino then
        resolvedPlan
      else
        resolvedPlan.transformUp { case q: Query =>
          RewriteRule.rewrite(q, rewriteRules, context)
        }

    unit.resolvedPlan = newPlan
    unit

  private object rewritePivotAggForTrino extends RewriteRule:
    override def apply(context: Context): PlanRewriter =
      case a @ Agg(p: Pivot, _, _, _) if context.dbType == DBType.Trino && canRewrite(p) =>
        rewritePivot(p, a.selectItems)

  private object rewritePivotForTrino extends RewriteRule:
    override def apply(context: Context): PlanRewriter =
      case p: Pivot if context.dbType == DBType.Trino && canRewrite(p) =>
        rewritePivot(p, Nil)
    end apply

  end rewritePivotForTrino

  // Without a group by, the other columns of the input are the grouping keys
  private def canRewrite(p: Pivot): Boolean =
    val input           = p.child.relationType
    def hasKnownColumns = !input.hasUnknownColumns && !input.fields.exists(_.name.name == "*")
    p.pivotKeys.forall(_.values.nonEmpty) && (p.groupingKeys.nonEmpty || hasKnownColumns)

  /**
    * A group by with one filtered aggregate per combination of the keys' values and aggregate,
    * whose columns are those of the engine and DuckDB: `<values>` for a single unnamed aggregate,
    * and `<values>_<name>` otherwise
    */
  private def rewritePivot(p: Pivot, aggItems: List[Attribute]): Relation =
    val columnNames = p.child.relationType.fields.map(_.name.name.toLowerCase).toSet
    val isColumn: Identifier => Boolean = id => columnNames.contains(id.leafName.toLowerCase)
    val groupingKeys: List[GroupingKey] =
      if p.groupingKeys.nonEmpty then
        p.groupingKeys
      else
        // Every column that neither the pivot keys nor the aggregates read
        val used = (p.pivotKeys.map(_.name) ++ aggItems.flatMap(a => columnsOf(aggregateOf(a))))
          .map(_.leafName.toLowerCase)
          .toSet
        p.child
          .relationType
          .fields
          .filterNot(f => used.contains(f.name.name.toLowerCase))
          .map { f =>
            UnresolvedGroupingKey(NameExpr.EmptyName, columnRef(f.name.name), NoSpan)
          }
          .toList

    val keyItems: List[Attribute] = groupingKeys.map(k => SingleColumn(k.name, k.child, NoSpan))

    val aggregates  = aggItems.map(aggregateOf)
    val appendsName = aggItems.size > 1 || aggItems.exists(explicitName(_).isDefined)
    val suffixes    =
      if appendsName then
        aggItems.map(a => s"_${explicitName(a).getOrElse(sqlName(aggregateOf(a)))}")
      else
        aggItems.map(_ => "")

    val combinations: List[List[(PivotKey, Literal)]] =
      p.pivotKeys
        .foldRight(List(List.empty[(PivotKey, Literal)])) { (k, rest) =>
          for
            v <- k.values
            r <- rest
          yield (k, v) :: r
        }

    val pivotItems: List[Attribute] = combinations.flatMap { combination =>
      val values = combination.map(_._2.unquotedValue).mkString("_")
      val cond   = combination
        .map((k, v) => Eq(k.name, v, NoSpan): Expression)
        .reduceLeft((a, b) => And(a, b, NoSpan))
      if aggregates.isEmpty then
        List(pivotColumn(values, AggregateMask.countIf(cond)))
      else
        aggregates
          .zip(suffixes)
          .map((agg, suffix) => pivotColumn(s"${values}${suffix}", filtered(agg, cond, isColumn)))
    }
    Project(GroupBy(p.child, groupingKeys, p.span), keyItems ++ pivotItems, p.span)

  end rewritePivot

  /** A column whose name is quoted, as it comes from arbitrary values */
  private def pivotColumn(name: String, expr: Expression): Attribute = SingleColumn(
    BackQuotedIdentifier(name, expr.dataType, NoSpan),
    expr,
    NoSpan
  )

  private def columnRef(name: String): Identifier =
    if NameExpr.isPlainName(name) then
      UnquotedIdentifier(name, NoSpan)
    else
      BackQuotedIdentifier(name, DataType.UnknownType, NoSpan)

  private def aggregateOf(a: Attribute): Expression =
    a match
      case s: SingleColumn =>
        s.expr
      case a: Alias =>
        a.expr
      case other =>
        other

  private def explicitName(a: Attribute): Option[String] = Option
    .when(a.nameExpr.nonEmpty)(a.nameExpr.leafName)
    .filterNot(_.startsWith("<"))

  /**
    * The name of an unnamed aggregate: its SQL text. It is the engine's name, except for a function
    * with a definition of its own `in trino`, which is already inlined here
    */
  private def sqlName(e: Expression): String = SqlGenerator(
    CodeFormatterConfig(sqlDBType = DBType.DuckDB, fitToLine = true, maxLineWidth = 10000)
  ).print(e).replaceAll("\\s+", " ").replace("count(*)", "count_star()")

  /** The identifiers in `e` other than function names */
  private def columnsOf(e: Expression): List[Identifier] =
    e match
      case i: Identifier =>
        List(i)
      case DotRef(_: Identifier, name: Identifier, _, _) =>
        // t.k
        List(name)
      case FunctionApply(_: Identifier, args, _, filter, _, _) =>
        (args ++ filter).flatMap(columnsOf)
      case other =>
        other.children.flatMap(columnsOf).toList

  /**
    * `e` whose aggregate calls read only the rows where `cond` is true, through a FILTER clause,
    * which also restricts `count(*)` and the aggregates that keep NULLs. An unknown function, which
    * may aggregate, reads NULL in place of the other rows' columns
    */
  private def filtered(
      e: Expression,
      cond: Expression,
      isColumn: Identifier => Boolean
  ): Expression =
    def go(x: Expression): Expression =
      x match
        case f @ FunctionApply(name: Identifier, args, None, filter, _, _) =>
          if AggregationFunctions.isAggregateCall(name.leafName) then
            f.copy(filter =
              Some(filter.fold(cond)(c => And(ParenthesizedExpression(c, NoSpan), cond, NoSpan)))
            )
          else
            f.copy(args = args.map(a => a.copy(value = go(a.value))))
        case s: InterpolatedString =>
          filteredTemplate(s, cond, go).getOrElse(s.copy(parts = s.parts.map(go)))
        case id: Identifier if isColumn(id) =>
          IfExpr(cond, id, NullLiteral(NoSpan), NoSpan)
        case other =>
          other.mapChildExpressions(go)
    go(e)

  private val calledName   = """(\w+)\s*$""".r
  private val filterClause = """(?i)^\s*filter\s*\(\s*where\b\s*""".r
  private val callModifier = """(?i)^\s*(filter|within|over)\b""".r

  /** What an open parenthesis of a SQL template belongs to */
  private enum Paren:
    case AggregateCall,
      FilterClause,
      Other

  /**
    * The SQL template of an inlined function, such as `sum(${this})`, with a FILTER clause after
    * each of its aggregate calls, and `outside` applied to the arguments that no aggregate call
    * reads. A FILTER clause of the template, `filter (where c)`, becomes `filter (where (c) and
    * cond)`. None if it calls no aggregate, or one with another clause of its own
    */
  private def filteredTemplate(
      s: InterpolatedString,
      cond: Expression,
      outside: Expression => Expression
  ): Option[Expression] =
    val parts = List.newBuilder[Expression]
    // What each open parenthesis belongs to, the innermost first
    var open        = List.empty[Paren]
    var inLiteral   = false
    var found       = false
    var unsupported = false
    s.parts
      .foreach {
        case p: StringPart =>
          val text  = p.value
          var start = 0
          // Where the condition of a FILTER clause begins, whose parenthesis comes next
          var condition = -1

          def add(until: Int, end: String): Unit =
            parts += p.copy(value = text.substring(start, until) + end)
            start = until
          for i <- text.indices do
            text(i) match
              case '\'' =>
                inLiteral = !inLiteral
              case '(' if !inLiteral && i < condition =>
                open = Paren.FilterClause :: open
                add(condition, "(")
                condition = -1
              case '(' if !inLiteral =>
                val isAggregate = calledName
                  .findFirstMatchIn(text.substring(0, i))
                  .exists(m => AggregationFunctions.isAggregateCall(m.group(1)))
                open =
                  (
                    if isAggregate then
                      Paren.AggregateCall
                    else
                      Paren.Other
                  ) :: open
              case ')' if !inLiteral && open.nonEmpty =>
                val next = text.substring(i + 1)
                open.head match
                  case Paren.AggregateCall =>
                    found = true
                    val own = filterClause.findFirstMatchIn(next)
                    if own.isDefined then
                      condition = i + 1 + own.get.end
                    else if callModifier.findFirstIn(next).isDefined then
                      unsupported = true
                    else
                      add(i + 1, " filter (where ")
                      parts += cond
                      parts += p.copy(value = ")")
                  case Paren.FilterClause =>
                    if callModifier.findFirstIn(next).isDefined then
                      unsupported = true
                    add(i, ") and ")
                    parts += cond
                  case Paren.Other =>
                open = open.tail
              case _ =>
          end for
          parts += p.copy(value = text.substring(start))
        case other if open.exists(_ != Paren.Other) =>
          parts += other
        case other =>
          parts += outside(other)
      }
    Option.when(found && !unsupported)(s.copy(parts = parts.result()))

  end filteredTemplate

end TrinoRewritePivot
