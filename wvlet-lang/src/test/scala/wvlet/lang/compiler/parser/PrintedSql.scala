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
package wvlet.lang.compiler.parser

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.CompiledText
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.compiler.transform.RewriteExpr
import wvlet.lang.model.expr.DotRef
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.Attribute
import wvlet.lang.model.expr.FunctionApply
import wvlet.lang.model.expr.Identifier
import wvlet.lang.model.expr.SingleColumn
import wvlet.lang.model.expr.UnresolvedGroupingKey
import wvlet.lang.model.plan.Filter
import wvlet.lang.model.plan.GroupBy
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.Project
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.Sample
import wvlet.lang.model.plan.SamplingMethod
import wvlet.lang.model.plan.SamplingSize
import wvlet.lang.model.plan.SetOperation
import wvlet.lang.model.plan.Show

/** Checks that SQL prints as SQL of the same meaning */
object PrintedSql:
  sealed trait Result
  case object NotParsed extends Result

  /** Parsed, but refused when printing it for DuckDB */
  case object NotPrinted                           extends Result
  case object Fine                                 extends Result
  case class Problem(kind: String, detail: String) extends Result

  private def planOf(sql: String): LogicalPlan = RewriteExpr.rewriteOnly(
    ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql)),
    sql = true
  )

  private def isOperatorMethod(e: Expression): Boolean =
    e match
      case FunctionApply(DotRef(_, method, _, _), _, _, _, _, _) =>
        Set("like", "in", "not_in", "between", "extract").contains(method.leafName)
      case _ =>
        false

  private def print(plan: LogicalPlan, dbType: DBType): String = SqlGenerator(
    CodeFormatterConfig(sqlDBType = dbType)
  ).print(plan)

  /** SqlParser reads the text literals of these databases. Hive and Snowflake escape with \\ */
  private val readable = List(DBType.DuckDB, DBType.Trino)
  private val written  = List(DBType.Snowflake, DBType.Hive)

  private def gist(s: String, i: Int): String =
    val start = s.lastIndexWhere(c => !c.isLetter, (i - 1).max(0)) + 1
    s.slice(start, start + 24)
      .replaceAll("`[^`]*`?", "_")
      .replaceAll("'[^']*'?", "_")
      .replaceAll("[0-9]+", "0")

  def difference(kind: String, before: String, after: String, text: String): Problem =
    val i = before.zip(after).indexWhere(_ != _).max(0)
    Problem(
      s"${kind} ${gist(before, i)} -> ${gist(after, i)}",
      s"${text}\n  0: ${before.slice(i - 60, i + 80)}\n  1: ${after.slice(i - 60, i + 80)}"
    )

  /**
    * GROUP BY over expressions instead of the names that the SELECT gives them, which Trino can't
    * read. TrinoPrintedQueryTest checks the rows
    */
  private def withoutAliasKeys(plan: LogicalPlan): LogicalPlan =
    def writeOut(r: Relation, items: List[Attribute]): Relation =
      r match
        case g: GroupBy =>
          val columns = g.child.relationType
          g.copy(groupingKeys =
            g.groupingKeys
              .map {
                case k @ UnresolvedGroupingKey(_, id: Identifier, _)
                    if columns.isResolved && columns.fields.nonEmpty &&
                      !columns.fields.exists(_.name.name.equalsIgnoreCase(id.leafName)) =>
                  items.collect {
                    case item: SingleColumn
                        if SqlGenerator.outputName(item).exists(_.equalsIgnoreCase(id.leafName)) =>
                      item
                  } match
                    case List(item @ SingleColumn(_, e, _)) if !SqlGenerator.passesThrough(item) =>
                      k.copy(child = e)
                    case _ =>
                      k
                case k =>
                  k
              }
          )
        case f: Filter =>
          f.copy(child = writeOut(f.child, items))
        case other =>
          other
    plan.transform { case p: Project =>
      p.copy(child = writeOut(p.child, p.selectItems))
    }

  end withoutAliasKeys

  /** Samples of a percentage as Trino takes them, which has no reservoir sampling */
  private def withBernoulli(plan: LogicalPlan): LogicalPlan = plan.transform {
    case s: Sample if s.method.contains(SamplingMethod.reservoir) =>
      s.copy(method = Some(SamplingMethod.bernoulli))
  }

  def isUserError(e: Throwable): Boolean = !CompiledText.isCrash(e, isDeepText = true)

  def problemOf(sql: String): Result =
    try
      val plan    = planOf(sql)
      val results = (readable ++ written).flatMap(problemOf(plan, _))
      // A form that DuckDB lacks may still print wrongly for the others
      results.find(_.isInstanceOf[Problem]).orElse(results.headOption).getOrElse(Fine)
    catch
      case e if isUserError(e) =>
        NotParsed

  private def problemOf(plan: LogicalPlan, db: DBType): Option[Result] =
    val printed =
      try
        Right(print(plan, db))
      catch
        case e if isUserError(e) =>
          // The other databases lack some forms
          Left(Option.when(db == DBType.DuckDB)(NotPrinted))
        case e: Throwable =>
          Left(
            Some(
              Problem(
                s"crash ${db} ${e.getClass.getSimpleName} ${e.getStackTrace.headOption}",
                e.toString
              )
            )
          )
    printed match
      case Left(p) =>
        p
      // SqlParser rejects ||, which joins the lines of a text, and COMMENT ON
      case Right(text)
          if readable.contains(db) && !text.contains("|| chr(10)") &&
            !text.contains("comment on table") =>
        try
          val again = planOf(text)
          // DuckDB and Trino read these from their catalogs
          var hasRewrite = PlanShape.preparesShow(plan)
          plan.traverse {
            case _: Show =>
              hasRewrite = true
            case p
                if p
                  .childExpressions
                  .exists(e => (e :: e.collectSubExpressions).exists(isOperatorMethod)) =>
              // `x.in(1)`, a call of Wvlet that prints as the operator
              hasRewrite = true
            case s: Sample if db == DBType.Trino && s.size.isInstanceOf[SamplingSize.Rows] =>
              // Trino samples only a percentage
              hasRewrite = true
            case _: SetOperation if db == DBType.Trino =>
              // Gets casts to a common type
              hasRewrite = true
          }
          val expected =
            if db == DBType.Trino then
              withBernoulli(withoutAliasKeys(plan))
            else
              plan
          val before = PlanShape.of(expected)
          val after  = PlanShape.of(again)
          if !hasRewrite && before != after then
            Some(difference(s"shape ${db}", before, after, text))
          else
            None
        catch
          case e if isUserError(e) =>
            Some(
              Problem(
                s"read ${db} ${e.getMessage.linesIterator.nextOption().getOrElse("")}",
                s"${text}\n${e.getMessage}"
              )
            )
      case _ =>
        None
    end match

  end problemOf

end PrintedSql
