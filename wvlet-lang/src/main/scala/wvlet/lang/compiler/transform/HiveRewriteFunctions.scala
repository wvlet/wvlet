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
import wvlet.lang.compiler.DBType.Hive
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * Rewrite functions for Hive compatibility
  */
object HiveRewriteFunctions extends Phase("hive-rewrite-functions"):
  private def rewriteRules: List[RewriteRule] = List(rewriteFunctions)

  override def run(unit: CompilationUnit, context: Context): CompilationUnit =
    val resolvedPlan = unit.resolvedPlan
    val newPlan      =
      if context.dbType != Hive then
        resolvedPlan
      else
        RewriteRule.rewriteQueries(resolvedPlan)(RewriteRule.rewrite(_, rewriteRules, context))

    unit.resolvedPlan = newPlan
    unit

  /** Aggregates that skip a NULL in the first argument, and need constants in the other ones */
  private val aggregatesWithConstants = Set(
    "percentile",
    "percentile_approx",
    "percentile_cont",
    "percentile_disc",
    "histogram_numeric"
  )

  private object rewriteFunctions extends RewriteRule:
    override def apply(context: Context): RewriteRule.PlanRewriter =
      plan =>
        plan.transformUpExpressions {
          case f @ FunctionApply(n: NameExpr, args, window, filter, columnAliases, span) =>
            // Hive doesn't support FILTER clause. Rewrite to CASE expression.
            val funcWithFilterHandled =
              filter match
                case Some(filterExpr) =>
                  val (filtered, constants) =
                    if aggregatesWithConstants(n.leafName.toLowerCase) then
                      args.splitAt(1)
                    else
                      (args, Nil)
                  val newArgs = filtered.map { arg =>
                    val valueExpr =
                      arg.value match
                        // count(*) becomes count(1) inside CASE
                        case _: AllColumns =>
                          LongLiteral(1, "1L", arg.value.span)
                        case other =>
                          other
                    arg.copy(value =
                      IfExpr(filterExpr, valueExpr, NullLiteral(arg.value.span), arg.value.span)
                    )
                  }
                  f.copy(args = newArgs ++ constants, filter = None)
                case None =>
                  f

            funcWithFilterHandled.base match
              case name: NameExpr =>
                name.leafName match
                  case "array_agg" =>
                    funcWithFilterHandled.copy(base = NameExpr.fromString("collect_list"))
                  case "regexp_like" =>
                    funcWithFilterHandled.copy(base = NameExpr.fromString("regexp"))
                  case other if name.isInstanceOf[Identifier] && !context.compilationUnit.isSQL =>
                    // As their variants in the standard library, for calls without a dot
                    other.toLowerCase match
                      case "bool_and" | "every" =>
                        funcWithFilterHandled.copy(base = NameExpr.fromString("min"))
                      case "bool_or" =>
                        funcWithFilterHandled.copy(base = NameExpr.fromString("max"))
                      case _ =>
                        funcWithFilterHandled
                  case _ =>
                    funcWithFilterHandled
              case _ =>
                funcWithFilterHandled
          case other =>
            other
        }

  end rewriteFunctions

end HiveRewriteFunctions
