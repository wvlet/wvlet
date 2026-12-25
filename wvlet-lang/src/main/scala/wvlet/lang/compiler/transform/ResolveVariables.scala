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

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Phase
import wvlet.lang.compiler.ProjectVariables
import wvlet.lang.model.expr.DotRef
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.Identifier
import wvlet.lang.model.expr.ParenthesizedExpression
import wvlet.lang.model.expr.SortItem
import wvlet.lang.model.expr.UnresolvedGroupingKey
import wvlet.lang.model.plan.*

/**
  * Replaces `var.<name>` with the value of the project's variable, before typing, so that it types
  * and pushes down like a written literal. Without variables in the project, `var` is a plain name
  */
class ResolveVariables extends Phase("resolve-variables"):

  override protected def init(units: List[CompilationUnit], context: Context): Unit =
    // Report a wrong --var even when no model reads it
    if context.global.compilerOptions.variableValues.nonEmpty then
      context.global.projectVariables

  override def run(unit: CompilationUnit, context: Context): CompilationUnit =
    if !unit.isPreset && unit.sourceFile.getContentAsString.contains(ResolveVariables.Qualifier)
    then
      val variables = context.global.projectVariables
      unit.compiledVariables = Some(variables)
      if !variables.isEmpty then
        unit.unresolvedPlan = resolve(unit.unresolvedPlan, variables)(using context)
    unit

  private def resolve(plan: LogicalPlan, variables: ProjectVariables)(using
      ctx: Context
  ): LogicalPlan =
    ResolveVariables.replace(plan) { (name, span) =>
      variables
        .get(name)
        .map(_.toLiteral(span))
        .getOrElse(
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Unknown variable: var.${name}. ${variables.describe}",
              ctx.sourceLocationAt(span)
            )
        )
    }

end ResolveVariables

object ResolveVariables:
  /** The name before the dot in a reference to a variable */
  val Qualifier: String = "var"

  /** Replace each `var.<name>` of a parsed plan with `value(name, span)` */
  def replace(plan: LogicalPlan)(value: (String, Span) => Expression): LogicalPlan =
    // The names of tables, whose schema can be called var
    val tables                   = List.newBuilder[DotRef]
    def tableNames(a: Any): Unit =
      a match
        case d: DotRef =>
          tables += d
          tableNames(d.qualifier)
        case _ =>
    // A bare integer as a key is a position, but the value of a variable is not
    val keys = List.newBuilder[DotRef]
    plan.traverse {
      case p @ (_: TableRef | _: TableFunctionCall | _: Show | _: Update | _: DDL | _: Command) =>
        p.productIterator.foreach(tableNames)
    }
    plan.traverseExpressions {
      case SortItem(d: DotRef, _, _, _) =>
        keys += d
      case UnresolvedGroupingKey(_, d: DotRef, _) =>
        keys += d
    }
    val names                                        = tables.result()
    val keyRefs                                      = keys.result()
    def isIn(refs: List[DotRef], d: DotRef): Boolean = refs.exists(_ eq d)
    plan.transformUpExpressions {
      case d @ DotRef(q: Identifier, name: Identifier, _, _)
          if q.fullName == Qualifier && !isIn(names, d) =>
        val v = value(name.leafName, d.span)
        if isIn(keyRefs, d) then
          ParenthesizedExpression(v, d.span)
        else
          v
    }

  end replace

end ResolveVariables
