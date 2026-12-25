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

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Phase
import wvlet.lang.compiler.ProjectVariables
import wvlet.lang.compiler.WvletProject
import wvlet.lang.model.expr.DotRef
import wvlet.lang.model.expr.Identifier
import wvlet.lang.model.plan.*
import wvlet.uni.io.IO

/**
  * Replaces `var.<name>` with the value of the project's variable, before typing, so that it types
  * and pushes down like a written literal. Without variables in the project, `var` is a plain name
  */
class ResolveVariables extends Phase("resolve-variables"):

  // The variables with the manifest text they are of, since a compiler can outlive an edit
  private var loaded: Option[(String, ProjectVariables)] = None

  override protected def init(units: List[CompilationUnit], context: Context): Unit =
    // Report a wrong --var even when no model reads it
    if context.global.compilerOptions.variableValues.nonEmpty then
      variablesOf(context)

  override def run(unit: CompilationUnit, context: Context): CompilationUnit =
    if !unit.isPreset && unit.sourceFile.getContentAsString.contains(ResolveVariables.Qualifier)
    then
      val variables = variablesOf(context)
      if !variables.isEmpty then
        unit.unresolvedPlan = resolve(unit.unresolvedPlan, variables)(using context)
    unit

  private def variablesOf(context: Context): ProjectVariables =
    val options  = context.global.compilerOptions
    val manifest = options
      .projectFolder
      .orElse(options.sourceFolders.headOption)
      .filter(WvletProject.isRoot)
      .map(WvletProject.manifestPathOf)
    val text = manifest.map(IO.readString(_)).getOrElse("")
    loaded match
      case Some((t, variables)) if t == text =>
        variables
      case _ =>
        val declared = manifest
          .map(WvletProject.parseManifest(text, _).variables)
          .getOrElse(ProjectVariables.empty)
        val variables = declared.withOverrides(options.variableValues)
        loaded = Some((text, variables))
        variables

  private def resolve(plan: LogicalPlan, variables: ProjectVariables)(using
      ctx: Context
  ): LogicalPlan =
    // The names of tables, whose schema can be called var
    val tables                   = List.newBuilder[DotRef]
    def tableNames(a: Any): Unit =
      a match
        case d: DotRef =>
          tables += d
          tableNames(d.qualifier)
        case Some(x) =>
          tableNames(x)
        case _ =>
    plan.traverse { case p @ (_: TableRef | _: TableFunctionCall | _: Update | _: DDL) =>
      p.productIterator.foreach(tableNames)
    }
    val names = tables.result()
    plan.transformUpExpressions {
      case d @ DotRef(q: Identifier, name: Identifier, _, _)
          if q.fullName == ResolveVariables.Qualifier && !names.exists(_ eq d) =>
        variables
          .get(name.leafName)
          .map(_.toLiteral(d.span))
          .getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Unknown variable: var.${name.leafName}. ${variables.describe}",
                ctx.sourceLocationAt(d.span)
              )
          )
    }

  end resolve

end ResolveVariables

object ResolveVariables:
  /** The name before the dot in a reference to a variable */
  val Qualifier: String = "var"
