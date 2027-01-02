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

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Phase
import wvlet.lang.model.plan.TestRelation
import wvlet.lang.compiler.UnitNames

/**
  * Check unused compilation units and exclude them. When compiling may read remote files
  * ([[wvlet.lang.compiler.CompilerOptions.typeRemoteFiles]]), also exclude the units that read them
  * and that the context unit doesn't use, so that typing sends no request for them
  */
class RemoveUnusedQueries extends Phase("check-unused"):

  private var contextUnit: Option[CompilationUnit] = None
  private var usedUnits                            = List.empty[CompilationUnit]
  private var typeRemoteFiles                      = false
  private var compileTestQueries                   = false
  private var checksAllUnits                       = false

  override protected def init(units: List[CompilationUnit], context: Context): Unit =
    contextUnit = context
      .global
      .getContextUnit
      .flatMap { unit =>
        units.find(_ eq unit)
      }
    usedUnits = List.empty
    typeRemoteFiles = context.global.compilerOptions.typeRemoteFiles
    compileTestQueries = context.global.compilerOptions.compileTestQueries
    checksAllUnits = context.global.compilerOptions.checksAllUnits

  override def runAlways: Boolean =
    // Need to run this phase always to check unused queries depending on the context unit
    true

  override def run(unit: CompilationUnit, context: Context): CompilationUnit =
    if contextUnit.exists(_ eq unit) || unit.hasDefinitions ||
      compileTestQueries && hasTestQuery(unit) || checksAllUnits && unit.isWv && !unit.isPreset
    then
      usedUnits = unit :: usedUnits
    unit

  private def hasTestQuery(unit: CompilationUnit): Boolean =
    var found = false
    unit
      .unresolvedPlan
      .traverse { case _: TestRelation =>
        found = true
      }
    found

  override protected def refineUnits(units: List[CompilationUnit]): List[CompilationUnit] =
    val used =
      if typeRemoteFiles then
        withoutUnusedRemoteFiles(usedUnits.reverse)
      else
        usedUnits.reverse
    debug(s"Compiling ${used.size} files out of ${units.size} files")
    used

  private def withoutUnusedRemoteFiles(units: List[CompilationUnit]): List[CompilationUnit] =
    // The standard library reads no remote file
    val own    = units.filterNot(_.isPreset)
    val remote = UnitNames.readingRemoteFiles(own)
    if remote.isEmpty then
      units
    else
      val reached = contextUnit.map(UnitNames.reachedFrom(_, own)).getOrElse(Set.empty)
      remote.foreach(u => u.isTypedWithRemoteFiles = reached.contains(u))
      units.filter(u => !remote.contains(u) || reached.contains(u))

end RemoveUnusedQueries
