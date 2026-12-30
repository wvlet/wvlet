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
package wvlet.lang.runner

import wvlet.lang.api.StatementSecrets
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.CompileResult
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.Context
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.PackageDef
import wvlet.lang.model.plan.Query
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/**
  * The plan cache of a session ([[StatementPlanCache]]) with the rules for using it, shared by the
  * script runner and the embedded engine: plans are cached only for statements that touch only
  * keyed-table stores, and any other statement but a query empties the cache
  *
  * @param compile
  *   compiles a unit as the session compiles its statements
  * @param release
  *   releases a unit compiled only to check that literals bind exactly
  * @param touchesOnlyKeyedTables
  *   whether a statement reads and writes only keyed-table stores ([[QueryExecutor]])
  */
class StatementPlans(
    compiler: Compiler,
    compile: CompilationUnit => CompileResult,
    release: CompilationUnit => Unit,
    touchesOnlyKeyedTables: LogicalPlan => Boolean
) extends LogSupport:
  private val planCache     = StatementPlanCache()
  private var planCacheHits = 0L

  /** The number of statement shapes the cache holds */
  def size: Int = planCache.size

  /** The number of statements that ran a cached plan */
  def hits: Long = planCacheHits

  def clear(): Unit = planCache.clear()

  /** A unit of `shape`'s text with the cached plan of its shape bound, and its root context */
  def cachedUnitOf(shape: StatementShape): Option[(CompilationUnit, Context)] = planCache
    .get(shape)
    .collect { case c: StatementPlanCache.Cached =>
      c
    }
    .filter { c =>
      // An edited source file may change what the statement's names mean. A compile reloads an
      // edited unit, so compare modification times instead of asking the unit
      val stale = c.sources.exists((u, at) => u.sourceFile.lastUpdatedAt != at)
      if stale then
        planCache.clear()
      !stale
    }
    .flatMap { c =>
      StatementPlanCache
        .bind(c.plan, c.slots, shape.slots)
        .map { plan =>
          val unit = CompilationUnit.fromWvletString(shape.text)
          unit.resolvedPlan =
            plan match
              case p: PackageDef =>
                val pkg = p.copy(sourceFile = unit.sourceFile)
                pkg.copyMetadataFrom(p)
                pkg
              case other =>
                other
          planCacheHits += 1
          (unit, c.context)
        }
    }

  /**
    * Cache the plan of a compiled statement of `shape` when it touches only keyed-table stores and
    * its literals bind exactly. Any statement but a query or such a write may change what names
    * mean, so it empties the cache
    */
  def remember(shape: Option[StatementShape], unit: CompilationUnit, rootContext: Context): Unit =
    unit.resolvedPlan match
      case _ if unit.leavesNames =>
        // A cached plan wouldn't define the names, and one may read an earlier definition of them
        planCache.clear()
      case p: PackageDef if p.statements.size == 1 =>
        val statement = p.statements.head
        if touchesOnlyKeyedTables(statement) then
          shape
            .filter(planCache.get(_).isEmpty)
            .foreach(s => planCache.put(s, probe(s, p, rootContext)))
        else if !statement.isInstanceOf[Query] then
          planCache.clear()
      case _ =>
        planCache.clear()

  // The plan of the statement with every literal changed must be the plan with them bound
  private def probe(
      shape: StatementShape,
      plan: PackageDef,
      rootContext: Context
  ): StatementPlanCache.Entry =
    try
      val other = shape.perturbed
      val exact =
        shape.slots.isEmpty ||
          other.key == shape.key && {
            val unit = CompilationUnit.fromWvletString(other.text)
            // Parameters may have given the literals, which these resemble
            unit
              .sourceFile
              .hideParameters(
                StatementSecrets.valuesOfParameters(
                  other
                    .slots
                    .map(s => other.text.substring(s.offset, s.offset + s.length))
                    .flatMap(l => Seq(l, l.stripPrefix("'").stripSuffix("'")))
                )
              )
            try
              val result = compile(unit)
              !result.hasFailures && (
                unit.resolvedPlan match
                  case q: PackageDef =>
                    StatementPlanCache
                      .bind(plan, shape.slots, other.slots)
                      .collect { case p: PackageDef =>
                        p.statements
                      }
                      .contains(q.statements)
                  case _ =>
                    false
              )
            finally
              release(unit)
          }
      if exact then
        StatementPlanCache.Cached(
          plan,
          shape.slots,
          rootContext,
          compiler.localCompilationUnits.map(u => u -> u.sourceFile.lastUpdatedAt)
        )
      else
        StatementPlanCache.Uncacheable
    catch
      case NonFatal(e) =>
        debug(e)
        StatementPlanCache.Uncacheable

end StatementPlans
