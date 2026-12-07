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
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.PackageDef
import wvlet.lang.model.plan.PartialQueryDef

/**
  * Pipe operators written in Wvlet, such as `interval_depth(start, end)`, inlined like a user's
  * partial query of the same name when no such definition is in scope. Their steps compile to every
  * SQL dialect and run on the Wvlet engine with no operator of their own.
  */
object BuiltinPartialQueries:

  /**
    * Intervals are half-open: [interval_start, interval_end). Rows with a NULL bound or an empty
    * interval are dropped.
    *
    *   - interval_depth: one (at, depth) row per distinct start or end, where depth is the number
    *     of intervals covering [at, next at)
    *   - interval_merge: the maximal (start_at, end_at) ranges the intervals cover, with the number
    *     of intervals in each; touching intervals merge
    */
  private val sources: Map[String, String] = Map(
    "interval_depth" -> """def interval_depth(interval_start: any, interval_end: any) =
        |  where interval_start is not null and interval_end is not null
        |    and interval_start < interval_end
        |  | cross join [[1], [-1]] as __interval_event(__interval_delta)
        |  | select
        |      if __interval_delta = 1 then interval_start else interval_end as at,
        |      __interval_delta
        |  | group by at
        |  | agg __interval_delta.sum as __interval_change
        |  | select at, __interval_change.sum over (order by at rows [, 0]) as depth
        |""".stripMargin,
    "interval_merge" -> """def interval_merge(interval_start: any, interval_end: any) =
        |  where interval_start is not null and interval_end is not null
        |    and interval_start < interval_end
        |  | select
        |      interval_start as __interval_s,
        |      interval_end as __interval_e,
        |      interval_end.max over (order by interval_start, interval_end rows [, -1])
        |        as __interval_prev_end
        |  | select
        |      __interval_s,
        |      __interval_e,
        |      (if __interval_prev_end is null or __interval_s > __interval_prev_end then 1 else 0)
        |        .sum over (order by __interval_s, __interval_e rows [, 0]) as __interval_range
        |  | group by __interval_range
        |  | select
        |      __interval_s.min as start_at,
        |      __interval_e.max as end_at,
        |      _.count as intervals
        |""".stripMargin
  )

  /** The names of the built-in partial queries */
  def names: Set[String] = sources.keySet

  /**
    * A fresh definition of the built-in partial query `name`, if any. Parsed on each call, as the
    * typer annotates the nodes of an inlined body
    */
  def find(name: String): Option[PartialQueryDef] = sources
    .get(name)
    .map { src =>
      def defs(p: LogicalPlan): List[PartialQueryDef] =
        p match
          case d: PartialQueryDef =>
            List(d)
          case pkg: PackageDef =>
            pkg.statements.flatMap(defs)
          case _ =>
            Nil
      defs(ParserPhase.parseOnly(CompilationUnit.fromWvletString(src))).head
    }

end BuiltinPartialQueries
