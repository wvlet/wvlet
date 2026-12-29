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
package wvlet.lang.api.v1.query

/**
  * One past run of a query template.
  *
  * @param number
  *   How many runs of the template there were up to this one, on all engines. It tells how long ago
  *   an engine last ran, when not all runs between are kept
  * @param endedAt
  *   When it ended, in epoch milliseconds
  * @param wallMillis
  *   Its time without the time in a queue
  * @param features
  *   The numbers of its plan, whose input bytes tell how much larger the next run is. What an
  *   engine reports as read doesn't compare between engines
  */
case class PastRun(
    engine: QueryEngine,
    outcome: QueryOutcome,
    number: Long,
    endedAt: Long,
    wallMillis: Option[Long],
    features: PlanFeatures = PlanFeatures(),
    resources: ResourceUsage = ResourceUsage.unknown
)

/**
  * What is known of a query before it runs.
  *
  * @param features
  *   The numbers of its plan, without its input
  * @param runs
  *   The past runs of its template that the user may see: at least the latest ten on each engine
  * @param tried
  *   Every engine that ran it, also those of runs on several engines, which aren't among `runs`
  */
case class QueryHistory(
    features: PlanFeatures,
    runs: Seq[PastRun],
    tried: Set[QueryEngine] = Set.empty
)
