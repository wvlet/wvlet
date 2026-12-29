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
package wvlet.lang.server.job

import wvlet.lang.api.v1.query.PastRun
import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.QueryTemplate
import wvlet.lang.api.v1.query.QueryUsage
import wvlet.lang.api.v1.query.ResourceUsage

import java.time.Instant

/**
  * One run of a query template, as [[JobStore]] keeps it. It never holds the query's text,
  * literals, or error message
  *
  * @param number
  *   How many runs of the template there were up to this one
  * @param engines
  *   What ran its statements, each once
  * @param wallMillis
  *   Its time without the time in the queue
  * @param project
  *   Of a flow stage, whose template is of its project, flow, and stage instead of its plan
  */
case class TemplateRun(
    jobId: String,
    template: QueryTemplate,
    number: Long,
    engines: Seq[QueryEngine],
    outcome: QueryOutcome,
    endedAt: Instant,
    queuedMillis: Option[Long] = None,
    wallMillis: Option[Long] = None,
    resources: ResourceUsage = ResourceUsage.unknown,
    exchangedBytes: Option[Long] = None,
    features: PlanFeatures = PlanFeatures(),
    project: Option[String] = None,
    flow: Option[String] = None,
    stage: Option[String] = None
):
  /** What a choice of an engine learns from it; None if several engines ran it, or none */
  def toPastRun: Option[PastRun] =
    Option.when(engines.size == 1)(
      PastRun(engines.head, outcome, number, endedAt.toEpochMilli, wallMillis, features, resources)
    )

object TemplateRun:
  /**
    * Finds the latest runs of a template on each engine. As a function type, it would put the
    * fields of a run into the generated code of `WvletServer`, which is near the JVM's limit
    */
  trait Lookup:
    def of(template: QueryTemplate): Seq[TemplateRun]

  /** The run of job `jobId`, not numbered yet */
  def of(jobId: String, template: QueryTemplate, usage: QueryUsage, endedAt: Instant): TemplateRun =
    TemplateRun(
      jobId,
      template,
      0,
      usage.engines,
      usage.outcome,
      endedAt,
      usage.queuedMillis,
      usage.wallMillis,
      usage.resources,
      usage.exchangedBytes,
      usage.features.getOrElse(PlanFeatures())
    )
