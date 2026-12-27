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

import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.FlowDef

/**
  * Flow-level orchestration configuration extracted from the flow's `with { ... }` block
  *
  * @param cron
  *   Cron expression of `schedule: cron('...')`
  * @param timezone
  *   Time zone in which the cron expression is evaluated (defaults to the system zone)
  * @param concurrency
  *   Maximum number of concurrent runs of this flow
  * @param timeoutMillis
  *   Total flow timeout: a run exceeding it fails, cancelling its in-flight and pending stages
  */
case class FlowScheduleConfig(
    cron: Option[String] = None,
    timezone: Option[String] = None,
    concurrency: Option[Int] = None,
    keepRuns: Option[Int] = None,
    timeoutMillis: Option[Long] = None
):
  def withCron(cron: String): FlowScheduleConfig          = copy(cron = Some(cron))
  def noCron(): FlowScheduleConfig                        = copy(cron = None)
  def withTimezone(tz: String): FlowScheduleConfig        = copy(timezone = Some(tz))
  def noTimezone(): FlowScheduleConfig                    = copy(timezone = None)
  def withConcurrency(limit: Int): FlowScheduleConfig     = copy(concurrency = Some(limit))
  def noConcurrency(): FlowScheduleConfig                 = copy(concurrency = None)
  def withKeepRuns(n: Int): FlowScheduleConfig            = copy(keepRuns = Some(n))
  def noKeepRuns(): FlowScheduleConfig                    = copy(keepRuns = None)
  def withTimeoutMillis(millis: Long): FlowScheduleConfig = copy(timeoutMillis = Some(millis))
  def noTimeoutMillis(): FlowScheduleConfig               = copy(timeoutMillis = None)

object FlowScheduleConfig extends FlowScheduleConfigCompat:
  /**
    * Extract schedule, timezone, concurrency, keep_runs, and timeout from the flow's config items
    */
  def fromFlow(flow: FlowDef): FlowScheduleConfig =
    flow
      .config
      .foldLeft(FlowScheduleConfig()) { (config, item) =>
        item.key.unquotedValue match
          case "schedule" =>
            item.value match
              // schedule: cron('0 2 * * *')
              case f: FunctionApply =>
                val isCron =
                  f.base match
                    case n: NameExpr =>
                      n.fullName == "cron"
                    case _ =>
                      false
                f.args.map(_.value) match
                  case List(s: StringLiteral) if isCron =>
                    config.withCron(s.unquotedValue)
                  case _ =>
                    config
              // schedule: '0 2 * * *'
              case s: StringLiteral =>
                config.withCron(s.unquotedValue)
              case _ =>
                config
          case "timezone" =>
            item.value match
              case s: StringLiteral =>
                config.withTimezone(s.unquotedValue)
              case _ =>
                config
          case "concurrency" =>
            item.value match
              case l: LongLiteral =>
                config.withConcurrency(l.value.toInt)
              case _ =>
                config
          case "keep_runs" =>
            item.value match
              case l: LongLiteral =>
                config.withKeepRuns(l.value.toInt)
              case _ =>
                config
          case "timeout" =>
            item.value match
              case d: DurationLiteral =>
                config.withTimeoutMillis(d.toMillis)
              case _ =>
                config
          case _ =>
            config
      }

end FlowScheduleConfig
