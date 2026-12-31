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
package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.runner.FlowExecutionResult
import wvlet.uni.log.LogSupport

import java.time.ZonedDateTime
import java.util.concurrent.atomic.AtomicInteger
import scala.util.control.NonFatal

/** Runs `onChange` when a poll sees other files than the one before. An error keeps it polling */
private[cli] class SourceChanges(snapshotOf: () => Map[String, Long], onChange: () => Unit)
    extends LogSupport:

  private var last: Option[Map[String, Long]] =
    try
      Some(snapshotOf())
    catch
      case NonFatal(e) =>
        debug(s"Can't list the files yet: ${e.getMessage}")
        None

  def poll(): Unit =
    try
      // A file may disappear while they are listed
      val latest = snapshotOf()
      if !last.contains(latest) then
        last = Some(latest)
        onChange()
    catch
      case NonFatal(e) =>
        warn(s"Failed to reload flows; keeping the current schedules: ${e.getMessage}")

end SourceChanges

/** Prints how the runs of `wvlet flow scheduler` end, and counts those that failed */
private[cli] class ScheduledRunResults extends LogSupport:
  private val failures = AtomicInteger()

  def recording(flow: String, fireTime: ZonedDateTime)(run: => FlowExecutionResult): Runnable =
    () =>
      try
        val result = run
        println(result.toPrettyBox())
        if result.hasError then
          failures.incrementAndGet()
      catch
        case NonFatal(e) =>
          failures.incrementAndGet()
          val message = UrlRedaction.redact(Option(e.getMessage).getOrElse(e.toString))
          error(s"The run of flow ${flow} for ${fireTime} failed to start: ${message}")

  def failIfAny(): Unit =
    if failures.get > 0 then
      throw StatusCode.TASK_FAILED.newException(s"${failures.get} scheduled flow run(s) failed")

end ScheduledRunResults
