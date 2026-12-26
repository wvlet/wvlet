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

import wvlet.lang.compiler.Context
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.model.DataType
import wvlet.lang.model.plan.FlowDef

import scala.util.control.NonFatal

/** Sends the summary of a finished flow run to the activation sinks its notification hooks name */
private[runner] class FlowNotifier(
    engine: => FlowStageEngine,
    activationSinks: List[ActivationSink],
    workEnv: WorkEnv
):
  /**
    * Fire the flow-level notification hooks (`on_failure:` / `on_success:` / `on_finish:`) of a
    * terminal run. The run summary, one row per stage with the values of the run repeated, is
    * materialized as a short-lived table so that the regular activation sinks (file, webhook,
    * ServiceLoader) can deliver it like a stage output; any failure here is logged and never
    * changes the run result. `timeText` gives a time in the time zone of the flow, as `run_time` is
    */
  def notify(
      flow: FlowDef,
      result: FlowExecutionResult,
      run: FlowRunRecord,
      timeText: Long => String
  )(using Context): Unit =
    val hooks = FlowNotifyConfig.fromFlow(flow).hooksFor(result.hasError)
    if hooks.nonEmpty then
      val summaryTable = s"${AccessCheck.FlowTablePrefix}notify_${result.runId.toLowerCase}"
      AccessCheck.allowOwnTable(summaryTable)
      def timeOf(millis: Option[Long]): Any = millis.map(timeText).orNull
      val timestamp                         = DataType.TimestampType(
        DataType.TimestampField.TIMESTAMP,
        withTimeZone = false
      )
      try
        val source = engine.activationSource
        engine.replaceTableWithRows(
          summaryTable,
          List(
            "flow"            -> DataType.StringType,
            "run_id"          -> DataType.StringType,
            "stage"           -> DataType.StringType,
            "state"           -> DataType.StringType,
            "attempts"        -> DataType.LongType,
            "error"           -> DataType.StringType,
            "run_state"       -> DataType.StringType,
            "run_time"        -> timestamp,
            "run_started_at"  -> timestamp,
            "run_finished_at" -> timestamp
          ),
          result
            .stageResults
            .map { s =>
              // Exceptions like NullPointerException may carry a null message
              List(
                result.flowName,
                result.runId,
                s.name,
                s.state.stateName,
                s.attempts.toLong,
                s.error.flatMap(e => Option(e.getMessage)).orNull,
                run.state,
                timeOf(run.runTimeMillis),
                timeOf(Some(run.startedAtMillis)),
                timeOf(run.finishedAtMillis)
              )
            }
            .toList
        )
        hooks.foreach { spec =>
          try
            AccessCheck.checkSink(spec.target, spec.params, flow.span)
            activationSinks.find(_.name == spec.target) match
              case Some(sink) =>
                workEnv.info(
                  s"[notify] flow ${result.flowName} (run: ${result
                      .runId}): delivering the run summary to '${spec.target}'"
                )
                sink.activate(
                  ActivationRequest(spec.target, spec.params, result.flowName, summaryTable, source)
                )
              case None =>
                workEnv.warn(
                  s"[notify] flow ${result.flowName}: no activation sink named '${spec
                      .target}' is registered"
                )
          catch
            case NonFatal(e) =>
              workEnv.warn(
                s"[notify] flow ${result.flowName}: notification to '${spec.target}' failed: ${e
                    .getMessage}"
              )
        }
      catch
        case NonFatal(e) =>
          workEnv.warn(
            s"[notify] flow ${result.flowName}: failed to prepare the run summary: ${e.getMessage}"
          )
      finally
        try
          engine.dropTable(summaryTable)
        catch
          case NonFatal(_) =>
        end try
      end try
    end if

  end notify

end FlowNotifier
