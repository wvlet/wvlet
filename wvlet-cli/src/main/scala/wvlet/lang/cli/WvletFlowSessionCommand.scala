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
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.FlowRunRetention
import wvlet.lang.runner.FlowRunStore
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option
import wvlet.uni.control.Control

/** `wvlet flow session` of the JVM CLI, which also changes runs */
class WvletFlowSessionCommand(opts: WvletCliGlobalOption) extends WvletFlowSessionCommands:
  private val flows = WvletFlowCommand(opts)

  private def workEnvOf(flowOption: WvletFlowOption): WorkEnv = WorkEnv(
    flowOption.root,
    opts.logLevel
  )

  override protected def withRunStore[A](flowOption: WvletFlowOption)(body: FlowRunStore => A): A =
    Control.withResource(flows.newRunStore(flowOption.runStore, workEnvOf(flowOption)))(body)

  @command(description = "Ask a running flow run to stop")
  def cancel(
      flowOption: WvletFlowOption,
      @argument(description = "Run id, as wvlet flow session list shows it")
      runId: String
  ): Unit =
    withRunStore(flowOption) { store =>
      val r = recordOf(store, runId)
      if r.isTerminal then
        println(s"Run ${runId} is already ${r.state}")
      else
        store.requestCancel(runId)
        println(s"Requested cancellation of run ${runId}")
    }

  @command(description = "Run the stages that a failed or canceled flow run didn't finish")
  def resume(
      flowOption: WvletFlowOption,
      @argument(description = "Run id, as wvlet flow session list shows it")
      runId: String
  ): Unit =
    withRunStore(flowOption) { store =>
      val r = recordOf(store, runId)
      r.state match
        // A stale running record belongs to a crashed process and can be resumed
        case FlowRunRecord.STATE_RUNNING if !r.isStaleAt(System.currentTimeMillis()) =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Run ${runId} is still running and cannot be resumed")
        case FlowRunRecord.STATE_SUCCESS =>
          println(s"Run ${runId} already succeeded; nothing to resume")
        case FlowRunRecord.STATE_SKIPPED =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Run ${runId} was skipped (its dependency was not satisfied). Use wvlet flow run ${r
                  .flowName} to start a new run"
            )
        case _ if r.project.isDefined =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Run ${runId} ran project ${r.project.get} on a wvlet server; resume it there"
            )
        case _ =>
          // A cancel of the last execution must not stop this one
          store.clearCancelRequest(r.runId)
          flows.executeFlow(flowOption, r.flowName, resumeFrom = Some(r))
    }

  /** Runs of deployed projects stay: they belong to the server that started them */
  @command(description = "Remove the records and tables of flow runs that have ended")
  def clean(
      flowOption: WvletFlowOption,
      @option(
        prefix = "--stale",
        description = "Also remove running records whose liveness lease expired (crashed runs)"
      )
      stale: Boolean = false
  ): Unit =
    withRunStore(flowOption) { store =>
      Control.withResource(ConnectorProvider(workEnvOf(flowOption))) { connectors =>
        val connector = connectors.getConnector(flowOption.resolveProfile.defaultEngine)
        val cleaned   = FlowRunRetention.clean(store, connector, includeStale = stale)
        println(s"Removed ${cleaned} flow run record(s)")
      }
    }

end WvletFlowSessionCommand
