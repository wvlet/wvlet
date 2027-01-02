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
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.FlowRunStore
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command

/** The commands of `wvlet flow session` that every CLI has */
trait WvletFlowSessionCommands:
  protected def withRunStore[A](flowOption: WvletFlowOption)(body: FlowRunStore => A): A

  @command(description = "List flow runs, newest first")
  def list(flowOption: WvletFlowOption): Unit =
    withRunStore(flowOption) { store =>
      print(FlowRunReport.list(store.list(), System.currentTimeMillis()))
    }

  @command(description = "Show a flow run with the state of its stages")
  def show(
      flowOption: WvletFlowOption,
      @argument(description = "Run id, as wvlet flow session list shows it")
      runId: String
  ): Unit =
    withRunStore(flowOption) { store =>
      print(FlowRunReport.show(recordOf(store, runId), System.currentTimeMillis()))
    }

  protected def recordOf(store: FlowRunStore, id: String): FlowRunRecord = store
    .get(id)
    .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException(s"Flow run '${id}' is not found"))

end WvletFlowSessionCommands
