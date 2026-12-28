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
package wvlet.lang.api.v1.frontend.client

import wvlet.lang.api.v1.job.LaunchClaimRequest
import wvlet.lang.api.v1.job.LaunchClaimResponse
import wvlet.lang.api.v1.job.MachineApi
import wvlet.lang.api.v1.job.MachineList
import wvlet.lang.api.v1.job.TaskFetchRequest
import wvlet.lang.api.v1.job.TaskFinishRequest
import wvlet.lang.api.v1.job.TaskFinishResponse
import wvlet.lang.api.v1.job.TaskHeartbeatRequest
import wvlet.lang.api.v1.job.TaskHeartbeatResponse
import wvlet.lang.api.v1.job.TaskLeaseRequest
import wvlet.lang.api.v1.job.TaskLeaseResponse
import wvlet.lang.api.v1.job.TaskLogAppend
import wvlet.lang.api.v1.job.TaskLogAppended
import wvlet.lang.api.v1.job.TaskStartRequest
import wvlet.lang.api.v1.job.TaskStartResponse
import wvlet.uni.http.*
import wvlet.uni.http.rpc.RPCClient
import wvlet.uni.rx.Rx
import wvlet.uni.surface.Surface

/**
  * Hand-written RPC client for [[MachineApi]]. Same shape as uni's codegen output — see
  * [[FrontendApiClient]] for rationale.
  */
object MachineApiClient:
  private val rpc = RPCClient.build(Surface.of[MachineApi], Surface.methodsOf[MachineApi])

  class SyncClient(client: HttpSyncClient):
    def listMachines(): MachineList = rpc.callSync(client, "listMachines", Seq.empty)

    def leaseTask(request: TaskLeaseRequest): TaskLeaseResponse = rpc.callSync(
      client,
      "leaseTask",
      Seq(request)
    )

    def claimLaunch(request: LaunchClaimRequest): LaunchClaimResponse = rpc.callSync(
      client,
      "claimLaunch",
      Seq(request)
    )

    def fetchTask(request: TaskFetchRequest): TaskLeaseResponse = rpc.callSync(
      client,
      "fetchTask",
      Seq(request)
    )

    def startTask(request: TaskStartRequest): TaskStartResponse = rpc.callSync(
      client,
      "startTask",
      Seq(request)
    )

    def heartbeat(request: TaskHeartbeatRequest): TaskHeartbeatResponse = rpc.callSync(
      client,
      "heartbeat",
      Seq(request)
    )

    def finishTask(request: TaskFinishRequest): TaskFinishResponse = rpc.callSync(
      client,
      "finishTask",
      Seq(request)
    )

    def appendLog(request: TaskLogAppend): TaskLogAppended = rpc.callSync(
      client,
      "appendLog",
      Seq(request)
    )

    def appendOutput(request: TaskLogAppend): TaskLogAppended = rpc.callSync(
      client,
      "appendOutput",
      Seq(request)
    )

  end SyncClient

  class AsyncClient(client: HttpAsyncClient):
    def listMachines(): Rx[MachineList] = rpc.callAsync(client, "listMachines", Seq.empty)

    def leaseTask(request: TaskLeaseRequest): Rx[TaskLeaseResponse] = rpc.callAsync(
      client,
      "leaseTask",
      Seq(request)
    )

    def claimLaunch(request: LaunchClaimRequest): Rx[LaunchClaimResponse] = rpc.callAsync(
      client,
      "claimLaunch",
      Seq(request)
    )

    def fetchTask(request: TaskFetchRequest): Rx[TaskLeaseResponse] = rpc.callAsync(
      client,
      "fetchTask",
      Seq(request)
    )

    def startTask(request: TaskStartRequest): Rx[TaskStartResponse] = rpc.callAsync(
      client,
      "startTask",
      Seq(request)
    )

    def heartbeat(request: TaskHeartbeatRequest): Rx[TaskHeartbeatResponse] = rpc.callAsync(
      client,
      "heartbeat",
      Seq(request)
    )

    def finishTask(request: TaskFinishRequest): Rx[TaskFinishResponse] = rpc.callAsync(
      client,
      "finishTask",
      Seq(request)
    )

    def appendLog(request: TaskLogAppend): Rx[TaskLogAppended] = rpc.callAsync(
      client,
      "appendLog",
      Seq(request)
    )

    def appendOutput(request: TaskLogAppend): Rx[TaskLogAppended] = rpc.callAsync(
      client,
      "appendOutput",
      Seq(request)
    )

  end AsyncClient

end MachineApiClient
