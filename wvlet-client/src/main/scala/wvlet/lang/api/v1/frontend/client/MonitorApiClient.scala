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

import wvlet.lang.api.v1.monitor.MonitorApi
import wvlet.lang.api.v1.monitor.MonitorLog
import wvlet.lang.api.v1.monitor.MonitorLogRequest
import wvlet.lang.api.v1.monitor.MonitorRequest
import wvlet.lang.api.v1.monitor.MonitorSource
import wvlet.lang.api.v1.monitor.MonitoredCi
import wvlet.lang.api.v1.monitor.MonitoredMachines
import wvlet.uni.http.*
import wvlet.uni.http.rpc.RPCClient
import wvlet.uni.rx.Rx
import wvlet.uni.surface.Surface

/**
  * Hand-written RPC client for [[MonitorApi]]. Same shape as uni's codegen output — see
  * [[FrontendApiClient]] for rationale.
  */
object MonitorApiClient:
  private val rpc = RPCClient.build(Surface.of[MonitorApi], Surface.methodsOf[MonitorApi])

  class SyncClient(client: HttpSyncClient):
    def listSources: Seq[MonitorSource] = rpc.callSync(client, "listSources", Seq.empty)

    def getMachines(request: MonitorRequest): MonitoredMachines = rpc.callSync(
      client,
      "getMachines",
      Seq(request)
    )

    def getCi(request: MonitorRequest): MonitoredCi = rpc.callSync(client, "getCi", Seq(request))

    def getLog(request: MonitorLogRequest): MonitorLog = rpc.callSync(
      client,
      "getLog",
      Seq(request)
    )

  end SyncClient

  class AsyncClient(client: HttpAsyncClient):
    def listSources: Rx[Seq[MonitorSource]] = rpc.callAsync(client, "listSources", Seq.empty)

    def getMachines(request: MonitorRequest): Rx[MonitoredMachines] = rpc.callAsync(
      client,
      "getMachines",
      Seq(request)
    )

    def getCi(request: MonitorRequest): Rx[MonitoredCi] = rpc.callAsync(
      client,
      "getCi",
      Seq(request)
    )

    def getLog(request: MonitorLogRequest): Rx[MonitorLog] = rpc.callAsync(
      client,
      "getLog",
      Seq(request)
    )

  end AsyncClient

end MonitorApiClient
