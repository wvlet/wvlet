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

import wvlet.lang.api.v1.job.QueueApi
import wvlet.lang.api.v1.job.QueueInfo
import wvlet.lang.api.v1.job.QueueLimitsRequest
import wvlet.lang.api.v1.job.QueueList
import wvlet.lang.api.v1.job.QueueRequest
import wvlet.uni.http.*
import wvlet.uni.http.rpc.RPCClient
import wvlet.uni.rx.Rx
import wvlet.uni.surface.Surface

/**
  * Hand-written RPC client for [[QueueApi]]. Same shape as uni's codegen output — see
  * [[FrontendApiClient]] for rationale.
  */
object QueueApiClient:
  private val rpc = RPCClient.build(Surface.of[QueueApi], Surface.methodsOf[QueueApi])

  class SyncClient(client: HttpSyncClient):
    def listQueues: QueueList = rpc.callSync(client, "listQueues", Seq.empty)

    def getQueue(request: QueueRequest): QueueInfo = rpc.callSync(client, "getQueue", Seq(request))

    def setLimits(request: QueueLimitsRequest): QueueInfo = rpc.callSync(
      client,
      "setLimits",
      Seq(request)
    )

  end SyncClient

  class AsyncClient(client: HttpAsyncClient):
    def listQueues: Rx[QueueList] = rpc.callAsync(client, "listQueues", Seq.empty)

    def getQueue(request: QueueRequest): Rx[QueueInfo] = rpc.callAsync(
      client,
      "getQueue",
      Seq(request)
    )

    def setLimits(request: QueueLimitsRequest): Rx[QueueInfo] = rpc.callAsync(
      client,
      "setLimits",
      Seq(request)
    )

  end AsyncClient

end QueueApiClient
