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

import wvlet.lang.api.v1.access.AccessApi
import wvlet.lang.api.v1.access.AccessApi.*
import wvlet.uni.http.*
import wvlet.uni.http.rpc.RPCClient
import wvlet.uni.rx.Rx
import wvlet.uni.surface.Surface

/**
  * Hand-written RPC client for [[AccessApi]]. Same shape as uni's codegen output — see
  * [[FrontendApiClient]] for rationale. The server fills the `attributes` parameter of each call.
  */
object AccessApiClient:
  private val rpc = RPCClient.build(Surface.of[AccessApi], Surface.methodsOf[AccessApi])

  class SyncClient(client: HttpSyncClient):
    def whoAmI: WhoAmI = rpc.callSync(client, "whoAmI", Seq.empty)

    def getAccessOverview: AccessOverview = rpc.callSync(client, "getAccessOverview", Seq.empty)

    def listAuditEvents(request: AuditEventListRequest): AuditEventList = rpc.callSync(
      client,
      "listAuditEvents",
      Seq(request)
    )

  end SyncClient

  class AsyncClient(client: HttpAsyncClient):
    def whoAmI: Rx[WhoAmI] = rpc.callAsync(client, "whoAmI", Seq.empty)

    def getAccessOverview: Rx[AccessOverview] = rpc.callAsync(
      client,
      "getAccessOverview",
      Seq.empty
    )

    def listAuditEvents(request: AuditEventListRequest): Rx[AuditEventList] = rpc.callAsync(
      client,
      "listAuditEvents",
      Seq(request)
    )

  end AsyncClient

end AccessApiClient
