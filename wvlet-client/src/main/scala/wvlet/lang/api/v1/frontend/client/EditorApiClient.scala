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

import wvlet.lang.api.v1.editor.EditorApi
import wvlet.lang.api.v1.editor.EditorApi.{
  CatalogListing,
  CatalogRequest,
  EditorCheck,
  EditorCompletions,
  EditorHover,
  EditorPositionRequest,
  EditorTextRequest
}
import wvlet.uni.http.*
import wvlet.uni.http.rpc.RPCClient
import wvlet.uni.rx.Rx
import wvlet.uni.surface.Surface

/**
  * Hand-written RPC client for [[EditorApi]]. Same shape as uni's codegen output — see
  * [[FrontendApiClient]] for rationale.
  */
object EditorApiClient:
  private val rpc = RPCClient.build(Surface.of[EditorApi], Surface.methodsOf[EditorApi])

  class SyncClient(client: HttpSyncClient):
    def checkQuery(request: EditorTextRequest): EditorCheck = rpc.callSync(
      client,
      "checkQuery",
      Seq(request)
    )

    def completeQuery(request: EditorPositionRequest): EditorCompletions = rpc.callSync(
      client,
      "completeQuery",
      Seq(request)
    )

    def hoverQuery(request: EditorPositionRequest): EditorHover = rpc.callSync(
      client,
      "hoverQuery",
      Seq(request)
    )

    def listCatalog(request: CatalogRequest): CatalogListing = rpc.callSync(
      client,
      "listCatalog",
      Seq(request)
    )

  end SyncClient

  class AsyncClient(client: HttpAsyncClient):
    def checkQuery(request: EditorTextRequest): Rx[EditorCheck] = rpc.callAsync(
      client,
      "checkQuery",
      Seq(request)
    )

    def completeQuery(request: EditorPositionRequest): Rx[EditorCompletions] = rpc.callAsync(
      client,
      "completeQuery",
      Seq(request)
    )

    def hoverQuery(request: EditorPositionRequest): Rx[EditorHover] = rpc.callAsync(
      client,
      "hoverQuery",
      Seq(request)
    )

    def listCatalog(request: CatalogRequest): Rx[CatalogListing] = rpc.callAsync(
      client,
      "listCatalog",
      Seq(request)
    )

  end AsyncClient

end EditorApiClient
