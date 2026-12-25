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

import wvlet.lang.api.v1.project.ProjectApi
import wvlet.lang.api.v1.project.ProjectApi.*
import wvlet.uni.http.*
import wvlet.uni.http.rpc.RPCClient
import wvlet.uni.rx.Rx
import wvlet.uni.surface.Surface

/**
  * Hand-written RPC client for [[ProjectApi]]. Same shape as uni's codegen output — see
  * [[FrontendApiClient]] for rationale.
  */
object ProjectApiClient:
  private val rpc = RPCClient.build(Surface.of[ProjectApi], Surface.methodsOf[ProjectApi])

  class SyncClient(client: HttpSyncClient):
    def startDeploy(request: DeployStartRequest): DeployStartResponse = rpc.callSync(
      client,
      "startDeploy",
      Seq(request)
    )

    def uploadChunk(request: DeployChunkRequest): DeployChunkResponse = rpc.callSync(
      client,
      "uploadChunk",
      Seq(request)
    )

    def finishDeploy(request: DeployFinishRequest): ProjectRevisionInfo = rpc.callSync(
      client,
      "finishDeploy",
      Seq(request)
    )

    def listProjects: List[ProjectInfo] = rpc.callSync(client, "listProjects", Seq.empty)

    def listRevisions(request: ProjectRequest): List[ProjectRevisionInfo] = rpc.callSync(
      client,
      "listRevisions",
      Seq(request)
    )

    def activateRevision(request: ActivateRevisionRequest): ProjectRevisionInfo = rpc.callSync(
      client,
      "activateRevision",
      Seq(request)
    )

  end SyncClient

  class AsyncClient(client: HttpAsyncClient):
    def listProjects: Rx[List[ProjectInfo]] = rpc.callAsync(client, "listProjects", Seq.empty)

    def listRevisions(request: ProjectRequest): Rx[List[ProjectRevisionInfo]] = rpc.callAsync(
      client,
      "listRevisions",
      Seq(request)
    )

    def activateRevision(request: ActivateRevisionRequest): Rx[ProjectRevisionInfo] = rpc.callAsync(
      client,
      "activateRevision",
      Seq(request)
    )

  end AsyncClient

end ProjectApiClient
