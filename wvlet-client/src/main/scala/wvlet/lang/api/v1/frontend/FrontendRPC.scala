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
package wvlet.lang.api.v1.frontend

import wvlet.lang.api.v1.frontend.client.{
  AccessApiClient,
  FileApiClient,
  FlowApiClient,
  FrontendApiClient,
  JobApiClient,
  MachineApiClient,
  MonitorApiClient,
  ProjectApiClient,
  QueueApiClient,
  TaskApiClient
}
import wvlet.uni.http.{HttpAsyncClient, HttpSyncClient}

/**
  * Aggregated RPC entry point that wraps the per-service uni-RPC clients into a single client
  * object with a stable consumer surface (`FrontendRPC.RPCSyncClient`, `.RPCAsyncClient`,
  * `.FrontendApi`, `.FileApi`). Replaces the airframe-codegen'd FrontendRPC dropped in #1662 phase 2.
  *
  * The shape preserves the previous `client.FrontendApi.method(...)` and
  * `client.FileApi.method(...)` access pattern so consumers don't need to learn two clients.
  */
object FrontendRPC:

  def newRPCSyncClient(http: HttpSyncClient): RPCSyncClient    = new RPCSyncClient(http)
  def newRPCAsyncClient(http: HttpAsyncClient): RPCAsyncClient = new RPCAsyncClient(http)

  class RPCSyncClient(val http: HttpSyncClient) extends AutoCloseable:
    val FrontendApi: FrontendApiClient.SyncClient = new FrontendApiClient.SyncClient(http)
    val FileApi: FileApiClient.SyncClient         = new FileApiClient.SyncClient(http)
    val FlowApi: FlowApiClient.SyncClient         = new FlowApiClient.SyncClient(http)
    val TaskApi: TaskApiClient.SyncClient         = new TaskApiClient.SyncClient(http)
    val ProjectApi: ProjectApiClient.SyncClient   = new ProjectApiClient.SyncClient(http)
    val AccessApi: AccessApiClient.SyncClient     = new AccessApiClient.SyncClient(http)
    val JobApi: JobApiClient.SyncClient           = new JobApiClient.SyncClient(http)
    val QueueApi: QueueApiClient.SyncClient       = new QueueApiClient.SyncClient(http)
    val MonitorApi: MonitorApiClient.SyncClient   = new MonitorApiClient.SyncClient(http)
    val MachineApi: MachineApiClient.SyncClient   = new MachineApiClient.SyncClient(http)
    override def close(): Unit                    = http.close()
  end RPCSyncClient

  class RPCAsyncClient(val http: HttpAsyncClient) extends AutoCloseable:
    val FrontendApi: FrontendApiClient.AsyncClient = new FrontendApiClient.AsyncClient(http)
    val FileApi: FileApiClient.AsyncClient         = new FileApiClient.AsyncClient(http)
    val FlowApi: FlowApiClient.AsyncClient         = new FlowApiClient.AsyncClient(http)
    val TaskApi: TaskApiClient.AsyncClient         = new TaskApiClient.AsyncClient(http)
    val ProjectApi: ProjectApiClient.AsyncClient   = new ProjectApiClient.AsyncClient(http)
    val AccessApi: AccessApiClient.AsyncClient     = new AccessApiClient.AsyncClient(http)
    val JobApi: JobApiClient.AsyncClient           = new JobApiClient.AsyncClient(http)
    val QueueApi: QueueApiClient.AsyncClient       = new QueueApiClient.AsyncClient(http)
    val MonitorApi: MonitorApiClient.AsyncClient   = new MonitorApiClient.AsyncClient(http)
    val MachineApi: MachineApiClient.AsyncClient   = new MachineApiClient.AsyncClient(http)
    override def close(): Unit                     = http.close()
  end RPCAsyncClient

end FrontendRPC
