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

import wvlet.lang.api.v1.job.JobActionResult
import wvlet.lang.api.v1.job.JobApi
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobList
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.api.v1.job.JobRetryRequest
import wvlet.lang.api.v1.job.JobStages
import wvlet.lang.api.v1.job.TaskLogPage
import wvlet.lang.api.v1.job.TaskLogRequest
import wvlet.lang.api.v1.job.TaskSubmitRequest
import wvlet.uni.http.*
import wvlet.uni.http.rpc.RPCClient
import wvlet.uni.rx.Rx
import wvlet.uni.surface.Surface

/**
  * Hand-written RPC client for [[JobApi]]. Same shape as uni's codegen output — see
  * [[FrontendApiClient]] for rationale.
  */
object JobApiClient:
  private val rpc = RPCClient.build(Surface.of[JobApi], Surface.methodsOf[JobApi])

  class SyncClient(client: HttpSyncClient):
    def getJob(request: JobRequest): JobInfo = rpc.callSync(client, "getJob", Seq(request))

    def getJobStages(request: JobRequest): JobStages = rpc.callSync(
      client,
      "getJobStages",
      Seq(request)
    )

    def listJobs(request: JobListRequest): JobList = rpc.callSync(client, "listJobs", Seq(request))

    def cancelJob(request: JobRequest): JobActionResult = rpc.callSync(
      client,
      "cancelJob",
      Seq(request)
    )

    def retryJob(request: JobRetryRequest): JobActionResult = rpc.callSync(
      client,
      "retryJob",
      Seq(request)
    )

    def submitTask(request: TaskSubmitRequest): JobActionResult = rpc.callSync(
      client,
      "submitTask",
      Seq(request)
    )

    def getTaskLog(request: TaskLogRequest): TaskLogPage = rpc.callSync(
      client,
      "getTaskLog",
      Seq(request)
    )

  end SyncClient

  class AsyncClient(client: HttpAsyncClient):
    def getJob(request: JobRequest): Rx[JobInfo] = rpc.callAsync(client, "getJob", Seq(request))

    def getJobStages(request: JobRequest): Rx[JobStages] = rpc.callAsync(
      client,
      "getJobStages",
      Seq(request)
    )

    def listJobs(request: JobListRequest): Rx[JobList] = rpc.callAsync(
      client,
      "listJobs",
      Seq(request)
    )

    def cancelJob(request: JobRequest): Rx[JobActionResult] = rpc.callAsync(
      client,
      "cancelJob",
      Seq(request)
    )

    def retryJob(request: JobRetryRequest): Rx[JobActionResult] = rpc.callAsync(
      client,
      "retryJob",
      Seq(request)
    )

    def submitTask(request: TaskSubmitRequest): Rx[JobActionResult] = rpc.callAsync(
      client,
      "submitTask",
      Seq(request)
    )

    def getTaskLog(request: TaskLogRequest): Rx[TaskLogPage] = rpc.callAsync(
      client,
      "getTaskLog",
      Seq(request)
    )

  end AsyncClient

end JobApiClient
