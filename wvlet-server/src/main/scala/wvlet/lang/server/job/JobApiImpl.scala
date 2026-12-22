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
package wvlet.lang.server.job

import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.job.JobActionResult
import wvlet.lang.api.v1.job.JobApi
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobList
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.api.v1.job.JobRetryRequest
import wvlet.lang.api.v1.job.JobStages
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.server.QueryService
import wvlet.lang.server.auth.Authenticator.principalOf
import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.ServiceStatus

/**
  * Reads, cancels, and retries jobs with the visibility of `listQueries`: a caller's own jobs, the
  * org's for an org admin, and all for a server admin ([[QueryService.canSee]])
  */
class JobApiImpl(store: JobStore, access: AccessControl, queries: QueryService) extends JobApi:
  private def visibleTo(viewer: Principal)(job: JobInfo): Boolean = QueryService.canSee(
    access,
    viewer,
    Principal(job.ownerUser, org = job.ownerOrg, isAdmin = job.ownerAdmin)
  )

  override def getJob(request: JobRequest, attributes: RequestAttributes): JobInfo =
    val viewer = principalOf(attributes)
    store
      .get(request.jobId)
      .filter(visibleTo(viewer))
      // Others' jobs answer like missing ones, so their ids don't leak
      .getOrElse(throw ServiceStatus.NOT_FOUND_U5.newException(s"Job not found: ${request.jobId}"))

  override def getJobStages(request: JobRequest, attributes: RequestAttributes): JobStages =
    val job = getJob(request, attributes)
    JobStages(job.jobId, store.clusterQueries(job.jobId))

  override def listJobs(request: JobListRequest, attributes: RequestAttributes): JobList = store
    .list(request, visibleTo(principalOf(attributes)))

  // A cancelled query is CANCELED in QueryService before its worker reports it to the store
  private def stateOf(job: JobInfo): JobState = queries
    .liveStatusOf(job.jobId)
    .flatMap(s => JobState.fromName(s.toString))
    .getOrElse(job.state)

  override def cancelJob(request: JobRequest, attributes: RequestAttributes): JobActionResult =
    val job = getJob(request, attributes)
    if !stateOf(job).isFinished then
      queries.cancel(job.jobId, principalOf(attributes))
    JobActionResult(job.jobId, stateOf(job))

  override def retryJob(request: JobRetryRequest, attributes: RequestAttributes): JobActionResult =
    val job   = getJob(JobRequest(request.jobId), attributes)
    val state = stateOf(job)

    def refuse(why: String): Nothing =
      throw StatusCode.INVALID_ARGUMENT.newException(s"Job ${job.jobId} can't be retried: ${why}")

    if !state.isFinished || state == JobState.FINISHED then
      refuse(s"it is ${state}")
    (job.spec.statement, job.spec.language) match
      case (Some(statement), Some(language)) =>
        val response = queries.enqueue(
          QueryRequest(
            query = statement,
            querySelection = QuerySelection.All,
            profile = job.spec.profile,
            // Kept in memory for whoever looks at the retry
            maxRows = Some(JobApiImpl.RetryMaxRows),
            sessionId = job.spec.sessionId,
            requestId = request.requestId,
            language = Some(language)
          ),
          principalOf(attributes)
        )
        JobActionResult(response.queryId, JobState.QUEUED)
      case _ =>
        refuse("the job history doesn't have the full statement it ran. Submit it again")

  end retryJob

end JobApiImpl

object JobApiImpl:
  /** Rows of its result a retried statement keeps */
  val RetryMaxRows: Int = 10000
