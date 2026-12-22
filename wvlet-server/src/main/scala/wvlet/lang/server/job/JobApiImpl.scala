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
import wvlet.lang.api.v1.job.JobApi
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobList
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.api.v1.job.JobStages
import wvlet.lang.server.QueryService
import wvlet.lang.server.auth.Authenticator.principalOf
import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.ServiceStatus

/**
  * Reads jobs from the job store with the visibility of `listQueries`: a caller's own jobs, the
  * org's for an org admin, and all for a server admin ([[QueryService.canSee]])
  */
class JobApiImpl(store: JobStore, access: AccessControl) extends JobApi:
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
