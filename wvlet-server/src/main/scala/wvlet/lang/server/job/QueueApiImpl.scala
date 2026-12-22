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
import wvlet.lang.api.v1.job.QueueApi
import wvlet.lang.api.v1.job.QueueInfo
import wvlet.lang.api.v1.job.QueueList
import wvlet.lang.api.v1.job.QueueRequest
import wvlet.lang.server.QueryService
import wvlet.lang.server.auth.Authenticator.principalOf
import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.ServiceStatus

/** Reads the queues of the [[QueryService]] for the caller */
class QueueApiImpl(queries: QueryService, access: AccessControl) extends QueueApi:

  override def listQueues(attributes: RequestAttributes): QueueList =
    val viewer = principalOf(attributes)
    val config = queries.queueConfig
    val usage  = queries.admission.usage
    val all    = config.queues.keySet ++ usage.keySet + QueuePath.root
    val shown  =
      if access.isAdmin(viewer) then
        all
      else
        val own = config.queuesFor(viewer, access.groupsOf(viewer))
        own.flatMap(q => q.names.inits.map(QueuePath(_)))
    QueueList(
      shown
        .toSeq
        .sortBy(_.names)(using Ordering.Implicits.seqOrdering)
        .map { q =>
          val limits            = queries.admission.limitsOf(q)
          val (running, queued) = usage.getOrElse(q, (0, 0))
          QueueInfo(
            path = q.toString,
            maxRunning = limits.maxRunning,
            maxQueued = limits.maxQueued,
            weight = limits.weight,
            priority = limits.priority,
            running = running,
            queued = queued,
            onDemand = q.names.exists(QueueConfig.isPlaceholder)
          )
        }
    )

  end listQueues

  override def getQueue(request: QueueRequest, attributes: RequestAttributes): QueueInfo =
    listQueues(attributes)
      .queues
      .find(_.path == request.path)
      .getOrElse(throw ServiceStatus.NOT_FOUND_U5.newException(s"Queue not found: ${request.path}"))

end QueueApiImpl
