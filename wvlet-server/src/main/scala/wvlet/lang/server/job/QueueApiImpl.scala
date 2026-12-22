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
import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.job.QueueApi
import wvlet.lang.api.v1.job.QueueInfo
import wvlet.lang.api.v1.job.QueueLimitsRequest
import wvlet.lang.api.v1.job.QueueList
import wvlet.lang.api.v1.job.QueueRequest
import wvlet.lang.server.QueryService
import wvlet.lang.server.auth.Authenticator.principalOf
import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.ServiceStatus
import wvlet.uni.log.LogSupport

/**
  * Reads the queues of the [[QueryService]] for the caller, and changes their limits for an admin
  */
class QueueApiImpl(queries: QueryService, limits: QueueLimitStore, access: AccessControl)
    extends QueueApi
    with LogSupport:

  override def listQueues(attributes: RequestAttributes): QueueList =
    val viewer = principalOf(attributes)
    val config = queries.queueConfig
    val usage  = queries.admission.usage
    val stages = queries.admission.stageUsage
    val waits  = queries.admission.waitingReasons
    val all    = config.queues.keySet ++ usage.keySet ++ stages.keySet + QueuePath.root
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
          val limits                        = queries.admission.limitsOf(q)
          val (running, queued)             = usage.getOrElse(q, (0, 0))
          val (runningStages, queuedStages) = stages.getOrElse(q, (0, 0))
          QueueInfo(
            path = q.toString,
            maxRunning = limits.maxRunning,
            maxQueued = limits.maxQueued,
            weight = limits.weight,
            priority = limits.priority,
            running = running,
            queued = queued,
            onDemand = q.names.exists(QueueConfig.isPlaceholder),
            runningStages = runningStages,
            queuedStages = queuedStages,
            waitingReason = waits.get(q),
            isChanged = queries.admission.isChanged(q)
          )
        }
    )

  end listQueues

  override def getQueue(request: QueueRequest, attributes: RequestAttributes): QueueInfo =
    val path = QueuePath.parse(request.path).toString
    listQueues(attributes)
      .queues
      .find(_.path == path)
      .getOrElse(throw ServiceStatus.NOT_FOUND_U5.newException(s"Queue not found: ${request.path}"))

  override def setLimits(request: QueueLimitsRequest, attributes: RequestAttributes): QueueInfo =
    val caller = principalOf(attributes)
    if !access.isAdmin(caller) then
      throw StatusCode
        .PERMISSION_DENIED
        .newException("Only server admins can change the limits of queues")
    val path                          = QueuePath.parse(request.path)
    def invalid(msg: String): Nothing = throw StatusCode.INVALID_ARGUMENT.newException(msg)
    if !limits.isKnown(path) then
      throw ServiceStatus.NOT_FOUND_U5.newException(s"Queue not found: ${request.path}")
    def atLeast(min: Int, name: String, value: Option[Int]): Unit = value
      .filter(_ < min)
      .foreach(n => invalid(s"${name} must be at least ${min}: ${n}"))
    atLeast(0, "maxRunning", request.maxRunning)
    atLeast(0, "maxQueued", request.maxQueued)
    atLeast(1, "weight", request.weight)
    if path.isRoot && (request.weight.isDefined || request.priority.isDefined) then
      invalid("The whole server has no weight and priority")
    val changes = QueueOverride(
      request.maxRunning,
      request.maxQueued,
      request.weight,
      request.priority
    )
    if changes.isEmpty && !request.reset then
      invalid("No setting to change")
    limits.set(path, changes, request.reset)
    val now = queries.admission.limitsOf(path)
    info(s"${caller.user} changed queue '${path}': ${now}")
    listQueues(attributes)
      .queues
      .find(_.path == path.toString)
      // An on-demand queue that holds no job isn't listed
      .getOrElse(
        QueueInfo(
          path.toString,
          now.maxRunning,
          now.maxQueued,
          now.weight,
          now.priority,
          isChanged = queries.admission.isChanged(path)
        )
      )

  end setLimits

end QueueApiImpl
