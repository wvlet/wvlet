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

import java.time.Instant

/**
  * Where a worker is. DRAINING ones were told to stop: they take no new tasks and leave once no
  * query needs them, as LEFT ones did. SUSPENDED ones get no tasks for a while, because queries
  * that failed there worked without them. LOST ones stopped answering
  */
enum ClusterWorkerStatus:
  case ACTIVE,
    DRAINING,
    SUSPENDED,
    LEFT,
    LOST

/**
  * A worker process of the server's cluster, as its last heartbeat reported it.
  *
  * @param live
  *   False once it left, or its heartbeats stopped and its tasks were given to other workers
  * @param slots
  *   Tasks it runs at once
  * @param exchangeMemoryBytes
  *   Output of its tasks held in memory until other workers read it
  * @param spilledBytes
  *   Task output written to its spool folder since it started
  * @param statusReason
  *   Why it is suspended
  */
case class ClusterWorker(
    id: String,
    live: Boolean,
    version: String,
    slots: Int,
    threads: Int,
    runningTasks: Int,
    registeredAt: Instant,
    lastHeartbeatAt: Instant,
    heapUsedBytes: Long,
    heapMaxBytes: Long,
    exchangeMemoryBytes: Long,
    spilledBytes: Long,
    status: ClusterWorkerStatus = ClusterWorkerStatus.ACTIVE,
    statusReason: Option[String] = None
)

/**
  * The cluster a server coordinates (`wvlet server start --cluster-port`).
  *
  * @param queuedTasks
  *   Tasks ready to run that no worker has a free slot for
  * @param workers
  *   Live workers, and those that left or were lost within the last hour
  * @param scaling
  *   How the server starts and stops workers; None if it doesn't
  */
case class WorkerCluster(
    mode: String,
    runningQueries: Int,
    queuedTasks: Int,
    runningTasks: Int,
    workers: Seq[ClusterWorker],
    scaling: Option[WorkerScaling] = None
)

/**
  * The workers that a server starts and stops by itself (`wvlet server start --cluster-workers`).
  *
  * @param wanted
  *   Workers that the work of now and of the last minutes needs
  * @param starting
  *   Workers that were started and haven't joined yet
  * @param failure
  *   Why workers can't be started, after several tries
  */
case class WorkerScaling(
    minWorkers: Int,
    maxWorkers: Int,
    wanted: Int = 0,
    starting: Int = 0,
    failure: Option[String] = None
)
