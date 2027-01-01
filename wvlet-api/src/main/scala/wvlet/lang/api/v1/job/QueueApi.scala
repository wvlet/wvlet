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
package wvlet.lang.api.v1.job

import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.router.RxRouter
import wvlet.uni.http.router.RxRouterProvider

/**
  * A queue of the server with its settings and what it holds now.
  *
  * @param path
  *   the queue's names below the root, joined with `/`; empty for the root, whose limits are the
  *   server's `--max-running-queries` and `maxQueuedQueries`
  * @param maxRunning
  *   jobs running at once in the queue and the queues below it; None for no limit of its own
  * @param maxQueued
  *   jobs waiting in the queue and the queues below it; None for no limit of its own
  * @param weight
  *   the queue's share of its parent's slots against siblings of the same priority
  * @param priority
  *   siblings of a higher priority are served first
  * @param running
  *   jobs running now, those of the queues below it included
  * @param queued
  *   jobs waiting now, those of the queues below it included
  * @param onDemand
  *   the queue stands for the ones created for each user or org (`${user}`, `${org}`), which are
  *   listed on their own while they hold jobs
  * @param runningStages
  *   queries of flow stages that run now. They are limited by `maxRunning` too, apart from the jobs
  * @param queuedStages
  *   queries of flow stages that wait now
  * @param waitingReason
  *   why the job that has waited longest doesn't run yet, or the flow stage if no job waits
  * @param isChanged
  *   whether an admin changed the settings with [[QueueApi.setLimits]]
  * @param target
  *   where the queue's jobs run their queries on the Wvlet engine: `local`, `cluster`, or None when
  *   the session, the server's options, and the size of each query decide
  * @param pool
  *   the pool that runs the query stages of the queue's flow runs, if there is one. Other queries
  *   run as `target` says
  */
case class QueueInfo(
    path: String,
    maxRunning: Option[Int] = None,
    maxQueued: Option[Int] = None,
    weight: Int = 1,
    priority: Int = 0,
    running: Int = 0,
    queued: Int = 0,
    onDemand: Boolean = false,
    runningStages: Int = 0,
    queuedStages: Int = 0,
    waitingReason: Option[String] = None,
    isChanged: Boolean = false,
    target: Option[String] = None,
    pool: Option[String] = None
)

/** Which queue [[QueueApi.getQueue]] reads */
case class QueueRequest(path: String)

/**
  * New settings of a queue; those left out stay as they are.
  *
  * @param path
  *   the queue; `/` or an empty path for the whole server, which has no weight and priority
  * @param reset
  *   go back to the settings of the queues file and the server's options first
  */
case class QueueLimitsRequest(
    path: String,
    maxRunning: Option[Int] = None,
    maxQueued: Option[Int] = None,
    weight: Option[Int] = None,
    priority: Option[Int] = None,
    reset: Boolean = false
)

/** Queues in the order of their tree, each before the queues below it */
case class QueueList(queues: Seq[QueueInfo])

/**
  * The server's job queues. A server admin sees every queue; others see the queues their jobs may
  * go to and the ones above those. The `attributes` are filled by the server with the caller's
  * identity; clients leave them out
  */
trait QueueApi:
  def listQueues(attributes: RequestAttributes = RequestAttributes.empty): QueueList

  /** One queue. Fails with NOT_FOUND for an unknown or hidden queue */
  def getQueue(
      request: QueueRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): QueueInfo

  /**
    * Changes the settings of a queue while the server runs. For server admins only. Running jobs go
    * on, even over a lowered limit. The change outlasts a restart, until the queue's settings in
    * the queues file change
    */
  def setLimits(
      request: QueueLimitsRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): QueueInfo

object QueueApi extends RxRouterProvider:
  override def router: RxRouter = RxRouter.of[QueueApi]
