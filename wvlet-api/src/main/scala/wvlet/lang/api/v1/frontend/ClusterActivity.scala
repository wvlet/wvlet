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

import wvlet.lang.api.v1.query.ClusterQuery
import wvlet.lang.api.v1.query.ClusterTaskStatus
import wvlet.lang.api.v1.query.QuerySummary

/**
  * One attempt of a task on a worker.
  *
  * @param clusterQueryId
  *   The [[ClusterQuery]] it belongs to; empty for a query the caller may not see
  * @param lost
  *   Its worker was lost while it ran or held its output
  * @param endedMillis
  *   None while it runs
  */
case class ClusterTaskSpan(
    worker: String,
    clusterQueryId: String,
    stage: Int,
    task: Int,
    attempt: Int,
    status: ClusterTaskStatus,
    lost: Boolean,
    startedMillis: Long,
    endedMillis: Option[Long] = None
)

/** @param queryId The query to show; None: the newest one on the cluster, running ones first */
case class ClusterActivityRequest(queryId: Option[String] = None)

/**
  * What the workers did while one query ran on the cluster.
  *
  * @param cluster
  *   The cluster now; None for a server without one
  * @param query
  *   The query shown; None when no query the caller may see ran on the cluster
  * @param parts
  *   What the query ran on the cluster, in order
  * @param recentQueries
  *   Queries that ran on the cluster and are still kept, newest first
  * @param fromMillis
  *   The time shown: from the query's start, so that a wait for slots shows, until its end or now
  * @param spans
  *   Every task that ran in that time, those of other queries included, so that a busy slot never
  *   looks idle
  * @param omittedSpans
  *   The number of tasks left out of `spans`, short ones that ended, other queries' first, when
  *   there are too many
  */
case class ClusterActivity(
    cluster: Option[WorkerCluster] = None,
    query: Option[QuerySummary] = None,
    parts: Seq[ClusterQuery] = Nil,
    recentQueries: Seq[QuerySummary] = Nil,
    fromMillis: Long = 0,
    toMillis: Long = 0,
    spans: Seq[ClusterTaskSpan] = Nil,
    omittedSpans: Int = 0
)

object ClusterActivity:
  val MaxSpans: Int         = 2000
  val MaxRecentQueries: Int = 20
