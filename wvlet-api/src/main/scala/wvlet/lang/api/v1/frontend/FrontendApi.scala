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

import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.router.RxRouter
import wvlet.uni.http.router.RxRouterProvider
import wvlet.uni.util.ElapsedTime
import wvlet.uni.util.ULID
import wvlet.lang.BuildInfo
import wvlet.lang.api.LinePosition
import wvlet.lang.api.v1.query.QueryDetail
import wvlet.lang.api.v1.query.QueryDetailRequest
import wvlet.lang.api.v1.query.QueryInfo
import wvlet.lang.api.v1.query.QueryList
import wvlet.lang.api.v1.query.QueryListRequest
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection

/**
  * The server's query API. The `attributes` of each query call are filled by the server with the
  * caller's identity; clients leave them out
  */
trait FrontendApi:
  import FrontendApi.*

  def status: ServerStatus

  /**
    * Submit a query to from the frontend, and issue a new query id
    * @param request
    * @return
    */
  def submitQuery(
      request: QueryRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): QueryResponse

  /**
    * Read the query status and partial results
    * @param queryId
    * @return
    */
  def getQueryInfo(
      request: QueryInfoRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): QueryInfo

  /**
    * Cancel a running (or queued) query. Best-effort: the terminal status transitions to CANCELED
    * immediately and any later completion of the underlying statement is discarded. Cancelling an
    * already-finished query is a no-op returning its final state.
    */
  def cancelQuery(
      request: QueryCancelRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): QueryInfo

  /**
    * List running, queued, and kept finished queries, newest first. Finished queries stay listed
    * for the server's finished-query retention
    */
  def listQueries(
      request: QueryListRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): QueryList

  /**
    * Read what the server keeps about one query: its text, SQL, engine plans, errors, and memory.
    * Fails with INVALID_ARGUMENT for an unknown or evicted query id
    */
  def getQueryDetail(
      request: QueryDetailRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): QueryDetail

  /** Query counts, memory pool usage, and thread load of the server */
  def getClusterInfo: ClusterInfo

  /**
    * What the cluster's workers did while one query ran. Tasks of queries the caller may not see
    * are included without their ids
    */
  def getClusterActivity(
      request: ClusterActivityRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): ClusterActivity

end FrontendApi

object FrontendApi extends RxRouterProvider:
  override def router = RxRouter.of[FrontendApi]

  /**
    * Server status. `runningQueries` and `queuedQueries` count the queries admitted to run and the
    * queries waiting for a slot
    */
  case class ServerStatus(
      version: String = BuildInfo.version,
      upTime: ElapsedTime,
      runningQueries: Int = 0,
      queuedQueries: Int = 0
  )

  case class QueryInfoRequest(queryId: String, pageToken: String)

  case class QueryCancelRequest(queryId: String)

  case class QueryResponse(queryId: String, requestId: ULID)
