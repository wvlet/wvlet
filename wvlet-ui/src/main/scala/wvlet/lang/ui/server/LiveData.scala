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
package wvlet.lang.ui.server

import wvlet.lang.api.v1.flow.FlowApi.FlowGraph
import wvlet.lang.api.v1.flow.FlowApi.FlowRunDetail
import wvlet.lang.api.v1.flow.FlowApi.FlowRunListRequest
import wvlet.lang.api.v1.flow.FlowApi.FlowRunRequest
import wvlet.lang.api.v1.flow.FlowApi.FlowRunSummary
import wvlet.lang.api.v1.frontend.ClusterInfo
import wvlet.lang.api.v1.frontend.FrontendApi.QueryCancelRequest
import wvlet.lang.api.v1.query.QueryListRequest
import wvlet.lang.api.v1.query.QuerySummary
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar

import java.time.Instant

/**
  * What the four job views (Pulse, Flows, Agents, Explore) read: server health with a short
  * history, every kept query, and the work folder's flows with their recent runs. The shell polls
  * it once a second while the page is open; flows change slower and reload less often
  */
class LiveData(val conn: ServerConnection):
  val cluster: RxVar[Option[ClusterInfo]] = Rx.variable(None)
  val history: RxVar[Vector[ClusterInfo]] = Rx.variable(Vector.empty)
  val queries: RxVar[Seq[QuerySummary]]   = Rx.variable(Nil)
  val loaded: RxVar[Boolean]              = Rx.variable(false)

  /** The outcome of the last flow action, e.g. "Run … already succeeded; nothing to resume" */
  val notice: RxVar[Option[String]]                 = Rx.variable(None)
  val error: RxVar[Option[String]]                  = Rx.variable(None)
  val graph: RxVar[Option[FlowGraph]]               = Rx.variable(None)
  val runs: RxVar[List[FlowRunSummary]]             = Rx.variable(Nil)
  val runDetails: RxVar[Map[String, FlowRunDetail]] = Rx.variable(Map.empty)
  val now: RxVar[Instant]                           = Rx.variable(Instant.now())

  /** A flow to scroll to and open when the Flows view mounts */
  val flowFocus: RxVar[Option[String]] = Rx.variable(None)

  /** The client selected in the Agents view */
  val client: RxVar[Option[String]] = Rx.variable(None)

  /** Attention cards a person has handled (by card id), hidden until the page reloads */
  val dismissed: RxVar[Set[String]] = Rx.variable(Set.empty)

  /** Every attention card for the current state, most urgent first */
  val cards: RxVar[Seq[Attention]] = Rx.variable(Nil)

  /** The cards not dismissed yet */
  def openCards: Rx[Seq[Attention]] = cards
    .join(dismissed)
    .map((cs, d) => cs.filterNot(c => d.contains(c.id)))

  /** Runs grouped by flow, with their usual run times */
  def histories: Map[String, FlowHistory] = Workload.flowHistories(runs.get, now.get.toEpochMilli)

  private def recompute(): Unit =
    cards := Attention.of(queries.get, cluster.get, histories, runDetails.get, now.get)

  private var ticks: Long = 0L

  /**
    * Poll the server; called once a second. With `full = false` (on the Queries and Flow runs
    * pages, which poll their own lists) only the health shown in the live strip is read
    */
  def refresh(full: Boolean = true): Unit =
    now := Instant.now()
    conn
      .rpc
      .FrontendApi
      .getClusterInfo
      .map { c =>
        error   := None
        cluster := Some(c)
        history := (history.get :+ c).takeRight(LiveData.HistorySize)
        recompute()
      }
      .recover { case e: Throwable =>
        error := Some(conn.errorMessage(e))
      }
      .run()
    if full then
      conn
        .rpc
        .FrontendApi
        .listQueries(QueryListRequest(limit = LiveData.QueryLimit))
        .map { l =>
          queries := l.queries
          loaded  := true
          recompute()
        }
        .recover { case e: Throwable =>
          error := Some(conn.errorMessage(e))
        }
        .run()
      if ticks % LiveData.RunEveryTicks == 0 then
        reloadRuns()
      if ticks % LiveData.GraphEveryTicks == 0 then
        reloadGraph()
    ticks += 1

  end refresh

  /** Reload the flow definitions now, e.g. after editing a flow file */
  def reloadGraph(): Unit = conn
    .rpc
    .FlowApi
    .getFlowGraph
    .map(g => graph := Some(g))
    .recover { case e: Throwable =>
      graph := Some(FlowGraph(Nil, List(conn.errorMessage(e))))
    }
    .run()

  /** Reload recorded runs, and the stages of each flow's latest run when it changed */
  def reloadRuns(): Unit = conn
    .rpc
    .FlowApi
    .listRuns(FlowRunListRequest(limit = LiveData.RunLimit))
    .map { rs =>
      runs := rs
      recompute()
      LiveData
        .latestRuns(rs)
        .foreach { r =>
          val known = runDetails.get.get(r.runId)
          // Finished runs never change; running ones are reloaded on every poll
          if known.forall(d => d.run.state == "running" || d.run.finishedAtMillis.isEmpty) then
            conn
              .rpc
              .FlowApi
              .getRun(FlowRunRequest(r.runId))
              .map { d =>
                runDetails := runDetails.get.updated(r.runId, d)
                recompute()
              }
              .recover { case _: Throwable =>
                ()
              }
              .run()
        }
    }
    .recover { case e: Throwable =>
      error := Some(conn.errorMessage(e))
    }
    .run()

  /** Hide an attention card */
  def dismiss(id: String): Unit = dismissed := dismissed.get + id

  /** Cancel a query; its card goes away on the next poll */
  def cancel(id: String): Unit = conn
    .rpc
    .FrontendApi
    .cancelQuery(QueryCancelRequest(id))
    .map(_ => refresh())
    .recover { case e: Throwable =>
      error := Some(conn.errorMessage(e))
    }
    .run()

  /** Request cancellation of a running flow run */
  def cancelRun(runId: String): Unit = conn
    .rpc
    .FlowApi
    .cancelRun(FlowRunRequest(runId))
    .map { r =>
      notice := Some(r.message)
      reloadRuns()
    }
    .recover { case e: Throwable =>
      error := Some(conn.errorMessage(e))
    }
    .run()

  /** Resume a failed or cancelled flow run */
  def resume(runId: String): Unit = conn
    .rpc
    .FlowApi
    .resumeRun(FlowRunRequest(runId))
    .map { r =>
      notice := Some(r.message)
      reloadRuns()
    }
    .recover { case e: Throwable =>
      error := Some(conn.errorMessage(e))
    }
    .run()

end LiveData

object LiveData:
  /** Health samples kept for sparklines: two minutes at one per second */
  val HistorySize: Int = 120

  /** The server keeps at most 1000 finished queries; read them all */
  val QueryLimit: Int = 1000

  /** Flow runs read for run-time bands */
  val RunLimit: Int = 500

  val RunEveryTicks: Long   = 5
  val GraphEveryTicks: Long = 60

  /** The newest run of each flow */
  def latestRuns(runs: Seq[FlowRunSummary]): Seq[FlowRunSummary] =
    runs.groupBy(_.flowName).values.map(_.maxBy(_.startedAtMillis)).toSeq

end LiveData
