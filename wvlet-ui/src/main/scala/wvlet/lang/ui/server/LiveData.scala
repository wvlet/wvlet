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
import wvlet.lang.api.v1.flow.FlowApi.FlowGraphRequest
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
  import LiveData.Notice

  val cluster: RxVar[Option[ClusterInfo]] = Rx.variable(None)

  /** Whether this server has a cluster of workers */
  val hasCluster: RxVar[Boolean] = Rx.variable(false)

  /** Whether the caller may see machines or CI: those of a monitor, or of the server's queue */
  val hasMachines: RxVar[Boolean]         = Rx.variable(false)
  val history: RxVar[Vector[ClusterInfo]] = Rx.variable(Vector.empty)
  val queries: RxVar[Seq[QuerySummary]]   = Rx.variable(Nil)
  val loaded: RxVar[Boolean]              = Rx.variable(false)

  /** The outcome of the last action, e.g. "Run … already succeeded; nothing to resume" */
  val notice: RxVar[Option[Notice]] = Rx.variable(None)

  /** Why the server's health can't be read */
  val error: RxVar[Option[String]] = Rx.variable(None)

  /** Why the last read of the queries or of the flow runs failed */
  val queriesError: RxVar[Option[String]] = Rx.variable(None)
  val runsError: RxVar[Option[String]]    = Rx.variable(None)

  val graph: RxVar[Option[FlowGraph]]   = Rx.variable(None)
  val runs: RxVar[List[FlowRunSummary]] = Rx.variable(Nil)
  val now: RxVar[Instant]               = Rx.variable(Instant.now())

  /** A flow to scroll to and open when the Flows view mounts */
  val flowFocus: RxVar[Option[FlowKey]] = Rx.variable(None)

  /** The client selected in the Agents view */
  val client: RxVar[Option[String]] = Rx.variable(None)

  /** The job open in the Queues view */
  val job: RxVar[Option[String]] = Rx.variable(None)

  /** Whether the Queues view shows the job history */
  val jobHistory: RxVar[Boolean] = Rx.variable(false)

  /** What is open in the Machines view */
  val monitored: RxVar[Option[MonitorSelection]] = Rx.variable(None)

  /** Attention cards a person has handled (by card id) */
  private val dismissed: RxVar[Set[String]] = Rx.variable(Set.empty)
  // When each of them was last raised. Apart, as it changes with each poll and `dismissed` rarely
  private var lastRaised = Map.empty[String, Long]

  /** Every attention card for the current state, most urgent first */
  val cards: RxVar[Seq[Attention]] = Rx.variable(Nil)

  /** The cards not dismissed yet */
  def openCards: Rx[Seq[Attention]] = cards
    .join(dismissed)
    .map((cs, d) => cs.filterNot(c => d.contains(c.id)))

  /** Runs grouped by flow, with their usual run times */
  def histories: Map[FlowKey, FlowHistory] = Workload.flowHistories(runs.get, now.get.toEpochMilli)

  private def recompute(): Unit =
    cards := Attention.of(queries.get, cluster.get, histories, now.get)
    lastRaised = Attention.stillDismissed(
      lastRaised,
      cards.get.map(_.id).toSet,
      now.get.toEpochMilli
    )
    dismissed := lastRaised.keySet

  private var ticks: Long = 0L
  // Apart from `ticks`, so that the first page that shows flows doesn't wait for its turn
  private var fullTicks: Long = 0L

  // How far the server's clock is ahead of the browser's
  private var serverAhead = Option.empty[Long]

  /** The time by the server's clock, once it is known */
  def serverNow: Option[Long] = serverAhead.map(_ + System.currentTimeMillis())

  /**
    * Poll the server; called once a second. With `full = false` (on the Queries and Flow runs
    * pages, which poll their own lists) only the health shown in the live strip is read
    */
  def refresh(full: Boolean = true): Unit =
    now := Instant.now()
    conn
      .forCaller(conn.rpc.FrontendApi.getClusterInfo)
      .map { c =>
        error   := None
        cluster := Some(c)
        serverAhead = Some(c.startedAt.toEpochMilli + c.upTimeMillis - System.currentTimeMillis())
        if hasCluster.get != c.cluster.isDefined then
          hasCluster := c.cluster.isDefined
        history      := (history.get :+ c).takeRight(LiveData.HistorySize)
        recompute()
      }
      .recover { case e: Throwable =>
        error := Some(conn.errorMessage(e))
      }
      .run()
    if ticks % LiveData.MonitorEveryTicks == 0 then
      findMonitor()
    if full then
      conn
        .forCaller(conn.rpc.FrontendApi.listQueries(QueryListRequest(limit = LiveData.QueryLimit)))
        .map { l =>
          queriesError := None
          queries      := l.queries
          loaded       := true
          recompute()
        }
        .recover { case e: Throwable =>
          queriesError := Some(conn.errorMessage(e))
        }
        .run()
      if fullTicks % LiveData.RunEveryTicks == 0 then
        reloadRuns()
      if fullTicks % LiveData.GraphEveryTicks == 0 then
        reloadGraph()
      fullTicks += 1
    else
      // Not read on this page, so nothing would clear them
      queriesError := None
      runsError    := None
    ticks += 1

  end refresh

  /** Forget what the last caller saw, and read everything again at the next [[refresh]] */
  def clear(): Unit =
    cluster      := None
    history      := Vector.empty
    queries      := Nil
    loaded       := false
    graph        := None
    runs         := Nil
    cards        := Nil
    notice       := None
    error        := None
    queriesError := None
    runsError    := None
    ticks = 0L
    fullTicks = 0L

  /** Looks for a monitor again, e.g. for a caller who has just signed in */
  def findMonitor(): Unit = conn
    .rpc
    .MonitorApi
    .listSources
    // The queue works without the monitor's database
    .recover { case _: Throwable =>
      Nil
    }
    .flatMap { s =>
      if s.nonEmpty then
        Rx.single(true)
      else
        conn.rpc.MachineApi.listMachines().map(_.machines.nonEmpty)
    }
    .map { found =>
      if hasMachines.get != found then
        hasMachines := found
    }
    .recover { case _: Throwable =>
      // The poll of the server's health shows a lost connection
      ()
    }
    .run()

  /** Reload the flow definitions now, e.g. after editing a flow file */
  def reloadGraph(): Unit = conn
    .forCaller(conn.rpc.FlowApi.getFlowGraph(FlowGraphRequest()))
    .map(g => graph := Some(g))
    .recover { case e: Throwable =>
      graph := Some(FlowGraph(Nil, List(conn.errorMessage(e))))
    }
    .run()

  /** Reload recorded runs, with the stages of each flow's recent ones */
  def reloadRuns(): Unit = conn
    .forCaller(
      conn
        .rpc
        .FlowApi
        .listRuns(
          FlowRunListRequest(limit = LiveData.RunLimit, stageRunsPerFlow = LiveData.StageRuns)
        )
    )
    .map { rs =>
      runsError := None
      runs      := rs
      recompute()
    }
    .recover { case e: Throwable =>
      runsError := Some(conn.errorMessage(e))
    }
    .run()

  /** Hide an attention card */
  def dismiss(id: String): Unit =
    lastRaised += id -> now.get.toEpochMilli
    dismissed        := lastRaised.keySet

  /** Cancel a query; its card goes away on the next poll */
  def cancel(id: String): Unit = conn
    .forCaller(conn.rpc.FrontendApi.cancelQuery(QueryCancelRequest(id)))
    .map(_ => refresh())
    .recover { case e: Throwable =>
      notice := Some(Notice(conn.errorMessage(e), isFailure = true))
    }
    .run()

  /** Request cancellation of a running flow run */
  def cancelRun(runId: String): Unit = conn
    .forCaller(conn.rpc.FlowApi.cancelRun(FlowRunRequest(runId)))
    .map { r =>
      notice := Some(Notice(r.message))
      reloadRuns()
    }
    .recover { case e: Throwable =>
      notice := Some(Notice(conn.errorMessage(e), isFailure = true))
    }
    .run()

  /** Resume a failed or cancelled flow run */
  def resume(runId: String): Unit = conn
    .forCaller(conn.rpc.FlowApi.resumeRun(FlowRunRequest(runId)))
    .map { r =>
      notice := Some(Notice(r.message))
      reloadRuns()
    }
    .recover { case e: Throwable =>
      notice := Some(Notice(conn.errorMessage(e), isFailure = true))
    }
    .run()

end LiveData

object LiveData:
  /** The outcome of an action, shown for some seconds */
  case class Notice(text: String, isFailure: Boolean = false):
    def showMillis: Double =
      if isFailure then
        10000
      else
        3000

  /** Health samples kept for sparklines: two minutes at one per second */
  val HistorySize: Int = 120

  /** The server keeps at most 1000 finished queries; read them all */
  val QueryLimit: Int = 1000

  /** Flow runs read for run-time bands */
  val RunLimit: Int = 500

  /** Runs per flow read with their stages, for per-stage bands and the stage drawer */
  val StageRuns: Int = 12

  val RunEveryTicks: Long   = 5
  val GraphEveryTicks: Long = 60

  val MonitorEveryTicks: Long = 60

end LiveData
