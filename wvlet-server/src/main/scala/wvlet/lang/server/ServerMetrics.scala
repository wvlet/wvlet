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
package wvlet.lang.server

import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.frontend.ClusterInfo
import wvlet.lang.api.v1.frontend.ClusterWorker
import wvlet.lang.api.v1.frontend.ClusterWorkerStatus
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.engine.distributed.ClusterStats
import wvlet.lang.engine.distributed.OpenMetrics
import wvlet.uni.http.HttpHeader
import wvlet.uni.http.HttpMethod
import wvlet.uni.http.HttpStatus
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.http.RxHttpHandler
import wvlet.uni.rx.Rx

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

/** Counts the queries that ended since the server started, by status */
class QueryCounters extends QueryEventListener:
  private val ended     = ServerMetrics.EndStatuses.map(_ -> AtomicLong()).toMap
  private val runMillis = AtomicLong()

  override def onEvent(event: QueryEvent): Unit =
    if event.eventType == QueryEventType.COMPLETED then
      ended.get(event.status).foreach(_.incrementAndGet())
      event.runMillis.foreach(runMillis.addAndGet)

  def count(status: QueryStatus): Long = ended.get(status).fold(0L)(_.get())

  /** Run time of all queries that ended */
  def totalRunMillis: Long = runMillis.get()

/** The server's metrics and health answers for monitoring systems */
object ServerMetrics:
  val MetricsPath: String = "/metrics"
  val HealthPath: String  = "/health"
  val ReadyPath: String   = "/ready"

  val EndStatuses: Seq[QueryStatus] = Seq(
    QueryStatus.FINISHED,
    QueryStatus.FAILED,
    QueryStatus.CANCELED
  )

  def isScrape(request: Request): Boolean =
    request.method == HttpMethod.GET && request.path == MetricsPath

  /**
    * Answer liveness and readiness probes before authentication, as they can't sign in. The server
    * listens only once it can take queries, so it is ready whenever it answers, unless its job
    * store failed (`jobStoreFailure`). Readiness doesn't wait for cluster workers: they may join
    * through a load balancer that asks for it
    */
  def withHealth(handler: RxHttpHandler, jobStoreFailure: () => Option[String]): RxHttpHandler =
    request =>
      if request.method == HttpMethod.GET &&
        (request.path == HealthPath || request.path == ReadyPath)
      then
        val answer =
          Option.when(request.path == ReadyPath)(jobStoreFailure()).flatten match
            case Some(reason) =>
              val code = StatusCode.RESOURCE_EXHAUSTED
              Response(StatementHandler.httpStatusOf(code)).withTextContent(s"${code}: ${reason}\n")
            case None =>
              Response.ok.withTextContent("ok\n")
        Rx.single(answer)
      else
        handler.handle(request)

  def response(text: String): Response = Response
    .ok
    .withTextContent(text)
    .setHeader(HttpHeader.ContentType, OpenMetrics.ContentType)

  /** The scrape answer: queries, memory, and the cluster's workers and tasks when there is one */
  def render(info: ClusterInfo, queries: QueryCounters, cluster: Option[ClusterStats]): String =
    def one(v: Long): (Seq[(String, String)], Double) = Nil -> v.toDouble
    val m                                             =
      OpenMetrics()
        .gauge("wvlet_server_info", "The server's version")(Seq("version" -> info.version) -> 1.0)
        .gauge("wvlet_server_uptime_seconds", "Time since the server started")(
          Nil -> info.upTimeMillis / 1000.0
        )
        .gauge("wvlet_queries_running", "Queries running now")(one(info.queries.running))
        .gauge("wvlet_queries_queued", "Queries waiting for a slot")(one(info.queries.queued))
        .gauge("wvlet_queries_max_running", "Queries that may run at once")(
          one(info.queries.maxRunning)
        )
        .counter("wvlet_queries_ended", "Queries that ended, by status")(
          EndStatuses.map(s =>
            Seq("status" -> s.toString.toLowerCase) -> queries.count(s).toDouble
          )*
        )
        .counter("wvlet_queries_run_seconds", "Run time of the queries that ended")(
          Nil -> queries.totalRunMillis / 1000.0
        )
        .counter("wvlet_queries_killed", "Queries the low-memory killer failed")(
          one(info.memoryPool.killedQueries)
        )
        .gauge("wvlet_memory_pool_reserved_bytes", "Memory engine queries hold")(
          one(info.memoryPool.reservedBytes)
        )
        .gauge("wvlet_heap_used_bytes", "JVM heap in use")(one(info.heap.usedBytes))
        .gauge("wvlet_heap_max_bytes", "JVM heap limit")(one(info.heap.maxBytes))
        .gauge("wvlet_engine_threads", "Engine task threads")(one(info.engineThreads.threads))
        .gauge("wvlet_engine_threads_busy", "Engine task threads working now")(
          one(info.engineThreads.busy)
        )
    info
      .cluster
      .foreach { c =>
        val live                                  = c.workers.filter(_.live)
        def perWorker(f: ClusterWorker => Double) = live.map(w => Seq("worker" -> w.id) -> f(w))
        val now                                   = Instant.now().toEpochMilli
        m.gauge("wvlet_cluster_workers", "Live workers")(one(live.size))
          .gauge("wvlet_cluster_slots", "Task slots of the workers that take new tasks")(
            one(live.filter(_.status == ClusterWorkerStatus.ACTIVE).map(_.slots.toLong).sum)
          )
          .gauge(
            "wvlet_cluster_workers_draining",
            "Workers finishing their tasks before they leave"
          )(one(live.count(_.status == ClusterWorkerStatus.DRAINING)))
          .gauge(
            "wvlet_cluster_workers_suspended",
            "Workers that get no tasks because queries kept failing on them"
          )(one(live.count(_.status == ClusterWorkerStatus.SUSPENDED)))
          .gauge("wvlet_cluster_workers_wanted", "Workers the server wants, if it starts them")(
            c.scaling.map(s => one(s.wanted)).toSeq*
          )
          .gauge("wvlet_cluster_workers_starting", "Workers that haven't joined yet")(
            c.scaling.map(s => one(s.starting)).toSeq*
          )
          .gauge("wvlet_cluster_queries_running", "Queries running on the cluster")(
            one(c.runningQueries)
          )
          .gauge("wvlet_cluster_tasks_running", "Tasks running now")(one(c.runningTasks))
          .gauge("wvlet_cluster_tasks_queued", "Tasks waiting for a free slot")(one(c.queuedTasks))
          .gauge("wvlet_cluster_worker_running_tasks", "Tasks running now, by worker")(
            perWorker(_.runningTasks.toDouble)*
          )
          .gauge("wvlet_cluster_worker_heartbeat_age_seconds", "Time since a worker's heartbeat")(
            perWorker(w => math.max(now - w.lastHeartbeatAt.toEpochMilli, 0L) / 1000.0)*
          )
      }
    cluster.foreach { s =>
      m.counter("wvlet_cluster_queries", "Queries sent to the cluster")(one(s.queries.get()))
        .counter("wvlet_cluster_query_retries", "Queries started over after a failure")(
          one(s.queryRetries.get())
        )
        .counter("wvlet_cluster_tasks", "Tasks given to workers")(one(s.tasks.get()))
        .counter("wvlet_cluster_task_retries", "Tasks run again after losing a worker")(
          one(s.taskRetries.get())
        )
        .counter("wvlet_cluster_lost_workers", "Workers whose heartbeats stopped")(
          one(s.lostWorkers.get())
        )
        .counter("wvlet_cluster_memory_kills", "Queries failed to free memory on workers")(
          one(s.memoryKills.get())
        )
        .counter("wvlet_cluster_exchange_bytes", "Bytes exchanged between stages")(
          one(s.pageBytes.get())
        )
    }
    m.result

  end render

end ServerMetrics
