package wvlet.lang.server

import wvlet.lang.BuildInfo
import wvlet.lang.api.v1.frontend.ClusterActivity
import wvlet.lang.api.v1.frontend.ClusterActivityRequest
import wvlet.lang.api.v1.frontend.ClusterInfo
import wvlet.lang.api.v1.frontend.FrontendApi
import wvlet.lang.api.v1.frontend.FrontendApi.*
import wvlet.lang.api.v1.frontend.HeapInfo
import wvlet.lang.api.v1.frontend.MemoryPoolInfo
import wvlet.lang.api.v1.frontend.QueryCounts
import wvlet.lang.api.v1.frontend.ThreadPoolLoad
import wvlet.lang.api.v1.query.QueryDetail
import wvlet.lang.api.v1.query.QueryDetailRequest
import wvlet.lang.api.v1.query.QueryInfo
import wvlet.lang.api.v1.query.QueryList
import wvlet.lang.api.v1.query.QueryListRequest
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.exec.TaskRunner
import wvlet.uni.log.LogSupport
import wvlet.lang.server.auth.Authenticator.principalOf
import wvlet.lang.server.job.QueuePath
import wvlet.uni.http.RequestAttributes
import wvlet.uni.util.ElapsedTime

import java.time.Instant

class FrontendApiImpl(queryService: QueryService, workEnv: WorkEnv, cluster: ServerCluster)
    extends FrontendApi
    with LogSupport:
  private val startTimeNs = System.nanoTime()
  private val startedAt   = Instant.now()

  override def status: ServerStatus =
    val stats = queryService.stats
    ServerStatus(
      upTime = ElapsedTime.nanosSince(startTimeNs),
      runningQueries = stats.running,
      queuedQueries = stats.queued
    )

  override def submitQuery(request: QueryRequest, attributes: RequestAttributes): QueryResponse =
    debug(s"Received:\n${wvlet.lang.api.UrlRedaction.redact(request.toString)}")
    queryService.enqueue(request, principalOf(attributes))

  override def getQueryInfo(request: QueryInfoRequest, attributes: RequestAttributes): QueryInfo =
    debug(request)
    queryService.fetchNext(request, principalOf(attributes))

  override def cancelQuery(request: QueryCancelRequest, attributes: RequestAttributes): QueryInfo =
    debug(request)
    queryService.cancel(request.queryId, principalOf(attributes))

  override def listQueries(request: QueryListRequest, attributes: RequestAttributes): QueryList =
    queryService.list(request, principalOf(attributes))

  override def getQueryDetail(
      request: QueryDetailRequest,
      attributes: RequestAttributes
  ): QueryDetail = queryService.detail(request.queryId, principalOf(attributes))

  override def getClusterActivity(
      request: ClusterActivityRequest,
      attributes: RequestAttributes
  ): ClusterActivity = queryService.clusterActivity(
    request.queryId,
    cluster.status,
    (from, to) => cluster.cluster.fold(Nil)(_.coordinator.taskSpans(from, to)),
    principalOf(attributes)
  )

  override def getClusterInfo: ClusterInfo =
    val stats                              = queryService.stats
    val config                             = queryService.config
    val pool                               = queryService.memoryPool
    val engine                             = TaskRunner.default.load
    val rt                                 = Runtime.getRuntime
    def bounded(bytes: Long): Option[Long] = Option.when(bytes != Long.MaxValue)(bytes)
    val limits                             = queryService.admission.limitsOf(QueuePath.root)
    ClusterInfo(
      version = BuildInfo.version,
      serverId = queryService.serverId,
      startedAt = startedAt,
      upTimeMillis = (System.currentTimeMillis() - startedAt.toEpochMilli).max(0),
      processors = rt.availableProcessors(),
      queries = QueryCounts(
        running = stats.running,
        queued = stats.queued,
        finished = stats.finished,
        maxRunning = limits.maxRunning.getOrElse(config.maxRunningQueries),
        maxQueued = limits.maxQueued.getOrElse(config.maxQueuedQueries)
      ),
      memoryPool = MemoryPoolInfo(
        reservedBytes = pool.reservedBytes,
        capacityBytes = bounded(pool.capacityBytes),
        queryLimitBytes = bounded(pool.queryLimitBytes),
        openQueries = pool.openQueries,
        killedQueries = pool.killedQueries,
        lowMemoryKillerDelayMillis = pool.killDelay.map(_.toMillis)
      ),
      queryWorkers = ThreadPoolLoad(
        threads = limits.maxRunning.getOrElse(config.maxRunningQueries),
        busy = stats.running,
        waitingTasks = stats.queued
      ),
      engineThreads = ThreadPoolLoad(engine.threads, engine.busy, engine.waitingTasks),
      heap = HeapInfo(
        usedBytes = rt.totalMemory() - rt.freeMemory(),
        committedBytes = rt.totalMemory(),
        maxBytes = rt.maxMemory()
      ),
      cluster = cluster.status
    )

  end getClusterInfo

end FrontendApiImpl
