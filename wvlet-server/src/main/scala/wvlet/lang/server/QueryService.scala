package wvlet.lang.server

import wvlet.lang.access.{AccessControl, Principal}
import wvlet.lang.api.v1.frontend.ClusterActivity
import wvlet.lang.api.v1.frontend.ClusterTaskSpan
import wvlet.lang.api.v1.frontend.WorkerCluster
import wvlet.lang.api.v1.query.ClusterQuery
import wvlet.lang.api.StatementSecrets
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.LinePosition
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.QueryCancel
import wvlet.lang.compiler.QueryPlacement
import wvlet.lang.compiler.query.QueryAudit
import wvlet.lang.embedded.BoundQuery
import wvlet.lang.embedded.QueryLanguage
import wvlet.lang.embedded.QueryParameters
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.frontend.FrontendApi.QueryResponse
import wvlet.lang.api.v1.query.QueryTemplate
import wvlet.lang.api.v1.query.Column
import wvlet.lang.api.v1.query.FacetCount
import wvlet.lang.api.v1.query.QueryDetail
import wvlet.lang.api.v1.query.QueryFacets
import wvlet.lang.api.v1.query.QueryError
import wvlet.lang.api.v1.query.QueryInfo
import wvlet.lang.api.v1.query.QueryList
import wvlet.lang.api.v1.query.QueryListRequest
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QueryResult as ApiQueryResult
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.api.v1.query.QueryStatus.QUEUED
import wvlet.lang.api.v1.query.QuerySummary
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.runner.ConsumedRows
import wvlet.lang.runner.PlanResult
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.TableRows
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.server.job.JobStore
import wvlet.lang.server.job.CpuMonitor
import wvlet.lang.server.job.JobAdmission
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.server.job.JobEngine
import wvlet.lang.server.job.JobResource
import wvlet.lang.server.job.JobOrigin
import wvlet.lang.server.job.QueueConfig
import wvlet.lang.server.job.QueueTarget
import wvlet.lang.server.job.QueueLimits
import wvlet.lang.server.job.QueuePath
import wvlet.lang.server.job.TemplateRun
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ThreadUtil
import wvlet.uni.util.ULID

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Duration
import java.time.Instant
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.TimeUnit
import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

/** Query counts of a [[QueryService]] */
case class QueryServiceStats(running: Int, queued: Int, finished: Int)

/**
  * Runs submitted queries with bounded admission:
  *
  *   - At most `maxRunningQueries` queries run at once; others wait QUEUED, and submissions past
  *     `maxQueuedQueries` fail with RESOURCE_EXHAUSTED.
  *   - Queries of one session run one at a time, in submission order (the compiler of a session's
  *     runner is not thread-safe). A busy session never holds a worker: the dispatcher starts the
  *     oldest queued query whose session is idle.
  *   - Each query reports CREATED, STARTED, and COMPLETED [[QueryEvent]]s to the listener.
  *   - Finished queries stay readable by id for `finishedQueryRetention`, and at most
  *     `maxFinishedQueries` of them are kept.
  *   - Resubmitting a request id returns the query it started, while that query is kept.
  *   - While the in-process engine's queries hold more than `memoryPool`'s capacity, queued queries
  *     wait for running ones to finish; with none running, the next one starts anyway, since only
  *     running queries release memory.
  *   - With the pool's low-memory killer on, a timer checks the pool every
  *     [[QueryService.KillerCheckMillis]] ms, so a query holding memory without reserving more is
  *     still killed once the pool stays over its capacity.
  *   - A query that runs longer than `maxQueryRunTime` fails with OPERATION_TIMED_OUT, and it stops
  *     as by [[QueryService.cancel]].
  */
class QueryService(
    sessions: ScriptRunnerSessions,
    val config: QueryManagerConfig,
    listener: QueryEventListener,
    idGenerator: QueryIdGenerator,
    val memoryPool: MemoryPool = MemoryPool.process,
    access: AccessControl = AccessControl.allowAll,
    // Where native-protocol results past their memory budget go, one folder per query. Deleted at
    // start and close, so no two services may share it
    resultFolder: IOPath = IOPath.of(
      FileSystem.tempDirectory.path,
      s"wvlet-results-${ULID.newULIDString}"
    ),
    audit: Option[AccessAuditLog] = None,
    val queueConfig: QueueConfig = QueueConfig.default,
    // What the workers of the server's cluster lack, each with the reason to show for it
    clusterShortage: () => Map[JobResource, String] = () => Map.empty,
    // With a location for the exchanges of the cluster: keeps queries that outlive the server
    durable: Option[DurableQueries] = None,
    // The past runs of a query template, which mode selection learns from
    runsOf: TemplateRun.Lookup = _ => Nil,
    // What users read, with its limits
    val usage: UsageTracker = UsageTracker()
) extends LogSupport
    with AutoCloseable:
  import QueryService.ResultStore

  /** The default limits, with events dropped */
  def this(sessions: ScriptRunnerSessions) = this(
    sessions,
    QueryManagerConfig(),
    QueryEventListener.noOp,
    QueryIdGenerator()
  )

  /** Id of the server instance issuing this service's query ids */
  def serverId: String = idGenerator.serverId

  // `seq` orders queries by admission (ids can tie within a second); `recorder` collects the SQL,
  // engine plans, and memory the query's statements report
  private case class Submitted(
      queryId: String,
      seq: Long,
      request: QueryRequest,
      principal: Principal,
      queue: QueuePath,
      // Where the queue sends it, as its job records it; None for this server
      target: Option[String],
      createdAt: Instant,
      recorder: QueryRecorder,
      meter: UsageTracker#Meter,
      // Keeps its session while it waits and runs
      session: AutoCloseable,
      // The result of a query submitted over the native protocol
      native: Option[NativeResult],
      // What an earlier run of the server left of it
      left: Option[LeftQuery] = None,
      // What runs in place of the request's text, which has `?` for the values of its parameters
      bound: Option[BoundQuery] = None
  ):
    // Whether it goes on after a restart of the server
    @volatile
    var isKept: Boolean = left.exists(_.refusal.isEmpty)

    // Whether it failed at a limit of its time or input, whatever its statement still returns
    @volatile
    var isAtLimit: Boolean = false

    // For the list's case-insensitive text filter, computed once per query
    lazy val lowerQuery: String = shownQuery.toLowerCase(Locale.ROOT)

    // The text as others see it: a URL in it may be presigned, and it may set a password
    lazy val shownQuery: String = recorder.shownText(request.query)

  end Submitted

  // Unbounded, since admission bounds the queries, whose limit an admin may raise
  private val workers: ExecutorService = Executors.newCachedThreadPool(
    ThreadUtil.newDaemonThreadFactory("wvlet-query-service")
  )

  private val idleSweeper: ScheduledExecutorService =
    val t = Executors.newSingleThreadScheduledExecutor(
      ThreadUtil.newDaemonThreadFactory("wvlet-result-sweeper")
    )
    val period          = config.resultIdleTimeout.toMillis.min(60000L).max(100L)
    val sweep: Runnable =
      () =>
        try
          sweepIdleResults(System.currentTimeMillis())
        catch
          case NonFatal(e) =>
            warn(s"Sweeping idle results failed: ${e.getMessage}", e)
    t.scheduleWithFixedDelay(sweep, period, period, TimeUnit.MILLISECONDS)
    t

  // Checks the pool's low-memory killer: reservations check it too, but a query that holds its
  // memory without reserving more never does
  private val killerTimer: Option[ScheduledExecutorService] = memoryPool
    .killDelay
    .map { _ =>
      val t = Executors.newSingleThreadScheduledExecutor(
        ThreadUtil.newDaemonThreadFactory("wvlet-low-memory-killer")
      )
      val check: Runnable =
        () =>
          try
            memoryPool
              .killLargestIfStillOver()
              .foreach(c =>
                warn(s"Low-memory killer: failing the query holding ${c.reservedBytes} bytes")
              )
          catch
            case NonFatal(e) =>
              warn(s"Low-memory killer check failed: ${e.getMessage}", e)
      t.scheduleWithFixedDelay(
        check,
        QueryService.KillerCheckMillis,
        QueryService.KillerCheckMillis,
        TimeUnit.MILLISECONDS
      )
      t
    }

  // Stops the queries that reach `maxQueryRunTime`
  private val runTimeTimer: Option[ScheduledThreadPoolExecutor] = config
    .maxQueryRunTime
    .map { _ =>
      val t = ScheduledThreadPoolExecutor(
        1,
        ThreadUtil.newDaemonThreadFactory("wvlet-query-run-time")
      )
      // A finished query must not stay in memory until its limit
      t.setRemoveOnCancelPolicy(true)
      t
    }

  // Readable without the lock; status transitions go through `transition`
  private val queryMap = ConcurrentHashMap[String, QueryInfo]()
  // The request of each query in `queryMap`, readable without the lock
  private val submittedMap = ConcurrentHashMap[String, Submitted]()
  // Guarded by `lock`
  private var nextSeq = 0L

  /** Decides which waiting job starts next */
  val admission: JobAdmission = JobAdmission(
    QueueLimits(Some(config.maxRunningQueries), Some(config.maxQueuedQueries)),
    queueConfig,
    shortage = () => shortage,
    stageEngine =
      (queue, connector) =>
        JobEngine.of(sessions.connectorNamed(connector), queueConfig.placementOf(queue))
  )

  // Without a queues file every query waits for the machine's memory, wherever it runs
  private def connectorOf(profile: Option[String], principal: Principal): Option[ConnectorConfig] =
    if queueConfig.isConfigured then
      sessions.connectorOf(profile, principal)
    else
      None

  private def roomOn(connector: String): Option[AutoCloseable] =
    val config = sessions.connectorNamed(Some(connector))
    admission.roomOn(
      if config.name == connector then
        JobEngine.of(config)
      else
        // Of another profile
        JobEngine.Remote(connector)
    )

  private def shortage: Map[JobResource, String] =
    val memory =
      Option.when(memoryPool.isOverCapacity) {
        val percent = memoryPool.reservedBytes * 100 / memoryPool.capacityBytes.max(1L)
        JobResource.Memory -> s"the engine's memory is full (${percent}% of its pool)"
      }
    val cpu =
      for
        max  <- queueConfig.maxCpuLoad
        load <- CpuMonitor.load
        if load >= max
      yield JobResource.Cpu ->
        f"the server's CPUs are busy (load ${load}%.1f of ${max}%.1f per CPU)"
    val cluster =
      if hasClusterQueues then
        clusterShortage()
      else
        Map.empty
    cluster ++ memory ++ cpu

  /** Why a running query makes no progress, if the cluster has no worker for it yet */
  def workerWaitOf(queryId: String): Option[String] = Option(submittedMap.get(queryId))
    .filter(_.recorder.clusterQueries.exists(_.running))
    .flatMap(_ => clusterShortage().get(JobResource.Workers))

  private lazy val hasClusterQueues: Boolean = queueConfig
    .targets
    .valuesIterator
    .contains(QueueTarget.Placement(QueryPlacement.Cluster))

  sessions.checkEngines(queueConfig.engines.keys)

  // Nothing tells when memory or CPUs are free again while no job ends
  private val resourceTimer: Option[ScheduledExecutorService] =
    Option.when(queueConfig.isConfigured) {
      val t = Executors.newSingleThreadScheduledExecutor(
        ThreadUtil.newDaemonThreadFactory("wvlet-resource-monitor")
      )
      val check: Runnable =
        () =>
          try
            admission.poll()
          catch
            case NonFatal(e) =>
              warn(s"Starting waiting jobs failed: ${e.getMessage}", e)
      t.scheduleWithFixedDelay(
        check,
        QueryService.ResourceCheckMillis,
        QueryService.ResourceCheckMillis,
        TimeUnit.MILLISECONDS
      )
      t
    }

  private val lock = admission.lock
  // Queries that may start and wait for a slot. This and the maps below are guarded by `lock`
  private val waiting = mutable.HashSet.empty[String]
  // Dispatched query -> what stops it, once a worker picks the query up
  private val running  = mutable.HashMap.empty[String, Option[() => Unit]]
  private val finished = mutable.Queue.empty[(String, Instant)]
  // Retries are deduplicated per principal, so a request id can't reach another user's query
  private val requestIndex = mutable.HashMap.empty[(Principal, ULID), String]
  private val requestOf    = mutable.HashMap.empty[String, (Principal, ULID)]

  // Results of an earlier run of the server have no query to serve them for
  FileSystem.deleteRecursively(resultFolder)

  @volatile
  private var closing = false

  override def close(): Unit =
    closing = true
    admission.close()
    // Before the workers are interrupted, which cancels their queries
    durable.foreach(_.stopping())
    killerTimer.foreach(_.shutdownNow())
    runTimeTimer.foreach(_.shutdownNow())
    resourceTimer.foreach(_.shutdownNow())
    idleSweeper.shutdownNow()
    workers.shutdownNow()
    // Let interrupted workers report their completion before the listener closes
    workers.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)
    listener.close()
    submittedMap.values().forEach(_.native.foreach(_.drop()))
    FileSystem.deleteRecursively(resultFolder)

  /** Current running, queued, and kept finished query counts */
  def stats: QueryServiceStats = lock.synchronized {
    QueryServiceStats(running = running.size, queued = waiting.size, finished = finished.size)
  }

  // The queue the server's rules choose, or the requested one when they allow it
  private def queueOf(request: QueryRequest, principal: Principal, native: Boolean): QueuePath =
    val kind =
      if native then
        JobKind.STATEMENT
      else
        JobKind.QUERY
    queueConfig.select(
      JobOrigin(
        principal,
        access.groupsOf(principal),
        kind,
        clientTag = request.clientTag,
        source = request.source
      ),
      request.queue
    )

  /**
    * Admit a query: it waits QUEUED until a slot and its session are free.
    *
    * @throws WvletLangException
    *   RESOURCE_EXHAUSTED if its queue, or one above it, already holds as many waiting queries as
    *   it may, and PERMISSION_DENIED if no queue rule allows the queue it asks for
    */
  def enqueue(request: QueryRequest, principal: Principal = Principal.admin): QueryResponse =
    // The rows stay on the heap until the query is evicted
    val limited = request.copy(maxRows = request.maxRows.map(_.min(QueryService.MaxRows)))
    admit(limited, principal, ResultStore.Rows)._1

  /**
    * Admit a query of the native protocol: its last query's rows go to a [[NativeResult]], read
    * with [[nativeResult]]. A resubmitted request id returns the query and result it started
    */
  def enqueueNative(request: QueryRequest, principal: Principal): (String, NativeResult) = nativeOf(
    request,
    admit(request, principal, ResultStore.Batches)
  )

  private def nativeOf(
      request: QueryRequest,
      admitted: (QueryResponse, Option[NativeResult])
  ): (String, NativeResult) =
    val (response, native) = admitted
    native match
      case Some(n) =>
        (response.queryId, n)
      case None =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Request ${request.requestId} was submitted without the native protocol")

  /**
    * Admit a query of the HTTP query API: as [[enqueueNative]], but it goes on without a reader
    * until it has rows
    *
    * @throws WvletLangException
    *   as [[enqueueNative]] does, and INVALID_ARGUMENT if the request id belongs to another request
    */
  def enqueueDetached(
      request: QueryRequest,
      principal: Principal,
      params: Option[Seq[Any]] = None
  ): (String, NativeResult) =
    val bound = params
      .map(QueryParameters.bind(request.query, _, QueryLanguage.ofRequest(request.language)))
      // An empty list is the same as none
      .filter(_.edits.nonEmpty)
    val (queryId, result) = nativeOf(
      request,
      admit(request, principal, ResultStore.Detached, bound)
    )
    // None once the query was evicted in between
    if Option(submittedMap.get(queryId)).exists(s => s.request != request || s.bound != bound) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "The requestId was used for another request. Send a new one with a new query, and the " +
            "same request with an old one"
        )
    (queryId, result)

  private def admit(
      request: QueryRequest,
      principal: Principal,
      store: ResultStore,
      bound: Option[BoundQuery] = None
  ): (QueryResponse, Option[NativeResult]) =
    val native     = store != ResultStore.Rows
    val now        = Instant.now()
    val requestKey = (principal, request.requestId)
    // Reads the profile file, so not under the lock
    val connector = connectorOf(request.profile, principal)
    val admitted  = lock.synchronized {
      evictFinished(now)
      requestIndex.get(requestKey) match
        case Some(existing) =>
          debug(s"Request ${request.requestId} was already submitted as query ${existing}")
          Left(existing)
        case None =>
          usage.checkOrg(principal)
          val queue     = queueOf(request, principal, native)
          val queryId   = idGenerator.next()
          val meter     = meterOf(queryId, principal)
          val session   = sessionKeyOf(request, principal)
          val placement = queueConfig.placementOf(queue)
          val engine    = connector.fold(JobEngine.Local)(JobEngine.of(_, placement))
          admission
            .submit(queryId, queue, session, engine = engine)(() => start(queryId))
            .foreach { full =>
              val where =
                if full.queue.isRoot then
                  ""
                else
                  s" in queue '${full.queue}'"
              throw StatusCode
                .RESOURCE_EXHAUSTED
                .newException(
                  s"Too many queued queries${where} (${full
                      .queued}). Retry after running queries finish"
                )
            }
          val info = QueryInfo(
            queryId = queryId,
            pageToken = "0",
            status = QUEUED,
            statusCode = StatusCode.OK,
            createdAt = now
          )
          val s = Submitted(
            queryId,
            nextSeq,
            request,
            principal,
            queue,
            Option.when(engine == JobEngine.Cluster)(QueryPlacement.Cluster.label),
            now,
            QueryRecorder(
              placement.map(p => s"the target of queue '${queue}' is ${p.label}"),
              keepDurable(queryId, _, _),
              (query, write) => keepDurable(queryId, query, None, Some(write)),
              secrets = StatementSecrets.valuesIn(request.query),
              parameterValues = StatementSecrets.valuesOfParameters(
                bound.map(_.valueTexts).getOrElse(Nil)
              ),
              templateScope = Some(JobStore.templateScope(principal, request.profile)),
              runsOf = runsOf,
              room = roomOn,
              meter = meter
            ),
            meter,
            sessions.hold(request.sessionId, request.profile, principal),
            Option.when(native)(
              NativeResult(
                NativeResult.newSlug(),
                resultFolder / queryId,
                config.resultMemoryPerQuery,
                memoryPool,
                isDetached = store == ResultStore.Detached
              )
            ),
            bound = bound
          )
          nextSeq += 1
          submittedMap.put(queryId, s)
          queryMap.put(queryId, info)
          requestIndex += requestKey -> queryId
          requestOf += queryId       -> requestKey
          Right((s, info))
      end match
    }

    admitted match
      case Left(existing) =>
        (
          QueryResponse(queryId = existing, requestId = request.requestId),
          Option(submittedMap.get(existing)).flatMap(_.native)
        )
      case Right((s, info)) =>
        // CREATED goes out before the query can be dispatched, so listeners see events in order.
        // A cancel landing in between marks it CANCELED; the worker then skips it and reports
        // its completion
        emit(event(QueryEventType.CREATED, s, info, query = Some(s.shownQuery)))
        lock.synchronized {
          waiting += s.queryId
          admission.ready(s.queryId)
        }
        (QueryResponse(queryId = s.queryId, requestId = request.requestId), s.native)

  end admit

  // On the thread of the query, before its tasks start
  private def keepDurable(
      queryId: String,
      clusterQuery: String,
      rowLimit: Option[Int],
      writeId: Option[String] = None
  ): Boolean =
    val kept =
      for
        d <- durable
        // The record has no place for the values of parameters
        s       <- Option(submittedMap.get(queryId)).filter(_.bound.isEmpty)
        allowed <- s.left.map(_.query.allowed).orElse(d.allowedSoFar)
      yield
        val info = queryMap.get(queryId)
        val p    = s.principal
        s.isKept = d.keep(
          DurableQuery(
            DurableQuery.Build,
            queryId,
            s.request,
            p.user,
            p.groups.toSeq.sorted,
            p.org,
            adminPrincipal = p.isAdmin,
            admin = access.isAdmin(p),
            allowed,
            rowLimit,
            s.native.map(_.slug),
            s.queue.toString,
            s.target,
            s.createdAt,
            info.startedAt.getOrElse(Instant.now()),
            writeId,
            isDetached = s.native.exists(_.isDetached)
          ),
          clusterQuery
        )
        s.isKept
    kept.getOrElse(false)

  end keepDurable

  /**
    * The queries among `jobs`, which a stopped server left, that were kept, oldest first, and why
    * the records of others can't be read, by query id
    */
  def leftOf(jobs: Seq[JobInfo]): (Seq[LeftQuery], Map[String, String]) =
    val found =
      for
        d   <- durable.toSeq
        job <- jobs.sortBy(_.createdAt)
        q   <- d.left(job)
      yield job.jobId -> q
    (
      found.collect { case (_, Right(q)) =>
        q
      },
      found
        .collect { case (id, Left(why)) =>
          id -> why
        }
        .toMap
    )

  /**
    * Go on with a query that ran when the server stopped, under its id and for its user. It ends
    * with an error if it can't
    */
  def resume(left: LeftQuery): Unit =
    val q      = left.query
    val id     = q.queryId
    val native = q
      .slug
      .map(
        NativeResult(
          _,
          resultFolder / id,
          config.resultMemoryPerQuery,
          memoryPool,
          isDetached = q.isDetached
        )
      )
    val running = QueryInfo(
      queryId = id,
      pageToken = "1",
      status = QueryStatus.RUNNING,
      statusCode = StatusCode.OK,
      createdAt = q.createdAt,
      startedAt = Some(q.startedAt)
    )
    val engine =
      if q.target.contains(QueryPlacement.Cluster.label) then
        JobEngine.Cluster
      else
        JobEngine.Local
    val meter        = meterOf(id, q.principal)
    val (s, refusal) = lock.synchronized {
      val s = Submitted(
        id,
        nextSeq,
        q.request,
        q.principal,
        // The queues file may have changed since
        Some(QueuePath.parse(q.queue)).filter(admission.config.isLeaf).getOrElse(QueuePath.default),
        q.target,
        q.createdAt,
        QueryRecorder(
          durable = keepDurable(id, _, _),
          durableWrite = (query, write) => keepDurable(id, query, None, Some(write)),
          resumedWrite = left.write,
          secrets = StatementSecrets.valuesIn(q.request.query),
          meter = meter
        ),
        meter,
        sessions.hold(q.request.sessionId, q.request.profile, q.principal),
        native,
        Some(left)
      )
      nextSeq += 1
      submittedMap.put(id, s)
      queryMap.put(id, running)
      val requestKey = (s.principal, q.request.requestId)
      requestIndex += requestKey -> id
      requestOf += id            -> requestKey
      val full =
        if left.refusal.isDefined then
          None
        else
          // It had its place before the restart
          admission.acceptingAll(
            admission.submit(id, s.queue, sessionKeyOf(q.request, s.principal), engine = engine)(
              () => start(id)
            )
          )
      (s, left.refusal.orElse(full.map(f => s"queue '${f.queue}' is full")))
    }
    emit(event(QueryEventType.RESUMED, s, running))
    refusal match
      case Some(why) =>
        warn(s"Query ${id} can't go on after the restart: ${why}")
        durable.foreach(_.discard(left))
        failQuery(id, Seq(DurableQueries.notResumed(why)))
        completed(s, Instant.now())
      case None =>
        info(s"Query ${id} goes on after the restart")
        lock.synchronized {
          waiting += id
          admission.ready(id)
        }

  end resume

  // The last step of a query. One that goes on after a restart of the server hasn't ended when it
  // fails because the server stops
  private def completed(s: Submitted, now: Instant): Unit =
    s.session.close()
    val failed = queryMap.get(s.queryId).status == QueryStatus.FAILED && !s.isAtLimit
    if !(closing && s.isKept && failed) then
      emit(event(QueryEventType.COMPLETED, s, queryMap.get(s.queryId)))
      if s.isKept || s.left.isDefined then
        durable.foreach(_.forget(s.queryId))
    lock.synchronized(markFinished(s.queryId, now))

  /**
    * The native-protocol result of a query `viewer` may see, when `slug` is its slug. Anything else
    * is None alike, so a guess learns nothing
    */
  def nativeResult(queryId: String, slug: String, viewer: Principal): Option[NativeResult] = Option(
    submittedMap.get(queryId)
  ).filter(s => canSee(viewer, s.principal))
    .flatMap(_.native)
    .filter(n => java.security.MessageDigest.isEqual(n.slug.getBytes(UTF_8), slug.getBytes(UTF_8)))

  /** The state of a query `viewer` may see. None alike for an unknown query and one of others */
  def visibleInfo(queryId: String, viewer: Principal): Option[QueryInfo] = Option(
    submittedMap.get(queryId)
  ).filter(s => canSee(viewer, s.principal)).flatMap(_ => Option(queryMap.get(queryId)))

  /**
    * The rows that a query `viewer` may see has for its reader, and whether that is only a part.
    * None for a query of the RPC
    */
  def rowsStored(queryId: String, viewer: Principal): Option[(Long, Boolean)] = visibleResult(
    queryId,
    viewer
  ).map(n => (n.rowCount, n.isTruncated))

  /**
    * Where `error` is in the text of a kept query. None if it has no place, or is in another file,
    * such as that of a model
    */
  def positionInQuery(queryId: String, error: QueryError): Option[LinePosition] =
    val at = error.sourceLocation
    Option(submittedMap.get(queryId))
      .filter(_ => at.position.nonEmpty)
      .flatMap(s =>
        s.request
          .query
          .linesIterator
          .drop(at.position.line - 1)
          .nextOption()
          .map(s.recorder.shownText)
      )
      .filter(_ == at.codeLineAt.stripLineEnd)
      .map(_ => at.position)

  /** Keep the result of a query `viewer` may see for another idle timeout */
  def touchResult(queryId: String, viewer: Principal): Unit = visibleResult(queryId, viewer)
    .filter(_.isDetached)
    .foreach(_.touch())

  private def visibleResult(queryId: String, viewer: Principal): Option[NativeResult] = Option(
    submittedMap.get(queryId)
  ).filter(s => canSee(viewer, s.principal)).flatMap(_.native)

  /** The status of a kept query */
  def statusOf(queryId: String): QueryStatus = infoOf(queryId).status

  /**
    * Drop a native-protocol result, cancelling its query first while it hasn't finished, so an
    * abandoned result frees its worker and its session
    */
  def closeNative(result: NativeResult, queryId: String, viewer: Principal): Unit =
    if !statusOf(queryId).isFinished then
      cancel(queryId, viewer)
    result.drop()

  // Native results no fetch came for within the idle timeout: their queries stop, their batches go
  private def sweepIdleResults(nowMillis: Long): Unit =
    val timeout = config.resultIdleTimeout.toMillis
    submittedMap
      .values()
      .forEach { s =>
        // None once the query was evicted
        def isRunning = Option(queryMap.get(s.queryId)).exists(!_.status.isFinished)
        try
          s.native
            .filter(n => !n.isDropped && n.isIdle(nowMillis, timeout))
            .filterNot(n => n.runsUnread && isRunning)
            .foreach { n =>
              debug(s"Dropping the idle result of query ${s.queryId}")
              if isRunning then
                cancel(s.queryId, Principal.admin)
              n.drop()
            }
        catch
          case NonFatal(e) =>
            warn(s"Could not drop the idle result of query ${s.queryId}: ${e.getMessage}")
      }

  def fetchNext(request: QueryInfoRequest, viewer: Principal = Principal.admin): QueryInfo =
    trace(s"Fetching query info: ${request}")
    requireVisible(request.queryId, viewer)
    infoOf(request.queryId)

  /**
    * Whether `viewer` may see and cancel queries of `owner`: their own, their org's for an org
    * admin, and all for a server admin
    */
  def canSee(viewer: Principal, owner: Principal): Boolean = QueryService.canSee(
    access,
    viewer,
    owner
  )

  // Others' queries answer "not found", so their ids don't leak
  private def requireVisible(queryId: String, viewer: Principal): Unit =
    val visible = Option(submittedMap.get(queryId)).exists(s => canSee(viewer, s.principal))
    if !visible then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Query not found: ${queryId}")

  /** The status of a query this server still holds, which is ahead of the job history's */
  def liveStatusOf(queryId: String): Option[QueryStatus] = Option(queryMap.get(queryId)).map(
    _.status
  )

  /**
    * Best-effort cancellation: the query's terminal status becomes CANCELED right away (later
    * completion of the underlying statement is discarded), and the worker thread is interrupted and
    * the statement it waits for cancelled. A queued query is dropped from the queue and never
    * starts. A running query keeps its slot until its statement returns. Cancelling an
    * already-finished query returns its final state unchanged.
    */
  def cancel(queryId: String, viewer: Principal = Principal.admin): QueryInfo =
    requireVisible(queryId, viewer)
    val dropped = lock.synchronized {
      Option.when(admission.cancel(queryId)) {
        waiting -= queryId
        submittedMap.get(queryId)
      }
    }
    val now      = Instant.now()
    val canceled =
      transition(queryId) { info =>
        Option.when(!info.status.isFinished)(
          info.copy(pageToken = "2", status = QueryStatus.CANCELED, completedAt = Some(now))
        )
      }
    Option(submittedMap.get(queryId))
      .flatMap(_.native)
      // A client of the native protocol also cancels to say that it has read enough
      .filter(!_.isDetached || canceled.status == QueryStatus.CANCELED)
      .foreach(
        _.drop(
          NativeResult.Answer.Failed(StatusCode.QUERY_CANCELLED, s"Query ${queryId} was cancelled")
        )
      )
    dropped match
      case Some(s) =>
        // Never dispatched, so no worker reports its completion
        s.left.foreach(left => durable.foreach(_.discard(left)))
        completed(s, now)
      case None =>
        // Interrupt the worker only once it runs the query: a dispatched query not yet picked up
        // sees CANCELED when it starts, and its worker still releases the slot
        stopRunning(queryId)
    canceled

  end cancel

  /**
    * The kept queries matching `request`'s filters, newest first, one page at a time. The page
    * token is the admission number of the page's last query, so pages stay stable while new queries
    * arrive
    */
  def list(request: QueryListRequest, viewer: Principal = Principal.admin): QueryList =
    val limit = request.limit.max(1).min(QueryListRequest.MaxLimit)
    val after = request
      .pageToken
      .map { t =>
        t.toLongOption
          .getOrElse {
            throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid page token: ${t}")
          }
      }
    val text = request.text.map(_.toLowerCase(Locale.ROOT)).filter(_.nonEmpty)
    val now  = Instant.now()
    val kept = mutable.ArrayBuffer.empty[(Submitted, QueryInfo)]
    submittedMap.forEach { (id, s) =>
      val info = queryMap.get(id)
      if info != null && canSee(viewer, s.principal) then
        kept += s -> info
    }
    val matched = kept.filter((s, info) => matches(request, text, s, info))
    val sorted  = matched.sortBy(-_._1.seq)
    val page    = sorted.iterator.filter((s, _) => after.forall(s.seq < _)).take(limit).toSeq
    val more    = page.nonEmpty && sorted.last._1.seq < page.last._1.seq
    QueryList(
      queries = page.map((s, info) => summaryOf(s, info, now)),
      totalMatched = sorted.size,
      nextPageToken = Option.when(more)(page.last._1.seq.toString),
      facets = facetsOf(request, text, kept)
    )

  end list

  /**
    * Counts per facet value over the queries matching every filter but the facet's own, in one pass
    * over the kept queries
    */
  private def facetsOf(
      r: QueryListRequest,
      text: Option[String],
      kept: collection.Seq[(Submitted, QueryInfo)]
  ): QueryFacets =
    val statusCounts  = mutable.HashMap.empty[String, Int]
    val sessionCounts = mutable.HashMap.empty[String, Int]
    val profileCounts = mutable.HashMap.empty[String, Int]
    def add(m: mutable.HashMap[String, Int], key: Option[String]): Unit = key.foreach(k =>
      m.update(k, m.getOrElse(k, 0) + 1)
    )
    kept.foreach { (s, info) =>
      val statusOk  = r.statuses.isEmpty || r.statuses.contains(info.status)
      val sessionOk = r.sessionId.forall(id => s.request.sessionId.contains(id))
      val profileOk = r.profile.forall(p => s.request.profile.contains(p))
      // Time and text apply to every facet
      if matches(r.copy(statuses = Nil, sessionId = None, profile = None), text, s, info) then
        if sessionOk && profileOk then
          add(statusCounts, Some(info.status.toString))
        if statusOk && profileOk then
          add(sessionCounts, s.request.sessionId)
        if statusOk && sessionOk then
          add(profileCounts, s.request.profile)
    }
    def sorted(m: mutable.HashMap[String, Int]): Seq[FacetCount] = m
      .toSeq
      .sortBy((v, n) => (-n, v))
      .map((v, n) => FacetCount(v, n))
    QueryFacets(
      statuses = sorted(statusCounts),
      sessions = sorted(sessionCounts).take(QueryFacets.MaxValues),
      profiles = sorted(profileCounts).take(QueryFacets.MaxValues)
    )

  end facetsOf

  private def matches(
      r: QueryListRequest,
      text: Option[String],
      s: Submitted,
      info: QueryInfo
  ): Boolean =
    (r.statuses.isEmpty || r.statuses.contains(info.status)) &&
      r.sessionId.forall(id => s.request.sessionId.contains(id)) &&
      r.profile.forall(p => s.request.profile.contains(p)) &&
      r.createdAfter.forall(t => !s.createdAt.isBefore(t)) &&
      r.createdBefore.forall(t => s.createdAt.isBefore(t)) &&
      text.forall(t => s.lowerQuery.contains(t))

  /**
    * What the cluster did while `queryId` ran, or while the newest cluster query did. `spans` reads
    * the tasks of all queries between two times; those of queries hidden from `viewer` lose their
    * ids
    */
  def clusterActivity(
      queryId: Option[String],
      cluster: Option[WorkerCluster],
      spans: (Long, Long) => Seq[ClusterTaskSpan],
      viewer: Principal = Principal.admin
  ): ClusterActivity =
    queryId.foreach(requireVisible(_, viewer))
    val now     = Instant.now()
    val visible = mutable.ArrayBuffer.empty[(QuerySummary, Seq[ClusterQuery])]
    submittedMap.forEach { (id, s) =>
      val info = queryMap.get(id)
      if info != null && canSee(viewer, s.principal) then
        val parts = s.recorder.clusterQueries
        if parts.nonEmpty then
          visible += summaryOf(s, info, now) -> parts
    }
    val newest = visible.sortBy((q, _) => -q.createdAt.toEpochMilli).toSeq
    val shown  =
      queryId match
        case Some(id) =>
          newest.find(_._1.queryId == id)
        case None =>
          newest.find((q, _) => !q.status.isFinished).orElse(newest.headOption)
    val base = ClusterActivity(
      cluster = cluster,
      recentQueries = newest.map(_._1).take(ClusterActivity.MaxRecentQueries)
    )
    shown.fold(base) { (q, parts) =>
      def ids(ps: Seq[ClusterQuery]) = ps.flatMap(p => p.id +: p.earlierIds).toSet
      val known                      = ids(newest.flatMap(_._2))
      val started                    = q.startedAt.getOrElse(q.createdAt).toEpochMilli
      val to                         = q.completedAt.getOrElse(now).toEpochMilli
      val during                     = spans(started, to)
      val own                        = ids(parts)
      val kept                       =
        if during.size <= ClusterActivity.MaxSpans then
          during
        else
          during
            // Without a running task its slot would look idle
            .sortBy(s =>
              (
                s.endedMillis.isDefined,
                !own.contains(s.clusterQueryId),
                s.startedMillis - s.endedMillis.getOrElse(to)
              )
            )
            .take(ClusterActivity.MaxSpans)
            .sortBy(_.startedMillis)
      base.copy(
        query = Some(q),
        parts = parts,
        fromMillis = started,
        toMillis = to,
        spans = kept.map(s =>
          if known.contains(s.clusterQueryId) then
            s
          else
            s.copy(clusterQueryId = "", stage = -1, task = -1)
        ),
        omittedSpans = during.size - kept.size
      )
    }

  end clusterActivity

  /**
    * The query's text, SQL, engine plans, errors, and memory
    *
    * @throws WvletLangException
    *   INVALID_ARGUMENT for an unknown or evicted query
    */
  def detail(queryId: String, viewer: Principal = Principal.admin): QueryDetail =
    requireVisible(queryId, viewer)
    val info = infoOf(queryId)
    val s    = Option(submittedMap.get(queryId)).getOrElse {
      throw StatusCode.INVALID_ARGUMENT.newException(s"Query not found: ${queryId}")
    }
    QueryDetail(
      summary = summaryOf(s, info, Instant.now()),
      requestId = s.request.requestId.toString,
      query = s.shownQuery,
      sql = s.recorder.sql,
      enginePlans = s.recorder.enginePlans,
      errors = info.errors,
      clusterQueries = s.recorder.clusterQueries
    )

  private def summaryOf(s: Submitted, info: QueryInfo, now: Instant): QuerySummary =
    def millis(from: Instant, to: Instant): Long = Duration.between(from, to).toMillis
    val leftQueueAt                              = info.startedAt.orElse(info.completedAt)
    QuerySummary(
      queryId = s.queryId,
      status = info.status,
      sessionId = s.request.sessionId,
      profile = s.request.profile,
      queryHead = s.shownQuery.take(QuerySummary.HeadLength),
      createdAt = s.createdAt,
      startedAt = info.startedAt,
      completedAt = info.completedAt,
      queuedMillis = millis(s.createdAt, leftQueueAt.getOrElse(now)),
      runMillis = info.startedAt.map(st => millis(st, info.completedAt.getOrElse(now))),
      resultRows = info.result.map(_.totalRows),
      hasMoreRows = info.result.exists(_.hasMoreRows),
      errorMessage = info.errors.headOption.map(_.message),
      memory = s.recorder.memory,
      user = Some(s.principal.user),
      queue = Some(s.queue.toString)
    )

  private def infoOf(queryId: String): QueryInfo = Option(queryMap.get(queryId)).getOrElse {
    throw StatusCode.INVALID_ARGUMENT.newException(s"Query not found: ${queryId}")
  }

  /**
    * Atomically replace a query's info with `f(current)` when it returns Some; returns the info
    * after the call
    */
  private def transition(queryId: String)(f: QueryInfo => Option[QueryInfo]): QueryInfo =
    val updated = queryMap.computeIfPresent(queryId, (_, current) => f(current).getOrElse(current))
    if updated == null then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Query not found: ${queryId}")
    updated

  /** Record a terminal state unless the query was already cancelled or stopped at its limit */
  private def complete(queryId: String)(f: QueryInfo => QueryInfo): QueryInfo =
    def isStopped = Option(submittedMap.get(queryId)).exists(_.isAtLimit)
    transition(queryId)(current =>
      Option.when(current.status != QueryStatus.CANCELED && !isStopped)(f(current))
    )

  private def failed(info: QueryInfo, errors: List[QueryError]): QueryInfo = info.copy(
    pageToken = "2",
    status = QueryStatus.FAILED,
    statusCode = errors
      .headOption
      .map(_.statusCode)
      .getOrElse(StatusCode.NON_RETRYABLE_INTERNAL_ERROR),
    completedAt = Some(Instant.now()),
    errors = errors
  )

  // Same key as ScriptRunnerSessions.withRunner, except a profile equal to the server default stays
  // explicit: both keys then share one runner, which `runner.synchronized` still serializes
  private def sessionKeyOf(request: QueryRequest, principal: Principal): SessionKey = SessionKey.of(
    principal,
    request.sessionId,
    request.profile
  )

  /** Hand an admitted query to a worker; the caller holds `lock` */
  private def start(queryId: String): Unit =
    waiting -= queryId
    running += queryId -> None
    val s              = submittedMap.get(queryId)
    val task: Runnable = () => runAndRelease(s)
    workers.execute(task)

  /**
    * Run `body` until `maxQueryRunTime` after `startedAt`, when the query fails and is stopped
    */
  private def withinRunTime(s: Submitted, startedAt: Instant)(body: => Unit): Unit =
    val stop =
      for
        limit <- config.maxQueryRunTime
        timer <- runTimeTimer
      yield
        val left           = limit.toMillis - Duration.between(startedAt, Instant.now()).toMillis
        val task: Runnable = () => timeOut(s, limit)
        timer.schedule(task, left.max(0L), TimeUnit.MILLISECONDS)
    try body
    finally stop.foreach(_.cancel(false))

  private def timeOut(s: Submitted, limit: FiniteDuration): Unit = stopAtLimit(
    s,
    StatusCode
      .OPERATION_TIMED_OUT
      .newException(
        s"Query exceeded the run-time limit of ${limit.toCoarsest} (maxQueryRunTime of the server)"
      )
  )

  /** Counts what a query reads, and stops it at a limit */
  private def meterOf(queryId: String, principal: Principal): UsageTracker#Meter =
    usage.meter(principal) { e =>
      // On another thread, since this one may hold the locks of a cluster. How the statement ends
      // decides the query's state: a write may have committed before it stops
      val stop: Runnable =
        () =>
          Option(submittedMap.get(queryId))
            .filterNot(_.recorder.isBetweenStatements)
            .foreach { s =>
              warn(s"Query ${s.queryId} is stopped: ${e.getMessage}")
              stopRunning(s.queryId)
            }
      try
        workers.execute(stop)
      catch
        case _: RejectedExecutionException =>
          debug(s"Query ${queryId} reached a limit while the server stops")
    }

  private def stopAtLimit(s: Submitted, e: WvletLangException): Unit =
    transition(s.queryId) { info =>
      Option.when(!info.status.isFinished) {
        s.isAtLimit = true
        failed(info, errorReportOf(s, Seq(e)))
      }
    }
    if s.isAtLimit then
      warn(s"Query ${s.queryId} is stopped: ${e.getMessage}")
      s.native.foreach(_.fail(e.statusCode, e.getMessage))
      stopRunning(s.queryId)

  /** Interrupt the worker of a query, and cancel the statement that it waits for */
  private def stopRunning(queryId: String): Unit = lock.synchronized(
    running.get(queryId).flatten.foreach(stop => stop())
  )

  private def runAndRelease(s: Submitted): Unit = QueryCancel.runStoppable { cancelStatement =>
    val worker = Thread.currentThread()
    val stop   =
      () =>
        worker.interrupt()
        cancelStatement()
    lock.synchronized(running(s.queryId) = Some(stop))
    try
      s.left match
        case Some(left) =>
          runLeft(s, left)
        case None =>
          runQuery(s)
    catch
      case _: InterruptedException =>
        failQuery(s.queryId, Seq(QueryCancel.cancelled()))
      case e: Throwable =>
        val msg = s"Query ${s.queryId} failed unexpectedly: ${s.recorder.shown(e.getMessage)}"
        if UrlRedaction.quotesSecret(e) || s.recorder.hasSecrets then
          warn(msg)
        else
          warn(msg, e)
        failQuery(s.queryId, Seq(e))
        if !NonFatal(e) then
          throw e
    finally
      val now = Instant.now()
      // An interrupt from a cancel that landed after the statement returned must not leak
      lock.synchronized {
        running -= s.queryId
        Thread.interrupted()
      }
      try completed(s, now)
      finally admission.finish(s.queryId)
  }

  /** The caller holds `lock` */
  private def markFinished(queryId: String, now: Instant): Unit =
    finished.enqueue(queryId -> now)
    evictFinished(now)

  /** Drop finished queries past the retention or the count limit; the caller holds `lock` */
  private def evictFinished(now: Instant): Unit =
    val cutoff = now.minusMillis(config.finishedQueryRetention.toMillis)
    while finished.nonEmpty && finished.head._2.isBefore(cutoff) do
      evict(finished.dequeue()._1)
    // The count limit skips results a client may still be reading; they expire another way
    def reading(queryId: String): Boolean = Option(submittedMap.get(queryId))
      .flatMap(_.native)
      .exists(!_.isDropped)
    var excess = finished.size - config.maxFinishedQueries
    while excess > 0 do
      finished.dequeueFirst(e => !reading(e._1)) match
        case Some((queryId, _)) =>
          evict(queryId)
          excess -= 1
        case None =>
          excess = 0

  private def evict(queryId: String): Unit =
    queryMap.remove(queryId)
    val evicted = Option(submittedMap.remove(queryId))
    requestOf.remove(queryId).foreach(requestIndex.remove)
    // The caller submits or ends another query, which goes on if this fails
    try
      evicted.flatMap(_.native).foreach(_.drop())
    catch
      case NonFatal(e) =>
        warn(s"Could not delete the result of query ${queryId}: ${e.getMessage}")

  // The rest of a query that an earlier run of the server left
  private def runLeft(s: Submitted, left: LeftQuery): Unit =
    if queryMap.get(s.queryId).status != QueryStatus.RUNNING then
      durable.foreach(_.discard(left))
    else
      durable.foreach { d =>
        // Its time before the restart counts too
        withinRunTime(s, left.query.startedAt) {
          if left.write.isEmpty then
            finishQuery(s, d.run(left, s.native.map(_.sink(config.resultBatchBytes)), s.recorder))
          else
            try runStatement(s)
            finally
              // It may have ended before it took up its query
              if !closing then
                d.discard(left)
        }
      }

  private def runQuery(s: Submitted): Unit =
    val queryId = s.queryId
    // A query cancelled after dispatch but before this point must not start
    val started =
      complete(queryId)(
        _.copy(pageToken = "1", status = QueryStatus.RUNNING, startedAt = Some(Instant.now()))
      )
    if started.status == QueryStatus.RUNNING then
      withinRunTime(s, started.startedAt.getOrElse(Instant.now()))(runStarted(s, started))

  private def runStarted(s: Submitted, started: QueryInfo): Unit =
    emit(event(QueryEventType.STARTED, s, started))
    runStatement(s)

  private def runStatement(s: Submitted): Unit =
    val queryId = s.queryId
    val request = s
      .bound
      .map(b =>
        s.request
          .copy(query = b.text, language = Some(b.language.toString.toLowerCase(Locale.ROOT)))
      )
      .getOrElse(s.request)

    // Route the query to the runner owning the client's session (and requested profile), so
    // `use` statements switch the engine/catalog only for that session. The dispatcher already
    // runs one query per session at a time; the lock also covers two session keys that resolve
    // to the same runner
    val queryResult =
      sessions.withRunner(request.sessionId, request.profile, s.principal) { runner =>
        runner.synchronized {
          // The recorder collects the SQL, engine plans, and memory of the query's statements;
          // statements sent to Snowflake and Trino carry the user and query id, and access
          // decisions are attributed to this query in the audit log
          QueryAudit.withCurrent(Some(QueryAudit(s.principal.user, queryId))) {
            val run =
              () =>
                s.native match
                  case Some(n) =>
                    runner.runStatementInto(
                      request,
                      n.sink(config.resultBatchBytes),
                      queueConfig.placementOf(s.queue)
                    )(using s.recorder)
                  case None =>
                    runner.runStatement(request, queueConfig.placementOf(s.queue))(using s.recorder)
            audit match
              case Some(log) =>
                log.withQuery(queryId)(run())
              case None =>
                run()
          }
        }
      }
    finishQuery(s, queryResult)

  end runStatement

  private def finishQuery(s: Submitted, queryResult: QueryResult): Unit =
    val queryId = s.queryId
    s.native match
      // Not a write, which may have committed what it read
      case _ if s.meter.limit.isDefined && lastResultOf(queryResult).isDefined =>
        failQuery(queryId, Nil)
      case Some(n) if queryResult.isSuccess =>
        finishNative(queryId, n, queryResult)
      case _ if queryResult.isSuccess =>
        finishRows(queryId, queryResult)
      case _ =>
        failQuery(queryId, queryResult.getAllErrors)

  private def finishRows(queryId: String, queryResult: QueryResult): Unit =
    val preview = queryResult.toPrettyBox()
    // The final tabular result (row count already bounded by the runner's row limit /
    // request.maxRows); test and command outcomes have no tabular shape
    val result = QueryService.lastTableRows(queryResult).map(toApiResult)
    complete(queryId)(
      _.copy(
        pageToken = "2",
        status = QueryStatus.FINISHED,
        completedAt = Some(Instant.now()),
        result = result,
        preview = Some(preview)
      )
    )

  // The last query's rows went to the sink, or come as rows from another engine
  private def finishNative(queryId: String, n: NativeResult, queryResult: QueryResult): Unit =
    val last = lastResultOf(queryResult)
    last match
      case Some(t: TableRows) =>
        n.storeRows(t, config.resultBatchBytes, isTruncated = t.isTruncated)
      case _ =>
        ()
    val result = last.map {
      case t: TableRows =>
        toApiResult(t).copy(rows = Seq.empty)
      case c: ConsumedRows =>
        ApiQueryResult(
          schema = c.schema.fields.map(f => Column(f.name.name, f.dataType.typeDescription)).toSeq,
          rows = Seq.empty,
          actualTotalRows = Some(n.rowCount.min(Int.MaxValue).toInt)
        )
    }
    // Finish the result after the query's status, so a reader it wakes sees the query finished
    val ended =
      complete(queryId)(
        _.copy(
          pageToken = "2",
          status = QueryStatus.FINISHED,
          completedAt = Some(Instant.now()),
          result = result,
          preview = Some(last.map(_ => "(rows sent over the native protocol)").getOrElse(""))
        )
      )
    // The reader of a query stopped meanwhile gets its error
    if ended.status == QueryStatus.FINISHED then
      n.finish()

  end finishNative

  private def failQuery(queryId: String, errors: Seq[Throwable]): Unit =
    val errorReport: List[QueryError] = Option(submittedMap.get(queryId))
      // What a stopped statement says isn't why the query failed
      .map(s => errorReportOf(s, s.meter.limit.map(Seq(_)).getOrElse(errors)))
      .getOrElse(Nil)
    errorReport
      .headOption
      .foreach(e =>
        Option(submittedMap.get(queryId)).flatMap(_.native).foreach(_.fail(e.statusCode, e.message))
      )
    complete(queryId)(failed(_, errorReport))

  end failQuery

  private def errorReportOf(s: Submitted, errors: Seq[Throwable]): List[QueryError] =
    errors
      .map {
        case e: WvletLangException =>
          val inOriginal = s.bound.flatMap(_.inOriginal(e))
          val at         = inOriginal.getOrElse(e)
          val line       = at.sourceLocation.codeLineAt
          val shownLine  =
            if inOriginal.isDefined then
              s.recorder.shownText(line)
            else
              s.recorder.shown(line)
          QueryError(
            at.statusCode,
            s.recorder.shown(at.getMessage),
            at.sourceLocation.copy(codeLineAt = shownLine)
          )
        case other: Throwable =>
          QueryError(
            StatusCode.NON_RETRYABLE_INTERNAL_ERROR,
            s.recorder.shown(other.getMessage),
            SourceLocation.NoSourceLocation
          )
      }
      .toList

  private def event(
      eventType: QueryEventType,
      s: Submitted,
      info: QueryInfo,
      query: Option[String] = None
  ): QueryEvent =
    def millis(from: Instant, to: Instant): Long = Duration.between(from, to).toMillis
    // A query leaves the queue when it starts, or when it is cancelled before starting
    val leftQueueAt  = info.startedAt.orElse(info.completedAt)
    val queuedMillis = leftQueueAt.map(millis(s.createdAt, _))
    val runMillis    =
      for
        st <- info.startedAt
        c  <- info.completedAt
      yield millis(st, c)
    val error = info.errors.headOption.map(_.message)
    QueryEvent(
      eventType = eventType,
      queryId = s.queryId,
      requestId = s.request.requestId.toString,
      sessionId = s.request.sessionId,
      profile = s.request.profile,
      status = info.status,
      statusCode = info.statusCode,
      createdAt = s.createdAt,
      startedAt = info.startedAt,
      completedAt = info.completedAt,
      queuedMillis = queuedMillis,
      runMillis = runMillis,
      resultRows = info.result.map(_.totalRows),
      hasMoreRows = info.result.exists(_.hasMoreRows),
      errorMessage = error,
      query = query,
      user = Some(s.principal.user),
      org = s.principal.org,
      native = s.native.isDefined,
      admin = s.principal.isAdmin,
      queue = Some(s.queue.toString),
      target = s.target,
      language =
        Option.when(
          s.request.querySelection == QuerySelection.All && query.contains(s.request.query)
        )(s.request.language.getOrElse("wvlet")),
      debugRun = s.request.isDebugRun,
      clusterQueries =
        if eventType == QueryEventType.COMPLETED then
          // A cancelled query completes before its tasks stop
          s.recorder.clusterQueries.map(_.stopped.withNotableTasks(QueryEvent.MaxNotableTasks))
        else
          Nil
      ,
      usage =
        Option.when(eventType == QueryEventType.COMPLETED)(
          s.recorder
            .usage(
              QueryRecorder.outcomeOf(info.status, info.statusCode, error),
              queuedMillis,
              runMillis
            )
        ),
      earlierUsage =
        if eventType == QueryEventType.COMPLETED then
          s.recorder.earlierUsage
        else
          Nil
    )

  end event

  private def emit(e: QueryEvent): Unit =
    try
      listener.onEvent(e)
    catch
      case NonFatal(ex) =>
        warn(s"Query event listener failed on ${e.eventType} of ${e.queryId}: ${ex.getMessage}")

  // The last tabular result: rows, or rows a sink took
  private def lastResultOf(r: QueryResult): Option[TableRows | ConsumedRows] =
    r match
      case t: TableRows =>
        Some(t)
      case c: ConsumedRows =>
        Some(c)
      case l: QueryResultList =>
        l.list.reverseIterator.flatMap(x => lastResultOf(x)).nextOption()
      case p: PlanResult =>
        lastResultOf(p.result)
      case _ =>
        None

  private def toApiResult(t: TableRows): ApiQueryResult = ApiQueryResult(
    schema = t.schema.fields.map(f => Column(f.name.name, f.dataType.typeDescription)).toSeq,
    rows = t.valueRows,
    actualTotalRows = Some(t.totalRows),
    hasMoreRows = t.hasMoreRows
  )

end QueryService

object QueryService:
  /** The most rows that a query keeps for clients that page through it with `fetchNext` */
  val MaxRows: Int = 100000

  /** The rows of the last statement that returned rows */
  private[server] def lastTableRows(r: QueryResult): Option[TableRows] =
    r match
      case t: TableRows =>
        Some(t)
      case l: QueryResultList =>
        l.list.reverseIterator.flatMap(x => lastTableRows(x)).nextOption()
      case p: PlanResult =>
        lastTableRows(p.result)
      case _ =>
        None

  /**
    * Whether `viewer` may see queries and jobs of `owner` under `access`: their own, their org's
    * for an org admin, and all for a server admin
    */
  def canSee(access: AccessControl, viewer: Principal, owner: Principal): Boolean =
    access.isAdmin(viewer) ||
      // A user named like the admin principal doesn't see the admin's queries
      (viewer.user == owner.user && viewer.org == owner.org && viewer.isAdmin == owner.isAdmin) ||
      (viewer.org.isDefined && viewer.org == owner.org && access.isOrgAdmin(viewer))

  /** How a query keeps its result */
  private enum ResultStore:
    /** Rows, for the RPC */
    case Rows

    /** Batches, for the holder of the slug */
    case Batches

    /** Batches of a query that goes on without a reader until it has rows */
    case Detached

  /** How often the low-memory killer's timer checks the pool */
  val KillerCheckMillis: Long = 500L

  /** How often jobs waiting for memory or CPUs are looked at while nothing else starts them */
  private val ResourceCheckMillis: Long = 1000L

end QueryService
