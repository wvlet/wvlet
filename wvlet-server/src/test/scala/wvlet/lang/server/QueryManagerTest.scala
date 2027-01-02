package wvlet.lang.server

import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.api.v1.query.QueryUsage
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.ResultSink
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.query.QueryInfo
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.api.v1.job.QueueRequest
import wvlet.lang.server.auth.Authenticator
import wvlet.lang.server.job.QueueApiImpl
import wvlet.lang.server.job.QueueConfig
import wvlet.lang.test.Eventually
import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.ServiceException
import wvlet.uni.test.UniTest

import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/**
  * Admission, per-session ordering, events, retention, and request-id dedup of [[QueryService]].
  * Queries are held in their slot by a listener that blocks their STARTED event, so tests don't
  * depend on query run times.
  */
class QueryManagerTest extends UniTest with Eventually:

  private val workDir = new java.io.File("target/query-manager-test")
  workDir.mkdirs()
  private val workEnv = WorkEnv(path = workDir.getPath)

  private val engine = ConnectorConfig(
    name = "duckdb",
    `type` = "duckdb",
    default = true,
    catalog = Some("memory"),
    schema = Some("main")
  )

  private val inProcess     = ConnectorConfig(name = "wvlet", `type` = "wvlet")
  private val profile       = Profile(name = "test", connectors = Seq(engine, inProcess))
  private val provider      = ConnectorProvider(workEnv)
  private val threadManager = ThreadManager()
  // What tests add to the clock of the sessions
  @volatile
  private var clockOffset = 0L

  private val sessions = ScriptRunnerSessions(
    workEnv,
    WvletScriptRunnerConfig(
      interactive = false,
      profile = profile,
      catalog = engine.catalog,
      schema = engine.schema
    ),
    provider,
    threadManager,
    TaskQueue(InMemoryItemStore()),
    ScriptRunnerSessions.DefaultIdleTimeout,
    clock = () => System.currentTimeMillis() + clockOffset
  )

  override def afterAll: Unit =
    sessions.close()
    threadManager.close()
    provider.close()

  /** Records events; STARTED blocks until the query is released, holding its worker slot */
  private class GateListener extends QueryEventListener:
    val events                   = ConcurrentLinkedQueue[QueryEvent]()
    private val gates            = ConcurrentHashMap[String, CountDownLatch]()
    private def gate(id: String) = gates.computeIfAbsent(id, _ => CountDownLatch(1))

    override def onEvent(e: QueryEvent): Unit =
      // Made before the event shows, so that `releaseAll` opens the gate of every started query
      val opened = gate(e.queryId)
      events.add(e)
      if e.eventType == QueryEventType.STARTED then
        opened.await(30, TimeUnit.SECONDS)

    def release(queryId: String): Unit = gate(queryId).countDown()
    def releaseAll(): Unit             = gates.values().asScala.foreach(_.countDown())

    def started(queryId: String): Boolean = eventsOf(queryId).contains(QueryEventType.STARTED)
    def eventsOf(queryId: String): List[QueryEventType] =
      events.asScala.filter(_.queryId == queryId).map(_.eventType).toList

  private def withService[A](
      config: QueryManagerConfig,
      pool: MemoryPool = MemoryPool(),
      queues: QueueConfig = QueueConfig.default
  )(body: (QueryService, GateListener) => A): A =
    val listener = GateListener()
    val service  = QueryService(
      sessions,
      config,
      listener,
      QueryIdGenerator(),
      pool,
      queueConfig = queues
    )
    try
      body(service, listener)
    finally
      listener.releaseAll()
      service.close()

  private def statusOf(service: QueryService, queryId: String): QueryStatus =
    service.fetchNext(QueryInfoRequest(queryId, pageToken = "0")).status

  private def awaitFinished(service: QueryService, queryId: String): QueryInfo =
    eventually(s"the end of ${queryId}")(statusOf(service, queryId).isFinished)
    service.fetchNext(QueryInfoRequest(queryId, pageToken = "2"))

  test("keep a query queued until a running slot frees") {
    withService(QueryManagerConfig().withMaxRunningQueries(1)) { (service, listener) =>
      val first  = service.enqueue(QueryRequest(query = "select 1", sessionId = Some("s1")))
      val second = service.enqueue(QueryRequest(query = "select 2", sessionId = Some("s2")))
      eventually(s"the start of ${first.queryId}")(listener.started(first.queryId))
      statusOf(service, second.queryId) shouldBe QueryStatus.QUEUED
      service.stats shouldBe QueryServiceStats(running = 1, queued = 1, finished = 0)

      listener.release(first.queryId)
      eventually(s"the start of ${second.queryId}")(listener.started(second.queryId))
      listener.release(second.queryId)
      awaitFinished(service, second.queryId).status shouldBe QueryStatus.FINISHED
    }
  }

  test("keep the session of a query that waits longer than the idle timeout") {
    withService(QueryManagerConfig().withMaxRunningQueries(1)) { (service, listener) =>
      def runner(session: String) = sessions.runnerFor(Some(session))
      val waiting                 = runner("long-wait")
      val canceled                = runner("canceled")
      val first  = service.enqueue(QueryRequest(query = "select 1", sessionId = Some("s1")))
      val second = service.enqueue(QueryRequest(query = "select 2", sessionId = Some("long-wait")))
      val third  = service.enqueue(QueryRequest(query = "select 3", sessionId = Some("canceled")))
      eventually(s"the start of ${first.queryId}")(listener.started(first.queryId))

      clockOffset += ScriptRunnerSessions.DefaultIdleTimeout.toMillis + 60000
      sessions.evictIdleSessions()
      runner("long-wait") shouldBeTheSameInstanceAs waiting
      runner("canceled") shouldBeTheSameInstanceAs canceled

      service.cancel(third.queryId)
      listener.release(first.queryId)
      eventually(s"the start of ${second.queryId}")(listener.started(second.queryId))
      listener.release(second.queryId)
      awaitFinished(service, second.queryId).status shouldBe QueryStatus.FINISHED
      eventually("the queries to stop")(service.stats.running == 0)

      // They end like others once nothing waits or runs in them
      clockOffset += ScriptRunnerSessions.DefaultIdleTimeout.toMillis + 60000
      (runner("long-wait") eq waiting) shouldBe false
      (runner("canceled") eq canceled) shouldBe false
    }
  }

  test("hold queued queries while the engine memory pool is over its capacity") {
    val pool = MemoryPool(capacityBytes = 100)
    withService(QueryManagerConfig().withMaxRunningQueries(2), pool) { (service, listener) =>
      // Memory a running query holds
      val held = pool.newQuery()
      held.reserve(200)
      // With nothing running, a query starts anyway: only running queries release memory
      val first = service.enqueue(QueryRequest(query = "select 1", sessionId = Some("s1")))
      eventually(s"the start of ${first.queryId}")(listener.started(first.queryId))
      // A free slot, but the pool is over its capacity
      val second = service.enqueue(QueryRequest(query = "select 2", sessionId = Some("s2")))
      statusOf(service, second.queryId) shouldBe QueryStatus.QUEUED
      service.stats shouldBe QueryServiceStats(running = 1, queued = 1, finished = 0)

      // The memory is released, and the first query's completion dispatches the second
      held.close()
      listener.release(first.queryId)
      eventually(s"the start of ${second.queryId}")(listener.started(second.queryId))
      listener.release(second.queryId)
      awaitFinished(service, second.queryId).status shouldBe QueryStatus.FINISHED
    }
  }

  test("kill the largest query when the pool stays over its capacity without new reservations") {
    val pool = QueryManagerConfig()
      .withMemoryPoolSize(100)
      .withMaxQueryMemory(1000)
      .withLowMemoryKillerDelay(300.millis)
      .newMemoryPool()
    // Over the capacity, but not yet for the delay: only the service's timer can kill
    val big   = pool.newQuery()
    val small = pool.newQuery()
    small.reserve(10)
    big.reserve(150)
    big.isKilled shouldBe false
    withService(QueryManagerConfig(), pool) { (_, _) =>
      eventually("the stop of the big query")(big.isKilled)
      small.isKilled shouldBe false
      pool.killedQueries shouldBe 1L
    }
    big.close()
    small.close()
  }

  test("parse low-memory killer delays") {
    QueryManagerConfig.parseKillerDelay("5s") shouldBe Some(5.seconds)
    QueryManagerConfig.parseKillerDelay("500ms") shouldBe Some(500.millis)
    QueryManagerConfig.parseKillerDelay("OFF") shouldBe None
    Seq("soon", "-1s", "Inf").foreach { bad =>
      intercept[WvletLangException] {
        QueryManagerConfig.parseKillerDelay(bad)
      }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
    QueryManagerConfig().newMemoryPool().killDelay shouldBe Some(5.seconds)
    QueryManagerConfig().noLowMemoryKiller().newMemoryPool().killDelay shouldBe None
    intercept[WvletLangException] {
      QueryManagerConfig.parseKillerDelay("1000000d")
    }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[IllegalArgumentException] {
      QueryManagerConfig().withLowMemoryKillerDelay(-1.second)
    }
  }

  test("parse memory sizes of the server options") {
    QueryManagerConfig.parseBytes("512MB") shouldBe 512L * 1024 * 1024
    QueryManagerConfig.parseBytes("4gb") shouldBe 4L * 1024 * 1024 * 1024
    QueryManagerConfig.parseBytes("1.5G") shouldBe 3L * 512 * 1024 * 1024
    QueryManagerConfig.parseBytes("2048") shouldBe 2048L
    Seq("lots", "0", "1.5", "99999999TB", "-1GB").foreach { bad =>
      intercept[WvletLangException] {
        QueryManagerConfig.parseBytes(bad)
      }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
    val pool = QueryManagerConfig().withMemoryPoolSize(1024).withMaxQueryMemory(64).newMemoryPool()
    pool.capacityBytes shouldBe 1024L
    pool.newQuery().limitBytes shouldBe 64L
  }

  test("limit a query to the memory pool's size by default") {
    val pool = QueryManagerConfig().newMemoryPool()
    pool.capacityBytes shouldBe QueryManagerConfig.defaultMemoryPoolSize
    pool.queryLimitBytes shouldBe pool.capacityBytes
    QueryManagerConfig().withMemoryPoolSize(1024).newMemoryPool().queryLimitBytes shouldBe 1024L
  }

  test("reject submissions past the queue limit") {
    withService(QueryManagerConfig().withMaxRunningQueries(1).withMaxQueuedQueries(1)) {
      (service, listener) =>
        val first = service.enqueue(QueryRequest(query = "select 1", sessionId = Some("s1")))
        eventually(s"the start of ${first.queryId}")(listener.started(first.queryId))
        service.enqueue(QueryRequest(query = "select 2", sessionId = Some("s2")))
        intercept[WvletLangException] {
          service.enqueue(QueryRequest(query = "select 3", sessionId = Some("s3")))
        }.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    }
  }

  private val queues = QueueConfig.parse("""{
      |  "queues": {
      |    "batch": {"maxRunning": 1, "maxQueued": 1},
      |    "orgs": {"queues": {"${org}": {}}},
      |  },
      |  "selectors": [
      |    {"clientTag": "nightly", "queue": "batch"},
      |    {"org": ["acme", "beta"], "queue": "orgs/${org}"},
      |  ],
      |}""".stripMargin)

  test("keep a full queue from taking the slots of the others") {
    withService(QueryManagerConfig().withMaxRunningQueries(3), queues = queues) {
      (service, listener) =>
        def submit(session: String, tag: Option[String] = None, queue: Option[String] = None) =
          service.enqueue(
            QueryRequest(
              query = "select 1",
              sessionId = Some(session),
              clientTag = tag,
              queue = queue
            )
          )
        val nightly = Some("nightly")
        val b1      = submit("b1", nightly)
        eventually(s"the start of ${b1.queryId}")(listener.started(b1.queryId))
        val b2 = submit("b2", nightly)
        // batch runs one query, so its second waits while a later one starts
        val other = submit("s1")
        eventually(s"the start of ${other.queryId}")(listener.started(other.queryId))
        statusOf(service, b2.queryId) shouldBe QueryStatus.QUEUED

        val full = intercept[WvletLangException](submit("b3", nightly))
        full.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
        full.getMessage shouldContain "queue 'batch'"
        // The tag allows the queue, not its name alone
        intercept[WvletLangException](submit("b4", queue = Some("batch"))).statusCode shouldBe
          StatusCode.PERMISSION_DENIED
        listener.events.asScala.find(_.queryId == b2.queryId).flatMap(_.queue) shouldBe
          Some("batch")
        listener.events.asScala.find(_.queryId == other.queryId).flatMap(_.queue) shouldBe
          Some("default")

        listener.release(b1.queryId)
        eventually(s"the start of ${b2.queryId}")(listener.started(b2.queryId))
        listener.releaseAll()
        Seq(b2, other).foreach(r =>
          awaitFinished(service, r.queryId).status shouldBe QueryStatus.FINISHED
        )
    }
  }

  test("show each user only the queues their queries may go to") {
    withService(QueryManagerConfig().withMaxRunningQueries(3), queues = queues) {
      (service, listener) =>
        val alice = Principal("alice", org = Some("acme"))
        val q     = service.enqueue(QueryRequest(query = "select 1"), alice)
        eventually(s"the start of ${q.queryId}")(listener.started(q.queryId))
        val api                = QueueApiImpl(service, limits = null, AccessControl.allowAll)
        def as(p: Principal)   = RequestAttributes.empty.updated(Authenticator.identity, p)
        def seen(p: Principal) = api.listQueues(as(p)).queues.map(i => i.path -> i.running)

        seen(alice) shouldBe
          Seq("" -> 1, "batch" -> 0, "default" -> 0, "orgs" -> 1, "orgs/acme" -> 1)
        seen(Principal("bob")) shouldBe Seq("" -> 1, "batch" -> 0, "default" -> 0)
        seen(Principal.admin) shouldBe
          Seq(
            ""            -> 1,
            "batch"       -> 0,
            "default"     -> 0,
            "orgs"        -> 1,
            "orgs/${org}" -> 0,
            "orgs/acme"   -> 1
          )
        val batch = api.getQueue(QueueRequest("batch"), as(alice))
        (batch.maxRunning, batch.maxQueued) shouldBe (Some(1), Some(1))
        api.getQueue(QueueRequest(""), as(alice)).maxRunning shouldBe Some(3)
        intercept[ServiceException](
          api.getQueue(QueueRequest("orgs/acme"), as(Principal("bob", org = Some("beta"))))
        ).getMessage shouldContain "not found"
    }
  }

  test("name the pool that runs the flow stages of a queue") {
    val pooled = QueueConfig.parse(
      """{"queues": {"flows": {"target": "small", "queues": {"daily": {}}}, "etl": {"target": "local"}}}"""
    )
    withService(QueryManagerConfig(), queues = pooled) { (service, _) =>
      val admin = RequestAttributes.empty.updated(Authenticator.identity, Principal.admin)
      QueueApiImpl(service, limits = null, AccessControl.allowAll)
        .listQueues(admin)
        .queues
        .map(q => (q.path, q.target, q.pool)) shouldBe
        Seq(
          ("", None, None),
          ("default", None, None),
          ("etl", Some("local"), None),
          ("flows", None, Some("small")),
          ("flows/daily", None, Some("small"))
        )
    }
  }

  test("run a session's queries in order while other sessions use free slots") {
    withService(QueryManagerConfig().withMaxRunningQueries(2)) { (service, listener) =>
      val a1 = service.enqueue(QueryRequest(query = "select 1", sessionId = Some("a")))
      val a2 = service.enqueue(QueryRequest(query = "select 2", sessionId = Some("a")))
      val b1 = service.enqueue(QueryRequest(query = "select 3", sessionId = Some("b")))
      // a2 waits for a1 without holding the second slot, which b1 takes
      eventually("the start of both")(listener.started(a1.queryId) && listener.started(b1.queryId))
      statusOf(service, a2.queryId) shouldBe QueryStatus.QUEUED

      listener.release(a1.queryId)
      eventually(s"the start of ${a2.queryId}")(listener.started(a2.queryId))
      listener.releaseAll()
      Seq(a1, a2, b1).foreach(r =>
        awaitFinished(service, r.queryId).status shouldBe QueryStatus.FINISHED
      )
    }
  }

  test("parse run-time limits, 2 days by default") {
    QueryManagerConfig().maxQueryRunTime shouldBe Some(2.days)
    WvletServerConfig().queryManagerConfig.maxQueryRunTime shouldBe Some(2.days)
    WvletServerConfig(maxQueryRunTime = Some("off")).queryManagerConfig.maxQueryRunTime shouldBe
      None
    QueryManagerConfig.parseRunTime("12h") shouldBe Some(12.hours)
    Seq("0s", "-1s", "long", "3600").foreach { bad =>
      intercept[WvletLangException] {
        QueryManagerConfig.parseRunTime(bad)
      }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

  private def shouldBeTimedOut(info: QueryInfo): Unit =
    info.status shouldBe QueryStatus.FAILED
    info.statusCode shouldBe StatusCode.OPERATION_TIMED_OUT
    info.errors.head.message shouldContain "maxQueryRunTime"

  test("fail a query at the run-time limit, and give its slot to the next one") {
    // Start the second session's engine first, which can take longer than the limit
    withService(QueryManagerConfig()) { (service, listener) =>
      val id = service.enqueue(QueryRequest(query = "select 2", sessionId = Some("s2"))).queryId
      listener.release(id)
      awaitFinished(service, id).status shouldBe QueryStatus.FINISHED
    }
    val limits = QueryManagerConfig().withMaxRunningQueries(1).withMaxQueryRunTime(2.seconds)
    withService(limits) { (service, listener) =>
      val long = service.enqueue(QueryRequest(query = "select 1", sessionId = Some("s1")))
      eventually(s"the start of ${long.queryId}")(listener.started(long.queryId))
      val next = service.enqueue(QueryRequest(query = "select 2", sessionId = Some("s2")))
      listener.release(next.queryId)
      shouldBeTimedOut(awaitFinished(service, long.queryId))
      // It waited for the whole limit, which its own time doesn't include
      awaitFinished(service, next.queryId).status shouldBe QueryStatus.FINISHED
      listener.eventsOf(long.queryId).last shouldBe QueryEventType.COMPLETED
    }
  }

  test("stop the statement of a query at the run-time limit or a cancel, on each engine") {
    val rows = 1000000000000L
    Seq(
      "duckdb" -> s"select sum(a.range * 3) from range(${rows}) a",
      "wvlet"  ->
        """select count(*) from tpch.tiny.lineitem a, tpch.tiny.lineitem b, tpch.tiny.lineitem c
          |where a.l_partkey + b.l_partkey < c.l_partkey""".stripMargin
    ).foreach { (engine, sql) =>
      val session = Some(engine + "-limit")
      // Start the session's engine first, which can take longer than the limit
      withService(QueryManagerConfig()) { (service, listener) =>
        val id =
          service.enqueue(QueryRequest(query = s"use ${engine}", sessionId = session)).queryId
        listener.release(id)
        awaitFinished(service, id).status shouldBe QueryStatus.FINISHED
      }
      val request = QueryRequest(query = sql, language = Some("sql"), sessionId = session)
      withService(QueryManagerConfig().withMaxQueryRunTime(2.seconds)) { (service, listener) =>
        val id = service.enqueue(request).queryId
        listener.release(id)
        shouldBeTimedOut(awaitFinished(service, id))
        // The worker returned, so the statement no longer runs
        eventually("the queries to stop")(service.stats.running == 0)
        (engine, service.stats.running) shouldBe (engine, 0)
        // The error of the stopped statement didn't replace the limit's
        shouldBeTimedOut(service.fetchNext(QueryInfoRequest(id, "0")))
      }
      withService(QueryManagerConfig()) { (service, listener) =>
        val id = service.enqueue(request).queryId
        listener.release(id)
        eventually(s"the start of ${id}")(listener.started(id))
        // The statement is planned and goes to the engine
        eventually("the details of the query") {
          val d = service.detail(id)
          d.sql.nonEmpty || d.enginePlans.nonEmpty
        }
        service.cancel(id).status shouldBe QueryStatus.CANCELED
        eventually("the queries to stop")(service.stats.running == 0)
        (engine, service.stats.running) shouldBe (engine, 0)
      }
    }
  }

  test("count the time before a restart, and don't keep a query that reached the limit") {
    val stopped  = CountDownLatch(1)
    val closing  = CountDownLatch(1)
    val dropped  = ConcurrentLinkedQueue[String]()
    val restored =
      new DurableQueries:
        def allowedSoFar: Option[Option[Seq[AllowedAccess]]]         = None
        def keep(query: DurableQuery, clusterQuery: String): Boolean = false
        def forget(queryId: String): Unit                            = dropped.add(queryId)
        def left(job: JobInfo): Option[Either[String, LeftQuery]]    = None
        def discard(left: LeftQuery): Unit                           = ()
        def stopping(): Unit                                         = closing.countDown()
        def run(left: LeftQuery, sink: Option[ResultSink], recorder: QueryRecorder): QueryResult =
          try
            Thread.sleep(30000)
            throw IllegalStateException("not stopped")
          catch
            case e: InterruptedException =>
              stopped.countDown()
              // The server closes before the query has ended
              while closing.getCount > 0 do
                try
                  closing.await()
                catch
                  case e: InterruptedException =>
              throw StatusCode.QUERY_CANCELLED.newException("interrupted")
    val service = QueryService(
      sessions,
      QueryManagerConfig().withMaxQueryRunTime(1.hour),
      QueryEventListener.noOp,
      QueryIdGenerator(),
      MemoryPool(),
      durable = Some(restored)
    )
    try
      val startedAt = Instant.now().minusSeconds(3601)
      service.resume(
        LeftQuery(
          DurableQuery(
            DurableQuery.Build,
            "q1",
            QueryRequest(query = "select 1"),
            "admin",
            Nil,
            None,
            adminPrincipal = true,
            admin = true,
            allowed = None,
            rowLimit = None,
            slug = None,
            queue = "default",
            target = None,
            createdAt = startedAt,
            startedAt = startedAt
          ),
          "c1",
          None
        )
      )
      shouldBeTimedOut(awaitFinished(service, "q1"))
      stopped.await(10, TimeUnit.SECONDS) shouldBe true
    finally
      service.close()
    dropped.asScala.toList shouldBe List("q1")
  }

  test("drop a cancelled queued query without starting it") {
    withService(QueryManagerConfig().withMaxRunningQueries(1)) { (service, listener) =>
      val first  = service.enqueue(QueryRequest(query = "select 1", sessionId = Some("s1")))
      val second = service.enqueue(QueryRequest(query = "select 2", sessionId = Some("s2")))
      eventually(s"the start of ${first.queryId}")(listener.started(first.queryId))

      service.cancel(second.queryId).status shouldBe QueryStatus.CANCELED
      service.stats.queued shouldBe 0
      listener.eventsOf(second.queryId) shouldBe
        List(QueryEventType.CREATED, QueryEventType.COMPLETED)

      listener.release(first.queryId)
      awaitFinished(service, first.queryId).status shouldBe QueryStatus.FINISHED
      listener.started(second.queryId) shouldBe false
    }
  }

  test("free the slot of a cancelled running query") {
    withService(QueryManagerConfig().withMaxRunningQueries(1)) { (service, listener) =>
      val first  = service.enqueue(QueryRequest(query = "select 1", sessionId = Some("s1")))
      val second = service.enqueue(QueryRequest(query = "select 2", sessionId = Some("s2")))
      eventually(s"the start of ${first.queryId}")(listener.started(first.queryId))
      service.cancel(first.queryId).status shouldBe QueryStatus.CANCELED
      // The interrupt ends the blocked STARTED event, so the worker returns and frees the slot
      eventually(s"the start of ${second.queryId}")(listener.started(second.queryId))
      listener.release(second.queryId)
      awaitFinished(service, second.queryId).status shouldBe QueryStatus.FINISHED
      statusOf(service, first.queryId) shouldBe QueryStatus.CANCELED
    }
  }

  test("report created, started, and completed events with stats") {
    withService(QueryManagerConfig()) { (service, listener) =>
      val ok = service.enqueue(QueryRequest(query = "select 1 as x"))
      listener.release(ok.queryId)
      awaitFinished(service, ok.queryId)
      eventually("the events")(listener.eventsOf(ok.queryId).size == 3)
      listener.eventsOf(ok.queryId) shouldBe
        List(QueryEventType.CREATED, QueryEventType.STARTED, QueryEventType.COMPLETED)

      val events    = listener.events.asScala.filter(_.queryId == ok.queryId).toList
      val created   = events.head
      val completed = events.last
      created.query shouldBe Some("select 1 as x")
      completed.query shouldBe None
      completed.status shouldBe QueryStatus.FINISHED
      completed.resultRows shouldBe Some(1)
      completed.queuedMillis.isDefined shouldBe true
      completed.runMillis.isDefined shouldBe true

      val bad = service.enqueue(QueryRequest(query = "from table_that_does_not_exist_xyz"))
      listener.release(bad.queryId)
      awaitFinished(service, bad.queryId)
      eventually("the events")(listener.eventsOf(bad.queryId).size == 3)
      val failed = listener.events.asScala.filter(_.queryId == bad.queryId).last
      failed.status shouldBe QueryStatus.FAILED
      failed.errorMessage.isDefined shouldBe true
    }
  }

  test("report the engine and the resources of a query when it ended") {
    withService(QueryManagerConfig()) { (service, listener) =>
      def usageOf(q: String): QueryUsage =
        val id =
          service.enqueue(QueryRequest(query = q, querySelection = QuerySelection.All)).queryId
        listener.release(id)
        eventually("the events")(listener.eventsOf(id).size == 3)
        val events = listener.events.asScala.filter(_.queryId == id).toList
        events.init.flatMap(_.usage) shouldBe Nil
        events.last.usage.get

      val duck = usageOf("select 1 as x")
      duck.engine shouldBe Some(QueryEngine.sql("duckdb", "duckdb"))
      duck.outcome shouldBe QueryOutcome.FINISHED
      duck.wallMillis.isDefined && duck.queuedMillis.isDefined shouldBe true
      duck.resources shouldBe ResourceUsage.unknown

      val local = usageOf("""use wvlet
          |from tpch.tiny.lineitem group by l_orderkey agg l_quantity.sum as q order by q limit 3
          |""".stripMargin)
      local.engine shouldBe Some(QueryEngine.Local)
      local.resources.inputRows.exists(n => n > 50000 && n < 70000) shouldBe true
      local.resources.inputBytes.exists(_ > 100000) shouldBe true
      local.resources.cpuNanos.exists(_ > 0) shouldBe true
      local.resources.peakMemoryBytes.exists(_ > 0) shouldBe true
      local.resources.spilledBytes shouldBe Some(0L)

      usageOf("from table_that_does_not_exist_xyz").outcome shouldBe QueryOutcome.FAILED
    }
  }

  test("evict finished queries beyond the count limit, oldest first") {
    withService(QueryManagerConfig().withMaxFinishedQueries(1)) { (service, listener) =>
      val first = service.enqueue(QueryRequest(query = "select 1"))
      listener.release(first.queryId)
      eventually("the end of the query")(service.stats.finished == 1)

      val second = service.enqueue(QueryRequest(query = "select 2"))
      listener.release(second.queryId)
      eventually("the end of the first query")(service.liveStatusOf(first.queryId).isEmpty)
      service.stats.finished shouldBe 1
      statusOf(service, second.queryId) shouldBe QueryStatus.FINISHED

      intercept[WvletLangException] {
        statusOf(service, first.queryId)
      }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

  test("evict finished queries past the retention") {
    withService(QueryManagerConfig().withFinishedQueryRetention(1.millis)) { (service, listener) =>
      val q = service.enqueue(QueryRequest(query = "select 1"))
      listener.release(q.queryId)
      eventually("the end of the query")(service.stats.finished == 1)
      // Past the retention
      Thread.sleep(10)
      // Eviction runs on the next submission
      val next = service.enqueue(QueryRequest(query = "select 2"))
      listener.release(next.queryId)
      intercept[WvletLangException] {
        statusOf(service, q.queryId)
      }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

  test("return the existing query for a resubmitted request id") {
    withService(QueryManagerConfig()) { (service, listener) =>
      val request = QueryRequest(query = "select 1")
      val first   = service.enqueue(request)
      val again   = service.enqueue(request)
      again.queryId shouldBe first.queryId
      listener.release(first.queryId)
      awaitFinished(service, first.queryId)
      service.enqueue(request).queryId shouldBe first.queryId
    }
  }

end QueryManagerTest
