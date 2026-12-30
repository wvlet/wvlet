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

import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.FlowApi
import wvlet.lang.api.v1.flow.FlowApi.FlowStartRequest
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.query.ClusterTaskStatus
import wvlet.lang.api.v1.query.QueryDetail
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.QueryUsage
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.distributed.ModeLearning
import wvlet.lang.engine.distributed.ModeOptions
import wvlet.lang.engine.distributed.ClusterOptions
import wvlet.lang.engine.distributed.ClusterTlsConfig
import wvlet.lang.engine.distributed.ClusterToken
import wvlet.lang.engine.distributed.ClusterWorkerConfig
import wvlet.lang.engine.distributed.ExecutionMode
import wvlet.lang.engine.distributed.ScalerTimes
import wvlet.lang.engine.distributed.ScalingPolicy
import wvlet.lang.engine.distributed.StartedWorker
import wvlet.lang.engine.distributed.WorkerLauncher
import wvlet.lang.engine.distributed.WorkerStarter
import wvlet.lang.server.auth.Authenticator
import wvlet.lang.server.job.JobStore
import wvlet.lang.server.job.JobWrite
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.design.Session
import wvlet.uni.http.RequestAttributes
import wvlet.uni.test.UniTest

import java.io.File
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** Queries of a server that coordinates a cluster (`--cluster-port`) of worker processes */
class WvletServerClusterTest extends UniTest:
  private val token    = "server-cluster-token"
  private val logDir   = File("target/server-cluster")
  private val lineitem = File("spec/tpch/data/lineitem.parquet").getAbsolutePath
  private val query    =
    s"from '${lineitem}' group by l_returnflag agg l_quantity.sum as q order by l_returnflag"

  // What each query used, by query id, as the server's listeners are told
  private object usages extends QueryCounters:
    private val byQuery                       = ConcurrentHashMap[String, QueryUsage]()
    override def onEvent(e: QueryEvent): Unit =
      e.usage.foreach(byQuery.put(e.queryId, _))
      super.onEvent(e)

    def of(d: QueryDetail): QueryUsage =
      eventually("the usage")(byQuery.containsKey(d.summary.queryId))
      byQuery.get(d.summary.queryId)

  private def withServer[A](
      mode: Option[ExecutionMode],
      noWorkerMillis: Long = 300,
      profile: Profile = Profile.defaultWvletProfile
  )(f: (QueryService, ServerCluster) => A): A =
    withServerJobs(mode, noWorkerMillis, profile)((service, cluster, _) => f(service, cluster))

  private def withServerJobs[A](
      mode: Option[ExecutionMode],
      noWorkerMillis: Long = 300,
      profile: Profile = Profile.defaultWvletProfile,
      configure: ServerClusterConfig => ServerClusterConfig = identity,
      server: WvletServerConfig = WvletServerConfig()
  )(f: (QueryService, ServerCluster, JobStore) => A): A =
    val config = ServerClusterConfig(
      "127.0.0.1",
      0,
      ClusterToken(token),
      mode,
      ClusterOptions().withLiveSizing(true).withNoWorkerMillis(noWorkerMillis)
    )
    WvletServer
      .testDesign(server)
      .bindInstance[Profile](profile)
      .bindInstance[QueryCounters](usages)
      .bindInstance[ServerCluster](ServerCluster(Some(configure(config))))
      .onShutdown(_.close())
      .withSession { session =>
        val cluster = session.build[ServerCluster]
        cluster.start()
        f(session.build[QueryService], cluster, session.build[JobStore])
      }

  private def warehouseProfile(dir: java.nio.file.Path): Profile =
    val default = Profile.defaultWvletProfile
    default.copy(connectors =
      default.connectors.map(c => c.copy(properties = c.properties + ("warehouse" -> s"${dir}")))
    )

  private def eventually(what: String)(cond: => Boolean): Unit =
    val deadline = System.currentTimeMillis() + 30_000
    while !cond && System.currentTimeMillis() < deadline do
      Thread.sleep(20)
    if !cond then
      fail(s"Timed out waiting for ${what}")

  private def run(service: QueryService, q: String, sessionId: Option[String] = None): QueryDetail =
    val id =
      service
        .enqueue(
          // Every statement, as the CLI sends a script
          QueryRequest(query = q, querySelection = QuerySelection.All, sessionId = sessionId)
        )
        .queryId
    eventually(s"query ${id}")(service.detail(id).summary.status.isFinished)
    service.detail(id)

  private def launch(
      cluster: ServerCluster,
      n: Int,
      name: String = "w",
      environment: Map[String, String] = Map.empty,
      haltOnTask: Option[String] = None
  ) =
    val port = cluster.cluster.get.boundPort
    (1 to n).map { i =>
      val c = ClusterWorkerConfig(s"http://127.0.0.1:${port}")
        .withId(s"server-${name}${i}-${port}")
        .withHost("127.0.0.1")
        .withAdvertisedHost("127.0.0.1")
        .withSlots(1)
        .withSpoolDir(File(logDir, s"spool-${port}-${name}${i}").getAbsolutePath)
        .copy(haltOnTask = haltOnTask)
      WorkerLauncher
        .LocalProcess(jvmOptions = Seq("-Xmx512m"), environment = environment)
        .launch(c, token, File(logDir, s"worker-${port}-${name}${i}.log"))
    }

  // A server whose cluster queries are durable at `after`, in a store that workers reach over HTTP
  private def withExchange[A](
      after: FiniteDuration,
      profile: Profile = Profile.defaultWvletProfile
  )(f: (QueryService, ServerCluster, FakeS3Server) => A): A =
    val s3     = FakeS3Server()
    val bucket = s"exchange-${System.nanoTime()}"
    LogDatabases.setStore(s"s3://${bucket}", s3.store)
    val access = S3Settings
      .default
      .withRegion("us-east-1")
      .withEndpoint(s3.url)
      .withPathStyle(true)
      .withResolved(true)
    try
      withServerJobs(
        Some(ExecutionMode.Distributed),
        noWorkerMillis = 60_000,
        profile = profile,
        configure =
          c =>
            c.withExchange(ObjectDatabase(s"s3://${bucket}/exchange", StoreAccess(access)))
              .withDurableAfter(after)
              .withOptions(
                c.options.withBroadcastRows(0).withBroadcastBytes(0).withAdaptiveBroadcastRows(0)
              )
      )((service, cluster, _) => f(service, cluster, s3))
    finally s3.close()

  end withExchange

  private val orders = File("spec/tpch/data/orders.parquet").getAbsolutePath
  private val join   =
    s"""from '${lineitem}' as l
       |join '${orders}' as o on l.l_orderkey = o.o_orderkey
       |group by o.o_orderpriority agg l.l_quantity.sum as q, _.count as n
       |order by o_orderpriority""".stripMargin

  test("should stop a query on the cluster at the limits of its input") {
    def errorWith(server: WvletServerConfig): String =
      withServerJobs(Some(ExecutionMode.Distributed), 60_000, server = server) {
        (service, cluster, _) =>
          val workers = launch(cluster, 1, name = "limit")
          try
            eventually("a worker")(cluster.cluster.get.coordinator.liveWorkers == 1)
            val d = run(service, query)
            d.clusterQueries.nonEmpty shouldBe true
            d.errors.map(e => s"${e.statusCode} ${e.message}").mkString
          finally
            workers.foreach(_.stop())
      }
    def config = WvletServerConfig(workDir = QueryInputLimitTest.newProjectDir())
    errorWith(config.copy(maxQueryInput = Some("10KB"))) shouldContain "maxQueryInput"
    errorWith(config.copy(maxOrgInputPerDay = Some("10KB"))) shouldContain "maxOrgInputPerDay"
    errorWith(config.copy(maxQueryInput = Some("10GB"))) shouldBe ""
  }

  test("should go on with a durable query after a worker is killed in a join or an aggregation") {
    withExchange(Duration.Zero) { (service, cluster, s3) =>
      val coordinator = cluster.cluster.get.coordinator
      val access      = FakeS3Server.environment()
      val first       = launch(cluster, 2, environment = access)
      val expected    =
        try
          eventually("two workers")(coordinator.liveWorkers == 2)
          run(service, join)
        finally
          first.foreach(_.stop())
      def rows(d: QueryDetail) =
        service.fetchNext(QueryInfoRequest(d.summary.queryId, "0")).result.get.rows
      expected.errors shouldBe Nil
      rows(expected).size shouldBe 5
      expected.enginePlans.head shouldContain "durability durable"
      eventually("no live worker")(coordinator.liveWorkers == 0)
      val stages = expected.clusterQueries.head.stages
      val inner  = stages.filter(_.inputs.nonEmpty)
      // The join, the aggregation, and the sort
      inner.size >= 2 shouldBe true
      inner.foreach { stage =>
        val lost    = coordinator.stats.lostWorkers.get()
        val workers = launch(
          cluster,
          2,
          name = s"halt${stage.id}-",
          environment = access,
          // Of the two, the one that gets the task's first attempt dies
          haltOnTask = Some(s"${stage.id}.0")
        )
        try
          eventually("two workers")(coordinator.liveWorkers == 2)
          val d = run(service, join)
          d.errors shouldBe Nil
          rows(d) shouldBe rows(expected)
          workers.count(_.isAlive) shouldBe 1
          coordinator.stats.lostWorkers.get() shouldBe lost + 1
          d.clusterQueries.map(_.attempt) shouldBe Seq(1)
        finally
          workers.foreach(_.stop())
        eventually("no live worker")(coordinator.liveWorkers == 0)
      }
      coordinator.stats.queryRetries.get() shouldBe 0L
      // The epochs stay until late writes are over
      eventually("the exchange objects to go")(s3.store.keys.forall(_.contains("/_epochs/")))
    }
  }

  // The names of the files that a worker of `launch(cluster, 2, name)` had written when it halted
  private def filesOfHalted(cluster: ServerCluster, name: String): Seq[String] =
    val written = "Halted after writing (\\S+\\.parquet)".r
    val port    = cluster.cluster.get.boundPort
    (1 to 2).flatMap { i =>
      val log = File(logDir, s"worker-${port}-${name}${i}.log").toPath
      written.findAllMatchIn(java.nio.file.Files.readString(log)).map(_.group(1).split('/').last)
    }

  private def namesUnder(dir: java.nio.file.Path): Set[String] =
    val s = java.nio.file.Files.walk(dir)
    try s.iterator().asScala.map(_.getFileName.toString).filter(_.endsWith(".parquet")).toSet
    finally s.close()

  // Each target: a statement before the writes, its name, and the options of `save to`
  Seq[(String, java.nio.file.Path => (Option[String], String, String))](
    "a folder"         -> (d => (None, s"'${d}/t/'", " with format: 'parquet'")),
    "an L-Store table" -> (d => (Some(s"create database '${d}/db' as w"), "w.main.t", "")),
    "an Iceberg table" -> (_ => (None, "items", ""))
  ).foreach { (name, targetIn) =>
    test(s"should write each row to ${name} once when a worker is killed in a durable write") {
      val dir = java.nio.file.Files.createTempDirectory("wvlet-server-killed-write").toRealPath()
      val (setup, target, saveOptions) = targetIn(dir)
      val rows                         =
        s"""from '${lineitem}' as l
           |join '${orders}' as o on l.l_orderkey = o.o_orderkey
           |group by o.o_custkey agg l.l_quantity.sum as q, _.count as n""".stripMargin
      withExchange(Duration.Zero, warehouseProfile(dir)) { (service, cluster, s3) =>
        val coordinator = cluster.cluster.get.coordinator
        val access      = FakeS3Server.environment()
        val local       = Some("local")
        setup.foreach(q => run(service, q).errors shouldBe Nil)
        run(service, "use device local", local).errors shouldBe Nil

        def write(statement: String): QueryDetail =
          val d = run(service, s"${rows}\n${statement}")
          d.errors shouldBe Nil
          d.enginePlans
            .exists { p =>
              p.contains("Runs on the cluster") && p.contains("durability durable")
            } shouldBe true
          coordinator.stats.resultRows.get() shouldBe 0L
          d

        // Off the cluster, whose surviving worker halts at that task of any query
        def shouldHoldRows(times: Int): Unit =
          def resultRows(q: String): Long =
            val d = run(service, q, local)
            d.errors shouldBe Nil
            d.summary.resultRows.get
          val all = rows + s"\nconcat { ${rows} }" * (times - 1)
          resultRows(rows) > 0 shouldBe true
          resultRows(s"from { ${all} }\nexcept all { from ${target} }") shouldBe 0L
          resultRows(s"from ${target}\nexcept all { ${all} }") shouldBe 0L

        val first = launch(cluster, 2, environment = access)
        val whole =
          try
            eventually("two workers")(coordinator.liveWorkers == 2)
            write(s"save to ${target}${saveOptions}")
          finally
            first.foreach(_.stop())
        shouldHoldRows(1)
        eventually("no live worker")(coordinator.liveWorkers == 0)
        val stages = whole.clusterQueries.head.stages
        val inner  = stages.filter(_.inputs.nonEmpty)
        // The writing stage is the last one
        inner.size >= 2 shouldBe true
        inner.last.id shouldBe stages.last.id
        // As a task of each stage starts, and once one has written its files
        (inner.map(s => s"${s.id}.0") :+ s"${inner.last.id}.0:written")
          .zipWithIndex
          .foreach { (haltOn, i) =>
            val lost    = coordinator.stats.lostWorkers.get()
            val workers = launch(
              cluster,
              2,
              name = s"write${i}-",
              environment = access,
              haltOnTask = Some(haltOn)
            )
            try
              eventually("two workers")(coordinator.liveWorkers == 2)
              val d = write(s"append to ${target}")
              d.clusterQueries.map(_.attempt) shouldBe Seq(1)
              workers.count(_.isAlive) shouldBe 1
              coordinator.stats.lostWorkers.get() shouldBe lost + 1
              shouldHoldRows(i + 2)
              // The coordinator deletes the files of the dead attempt when the write ends
              val leftover = filesOfHalted(cluster, s"write${i}-")
              leftover.nonEmpty shouldBe haltOn.endsWith(":written")
              val stored = namesUnder(dir)
              stored.nonEmpty shouldBe true
              leftover.filter(stored.contains) shouldBe Nil
            finally
              workers.foreach(_.stop())
            eventually("no live worker")(coordinator.liveWorkers == 0)
          }
        coordinator.stats.queryRetries.get() shouldBe 0L
        eventually("the exchange objects to go")(s3.store.keys.forall(_.contains("/_epochs/")))
      }
    }
  }

  test("should keep the exchanges of long queries and writes, not of short ones, in the location") {
    val out = java.nio.file.Files.createTempDirectory("wvlet-server-durable-write").toRealPath()
    withExchange(10.minutes) { (service, cluster, s3) =>
      val workers = launch(cluster, 1, environment = FakeS3Server.environment())
      try
        eventually("a worker")(cluster.cluster.get.coordinator.liveWorkers == 1)
        s3.store.resetRequests()
        val d = run(service, join)
        d.errors shouldBe Nil
        d.enginePlans.head shouldContain "durability none"
        s3.store.requests.contains("putIfAbsent") shouldBe false
      finally
        workers.foreach(_.stop())
    }
    withExchange(Duration.Zero) { (service, cluster, _) =>
      val workers = launch(cluster, 1, environment = FakeS3Server.environment())
      try
        eventually("a worker")(cluster.cluster.get.coordinator.liveWorkers == 1)
        val d = run(service, s"from '${lineitem}'\nsave to '${out}/t/' with format: 'parquet'")
        d.errors shouldBe Nil
        d.enginePlans.head shouldContain "durability durable"
      finally
        workers.foreach(_.stop())
    }
  }

  test("should not start a worker that can't use the exchange location") {
    withExchange(10.minutes) { (_, cluster, _) =>
      val worker = launch(cluster, 1, "denied", FakeS3Server.environment(allowed = false)).head
      try
        eventually("the worker to exit")(!worker.isAlive)
        val log = java.nio.file.Files.readString(worker.log.toPath)
        log shouldContain "can't create objects under the cluster's exchange location"
        log shouldContain "AccessDenied"
        cluster.cluster.get.coordinator.liveWorkers shouldBe 0
      finally
        worker.stop()
    }
  }

  test("should write folders and L-Store tables on the workers, and say why others are not") {
    val out = java.nio.file.Files.createTempDirectory("wvlet-server-cluster-write").toRealPath()
    withServer(Some(ExecutionMode.Distributed)) { (service, cluster) =>
      val workers = launch(cluster, 2)
      try
        val coordinator = cluster.cluster.get.coordinator
        eventually("two workers")(coordinator.liveWorkers == 2)
        val rows = s"from '${lineitem}' select l_orderkey, l_quantity"
        val d    = run(service, s"${rows}\nsave to '${out}/t/' with format: 'parquet'")
        d.errors shouldBe Nil
        d.enginePlans.head shouldContain "Runs on the cluster"
        coordinator.stats.resultRows.get() shouldBe 0L
        val count = run(service, s"from '${out}/t' select _.count as n")
        count.errors shouldBe Nil
        run(service, s"create database '${out}/db' as w").errors shouldBe Nil
        val returned = coordinator.stats.resultRows.get()
        Seq("save to", "append to").foreach { write =>
          val t = run(service, s"${rows}\n${write} w.main.t")
          t.errors shouldBe Nil
          t.enginePlans.exists(_.contains("Runs on the cluster")) shouldBe true
        }
        coordinator.stats.resultRows.get() shouldBe returned
        val keyed = run(service, s"${rows}\nappend to w.main.t on l_orderkey")
        keyed
          .enginePlans
          .exists(
            _.contains("Runs on the local engine: workers don't delete or update rows")
          ) shouldBe true
        // A block's database is the first one it writes to, which this doesn't
        run(service, s"create database '${out}/db2' as w2").errors shouldBe Nil
        val block = run(
          service,
          s"""transaction {
             |  from [[1]] as t(x) save to w.main.t if not exists
             |  from [[1]] as t(x) save to w2.main.u
             |}""".stripMargin
        )
        block.errors shouldBe Nil
        val csv = run(service, s"${rows}\nsave to '${out}/t.csv'")
        csv.errors shouldBe Nil
        csv.enginePlans.head shouldContain
          "Runs on the local engine: workers write only L-Store and Iceberg tables, and folders of Parquet files"
      finally
        workers.foreach(_.stop())
      end try
    }
  }

  test("should save a query of the workers to S3 for a user with a grant to write") {
    val dir = java.nio.file.Files.createTempDirectory("wvlet-server-cluster-s3").toRealPath()
    def fileOf(name: String, text: String): Some[String] = Some(
      java.nio.file.Files.writeString(dir.resolve(name), text).toString
    )
    val s3     = FakeS3Server()
    val before = RemoteAccess.policy
    s3.store
      .put(
        ObjectUri("lake", "in/lineitem.parquet"),
        java.nio.file.Files.readAllBytes(java.nio.file.Path.of(lineitem))
      )
    val default = Profile.defaultWvletProfile
    val profile = default.copy(connectors =
      default
        .connectors
        .map(c =>
          c.copy(properties =
            c.properties ++
              Map(
                "s3Endpoint"  -> s3.url,
                "s3Region"    -> "us-east-1",
                "s3PathStyle" -> true,
                "s3Anonymous" -> true
              )
          )
        )
    )
    val config = WvletServerConfig(
      locations = fileOf(
        "locations.jsonc",
        """{"locations": {"in": {"path": "s3://lake/in/"}, "out": {"path": "s3://lake/out/"}}}"""
      ),
      accessPolicy = fileOf(
        "access.json",
        """{"grants": [{"privilege": "run_job", "on": "org acme", "to": "org acme"},
          |{"privilege": "read", "on": "location in", "to": "org acme"},
          |{"privilege": "write", "on": "location out", "to": "user wes"}]}""".stripMargin
      )
    )
    def save(service: QueryService, user: String): QueryDetail =
      val q =
        "from 's3://lake/in/lineitem.parquet' group by l_returnflag " +
          "agg l_quantity.sum.to_long as q order by l_returnflag save to 's3://lake/out/q.csv'"
      val id =
        service
          .enqueue(
            QueryRequest(query = q, querySelection = QuerySelection.All),
            Principal(user, org = Some("acme"))
          )
          .queryId
      eventually(s"query ${id}")(service.detail(id).summary.status.isFinished)
      service.detail(id)
    try
      withServerJobs(Some(ExecutionMode.Distributed), profile = profile, server = config) {
        (service, cluster, _) =>
          RemoteAccess.setProcessPolicy(config.remoteAccessPolicy)
          val workers = launch(cluster, 2)
          try
            val coordinator = cluster.cluster.get.coordinator
            eventually("two workers")(coordinator.liveWorkers == 2)
            save(service, "uma").errors.map(_.statusCode) shouldBe Seq(StatusCode.PERMISSION_DENIED)
            s3.store.head(ObjectUri("lake", "out/q.csv")) shouldBe None
            val d = save(service, "wes")
            d.errors shouldBe Nil
            d.enginePlans.head shouldContain "Runs on the cluster"
            coordinator.stats.resultRows.get() shouldBe 3L
            String(s3.store.get(ObjectUri("lake", "out/q.csv")), "UTF-8")
              .linesIterator
              .map(_.takeWhile(_ != ','))
              .toSeq shouldBe Seq("l_returnflag", "A", "N", "R")
          finally
            workers.foreach(_.stop())
      }
    finally
      RemoteAccess.setProcessPolicy(before)
      s3.close()
    end try
  }

  test("should write the Iceberg tables of a warehouse on the workers") {
    val dir     = java.nio.file.Files.createTempDirectory("wvlet-server-warehouse").toRealPath()
    val profile = warehouseProfile(dir)
    withServer(Some(ExecutionMode.Distributed), profile = profile) { (service, cluster) =>
      val workers = launch(cluster, 2)
      try
        val coordinator = cluster.cluster.get.coordinator
        eventually("two workers")(coordinator.liveWorkers == 2)
        val rows = s"from '${lineitem}' select l_orderkey, l_quantity, l_shipdate"
        Seq("save to", "append to").foreach { write =>
          val t = run(service, s"${rows}\n${write} items")
          t.errors shouldBe Nil
          t.enginePlans.exists(_.contains("Runs on the cluster")) shouldBe true
        }
        coordinator.stats.resultRows.get() shouldBe 0L
        java.nio.file.Files.isDirectory(dir.resolve("main/items/metadata")) shouldBe true
        // The table holds every row twice
        val check = run(
          service,
          s"""from '${lineitem}' select l_orderkey, l_quantity, l_shipdate
             |concat { from '${lineitem}' select l_orderkey, l_quantity, l_shipdate }
             |except all { from items }""".stripMargin
        )
        check.errors shouldBe Nil
        check.summary.resultRows shouldBe Some(0)
        // Workers read the table too, also after a commit of this server
        def total(factor: String) = run(
          service,
          s"""from items group by l_shipdate agg l_quantity.sum as q
             |except all {
             |  from '${lineitem}' group by l_shipdate agg (l_quantity * ${factor}).sum as q
             |}""".stripMargin
        )
        val twice = total("2")
        twice.errors shouldBe Nil
        twice.enginePlans.head shouldContain "Runs on the cluster"
        twice.enginePlans.head.contains("in part") shouldBe false
        twice.summary.resultRows shouldBe Some(0)
        run(service, s"${rows}\nappend to items").errors shouldBe Nil
        total("3").summary.resultRows shouldBe Some(0)
      finally
        workers.foreach(_.stop())
      end try
    }
  }

  test("should run queries on the worker processes that joined, and say so in query details") {
    withServerJobs(Some(ExecutionMode.Distributed)) { (service, cluster, jobs) =>
      val workers = launch(cluster, 2)
      try
        val coordinator = cluster.cluster.get.coordinator
        eventually("two workers")(coordinator.liveWorkers == 2)
        val here = run(service, s"use device local\n${query}", Some("local-usage"))
        here.errors shouldBe Nil
        val d = run(service, query)
        d.errors shouldBe Nil
        d.summary.status shouldBe QueryStatus.FINISHED
        d.summary.resultRows shouldBe Some(3)
        d.enginePlans.head shouldContain "Runs on the cluster"
        d.enginePlans.head shouldContain "Distributed["
        coordinator.stats.tasks.get() > 0 shouldBe true

        // The workers told what their tasks used, and the server's own engine reads as many rows
        val used = usages.of(d)
        used.engine shouldBe Some(QueryEngine.Cluster)
        used.outcome shouldBe QueryOutcome.FINISHED
        used.resources.cpuNanos.exists(_ > 0) shouldBe true
        used.resources.peakMemoryBytes.exists(_ > 0) shouldBe true
        used.exchangedBytes.exists(_ > 0) shouldBe true
        usages.of(here).engine shouldBe Some(QueryEngine.Local)
        usages.of(here).exchangedBytes shouldBe None
        usages.of(here).resources.inputRows shouldBe used.resources.inputRows

        val c = d.clusterQueries.head
        c.running shouldBe false
        c.stages.map(_.status).toSet shouldBe Set(ClusterTaskStatus.FINISHED)
        c.stages.last.outputRows shouldBe 3L
        (c.stages.head.outputBytes > 0) shouldBe true
        // The job history keeps the same stages after the server forgets the query
        eventually("the job history")(jobs.clusterQueries(d.summary.queryId).nonEmpty)
        jobs.clusterQueries(d.summary.queryId) shouldBe
          d.clusterQueries.map(_.withNotableTasks(QueryEvent.MaxNotableTasks))

        // What each worker's slot did, for the Cluster view
        def spans(from: Long, to: Long)  = coordinator.taskSpans(from, to)
        def activity(id: Option[String]) = service.clusterActivity(id, cluster.status, spans)
        val shown                        = activity(None)
        shown.query.map(_.queryId) shouldBe Some(d.summary.queryId)
        shown.spans.size shouldBe c.stages.map(_.tasks).sum
        shown.spans.forall(_.clusterQueryId == c.id) shouldBe true
        shown.spans.map(_.status).toSet shouldBe Set(ClusterTaskStatus.FINISHED)
        shown.spans.map(_.startedMillis).min >= shown.fromMillis shouldBe true
        shown.spans.flatMap(_.endedMillis).max <= shown.toMillis shouldBe true

        // Another user sees none of it, and only anonymous tasks next to their own query
        val other = Principal("someone-else")
        service.clusterActivity(None, cluster.status, spans, other).query shouldBe None
        intercept[WvletLangException] {
          service.clusterActivity(Some(d.summary.queryId), cluster.status, spans, other)
        }
        val theirs = service.enqueue(QueryRequest(query = query), other).queryId
        eventually("the other user's query")(service.detail(theirs).summary.status.isFinished)
        val mixed = service.clusterActivity(
          Some(theirs),
          cluster.status,
          // As if the first query's tasks ran at the same time
          (_, to) => spans(0, to).map(_.copy(endedMillis = Some(to))),
          other
        )
        mixed.recentQueries.map(_.queryId) shouldBe Seq(theirs)
        val hidden = mixed.spans.filter(_.clusterQueryId.isEmpty)
        hidden.size shouldBe shown.spans.size
        hidden.map(s => (s.stage, s.task)).toSet shouldBe Set((-1, -1))
        cluster.status.get.mode shouldBe "cluster"
        cluster.status.get.workers.count(_.live) shouldBe 2

        // Workers read the L-Store files of the version the server planned with
        val db = File(logDir, s"db-${System.nanoTime()}").getAbsolutePath
        val t  = run(
          service,
          s"""create database '${db}' as shop
             |from '${lineitem}' save to shop.main.items
             |from shop.main.items group by l_returnflag agg l_quantity.sum as q""".stripMargin
        )
        t.errors shouldBe Nil
        t.summary.status shouldBe QueryStatus.FINISHED
        t.enginePlans.last shouldContain "Runs on the cluster"

        // Inline rows exist only in the server
        val local = run(service, "from [[1], [2]] as t(x) select x.sum as s")
        local.summary.status shouldBe QueryStatus.FINISHED
      finally
        workers.foreach(_.stop())
      end try
    }
  }

  test("should fail queries that need a cluster without workers") {
    withServer(Some(ExecutionMode.Distributed)) { (service, _) =>
      val d = run(service, query)
      d.summary.status shouldBe QueryStatus.FAILED
      d.errors.head.message shouldContain "No cluster worker is connected"
    }
  }

  test("should stop a cancelled query on the cluster") {
    withServerJobs(Some(ExecutionMode.Distributed), noWorkerMillis = 60_000) {
      (service, cluster, jobs) =>
        val id    = service.enqueue(QueryRequest(query = query)).queryId
        val stats = cluster.cluster.get.coordinator.stats
        eventually("the query to reach the cluster")(stats.queries.get() == 1)
        eventually("its stages")(service.detail(id).clusterQueries.nonEmpty)
        val waiting = service.detail(id).clusterQueries.head
        waiting.running shouldBe true
        waiting.stages.head.status shouldBe ClusterTaskStatus.QUEUED
        (cluster.status.get.queuedTasks > 0) shouldBe true
        service.cancel(id)
        // The worker slot is held until the statement returns
        eventually("the query to stop")(service.stats.running == 0)
        service.detail(id).summary.status shouldBe QueryStatus.CANCELED
        eventually("the job history")(jobs.clusterQueries(id).nonEmpty)
        val stopped = jobs.clusterQueries(id).head
        stopped.running shouldBe false
        stopped.stages.map(_.status).toSet shouldBe Set(ClusterTaskStatus.STOPPED)
        stopped.stages.map(s => s.queuedTasks + s.runningTasks).sum shouldBe 0
    }
  }

  test("should keep queries on the server in auto mode without workers") {
    withServer(None) { (service, _) =>
      val d = run(service, query)
      d.summary.status shouldBe QueryStatus.FINISHED
      d.enginePlans.head shouldContain "Runs on the local engine"
      d.enginePlans.head shouldContain "no live worker"
      val features = usages.of(d).features.get
      features.inputBytes.exists(_ > 0) shouldBe true
      features.inputRows.exists(_ > 0) shouldBe true

      // The reason is the whole query's, not that of the subquery planned before it
      def bytes(q: String): Long =
        val plan = run(service, q).enginePlans.last
        "input (\\d+) bytes".r.findFirstMatchIn(plan).get.group(1).toLong
      val region = File("spec/tpch/data/region.parquet").getAbsolutePath
      val small  = s"from '${region}' select min(r_regionkey) as m"
      val whole  = s"from '${lineitem}' where l_orderkey > (${small}) select max(l_orderkey) as m"
      bytes(whole) > bytes(small) * 10 shouldBe true
    }
  }

  // Estimates by which every query belongs on the cluster, which is slower for small ones
  private def misjudging(l: ModeLearning)(c: ServerClusterConfig): ServerClusterConfig = c
    .withModes(
      ModeOptions()
        .withDistributeBytes(0)
        .withClusterStartMillis(0)
        .withLocalThreads(1)
        .withClusterThreads(1000)
        .withLearning(l)
    )

  // Adds a run like that of `usage` to the history of its query
  private def record(
      jobs: JobStore,
      usage: QueryUsage,
      engine: QueryEngine,
      wallMillis: Long
  ): Unit =
    val id  = s"recorded-${System.nanoTime()}"
    val now = Instant.now()
    val job = JobInfo(
      id,
      JobKind.QUERY,
      JobState.QUEUED,
      queue = "default",
      target = "local",
      attemptId = "a1",
      ownerUser = "admin",
      createdAt = now
    )
    val run = usage.copy(engines = Seq(engine), wallMillis = Some(wallMillis))
    jobs.write(
      Seq(
        JobWrite.Create(job),
        JobWrite.Start(id, "a1", now),
        JobWrite.Finish(id, "a1", JobState.FINISHED, now, usage = Some(run))
      )
    ) shouldBe Seq(true, true, true)

  Seq(ModeLearning.Trials, ModeLearning.Off).foreach { learning =>
    test(s"should run a repeated query where it is faster, with clusterLearning ${learning}") {
      withServerJobs(None, configure = misjudging(learning)) { (service, cluster, jobs) =>
        val workers = launch(cluster, 2)
        try
          eventually("two workers")(cluster.cluster.get.coordinator.liveWorkers == 2)
          def runOnce(q: String): QueryDetail =
            val d = run(service, q)
            d.errors shouldBe Nil
            eventually("the job history")(jobs.runOfJob(d.summary.queryId).isDefined)
            d
          def isLocal(d: QueryDetail)   = d.enginePlans.last.contains("Runs on the local engine")
          def isLearned(d: QueryDetail) = d.enginePlans.last.contains("learned")

          val first = runOnce(join)
          isLocal(first) shouldBe false
          val firstMillis = jobs.runOfJob(first.summary.queryId).flatMap(_.wallMillis).get
          // No trial for a query that has less than that to win
          val hasTrial = learning == ModeLearning.Trials && firstMillis >= 100
          val second   = runOnce(join)
          isLocal(second) shouldBe hasTrial
          second.enginePlans.last.contains("a trial run") shouldBe hasTrial
          // Other work on this machine changes the measured times, but not which of these is less
          (1 to 3).foreach { _ =>
            record(jobs, usages.of(first), QueryEngine.Cluster, wallMillis = 60_000)
            record(jobs, usages.of(first), QueryEngine.Local, wallMillis = 100)
          }
          val later = (1 to 3).map(_ => runOnce(join))
          // To explain it isn't a run
          val explained = run(service, s"explain ${join}")
          explained.errors shouldBe Nil
          jobs.runOfJob(explained.summary.queryId) shouldBe None
          if learning == ModeLearning.Off then
            later.exists(isLocal) shouldBe false
            (first +: second +: later).exists(isLearned) shouldBe false
          else
            later.forall(isLocal) shouldBe true
            later.last.enginePlans.last shouldContain "learned: local: faster in past runs"
        finally
          workers.foreach(_.stop())
        end try
      }
    }
  }

  test("should let a session choose where its queries run") {
    withServer(None) { (service, _) =>
      val a = Some("session-a")
      val b = Some("session-b")
      run(service, "use device cluster", a).summary.status shouldBe QueryStatus.FINISHED
      // No worker joined, so only a query sent to the cluster fails
      run(service, query, a).errors.head.message shouldContain "No cluster worker is connected"
      run(service, query, b).summary.status shouldBe QueryStatus.FINISHED

      run(service, "use device local", a)
      val local = run(service, query, a)
      local.summary.status shouldBe QueryStatus.FINISHED
      local.enginePlans.head shouldContain "(forced)"
    }
    withServer(Some(ExecutionMode.Distributed)) { (service, _) =>
      val d = run(service, s"use device auto\n${query}")
      d.errors.map(_.message) shouldBe Nil
      d.summary.status shouldBe QueryStatus.FINISHED
    }
  }

  private val admin = RequestAttributes.empty.updated(Authenticator.identity, Principal.admin)

  private val queues =
    """{
      |  "queues": {"here": {"target": "local"}, "there": {"target": "cluster"}},
      |  "selectors": [
      |    {"clientTag": "here", "queue": "here"},
      |    {"clientTag": "there", "queue": "there"},
      |    {"kind": "flow_run", "queue": "there"}
      |  ]
      |}""".stripMargin

  // A server whose work folder has a flow, and the queues above
  private def withQueues[A](
      cluster: Boolean,
      configure: ServerClusterConfig => ServerClusterConfig = identity
  )(f: Session => A): A =
    val work = java.nio.file.Files.createTempDirectory("wvlet-server-queues").toRealPath()
    java
      .nio
      .file
      .Files
      .writeString(
        work.resolve("nightly.wv"),
        s"flow nightly = {\n  stage counts = {\n    ${query}\n  }\n}\n"
      )
    val file   = java.nio.file.Files.writeString(work.resolve("queues.jsonc"), queues)
    val config =
      Option.when(cluster)(
        configure(
          ServerClusterConfig("127.0.0.1", 0, ClusterToken(token)).withOptions(
            ClusterOptions().withLiveSizing(true).withNoWorkerMillis(300)
          )
        )
      )
    WvletServer
      .testDesign(WvletServerConfig(workDir = work.toString, queues = Some(file.toString)))
      // Stage tables in L-Store, as those of a deployed project: workers can't write in-memory ones
      .bindInstance[Profile](Profile.defaultWvletProfile.withDefaultLStore(s"${work}/lstore"))
      .bindInstance[ServerCluster](ServerCluster(config))
      .onShutdown(_.close())
      .withSession(f)

  test("should run the jobs of a queue where its target says") {
    withQueues(cluster = true) { session =>
      val service = session.build[QueryService]
      val jobs    = session.build[JobStore]
      val cluster = session.build[ServerCluster]
      cluster.start()
      def submitTo(tag: String, q: String, session: String = "s") =
        service
          .enqueue(
            QueryRequest(
              query = q,
              querySelection = QuerySelection.All,
              sessionId = Some(session),
              clientTag = Some(tag)
            )
          )
          .queryId
      def runIn(tag: String, q: String) =
        val id = submitTo(tag, q)
        eventually(s"query ${id}")(service.detail(id).summary.status.isFinished)
        service.detail(id)
      def targetOf(d: QueryDetail) =
        eventually("its job")(jobs.get(d.summary.queryId).exists(_.state.isFinished))
        jobs.get(d.summary.queryId).get.target

      // A job of the cluster waits for its first worker, longer than a query without one may take
      val early = submitTo("there", query, session = "early")
      runIn("here", query).errors shouldBe Nil
      Thread.sleep(1000)
      service.admission.waitingReason(early) shouldBe Some("the cluster has no live worker")

      val workers = launch(cluster, 2)
      try
        val coordinator = cluster.cluster.get.coordinator
        eventually("two workers")(coordinator.liveWorkers == 2)
        eventually("the early query")(service.detail(early).summary.status.isFinished)
        service.detail(early).errors shouldBe Nil
        // Too small for the cluster by its size
        runIn("other", query).enginePlans.head shouldContain "Runs on the local engine"
        val there = runIn("there", query)
        there.errors shouldBe Nil
        there.enginePlans.head shouldContain "Runs on the cluster"
        there.enginePlans.head shouldContain "the target of queue 'there' is cluster"
        targetOf(there) shouldBe "cluster"

        // The queue wins over the session's choice, which stays for the other queues
        runIn("here", "use device cluster").errors shouldBe Nil
        val here = runIn("here", query)
        here.enginePlans.head shouldContain "Runs on the local engine"
        here.enginePlans.head shouldContain "the target of queue 'here' is local"
        targetOf(here) shouldBe "local"
        runIn("other", query).enginePlans.head shouldContain "Runs on the cluster"
        runIn("other", "use device local").errors shouldBe Nil
        runIn("there", query).enginePlans.head shouldContain "Runs on the cluster"

        // Stages follow the queue of their run
        val before = coordinator.stats.queries.get()
        val run    = session.build[FlowApi].startRun(FlowStartRequest("nightly"), admin)
        eventually("the run")(jobs.get(run.runId).exists(_.state.isFinished))
        val job = jobs.get(run.runId).get
        (job.state, job.queue, job.target) shouldBe (JobState.FINISHED, "there", "cluster")
        (coordinator.stats.queries.get() > before) shouldBe true
      finally
        workers.foreach(_.stop())
      end try
    }
  }

  test("should refuse a queue that targets the cluster on a server without one") {
    val e = intercept[Exception](withQueues(cluster = false)(_.build[QueryService]))
    Iterator
      .iterate[Throwable](e)(_.getCause)
      .takeWhile(_ != null)
      .map(_.getMessage)
      .mkString(" ") shouldContain "The target of queue 'there' is the cluster"
  }

  test("should need a token and a known mode") {
    val c = WvletServerConfig(clusterPort = Some(0))
    intercept[WvletLangException](c.serverClusterConfig(None)).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException] {
      c.copy(clusterMode = "remote").serverClusterConfig(Some(ClusterToken(token)))
    }.getMessage shouldContain "auto, local, or cluster"
    c.copy(clusterMode = "cluster")
      .serverClusterConfig(Some(ClusterToken(token)))
      .flatMap(_.mode) shouldBe Some(ExecutionMode.Distributed)
    // The limit of a query in the server's process isn't one for all workers
    val limited =
      c.copy(maxQueryMemory = Some("2GB"), clusterMaxQueryMemory = Some("64GB"))
        .serverClusterConfig(Some(ClusterToken(token)))
        .get
        .options
    limited.queryMemoryBytes shouldBe Some(64L << 30)
    limited.lowMemoryKillMillis shouldBe Some(5_000L)
    val unlimited =
      c.copy(maxQueryMemory = Some("2GB"), lowMemoryKillerDelay = Some("off"))
        .serverClusterConfig(Some(ClusterToken(token)))
        .get
        .options
    unlimited.queryMemoryBytes shouldBe None
    unlimited.lowMemoryKillMillis shouldBe None
    WvletServerConfig().serverClusterConfig(None) shouldBe None

    val exchange = c.copy(clusterExchange = Some("s3://bucket/exchange"))
    val durable  = exchange.serverClusterConfig(Some(ClusterToken(token))).get
    durable.exchange.map(_.root) shouldBe Some("s3://bucket/exchange")
    durable.modeOptions.durableMillis shouldBe 3_600_000.0
    Seq(
      exchange.copy(clusterPort = None)                -> "--cluster-port",
      exchange.copy(allowRemote = Seq("s3://bucket/")) ->
        "overlaps s3://bucket/, a prefix of --allow-remote",
      exchange.copy(duckdbExternalAccess = true)                -> "--duckdb-external-access",
      exchange.copy(jobLog = Some("s3://bucket/exchange/jobs")) -> "overlaps jobLog",
      c.copy(clusterExchange = Some("/data/exchange"))          -> "s3://"
    ).foreach { (config, message) =>
      val e = intercept[WvletLangException] {
        config.serverClusterConfig(Some(ClusterToken(token)))
      }
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain message
    }
    c.serverClusterConfig(Some(ClusterToken(token))).get.toString.contains(token) shouldBe false
  }

  // Workers on this machine that the server starts itself
  private def selfScaling(max: Int, idleMillis: Long)(c: ServerClusterConfig): ServerClusterConfig =
    c.withWorkers(
      ServerWorkersConfig(
        ScalingPolicy(maxWorkers = max, idleMillis = idleMillis),
        s"target/server-cluster/auto-${System.nanoTime()}",
        heapBytes = Some(512L << 20)
      )
    )

  private def failingWorkers(c: ServerClusterConfig): ServerClusterConfig =
    val starter =
      new WorkerStarter:
        val slots                            = 1
        val threads                          = 1
        def start(id: String): StartedWorker = throw java.io.IOException("no such command")
    selfScaling(1, 0)(c).copy(workers =
      selfScaling(1, 0)(c)
        .workers
        .map(_.withStarter(_ => starter).withTimes(ScalerTimes(retryMillis = 300)))
    )

  test("should start workers for a query, tell that it waits for them, and stop them") {
    withServerJobs(Some(ExecutionMode.Distributed), configure = selfScaling(2, 500)) {
      (service, cluster, jobs) =>
        val coordinator = cluster.cluster.get.coordinator
        coordinator.liveWorkers shouldBe 0
        val id =
          service.enqueue(QueryRequest(query = query, querySelection = QuerySelection.All)).queryId
        eventually("the reason it waits")(
          service.workerWaitOf(id).contains("a cluster worker is starting") ||
            service.detail(id).summary.status.isFinished
        )
        service.detail(id).summary.status shouldBe QueryStatus.RUNNING
        eventually("a wanted worker")(cluster.status.flatMap(_.scaling).exists(_.wanted == 1))
        eventually("the query")(service.detail(id).summary.status.isFinished)
        val d = service.detail(id)
        d.errors shouldBe Nil
        d.enginePlans.head shouldContain "Runs on the cluster"
        service.workerWaitOf(id) shouldBe None
        // The start of a worker process isn't time that the query took
        usages.of(d).queuedMillis.exists(_ > 200) shouldBe true
        eventually("no worker")(coordinator.liveWorkers == 0)
        coordinator.stats.lostWorkers.get() shouldBe 0L
        coordinator.stats.queryRetries.get() shouldBe 0L
    }
  }

  test("should fail queries and queued jobs when no worker can be started") {
    withServerJobs(Some(ExecutionMode.Distributed), configure = failingWorkers) { (service, _, _) =>
      val d = run(service, query)
      d.summary.status shouldBe QueryStatus.FAILED
      d.errors.mkString shouldContain "couldn't start one"
    }
    withQueues(cluster = true, configure = failingWorkers) { session =>
      val service = session.build[QueryService]
      session.build[ServerCluster].start()
      val id =
        service
          .enqueue(
            QueryRequest(
              query = query,
              querySelection = QuerySelection.All,
              clientTag = Some("there")
            )
          )
          .queryId
      service.admission.waitingReason(id) shouldBe Some("a cluster worker is starting")
      eventually("the job to fail")(service.detail(id).summary.status.isFinished)
      service.detail(id).errors.mkString shouldContain "couldn't start one"
    }
  }

  test("should start workers for the jobs and flow stages of a queue") {
    withQueues(cluster = true, configure = selfScaling(2, 60_000)) { session =>
      val service = session.build[QueryService]
      val cluster = session.build[ServerCluster]
      cluster.start()
      val ids = (1 to 3).map { i =>
        service
          .enqueue(
            QueryRequest(
              query = query,
              querySelection = QuerySelection.All,
              sessionId = Some(s"s${i}"),
              clientTag = Some("there")
            )
          )
          .queryId
      }
      service.admission.waitingReason(ids.head) shouldBe Some("a cluster worker is starting")
      // One for each job, up to the maximum
      eventually("two wanted workers")(cluster.status.flatMap(_.scaling).exists(_.wanted == 2))
      ids.foreach { id =>
        eventually(s"job ${id}")(service.detail(id).summary.status.isFinished)
        service.detail(id).errors shouldBe Nil
      }
    }
  }

  test("should read the options of the workers that the server starts") {
    val c = WvletServerConfig(clusterPort = Some(0), clusterWorkers = Some("1-8"))
    def workersOf(c: WvletServerConfig) =
      c.serverClusterConfig(Some(ClusterToken(token))).flatMap(_.workers).get
    workersOf(c).policy shouldBe ScalingPolicy(maxWorkers = 8, minWorkers = 1)
    workersOf(c.copy(clusterWorkers = Some("4"))).policy shouldBe ScalingPolicy(maxWorkers = 4)
    val set = workersOf(c.copy(clusterWorkerIdle = Some("30s"), clusterWorkerMemory = Some("2GB")))
    set.policy.idleMillis shouldBe 30_000L
    set.heapBytes shouldBe Some(2L << 30)
    Seq(
      c.copy(clusterPort = None)                                    -> "--cluster-port",
      c.copy(clusterWorkers = None, clusterWorkerIdle = Some("1m")) -> "need --cluster-workers",
      c.copy(clusterWorkers = Some("0"))                            -> "Invalid --cluster-workers",
      c.copy(clusterWorkers = Some("4-1"))                          -> "Invalid --cluster-workers",
      c.copy(clusterWorkers = Some("many"))                         -> "Invalid --cluster-workers",
      c.copy(clusterWorkerIdle = Some("long"))                      -> "Invalid clusterWorkerIdle"
    ).foreach { (config, message) =>
      intercept[WvletLangException] {
        config.serverClusterConfig(Some(ClusterToken(token)))
      }.getMessage shouldContain message
    }
  }

  test("should read the launcher of the workers, and check that they reach the cluster") {
    val file = File("target/server-cluster/launcher.json")
    file.getParentFile.mkdirs()
    java
      .nio
      .file
      .Files
      .writeString(
        file.toPath,
        """{"launcher": "ecs", "region": "us-east-1", "cluster": "c", "taskDefinition": "w",
          "container": "wvlet", "subnets": ["subnet-1"], "cpus": 4,
          "coordinator": "http://10.0.1.5:9091", "launchTimeoutSeconds": 240}"""
      )
    val c = WvletServerConfig(
      clusterPort = Some(9091),
      clusterHost = "0.0.0.0",
      clusterWorkers = Some("0-8"),
      clusterWorkerLauncher = Some(file.getPath)
    )
    val workers = c.serverClusterConfig(Some(ClusterToken(token)), None).flatMap(_.workers).get
    workers.starter.isDefined shouldBe true
    workers.times.startTimeoutMillis shouldBe 240_000L
    def errorOf(c: WvletServerConfig, tls: Option[ClusterTlsConfig] = None) =
      intercept[WvletLangException](c.serverClusterConfig(Some(ClusterToken(token)), tls))
        .getMessage
    errorOf(c.copy(clusterWorkers = None)) shouldContain "needs --cluster-workers"
    // A server without a cluster doesn't read its TLS settings, which may be incomplete
    WvletServerConfig().serverClusterConfig(None, fail("not needed")) shouldBe None
    errorOf(c.copy(clusterWorkerMemory = Some("2GB"))) shouldContain "The task definition sets"
    errorOf(c.copy(clusterHost = "127.0.0.1")) shouldContain "can't reach clusterHost 127.0.0.1"
    errorOf(c.copy(clusterWorkerLauncher = Some("no.json"))) shouldContain "not found: no.json"
    errorOf(c, Some(ClusterTlsConfig("cert.pem", "key.pem"))) shouldContain "speaks https"
  }

end WvletServerClusterTest
