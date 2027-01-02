package wvlet.lang.server

import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.query.QueryDetail
import wvlet.lang.api.v1.query.QueryDetailRequest
import wvlet.lang.api.v1.query.QueryListRequest
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.compiler.WvletHome
import wvlet.lang.engine.catalog.IcebergWarehouse
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.distributed.ClusterToken
import wvlet.lang.engine.distributed.ClusterWorkerConfig
import wvlet.lang.engine.distributed.LaunchedWorker
import wvlet.lang.engine.distributed.QueryJournal
import wvlet.lang.engine.distributed.WorkerLauncher
import wvlet.lang.runner.connector.WvletStatementClient
import wvlet.lang.test.Eventually
import wvlet.uni.cli.launcher.Launcher
import wvlet.uni.cli.launcher.command
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

import java.io.File
import java.net.ServerSocket
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

object DurableServerMain:
  def main(args: Array[String]): Unit = Launcher.of[DurableServerMain].execute(args)

/** `wvlet server start` with every cluster query durable, not only those of 1 hour or longer */
class DurableServerMain(options: WvletServerOptions):
  @command(description = "Start the server", isDefault = true)
  def server(): Unit =
    val config = ServerFiles.ofUser().load(options)
    WvletServer.run(
      config,
      _.bindInstance[ServerCluster](
          ServerCluster(config.serverClusterConfig().map(_.withDurableAfter(0.seconds)))
        )
        .onShutdown(_.close())
    )

/** Durable queries of a server process that is stopped in the middle of them and started again */
class DurableRestartTest extends UniTest with Eventually:
  private val lineitem           = File("spec/tpch/data/lineitem.parquet").getAbsoluteFile.toPath
  private val orders             = File("spec/tpch/data/orders.parquet").getAbsoluteFile.toPath
  private val token              = "durable-restart-token"
  private val (alice, bob, root) = ("alice-key", "bob-key", "root-key")

  private def freePorts(n: Int): Seq[Int] =
    val sockets = Seq.fill(n)(ServerSocket(0))
    try sockets.map(_.getLocalPort)
    finally sockets.foreach(_.close())

  /**
    * A server and two workers as processes, over the exchange location `s3` serves. Tables are in a
    * warehouse of the kind `storage` (a property of the connector). With `stateInBucket`, the
    * server can [[moveToNewHost]]
    */
  private class Site(storage: String, stateInBucket: Boolean) extends AutoCloseable:
    val dir: Path = Files.createTempDirectory("wvlet-restart").toRealPath()
    // The disk of the server's host
    private var host: Path = dir.resolve("host-1")
    val s3: FakeS3Server   = FakeS3Server()
    // After the store, which takes a free port too
    val Seq(port, clusterPort)  = freePorts(2)
    private var server: Process = null
    private var workers         = Seq.empty[LaunchedWorker]

    private def write(name: String, content: String): String =
      val p = host.resolve(name)
      Files.createDirectories(p.getParent)
      Files.writeString(p, content).toString

    write(
      "home/.wvlet/server/api-keys.json",
      ServerTestUsers.apiKeys(
        ServerTestUsers.apiKey(alice, "alice"),
        ServerTestUsers.apiKey(bob, "bob"),
        ServerTestUsers.apiKey(root, "root", admin = true)
      )
    )

    /** Let alice read these tables, and nobody else any. She may create tables if `creates` */
    def grantAlice(tables: Seq[String], creates: Boolean = false): Unit = write(
      "home/.wvlet/server/access.json",
      (
        Seq("run_job on org acme", "usage on catalog wvlet", "usage on schema wvlet.main").map {
          case s"${privilege} on ${obj}" =>
            s"""{"privilege": "${privilege}", "on": "${obj}", "to": "org acme"}"""
        } ++
          tables.map(t =>
            s"""{"privilege": "read", "on": "table wvlet.main.${t}", "to": "user alice"}"""
          ) ++
          Option.when(creates)(
            """{"privilege": "create", "on": "schema wvlet.main", "to": "user alice"}"""
          )
      ).mkString("""{"grants": [""", ",", "]}")
    )

    grantAlice(Seq("items", "orders"))
    write(
      "home/.wvlet/server/server.jsonc",
      s"""{"clusterMode": "cluster", "clusterExchange": "s3://restart-test/exchange"${
          if stateInBucket then
            """, "stateStore": "s3://restart-test/state""""
          else
            ""
        }}"""
    )

    write(
      "home/.wvlet/profiles.json",
      s"""{"profiles": [{"name": "local", "connectors": [
         |  {"name": "wvlet", "type": "wvlet", "catalog": "wvlet", "schema": "main",
         |   "properties": {"tables": {"items": "${lineitem}", "orders": "${orders}"},
         |                  "${storage}": "${dir}/warehouse"}}]}]}""".stripMargin
    )

    private val serverLog = dir.resolve("server.log").toFile

    /**
      * Lose the stopped server's disk. The next one starts on another, with the operator's settings
      */
    def moveToNewHost(): Unit =
      if server.isAlive then
        fail("The server still runs")
      val lost = host
      host = dir.resolve("host-2")
      Seq("server/api-keys.json", "server/access.json", "server/server.jsonc", "profiles.json")
        .map(f => s"home/.wvlet/${f}")
        .foreach(f => write(f, Files.readString(lost.resolve(f))))
      IO.deleteRecursively(lost.toString)

    def startServer(): Unit =
      val jvm = ProcessHandle.current().info().command().get()
      val pb  = ProcessBuilder(
        jvm,
        "-Xmx1g",
        s"-Duser.home=${host}/home",
        "-cp",
        WorkerLauncher.LocalProcess.currentClasspath,
        "wvlet.lang.server.DurableServerMain",
        "-w",
        host.resolve("work").toString,
        "--profile",
        "local",
        "--port",
        port.toString,
        "--cluster-port",
        clusterPort.toString
      ).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(serverLog))
      Files.createDirectories(host.resolve("work"))
      environment.foreach((k, v) => pb.environment().put(k, v))
      pb.environment().put(ClusterToken.Env, token)
      pb.environment().put(WvletHome.EnvName, s"${host}/home/.wvlet")
      server = pb.start()
      eventually(s"the server; see ${serverLog}") {
        if !server.isAlive then
          fail(s"The server exited:\n${Files.readString(serverLog.toPath).takeRight(3000)}")
        try
          rpc(root)(_.FrontendApi.listQueries(QueryListRequest()))
          true
        catch
          case scala.util.control.NonFatal(_) =>
            false
      }

    end startServer

    private def environment =
      FakeS3Server.environment() ++
        Map("AWS_ENDPOINT_URL" -> s3.url, "AWS_ENDPOINT_URL_S3" -> s3.url)

    def startWorkers(): Unit =
      workers = (1 to 2).map { i =>
        val c = ClusterWorkerConfig(s"http://127.0.0.1:${clusterPort}")
          .withId(s"restart-w${i}")
          .withHost("127.0.0.1")
          .withAdvertisedHost("127.0.0.1")
          .withSlots(1)
          .withSpoolDir(dir.resolve(s"spool-${i}").toString)
        WorkerLauncher
          .LocalProcess(jvmOptions = Seq("-Xmx512m"), environment = environment)
          .launch(c, token, dir.resolve(s"worker-${i}.log").toFile)
      }

    /** SIGKILL, or SIGTERM as an operator restarts it */
    def stopServer(kill: Boolean): Unit =
      if kill then
        server.destroyForcibly()
      else
        server.destroy()
      if !server.waitFor(60, TimeUnit.SECONDS) then
        fail("The server didn't stop")

    def rpc[A](key: String)(f: FrontendRPC.RPCSyncClient => A): A =
      ServerTestUsers.withRpc(s"http://localhost:${port}", Some(key))(f)

    def client(key: String): WvletStatementClient = WvletStatementClient(
      s"http://localhost:${port}",
      token = Some(key)
    )

    def submit(key: String, query: String): String =
      rpc(key)(
        _.FrontendApi
          .submitQuery(QueryRequest(query = query, querySelection = QuerySelection.All))
          .queryId
      )

    def detail(key: String, id: String): QueryDetail =
      rpc(key)(_.FrontendApi.getQueryDetail(QueryDetailRequest(id)))

    def job(key: String, id: String): JobInfo = rpc(key)(_.JobApi.getJob(JobRequest(id)))

    // The server's log, and where its queries ran
    def diagnostics: String =
      val queries = rpc(root)(_.FrontendApi.listQueries(QueryListRequest()).queries.map(_.queryId))
        .map(detail(root, _))
      s"${logTail}\n${queries
          .map(d => s"${d.summary}\n${d.enginePlans.mkString("\n")}\n${d.errors}")
          .mkString("\n\n")}"

    private def logTail: String = Files.readString(serverLog.toPath).takeRight(6000)

    def exchangeKeys: Seq[String] =
      s3.store.keys.filter(_.startsWith("s3://restart-test/exchange/")).toSeq

    override def close(): Unit =
      if server != null then
        server.destroyForcibly().waitFor()
      workers.foreach(_.stop())
      s3.close()
      IO.deleteRecursively(dir.toString)

  end Site

  /**
    * Holds back the commits of tasks, or other claims whose object ends with `held`, after the
    * first `free` ones, so that a query stops there
    */
  private class CommitGate(s3: FakeS3Server, free: Int, claim: String = "/_commit"):
    private val seen                               = AtomicInteger()
    private val held                               = CountDownLatch(1)
    private val opened                             = CountDownLatch(1)
    val committed                                  = ConcurrentLinkedQueue[String]()
    private def isCommit(op: String, u: ObjectUri) = op == "putIfAbsent" && u.key.endsWith(claim)

    s3.store.beforeRequest =
      (op, uri) =>
        if isCommit(op, uri) then
          if seen.incrementAndGet() > free then
            held.countDown()
            opened.await(120, TimeUnit.SECONDS)
          else
            committed.add(uri.key)

    def awaitHeld(): Unit =
      if !held.await(60, TimeUnit.SECONDS) then
        fail(s"The query never reached the gate: ${seen.get()} tasks committed")

    def open(): Unit =
      s3.store.beforeRequest = (_, _) => ()
      opened.countDown()

  end CommitGate

  private val join =
    """from items as l
      |join orders as o on l.l_orderkey = o.o_orderkey
      |group by o.o_orderpriority agg l.l_quantity.sum as q, _.count as n
      |order by o_orderpriority""".stripMargin

  private def withSite[A](
      f: Site => A,
      storage: String = "warehouse",
      stateInBucket: Boolean = false
  ): A =
    val site = Site(storage, stateInBucket)
    try
      site.startServer()
      site.startWorkers()
      f(site)
    catch
      case e: Throwable =>
        warn(s"The server's log:\n${scala.util.Try(site.diagnostics)}")
        throw e
    finally
      site.close()

  // What stays of ended queries until late writes are over: their epochs
  private def onlyEpochs(keys: Seq[String]): Boolean = keys.forall(_.contains("/_epochs/"))

  test("should give the rows to who asked for them after a restart, without repeating tasks") {
    withSite { site =>
      val client   = site.client(alice)
      val expected =
        val r = client.execute(join)
        try r.rows.toList
        finally r.close()
      expected.size shouldBe 5
      eventually("the exchange of the first query to go")(onlyEpochs(site.exchangeKeys))
      Seq(true, false).foreach { kill =>
        val before = site.exchangeKeys.toSet
        val gate   = CommitGate(site.s3, free = 1)
        val r      = client.execute(join)
        val rows   = CompletableFuture.supplyAsync(() => r.rows.toList)
        gate.awaitHeld()
        site.stopServer(kill)
        val written = ConcurrentLinkedQueue[String]()
        site.s3.store.afterWrite = (_, uri) => written.add(uri.key)
        rows.isDone shouldBe false
        gate.open()
        site.startServer()
        rows.get(90, TimeUnit.SECONDS) shouldBe expected
        val d = site.detail(alice, r.queryId)
        d.summary.status shouldBe QueryStatus.FINISHED
        d.summary.user shouldBe Some("alice")
        eventually("the job history")(site.job(alice, r.queryId).state == JobState.FINISHED)
        d.enginePlans.head shouldContain "Resumed["
        // The epoch of the killed server, of the new one, and the end
        val epochs = site
          .exchangeKeys
          .filterNot(before)
          .filter(_.contains("/_epochs/"))
          .groupBy(_.split("/_epochs/").head)
        epochs.values.map(_.size).toSeq shouldBe Seq(3)
        // The new server's attempts are of the next epoch, and none of the task that committed
        def attempts(task: String) = written
          .asScala
          .filter(_.startsWith(task))
          .flatMap(_.stripPrefix(task).split('/').head.toIntOption)
        val done = gate.committed.asScala.toSeq.map(_.stripSuffix("_commit"))
        done.size shouldBe 1
        attempts(done.head).filter(_ >= QueryJournal.AttemptsPerEpoch).toSeq shouldBe Nil
        written.asScala.exists(_.contains(s"/${QueryJournal.AttemptsPerEpoch + 1}/")) shouldBe true
        val stages = d.clusterQueries.head.stages
        stages.map(_.tasks).sum > 1 shouldBe true
        intercept[Exception](site.detail(bob, r.queryId)).getMessage shouldContain "not found"
        r.close()
        eventually("the exchange to go")(onlyEpochs(site.exchangeKeys))
      }
      client.close()
    }
  }

  test("should go on with a query and a write on a new host after the server's host was lost") {
    // Holds `submit`'s query after a task, and starts a server with an empty disk in its place.
    // Returns the query's id, after checking that the tasks that committed didn't run again
    def loseHostIn(site: Site)(submit: => String)(result: String => Unit): String =
      eventually("the exchange to go")(onlyEpochs(site.exchangeKeys))
      val gate = CommitGate(site.s3, free = 1)
      val id   = submit
      gate.awaitHeld()
      site.stopServer(kill = true)
      val lostAt = System.nanoTime()
      def since  = s"${(System.nanoTime() - lostAt) / 1000000} ms"
      site.moveToNewHost()
      val written = ConcurrentLinkedQueue[String]()
      site.s3.store.afterWrite = (_, uri) => written.add(uri.key)
      gate.open()
      site.startServer()
      info(s"A new host answered ${since} after the server was killed")
      result(id)
      info(s"The query on it ended ${since} after the server was killed")
      val done = gate.committed.asScala.toSeq.map(_.stripSuffix("_commit"))
      done.size shouldBe 1
      written.asScala.filter(_.startsWith(done.head)).toSeq shouldBe Nil
      // The workers that the lost server had joined the new one
      written.asScala.exists(_.contains(s"/${QueryJournal.AttemptsPerEpoch + 1}/")) shouldBe true
      id

    withSite(
      { site =>
        val client   = site.client(alice)
        val expected = client.execute(join).rows.toList
        expected.size shouldBe 5
        var rows: CompletableFuture[List[Any]] = null
        val id                                 =
          loseHostIn(site) {
            val r = client.execute(join)
            rows = CompletableFuture.supplyAsync(() => r.rows.toList)
            r.queryId
          } { _ =>
            // The client that waited gets them
            rows.get(90, TimeUnit.SECONDS) shouldBe expected
          }
        val d = site.detail(alice, id)
        d.summary.status shouldBe QueryStatus.FINISHED
        d.summary.user shouldBe Some("alice")
        d.enginePlans.head shouldContain "Resumed["
        eventually("the job history")(site.job(alice, id).state == JobState.FINISHED)
        client.close()
      },
      stateInBucket = true
    )

    withSite(
      { site =>
        val rows = join.linesIterator.toSeq.init.mkString("\n")
        val id   =
          loseHostIn(site)(site.submit(root, s"${rows}\nsave to saved")) { id =>
            eventually("the end of the write")(site.job(root, id).state.isFinished)
          }
        site.job(root, id).error shouldBe None
        site.job(root, id).state shouldBe JobState.FINISHED
        val client                         = site.client(root)
        def read(query: String): List[Any] = client.execute(query).rows.toList
        read("from saved order by o_orderpriority") shouldBe read(join)
        client.close()
      },
      stateInBucket = true
    )
  }

  test("should go on with a query on a warehouse table, at the snapshot it started with") {
    withSite { site =>
      val stored = join.replace("from items", "from stored")
      // The messages of its errors
      def ran(query: String, key: String): String =
        val id = site.submit(key, query)
        eventually(s"the end of query ${id}")(site.detail(key, id).summary.status.isFinished)
        site.detail(key, id).errors.map(_.message).mkString("\n")
      ran("from items save to stored", root) shouldBe ""
      // The access policy decides before workers get anything to read
      ran(stored, alice) shouldContain "stored"
      site.grantAlice(Seq("orders", "stored"))
      ran(stored, bob) shouldContain "stored"
      val client   = site.client(alice)
      val expected = client.execute(stored).rows.toList
      expected.size shouldBe 5

      eventually("the exchanges to go")(onlyEpochs(site.exchangeKeys))
      val gate = CommitGate(site.s3, free = 1)
      val r    = client.execute(stored)
      val rows = CompletableFuture.supplyAsync(() => r.rows.toList)
      gate.awaitHeld()
      site.stopServer(kill = true)
      // Another program doubles the table's rows
      val w = IcebergWarehouse(site.dir.resolve("warehouse").toString)
      val t = w.table("stored")
      w.append("stored", t.schema, t.scan(ScanSpec()).toSeq)
      gate.open()
      site.startServer()
      rows.get(90, TimeUnit.SECONDS) shouldBe expected
      site.detail(alice, r.queryId).enginePlans.head shouldContain "Resumed["
      (client.execute(stored).rows.toList == expected) shouldBe false
      client.close()
    }
  }

  test("should end a query that can't go on with the reason, and delete its exchanges") {
    withSite { site =>
      // Its error, in the job history that a restarted server shows
      def restartIn(query: String, key: String = alice)(between: => Unit): String =
        val gate = CommitGate(site.s3, free = 1)
        val id   = site.submit(key, query)
        gate.awaitHeld()
        site.stopServer(kill = true)
        between
        gate.open()
        site.startServer()
        eventually(s"the end of query ${id}")(site.job(key, id).state.isFinished)
        val job = site.job(key, id)
        job.state shouldBe JobState.FAILED
        eventually("the exchange to go")(onlyEpochs(site.exchangeKeys))
        job.error.get

      // The policy at the time of the restart decides
      val revoked = restartIn(join)(site.grantAlice(Seq("orders")))
      revoked shouldContain "may no longer read"
      site.grantAlice(Seq("items", "orders"))

      // Another build may read the plan differently
      val upgraded =
        restartIn(join) {
          val record = site.exchangeKeys.filter(_.contains("/_server/")).toList
          record.size shouldBe 1
          val uri  = ObjectUri("restart-test", record.head.stripPrefix("s3://restart-test/"))
          val json = String(site.s3.store.get(uri), "UTF-8")
          json shouldContain DurableQuery.Build
          site.s3.store.put(uri, json.replace(DurableQuery.Build, "0.0.1/1").getBytes("UTF-8"))
        }
      upgraded shouldContain "another build of Wvlet"

      // It may be the query that kills the server
      val repeated =
        restartIn(join) {
          val live = site
            .exchangeKeys
            .filter(_.endsWith("/_journal/plan"))
            .map(_.stripSuffix("_journal/plan"))
          live.size shouldBe 1
          (1 to DurableQueries.MaxResumes).foreach { n =>
            val key = s"${live.head}_epochs/${n}".stripPrefix("s3://restart-test/")
            site.s3.store.put(ObjectUri("restart-test", key), Array.emptyByteArray)
          }
        }
      repeated shouldContain "already restarted"

      // Tasks that ran before read other rows than those that run now would
      val copy    = Files.copy(lineitem, site.dir.resolve("copy.parquet"))
      val changed =
        restartIn(
          s"from '${copy}' as l join '${orders}' as o on l.l_orderkey = o.o_orderkey " +
            "group by o.o_orderpriority agg _.count as n",
          root
        ) {
          Files.copy(orders, copy, StandardCopyOption.REPLACE_EXISTING)
        }
      changed shouldContain "changed"

    }
  }

  test("should finish a write after a restart, with each row once") {
    withSite(
      { site =>
        val rows                                = join.linesIterator.toSeq.init.mkString("\n")
        val folder                              = site.dir.resolve("out")
        val client                              = site.client(root)
        def read(query: String): List[Seq[Any]] =
          val r = client.execute(query)
          try r.rows.toList.map(_.toSeq)
          finally r.close()
        def counts(of: String): List[Seq[Any]] = read(
          s"from ${of} group by o_orderpriority agg n.sum as n, _.count as c order by o_orderpriority"
        )
        val once = read(
          s"${rows}\ngroup by o_orderpriority agg n.sum as n, _.count as c order by o_orderpriority"
        )
        once.size shouldBe 5
        read(s"${rows}\nsave to added")

        // After a task committed, before it is decided to publish, and once the target has the rows
        val stops = Seq(("/_commit", 1), ("/decision/publish", 0), ("/_epochs/1", 0))
        for
          ((claim, free), i) <- stops.zipWithIndex
          (write, target)    <- Seq(
            s"save to saved_${i}"                               -> s"saved_${i}",
            "append to added"                                   -> "added",
            s"save to '${folder}-${i}/' with format: 'parquet'" -> s"'${folder}-${i}'"
          )
        do
          eventually("the exchange to go")(onlyEpochs(site.exchangeKeys))
          val before =
            if target == "added" then
              counts(target)
            else
              Nil
          val gate = CommitGate(site.s3, free, claim)
          val id   = site.submit(root, s"${rows}\n${write}")
          gate.awaitHeld()
          site.exchangeKeys.count(_.contains("/_server/")) shouldBe 1
          site.stopServer(kill = i != 0 || target != "added")
          val written = ConcurrentLinkedQueue[String]()
          site.s3.store.afterWrite = (_, uri) => written.add(uri.key)
          gate.open()
          site.startServer()
          eventually(s"the end of ${write}")(site.job(root, id).state.isFinished)
          site.job(root, id).error shouldBe None
          site.job(root, id).state shouldBe JobState.FINISHED
          // Of five groups with one row of each write
          def total(rows: List[Seq[Any]], column: Int): Long =
            rows.map(_(column).toString.toLong).sum
          val after = counts(target)
          after.map(_.head) shouldBe once.map(_.head)
          total(after, 1) shouldBe total(before, 1) + total(once, 1)
          total(after, 2) shouldBe total(before, 2) + total(once, 2)
          // No task that committed ran again
          gate
            .committed
            .asScala
            .foreach { marker =>
              written.asScala.filter(_.startsWith(marker.stripSuffix("_commit"))).toSeq shouldBe Nil
            }
          site.s3.store.afterWrite = (_, _) => ()
        end for
        site.dir.toFile.list.filter(_.startsWith(".out")).toSeq shouldBe Nil

        // Who may no longer write there doesn't get the table
        val tables = Seq("items", "orders")
        site.grantAlice(tables, creates = true)
        site.stopServer(kill = false)
        site.startServer()
        val gate = CommitGate(site.s3, free = 1)
        val id   = site.submit(alice, s"${rows}\nsave to of_alice")
        gate.awaitHeld()
        site.stopServer(kill = true)
        site.grantAlice(tables)
        gate.open()
        site.startServer()
        eventually("the end of the write")(site.job(alice, id).state.isFinished)
        site.job(alice, id).error.get shouldContain "may no longer read or write"
        intercept[Exception](read("from of_alice")).getMessage shouldContain "of_alice"
        client.close()
      },
      storage = "lstore"
    )
  }

  test("should finish a write to an Iceberg table after a killed server, with each row once") {
    withSite { site =>
      val rows   = join.linesIterator.toSeq.init.mkString("\n")
      val client = site.client(root)
      // The number of rows and the sum of a column
      def totals(of: String): (Long, Long) =
        val r = client.execute(s"from ${of} agg _.count as c, n.sum as n")
        try
          val row = r.rows.toList.head.toSeq.map(_.toString.toLong)
          (row(0), row(1))
        finally
          r.close()
      val r = client.execute(s"${rows}\nsave to added")
      try r.rows.toList
      finally r.close()
      val (c, n) = totals("added")
      c shouldBe 5L

      val stops = Seq(("/_commit", 1), ("/decision/publish", 0), ("/_epochs/1", 0))
      for
        ((claim, free), i) <- stops.zipWithIndex
        (write, table) <- Seq(s"save to saved_${i}" -> s"saved_${i}", "append to added" -> "added")
      do
        eventually("the exchange to go")(onlyEpochs(site.exchangeKeys))
        val before =
          if table == "added" then
            totals(table)
          else
            (0L, 0L)
        val gate = CommitGate(site.s3, free, claim)
        val id   = site.submit(root, s"${rows}\n${write}")
        gate.awaitHeld()
        site.exchangeKeys.count(_.contains("/_server/")) shouldBe 1
        site.stopServer(kill = true)
        gate.open()
        site.startServer()
        eventually(s"the end of ${write}")(site.job(root, id).state.isFinished)
        site.job(root, id).error shouldBe None
        site.job(root, id).state shouldBe JobState.FINISHED
        totals(table) shouldBe (before._1 + c, before._2 + n)
      end for
      client.close()
    }
  }

  test("should end a query with parameters, whose values aren't stored") {
    withSite { site =>
      val gate = CommitGate(site.s3, free = 1)
      val body = JSONObject(
        Seq(
          "query"  -> JSONString(s"${join}\nlimit ?"),
          "params" -> JSONArray(IndexedSeq(JSONLong(4)))
        )
      )
      val answer = HttpClient
        .newHttpClient()
        .send(
          HttpRequest
            .newBuilder(URI(s"http://localhost:${site.port}/v1/queries"))
            .header("Authorization", s"Bearer ${alice}")
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body.toJSON))
            .build(),
          HttpResponse.BodyHandlers.ofString()
        )
      answer.statusCode() shouldBe 200
      val id =
        JSON.parse(answer.body()).asInstanceOf[JSONObject].get("queryId") match
          case Some(s: JSONString) =>
            s.v
          case other =>
            fail(s"no queryId: ${other}")
      gate.awaitHeld()
      site.exchangeKeys.exists(_.contains("/_server/")) shouldBe false
      site.stopServer(kill = true)
      gate.open()
      site.startServer()
      val job = site.job(alice, id)
      job.state shouldBe JobState.FAILED
      job.error.get.toLowerCase shouldContain "restarted"
    }
  }

  test("should end other queries that ran when the server stopped") {
    withSite { site =>
      Seq(
        // Its second query was planned only in the memory of the server that died
        s"${join}\n\n${join}" -> true,
        // The rows of the debug block aren't the script's
        s"from items as l\ndebug {\n${join.linesIterator.drop(1).mkString("\n")}\n}\nlimit 3" ->
          true,
        // A server that has the time ends it itself
        s"${join}\n\n${join}" -> false
      ).foreach { (query, kill) =>
        val before = site.exchangeKeys.toSet
        val gate   = CommitGate(site.s3, free = 1)
        val id     = site.submit(alice, query)
        gate.awaitHeld()
        site.exchangeKeys.exists(_.contains("/_server/")) shouldBe false
        site.stopServer(kill)
        gate.open()
        if !kill then
          val epochs = site.exchangeKeys.filterNot(before).filter(_.contains("/_epochs/"))
          epochs.map(_.split('/').last).sorted shouldBe Seq("0", "1")
        site.startServer()
        val job = site.job(alice, id)
        job.state shouldBe JobState.FAILED
        if kill then
          job.error.get.toLowerCase shouldContain "restarted"
      }
    }
  }

end DurableRestartTest
