package wvlet.lang.server

import wvlet.lang.access.*
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.remote.LocationIdentity
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.catalog.LocationCredentials
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.runner.*
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.connector.WvletStatementClient
import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.uni.cloud.AwsCredentials
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*

/** Locations read through a role, on an S3 API that enforces the policy of each session */
class LocationCredentialsTest extends UniTest:
  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private val role          = "arn:aws:iam::123456789012:role/lake-reader"
  private val iam           = FakeIam(role, externalId = Some("ext-1"))
  private val s3            = FakeS3Server(iam = Some(iam))
  private val folder        = Files.createTempDirectory("wv-location-role").toRealPath()
  private val workEnv       = WorkEnv(path = folder.toString)
  private val provider      = ConnectorProvider(workEnv)
  private val threadManager = ThreadManager()
  private val policyBefore  = RemoteAccess.policy
  private val eva           = Principal("eva@example.com", org = Some("acme"))
  private val uma           = Principal("uma", org = Some("acme"))
  private val runJobs = Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme"))

  private val access  = InMemoryAccessControl(AccessPolicy(grants = Seq(runJobs)))
  private val profile = Profile(
    name = "server",
    connectors = Seq(
      ConnectorConfig(
        name = "wvlet",
        `type` = "wvlet",
        default = true,
        properties = Map("s3Endpoint" -> s3.url, "s3Region" -> "us-east-1", "s3PathStyle" -> true)
      )
    )
  )

  // In this process the environment can't name the fake STS, which the test of a server process asks
  private object fakeSource extends LocationCredentials.Source:
    override def assume(s: LocationCredentials.RoleSession): AwsCredentialsProvider =
      new AwsCredentialsProvider:
        private lazy val session =
          iam
            .assume(
              Map("RoleArn" -> s.role, "RoleSessionName" -> s.name, "Policy" -> s.policy) ++
                s.externalId.map("ExternalId" -> _),
              FakeIam.ServerKey
            )
            .get
        override def name: String                        = "fake"
        override def credentials: Option[AwsCredentials] = Some(
          AwsCredentials(session.key, session.secret, Some(session.token))
        )

    override def profile(name: String): AwsCredentialsProvider = AwsCredentialsProvider.static(
      name,
      "secret"
    )

  /** The rows of `query`, whose access check asks `checked`, while the credentials ask `access` */
  private def run(
      user: Principal,
      query: String,
      checked: AccessControl = access,
      withCredentials: Boolean = true
  ): Seq[String] =
    val connectors = provider.forClient(
      Option.when(withCredentials)(LocationCredentials(user, access))
    )
    val config = WvletScriptRunnerConfig(
      interactive = false,
      profile = profile,
      catalog = None,
      schema = None
    ).withAccessControl(checked).withPrincipal(user)
    val runner = WvletScriptRunner(
      workEnv,
      config,
      QueryExecutor(connectors, profile, workEnv),
      threadManager
    )
    try
      val r = runner.runStatement(QueryRequest(query = query, querySelection = QuerySelection.All))
      r.getAllErrors.headOption.foreach(e => throw e)
      r.toTSV.linesIterator.drop(1).filter(_.nonEmpty).toSeq
    finally
      runner.close()
      connectors.close()

  private def refused(body: => Any): WvletLangException =
    val e = intercept[WvletLangException](body)
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    e

  private def files: Seq[(String, Array[Byte])] = Seq("eu", "us").flatMap { team =>
    val file = folder.resolve(s"${team}.parquet")
    run(Principal.admin, s"from [['${team} row']] as t(v) save to '${file}'")
    Seq(
      s"${team}/x.parquet" -> Files.readAllBytes(file),
      s"${team}/x.csv"     -> s"v\n${team} row\n".getBytes("UTF-8")
    )
  }

  private def readsOf(team: String): Seq[String] = Seq(
    s"from 's3://lake/${team}/x.parquet'",
    s"from 's3://lake/${team}/x.csv'",
    s"from 's3://lake/${team}/*.parquet'"
  )

  private def read(team: String, user: Principal): Grant = Grant(
    Privilege.read,
    SecurableObject.location(team),
    Grantee.User(user.user)
  )

  private def requestsOf(body: => Any): Seq[FakeIam.Asked] =
    val before = iam.requests.size
    body
    iam.requests.asScala.toSeq.drop(before)

  override def beforeAll: Unit =
    LocationCredentials.setSource(fakeSource)
    LogDatabases.setStore("s3://location-stages", MemoryObjectStore())
    RemoteAccess.setProcessPolicy(
      RemoteAccessPolicy.allowPrefixes(
        Seq("s3://location-stages/"),
        Map("eu" -> "s3://lake/eu/", "us" -> "s3://lake/us/"),
        Seq("eu", "us").map(_ -> LocationIdentity(Some(role), Some("ext-1"))).toMap
      )
    )
    files.foreach((key, bytes) => s3.store.put(ObjectUri("lake", key), bytes))

  override def afterAll: Unit =
    LocationCredentials.setSource(LocationCredentials.Source.aws)
    RemoteAccess.setProcessPolicy(policyBefore)
    threadManager.close()
    provider.close()
    s3.close()

  test("should be refused by the storage when the access check lets a user pass") {
    readsOf("eu").foreach(q => refused(run(eva, q)))
    // The check is off, but not the grants that the session policy is made from
    val asked = requestsOf(
      readsOf("eu").foreach(q => intercept[WvletLangException](run(eva, q, AccessControl.allowAll)))
    )
    asked.nonEmpty shouldBe true
    asked.exists(_.allowed) shouldBe false
    asked.map(_.who).distinct shouldBe Seq("wvlet-eva@example.com")
    // The control: the same queries with a grant, with and without the check
    access.grant(read("eu", eva))
    for
      q       <- readsOf("eu")
      checked <- Seq(access, AccessControl.allowAll)
    do
      run(eva, q, checked) shouldBe Seq("eu row")
    // A grant on one location opens no other one
    val other = requestsOf(
      readsOf("us").foreach(q => intercept[WvletLangException](run(eva, q, AccessControl.allowAll)))
    )
    other.nonEmpty shouldBe true
    other.exists(_.allowed) shouldBe false
  }

  test("should serve no user what another one's read left in the caches") {
    access.grant(read("us", uma))
    readsOf("us").foreach(q => run(uma, q) shouldBe Seq("us row"))
    readsOf("us").foreach(q => intercept[WvletLangException](run(eva, q, AccessControl.allowAll)))
  }

  test("should refuse right after a revoke, though the credentials have not expired") {
    access.grant(read("us", uma))
    readsOf("us").foreach(q => run(uma, q, AccessControl.allowAll) shouldBe Seq("us row"))
    access.revoke(read("us", uma))
    readsOf("us").foreach(q => intercept[WvletLangException](run(uma, q, AccessControl.allowAll)))
  }

  test("should never read such a location as the server itself") {
    val asked = requestsOf(
      readsOf("eu").foreach(q =>
        refused(run(Principal.admin, q, withCredentials = false)).getMessage shouldContain
          "credentials of the user"
      )
    )
    asked shouldBe Nil
    readsOf("eu").foreach(q => run(Principal.admin, q) shouldBe Seq("eu row"))
    iam.requests.asScala.exists(_.who == "wvlet-admin") shouldBe true
    iam.requests.asScala.exists(_.who == FakeIam.ServerKey) shouldBe false
  }

  test("should allow a session only what the policy names, and nothing beside the prefix") {
    access.grant(read("eu", eva))
    run(eva, readsOf("eu").head)
    val s =
      iam
        .assumed
        .asScala
        .find(s => s.name == "wvlet-eva@example.com" && s.policy.exists(_.contains("lake/eu/")))
        .get
    def may(action: String, resource: String, prefix: Option[String] = None): Boolean = iam.allows(
      s.key,
      Some(s.token),
      action,
      s"arn:aws:s3:::${resource}",
      prefix.map("s3:prefix" -> _).toMap
    )
    may("s3:GetObject", "lake/eu/x.parquet") shouldBe true
    may("s3:ListBucket", "lake", Some("eu/2026/")) shouldBe true
    may("s3:GetObject", "lake/us/x.parquet") shouldBe false
    may("s3:GetObject", "other/eu/x.parquet") shouldBe false
    may("s3:PutObject", "lake/eu/x.parquet") shouldBe false
    may("s3:DeleteObject", "lake/eu/x.parquet") shouldBe false
    may("s3:ListBucket", "lake", Some("us/")) shouldBe false
    may("s3:ListBucket", "lake") shouldBe false
  }

  // The rows of a flow's stage `a`, which runs in this process or, from its task, as in a pool
  private def runFlow(user: Principal, team: String, inPool: Boolean): FlowExecutionResult =
    val project = Files.createTempDirectory(folder, "flows")
    // The method needs the type of the column, which only the file tells
    Files.writeString(
      project.resolve("f.wv"),
      s"flow f = {\n  stage a = from 's3://lake/${team}/x.parquet' | select v.upper as v\n}"
    )
    val env   = WorkEnv(project.toString)
    val wvlet = profile
      .defaultEngine
      .copy(properties =
        profile.defaultEngine.properties +
          ("lstore" -> s"s3://location-stages/${System.nanoTime()}")
      )
    val flows = profile.copy(connectors = Seq(wvlet))
    val pool  =
      new FlowStageLauncher:
        override def name: String                  = "test"
        override def allowsOwner: Boolean          = false
        override def parallelism: Int              = 1
        override def cancel(request: String): Unit = ()
        override def run(task: FlowStageTask, progress: FlowStageProgress): FlowStageOutcome =
          val json = task.toJson
          iam.assumed.forEach(s => json.contains(s.token) shouldBe false)
          FlowStageTask.run(
            FlowStageTask.fromJson(json),
            Files.createTempDirectory(folder, "querier").toString
          )
    val store = FlowRunStore.ofType(FlowRunStore.STORE_TYPE_FILE, env)
    try FlowRunLauncher.execute(
        FlowRunLauncher.loadFlows(project.toString, env, Some(flows), user, access),
        "f",
        flows,
        env,
        store,
        run = FlowRunOptions(stageLauncher = Option.when(inPool)(pool))
      )
    finally store.close()

  end runFlow

  test("should read a location in a flow and in a stage on a pool as the user of the run") {
    access.grant(read("eu", eva))
    access.grant(
      Grant(Privilege.ownership, SecurableObject.catalog("wvlet"), Grantee.User(eva.user))
    )
    for inPool <- Seq(false, true) do
      val asked = requestsOf {
        val r = runFlow(eva, "eu", inPool)
        r.stageResults.flatMap(_.error).map(_.getMessage) shouldBe Nil
        r.isSuccess shouldBe true
      }
      asked.nonEmpty shouldBe true
      asked.map(_.who).distinct shouldBe Seq("wvlet-eva@example.com")
      val refused = requestsOf(runFlow(eva, "us", inPool).isSuccess shouldBe false)
      refused.exists(_.allowed) shouldBe false
  }

  private def write(team: String, user: Principal): Grant = Grant(
    Privilege.write,
    SecurableObject.location(team),
    Grantee.User(user.user)
  )

  private def stored(key: String): Option[String] =
    val uri = ObjectUri("lake", key)
    s3.store.head(uri).map(_ => String(s3.store.get(uri), "UTF-8"))

  test("should save files for a user with a grant to write, and for no other") {
    val wes                                  = Principal("wes", org = Some("acme"))
    def save(ext: String, v: String): String =
      s"from [['${v}']] as t(v) save to 's3://lake/eu/out/w.${ext}'"
    for
      ext     <- Seq("csv", "json", "parquet")
      checked <- Seq(access, AccessControl.allowAll)
    do
      refused(run(wes, save(ext, "a"), checked))
      stored(s"eu/out/w.${ext}") shouldBe None
    // To read isn't to write
    access.grant(read("eu", wes))
    refused(run(wes, save("csv", "a")))
    refused(run(wes, save("csv", "a"), AccessControl.allowAll))
    access.revoke(read("eu", wes))

    access.grant(write("eu", wes))
    val asked = requestsOf {
      Seq("csv", "json", "parquet").foreach(ext => run(wes, save(ext, "a")))
    }
    asked.map(a => (a.who, a.action, a.allowed)).distinct shouldBe
      Seq(("wvlet-wes", "s3:PutObject", true))
    stored("eu/out/w.csv") shouldBe Some("v\na\n")
    stored("eu/out/w.json") shouldBe Some("{\"v\":\"a\"}\n")
    // Nor is to write to read, and a grant on one location opens no other one
    refused(run(wes, "from 's3://lake/eu/out/w.csv'"))
    intercept[WvletLangException](run(wes, "from 's3://lake/eu/out/w.csv'", AccessControl.allowAll))
    refused(run(wes, "from [['a']] as t(v) save to 's3://lake/us/w.csv'"))
    refused(run(wes, "from [['a']] as t(v) save to 's3://location-stages/w.csv'"))
    refused(
      run(wes, "from [['a']] as t(v) save to 's3://location-stages/w.csv'", AccessControl.allowAll)
    )
    // A reader sees the new rows after a file was replaced
    for ext <- Seq("csv", "json", "parquet") do
      run(Principal.admin, s"from 's3://lake/eu/out/w.${ext}'") shouldBe Seq("a")
      run(wes, save(ext, "b"))
      run(Principal.admin, s"from 's3://lake/eu/out/w.${ext}'") shouldBe Seq("b")
    access.revoke(write("eu", wes))
    refused(run(wes, save("csv", "c")))
    refused(run(wes, save("csv", "c"), AccessControl.allowAll))
    stored("eu/out/w.csv") shouldBe Some("v\nb\n")
  }

  test("should leave no file, and keep the old one, when a save fails in the middle") {
    val zoe = Principal("zoe", org = Some("acme"))
    access.grant(write("eu", zoe))
    // For range
    access.grant(
      Grant(Privilege.usage, SecurableObject.connection("wvlet"), Grantee.User(zoe.user))
    )
    for ext <- Seq("csv", "parquet") do
      // Random text, as Parquet would make one part of repeated text
      val rows =
        "from range(24000) as r(i) | select i, " +
          (0 until 32).map(n => s"md5((i * 32 + ${n})::string)").mkString("concat(", ", ", ")") +
          " as x"
      s3.store.put(ObjectUri("lake", s"eu/big/old.${ext}"), "old".getBytes("UTF-8"))
      s3.failsFromPart = 2
      try
        for name <- Seq("new", "old") do
          intercept[WvletLangException](
            run(zoe, s"${rows} save to 's3://lake/eu/big/${name}.${ext}'")
          )
      finally s3.failsFromPart = Int.MaxValue
      stored(s"eu/big/new.${ext}") shouldBe None
      stored(s"eu/big/old.${ext}") shouldBe Some("old")
      s3.openUploads shouldBe 0
      // A query that fails sends nothing
      val asked = requestsOf(
        intercept[WvletLangException](
          run(
            zoe,
            s"from range(9) as r(i) | select error('bad row') as x save to 's3://lake/eu/big/new.${ext}'"
          )
        )
      )
      asked shouldBe Nil
      // The control
      run(zoe, s"${rows} save to 's3://lake/eu/big/new.${ext}'")
      s3.openUploads shouldBe 0
      run(
        Principal.admin,
        s"from 's3://lake/eu/big/new.${ext}' | select count(*), x.max.length"
      ) shouldBe Seq("24000\t1024")
    end for
  }

  test("should say what can't be saved to S3") {
    def why(q: String): String =
      val e = intercept[WvletLangException](run(Principal.admin, q))
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      e.getMessage
    why("from [[1]] as t(a) save to 's3://lake/eu/f/' with format: 'parquet'") shouldContain
      "name one file"
    why("from [[1]] as t(a) save to 's3://lake/eu/t' with format: 'iceberg'") shouldContain
      "Iceberg"
    why("from [[1]] as t(a) append to 's3://lake/eu/x.csv'") shouldContain "Cannot append"
  }

  test("should keep databases, which are read as the server itself, out of such a location") {
    refused(run(Principal.admin, "create database 's3://lake/eu/db' as db"))
      .getMessage shouldContain "Keep databases outside"
  }

  test("should identify the user to STS, from a server process") {
    val home                                    = Files.createDirectory(folder.resolve("home"))
    val conf                                    = Files.createDirectories(home.resolve("server"))
    val work                                    = Files.createDirectory(folder.resolve("work"))
    def write(name: String, text: String): Unit = Files.writeString(conf.resolve(name), text)
    def keyOf(user: String): String             = s"key-${user.takeWhile(_ != '@')}"
    write(
      "api-keys.json",
      Seq("eva@example.com", "uma")
        .map(u =>
          s"""{"sha256": "${ApiKeyAuthenticator.sha256Hex(
              keyOf(u)
            )}", "user": "${u}", "org": "acme"}"""
        )
        .mkString("""{"keys": [""", ",", "]}")
    )
    write(
      "access.json",
      """{"grants": [
        |{"privilege": "run_job", "on": "org acme", "to": "org acme"},
        |{"privilege": "read", "on": "location eu", "to": "user eva@example.com"},
        |{"privilege": "read", "on": "location us", "to": "user uma"}]}""".stripMargin
    )
    write(
      "locations.jsonc",
      s"""{"locations": {
         |"eu": {"path": "s3://lake/eu/", "role": "${role}", "externalId": "ext-1"},
         |"us": {"path": "s3://lake/us/", "role": "${role}", "externalId": "ext-1"}}}""".stripMargin
    )
    Files.writeString(
      home.resolve("profiles.json"),
      s"""{"profiles": [{"name": "local", "connectors": [{"name": "wvlet", "type": "wvlet",
         |"properties": {"s3Endpoint": "${s3
          .url}", "s3Region": "us-east-1", "s3PathStyle": true}}]}]}""".stripMargin
    )
    val before = iam.assumed.size
    val server = ServerProcess.startWith(
      home,
      home,
      work,
      FakeS3Server.environment() + ("AWS_ENDPOINT_URL_STS" -> s3.url),
      "--port",
      "0",
      "--profile",
      "local",
      "-w",
      work.toString
    )
    try
      val url                                           = s"http://localhost:${server.awaitPort()}"
      def ask(user: String, query: String): Seq[String] =
        val c = WvletStatementClient(url, token = Some(keyOf(user)))
        try
          val r = c.execute(query)
          try r.rows.toList.map(_.mkString(","))
          finally r.close()
        finally
          c.close()
      for (user, own, other) <- Seq(("eva@example.com", "eu", "us"), ("uma", "us", "eu")) do
        readsOf(own).foreach(q => ask(user, q).mkString shouldContain s"${own} row")
        readsOf(other).foreach { q =>
          intercept[Exception](ask(user, q)).getMessage shouldContain "may not read"
        }
      val sessions = iam.assumed.asScala.toSeq.drop(before)
      // One per user and location, however many files were read
      sessions.map(s => s.name -> s.tags).toSet shouldBe
        Set(
          "wvlet-eva@example.com" -> Map("user" -> "eva@example.com", "org" -> "acme"),
          "wvlet-uma"             -> Map("user" -> "uma", "org" -> "acme")
        )
      sessions.size shouldBe 2
      val out = server.output
      sessions.foreach { s =>
        out.contains(s.secret) shouldBe false
        out.contains(s.token) shouldBe false
      }
    finally
      server.close()
    end try
  }

end LocationCredentialsTest
