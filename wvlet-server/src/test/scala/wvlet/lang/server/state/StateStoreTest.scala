package wvlet.lang.server.state

import wvlet.lang.access.*
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.access.AccessApi.AuditEvent
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.runner.activity.ItemRecord
import wvlet.lang.runner.activity.ItemState
import wvlet.lang.runner.activity.JournaledItemStore
import wvlet.lang.server.ProjectStore
import wvlet.lang.server.ServerDatabases
import wvlet.lang.server.ProjectTestDeploy
import wvlet.lang.server.WvletServerConfig
import wvlet.lang.server.auth.TokenData
import wvlet.lang.server.auth.TokenRecord
import wvlet.lang.server.job.JobStore
import wvlet.lang.server.job.JobStoreConfig
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** What a [[StateStore]] keeps, and when a server may not go on with it */
class StateStoreTest extends UniTest:

  /** A bucket of its own, and the state's folder in it */
  private class Bucket:
    val objects        = MemoryObjectStore()
    val bucket: String = s"state-${ULID.newULIDString.toLowerCase}"
    val uri: String    = s"s3://${bucket}/wvlet"
    LogDatabases.setStore(s"s3://${bucket}", objects)

    def open(): StateStore =
      val s = StateStore(uri)
      s.open()
      s

    def withState[A](body: StateStore => A): A =
      val s = open()
      try body(s)
      finally s.close()

    def paths: Seq[String]             = objects.keys.map(_.stripPrefix(s"${uri}/"))
    def uriOf(path: String): ObjectUri = ObjectUri(bucket, s"wvlet/${path}")
    def delete(prefix: String): Unit   = paths
      .filter(_.startsWith(prefix))
      .foreach(p => objects.delete(uriOf(p)))

  private def host(): Path = Files.createTempDirectory("state-host").toRealPath()

  private def codeOf(body: => Any): StatusCode = intercept[WvletLangException](body).statusCode

  private val alice                 = Principal("alice", org = Some("acme"))
  private def table(parts: String*) = SecurableObject.fromParts("table", parts.toList).get
  private val items                 = table("wvlet", "main", "items")

  private def read(to: Grantee, obj: SecurableObject = items) = Grant(Privilege.read, obj, to)
  private val fixed                                           = read(Grantee.User("bob"))

  private def access(s: StateStore, grants: Grant*) = StateAccessControl(
    InMemoryAccessControl(AccessPolicy(grants = grants)),
    s
  )

  test("keep grants on top of the operator's policy") {
    val b = Bucket()
    b.withState { s =>
      val a = access(s, fixed)
      a.load()
      a.check(alice, items, Privilege.read) shouldBe false
      a.grantAll(Seq(read(Grantee.User("alice")), read(Grantee.Group("team"))))
      a.check(alice, items, Privilege.read) shouldBe true
    }
    b.withState { s =>
      val a = access(s, fixed)
      a.listGrants().toSet shouldBe
        Set(fixed, read(Grantee.User("alice")), read(Grantee.Group("team")))
      a.revoke(read(Grantee.User("alice")))
      a.check(alice, items, Privilege.read) shouldBe false
      a.check(Principal("bob"), items, Privilege.read) shouldBe true
    }
    b.withState { s =>
      access(s).listGrants() shouldBe Seq(read(Grantee.Group("team")))
    }
  }

  test("apply a revoke whose caller is interrupted while it is stored") {
    val b = Bucket()
    b.withState { s =>
      val a    = access(s)
      val mine = read(Grantee.User("alice"))
      a.grant(mine)
      a.check(alice, items, Privilege.read) shouldBe true

      val isStoring = CountDownLatch(1)
      val goOn      = CountDownLatch(1)
      b.objects.beforeRequest =
        (name, _) =>
          if name.startsWith("put") then
            isStoring.countDown()
            goOn.await(30, TimeUnit.SECONDS)
      @volatile
      var wasInterrupted = false
      val statement      = Thread(() =>
        a.revoke(mine)
        wasInterrupted = Thread.interrupted()
      )
      statement.start()
      isStoring.await(30, TimeUnit.SECONDS) shouldBe true
      statement.interrupt()
      // The change is stored whatever the statement does, so it has to wait for it
      statement.join(200)
      statement.isAlive shouldBe true
      goOn.countDown()
      statement.join(30000)
      statement.isAlive shouldBe false
      a.check(alice, items, Privilege.read) shouldBe false
      wasInterrupted shouldBe true
    }
    b.withState { s =>
      access(s).listGrants() shouldBe Nil
    }
  }

  test("refuse to revoke a grant of the operator's file, and revoke none of the others") {
    Bucket().withState { s =>
      val a    = access(s, fixed)
      val mine = read(Grantee.User("alice"))
      a.grantAll(Seq(mine, fixed))
      val e = intercept[WvletLangException](a.revokeAll(Seq(mine, fixed)))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain "access.json"
      a.check(alice, items, Privilege.read) shouldBe true
    }
  }

  test("tell names with dots, slashes, and other letters apart") {
    val b      = Bucket()
    val grants = Seq(
      read(Grantee.User("a/b"), table("c", "s", "x.y")),
      read(Grantee.User("a/b"), table("c", "s.x", "y")),
      read(Grantee.User("b"), table("c", "s", "x/1:a")),
      read(Grantee.Group("b"), table("c", "s", "表")),
      read(Grantee.Org("b"), table("c", "s", "表")),
      Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.User("b"))
    )
    b.withState(access(_).grantAll(grants))
    b.withState { s =>
      access(s).listGrants().toSet shouldBe grants.toSet
      access(s).revoke(grants.head)
      access(s).listGrants().toSet shouldBe grants.tail.toSet
    }
  }

  test("share the databases that users created, and let the operator's file win") {
    val b    = Bucket()
    val dir  = host()
    val file = dir.resolve("databases.json")
    b.withState { s =>
      StateDatabases(s).add("sales", s"${dir}/sales")
      StateDatabases(s).add("hr", s"${dir}/hr")
      StateDatabases(s).add("gone", s"${dir}/gone")
      StateDatabases(s).remove("gone")
    }
    def names(s: StateStore) =
      val d = ServerDatabases(file, startMillis = 0L, created = Some(StateDatabases(s)))
      try d.current().map(x => x.name -> x.root)
      finally d.close()
    b.withState { s =>
      names(s) shouldBe Seq("hr" -> s"${dir}/hr", "sales" -> s"${dir}/sales")
      Files.exists(file) shouldBe false
      Files.writeString(
        file,
        s"""{"databases": {"hr": {"path": "${dir}/other"}, "x": {"path": "${dir}/sales/x"}}}"""
      )
      names(s) shouldBe Seq("hr" -> s"${dir}/other", "x" -> s"${dir}/sales/x")
      // The operator gives a created database a role
      val role = "arn:aws:iam::123456789012:role/reader"
      Files.writeString(
        file,
        s"""{"databases": {"hr": {"path": "${dir}/hr", "role": "${role}"}}}"""
      )
      val d = ServerDatabases(file, startMillis = 0L, created = Some(StateDatabases(s)))
      try
        d.current().map(x => x.name -> x.clientRole.role) shouldBe
          Seq("hr" -> Some(role), "sales" -> None)
      finally d.close()
    }
  }

  test("keep the tokens, and refuse those that can't be read") {
    val b     = Bucket()
    val token = TokenRecord(
      "id",
      "0" * 64,
      "job",
      "alice",
      createdBy = "alice",
      createdAtMillis = 1L,
      expiresAtMillis = 2L,
      revokedAtMillis = Some(3L)
    )
    b.withState { s =>
      StateTokenStore(s).load() shouldBe TokenData()
      StateTokenStore(s).save(TokenData(tokens = Seq(token)))
    }
    b.withState { s =>
      StateTokenStore(s).load().tokens shouldBe Seq(token)
      s.write(Seq(StateStore.TokensKey -> Some("""{"formatVersion": 99}""")))
      codeOf(StateTokenStore(s).load()) shouldBe StatusCode.CORRUPTED_LOG_RECORD
      s.write(Seq(StateStore.TokensKey -> Some("{")))
      codeOf(StateTokenStore(s).load()) shouldBe StatusCode.CORRUPTED_LOG_RECORD
    }
  }

  test("give the next server the items of activities, with those that were written together") {
    val b                      = Bucket()
    def item(i: Int, run: Int) = ItemRecord(
      itemId = s"i${run}-${i}",
      runId = s"run-${run}",
      stageName = "s",
      itemKey = i.toString,
      state = ItemState.Queued.stateName,
      attemptId = "a1",
      attempts = 1,
      activityType = Some("t"),
      input = Some(s"""{"i": ${i}}""")
    )
    b.withState { s =>
      val store = JournaledItemStore(s.itemJournal)
      val pool  = Executors.newFixedThreadPool(16)
      try (1 to 200)
          .map(i => pool.submit[Unit](() => store.saveItem(item(i, i % 2))))
          .foreach(_.get(60, TimeUnit.SECONDS))
      finally pool.shutdownNow()
      store.claimItem("i1-1", "a1", "w", 1L, 2L) shouldBe true
      store.deleteItems("run-0")
      // Each write is an object unless they share one
      (b.paths.count(_.startsWith("state/v1/log/")) < 150) shouldBe true
    }
    b.withState { s =>
      val store = JournaledItemStore(s.itemJournal)
      store.listActiveItems().size shouldBe 100
      store.getItem("i1-3").map(_.copy(leaseExpiresAtMillis = None)) shouldBe Some(item(3, 1))
      store.getItem("i1-1").map(_.state) shouldBe Some("running")
      store.reportResult("i1-1", "a1", "succeeded", Some("1"), None, 3L) shouldBe true
      // Grants and tokens are apart from them
      s.list("").map(_._1).filterNot(_.startsWith("item/")) shouldBe Nil
    }
  }

  test("change no item once another server took over") {
    val b    = Bucket()
    val old  = b.open()
    val mine = JournaledItemStore(old.itemJournal)
    val i    = ItemRecord("i1", "r", "s", "k", ItemState.Queued.stateName, "a1", 1)
    mine.saveItem(i)
    b.withState { s =>
      val next = JournaledItemStore(s.itemJournal)
      codeOf(mine.claimItem("i1", "a1", "old", 1L, 2L)) shouldBe StatusCode.LOG_FENCED
      mine.getItem("i1") shouldBe Some(i)
      next.claimItem("i1", "a1", "new", 1L, 2L) shouldBe true
    }
    old.close()
  }

  test("refuse a grant that this build doesn't know") {
    Bucket().withState { s =>
      s.write(
        Seq(
          s"${StateStore.GrantPrefix}x" ->
            Some(
              """{"privilege":"fly","kind":"table","name":["a"],"granteeKind":"user","grantee":"b"}"""
            )
        )
      )
      codeOf(access(s).load()) shouldBe StatusCode.CORRUPTED_LOG_RECORD
    }
  }

  test("refuse a folder that lost its log, or has one of another format") {
    val b = Bucket()
    b.withState(s => access(s).grant(fixed))
    JobStore.open(JobStoreConfig(host().toString).withLog(StateStore.jobLogOf(b.uri))).close()
    // The control: it opens as it is
    b.withState(access(_).listGrants() shouldBe Seq(fixed))
    b.delete("state/")
    val e = intercept[WvletLangException](b.open())
    e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
    e.getMessage shouldContain "is lost"
    b.paths.exists(_.startsWith("state/")) shouldBe false

    // Only the format is left
    val half = Bucket()
    half.withState(s => access(s).grant(fixed))
    half.storageOf("audit").putIfAbsent("x", "{}".getBytes)
    half.delete(s"${StateStore.LogFolder}/log")
    codeOf(half.open()) shouldBe StatusCode.CORRUPTED_LOG_RECORD

    val other = Bucket()
    other
      .storageOf(StateStore.LogFolder)
      .putIfAbsent(
        "format.json",
        """{"version":1,"id":"x","content":"wvlet-server-state/99"}""".getBytes
      )
    codeOf(other.open()) shouldBe StatusCode.UNSUPPORTED_LOG_FORMAT
  }

  private def files(text: String) = Map("a.wv" -> text, "sub/b.wv" -> "select 2")

  test("give a new host the files of a project's revisions") {
    val b                               = Bucket()
    def store(s: StateStore, dir: Path) = ProjectStore(
      dir.toString,
      storage = Some(StateProjectRecords(s, dir.resolve(".state").toString))
    )
    val first = host()
    b.withState { s =>
      val p = store(s, first)
      ProjectTestDeploy.deploy(p, """{"name": "etl"}""", files("select 1")).revision shouldBe 1
      ProjectTestDeploy.deploy(p, """{"name": "etl"}""", files("select 9")).revision shouldBe 2
      p.activeRevision("etl").map(_.revision) shouldBe Some(2)
      p.activateRevision("etl", 1)
    }
    val second = host()
    b.withState { s =>
      val p = store(s, second)
      p.activeRevision("etl").map(_.revision) shouldBe Some(1)
      p.listRevisions("etl").map(r => (r.revision, r.fileCount)) shouldBe Seq((2, 2), (1, 2))
      val dir = Path.of(p.revisionFolder("etl", 1).path)
      dir.startsWith(second) shouldBe true
      Files.readString(dir.resolve("a.wv")) shouldBe "select 1"
      Files.readString(dir.resolve("sub/b.wv")) shouldBe "select 2"
      Files.readString(dir.resolve("wvlet.json")) shouldContain "etl"
      // Not the one of a changed archive
      val archive = b.paths.find(_.startsWith("projects/etl/2-")).get
      b.objects.put(b.uriOf(archive), Array[Byte](1, 2, 3))
      codeOf(p.revisionFolder("etl", 2)) shouldBe StatusCode.CORRUPTED_DATA_FILE
      b.delete(archive)
      codeOf(p.revisionFolder("etl", 2)) shouldBe StatusCode.CORRUPTED_DATA_FILE
    }
  }

  test("activate a deploy whose files can't be kept on the host") {
    Bucket().withState { s =>
      val dir   = host()
      val cache = dir.resolve(".state")
      val p     = ProjectStore(dir.toString, storage = Some(StateProjectRecords(s, cache.toString)))
      val blocker = Files.createDirectories(cache.resolve(s.id)).resolve("etl")
      Files.writeString(blocker, "in the way of the folder")
      ProjectTestDeploy.deploy(p, """{"name": "etl"}""", files("select 1")).active shouldBe true
      Files.delete(blocker)
      val folder = Path.of(p.revisionFolder("etl", 1).path)
      Files.readString(folder.resolve("a.wv")) shouldBe "select 1"
    }
  }

  private def event(i: Int, kind: String = "decision") = AuditEvent(
    i.toLong,
    i.toLong,
    "alice",
    None,
    kind,
    "read",
    "table",
    s"t${i}",
    true
  )

  test("give the next server the newest audit events of several days") {
    val b      = Bucket()
    var now    = Instant.parse("2026-12-29T23:59:00Z")
    def open() = AuditArchive(b.storageOf("audit"), flushMillis = 3_600_000L, now = () => now)
    val a      = open()
    a.start(10) shouldBe Nil
    a.add(event(1), isUrgent = false)
    b.paths shouldBe Nil
    a.add(event(2, "grant"), isUrgent = true)
    b.paths.size shouldBe 1
    now = now.plusSeconds(120)
    (3 to 5).foreach(i => a.add(event(i), isUrgent = false))
    a.close()
    b.paths.map(_.split('/')(1)) shouldBe Seq("2026-12-29", "2026-12-30")
    def newest(n: Int) =
      val r = open()
      try r.start(n).map(_.objectName)
      finally r.close()
    newest(10) shouldBe (1 to 5).map(i => s"t${i}")
    newest(4) shouldBe (2 to 5).map(i => s"t${i}")
    now = now.plusSeconds(20 * 86400)
    newest(10).size shouldBe 5
  }

  test("write an audit event once when the store fails or its answer is lost") {
    val b = Bucket()
    val a = AuditArchive(b.storageOf("audit"), flushMillis = 3_600_000L)
    a.start(10)
    b.objects.beforeRequest = (_, _) => throw java.io.IOException("down")
    a.add(event(1, "grant"), isUrgent = true)
    b.objects.beforeRequest = (_, _) => ()
    b.paths shouldBe Nil
    b.objects.afterWrite = (_, _) => throw java.io.IOException("lost")
    a.add(event(2, "grant"), isUrgent = true)
    b.objects.afterWrite = (_, _) => ()
    a.close()
    val r = AuditArchive(b.storageOf("audit"), flushMillis = 3_600_000L)
    r.start(10).map(_.objectName) shouldBe Seq("t1", "t2")
    r.close()
  }

  test("write audit events that aren't urgent soon, and drop the oldest over the limit") {
    val b    = Bucket()
    val soon = AuditArchive(b.storageOf("audit"), flushMillis = 20)
    soon.start(10)
    soon.add(event(1), isUrgent = false)
    val deadline = System.nanoTime() + 30_000_000_000L
    while b.paths.isEmpty && System.nanoTime() < deadline do
      Thread.sleep(10)
    b.paths.size shouldBe 1
    soon.close()

    val full = Bucket()
    val a    = AuditArchive(full.storageOf("audit"), flushMillis = 3_600_000L, maxWaiting = 2)
    a.start(10)
    (1 to 3).foreach(i => a.add(event(i), isUrgent = false))
    a.close()
    val r = AuditArchive(full.storageOf("audit"), flushMillis = 3_600_000L)
    r.start(10).map(_.objectName) shouldBe Seq("t2", "t3")
    r.close()
  }

  private def jobsOn(b: Bucket): JobStore = JobStore.open(
    JobStoreConfig(host().toString).withLog(StateStore.jobLogOf(b.uri))
  )

  test("tell a server that was taken over from one that has to start again") {
    val b     = Bucket()
    val a     = b.open()
    val jobsA = jobsOn(b)
    a.lookForLoss(() => jobsA.isOwned()) shouldBe None
    // Two servers start at once: the other one claims the state last, and the jobs first
    val c     = b.open()
    val jobsC = jobsOn(b)
    val late  = jobsOn(b)
    a.lookForLoss(() => late.isOwned()) shouldBe Some(StateStore.TakenOver)
    c.lookForLoss(() => jobsC.isOwned()) shouldBe Some(StateStore.JobsLost)
    val stores = StateStores(Some(c))
    codeOf(stores.watch(jobsC)) shouldBe StatusCode.LOG_FENCED
    // Its supervisor starts it again
    stores.brokenBecause shouldBe Some(StateStore.JobsLost.reason)
    // It starts again, and has both
    val again     = b.open()
    val jobsAgain = jobsOn(b)
    again.lookForLoss(() => jobsAgain.isOwned()) shouldBe None
    codeOf(access(a).grant(fixed)) shouldBe StatusCode.LOG_FENCED
    access(again).listGrants() shouldBe Nil
    Seq(jobsA, jobsC, late, jobsAgain).foreach(_.close())
    Seq(a, c, again).foreach(_.close())
  }

  test("refuse requests once the state is lost, or unknown for too long, but stay alive") {
    var now                             = 0L
    var answer: () => Option[StateLoss] = () => None
    var restarts                        = 0
    var looks                           = 0
    val o                               = StateOwnership(
      () => answer(),
      _ => restarts += 1,
      checkMillis = 1_000_000L,
      graceMillis = 10_000_000L,
      nanoTime = () => now
    )
    def pass(millis: Long): Unit = now += millis * 1_000_000L
    try
      o.start() shouldBe None
      answer =
        () =>
          looks += 1
          throw java.io.IOException("down")
      pass(5_000_000L)
      o.refusal() shouldBe None
      o.refusal() shouldBe None
      // Requests don't each try again
      looks shouldBe 1
      pass(6_000_000L)
      o.refusal() shouldBe Some(StateOwnership.Unreachable)
      // The store is back
      answer = () => None
      pass(1_000_000L)
      o.refusal() shouldBe None
      // A paused server looks before it answers
      answer = () => Some(StateStore.TakenOver)
      pass(3_000_000L)
      o.refusal() shouldBe Some(StateStore.TakenOver.reason)
      restarts shouldBe 0
      answer = () => None
      pass(3_000_000L)
      o.refusal() shouldBe Some(StateStore.TakenOver.reason)
    finally
      o.close()
  }

  test("take only a private folder of an object store") {
    def check(c: WvletServerConfig) = c.newStateStores()
    val ok                          = WvletServerConfig(
      stateStore = Some("s3://b/state"),
      allowRemote = Seq("s3://b/sales/")
    )
    check(ok).store.isDefined shouldBe true
    ok.jobStoreConfig.log shouldBe Some("s3://b/state/jobs")
    WvletServerConfig().newStateStores().store shouldBe None
    for c <- Seq(
        ok.copy(stateStore = Some("/data/state")),
        ok.copy(stateStore = Some("https://example.com/state")),
        ok.copy(jobLog = Some("s3://b/jobs")),
        ok.copy(duckdbExternalAccess = true),
        ok.copy(allowRemote = Seq("s3://b/")),
        ok.copy(allowRemote = Seq("s3://b/state/audit/"))
      )
    do
      codeOf(check(c)) shouldBe StatusCode.INVALID_ARGUMENT
  }

  extension (b: Bucket)
    private def storageOf(folder: String) = LogDatabases.operatorStorage(s"${b.uri}/${folder}")

end StateStoreTest
