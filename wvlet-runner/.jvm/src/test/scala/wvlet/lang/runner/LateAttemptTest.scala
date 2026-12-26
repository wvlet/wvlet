package wvlet.lang.runner

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger

/**
  * A timed-out attempt of a model that goes on beside its retry while the build is open. The build
  * must publish the retry's rows once, which the models downstream read
  */
class LateAttemptTest extends UniTest:

  private val fromFile = "from 'src.json'"

  private def models(held: String, materialized: String = "table"): String =
    s"""model held with { materialized: '${materialized}', timeout: 5s, retries: 1 } = {
       |  ${held}
       |}
       |model after with { materialized: 'table' } = { from held }
       |model last with { materialized: 'table' } = { from after }
       |""".stripMargin

  private class Project(models: String):
    val dir: Path                = Files.createTempDirectory("wv-late-attempt")
    val objects                  = MemoryObjectStore()
    private val bucket           = s"s3://${dir.getFileName.toString.toLowerCase}"
    private val workEnv: WorkEnv = WorkEnv(dir.toString)
    LogDatabases.setStore(bucket, objects)

    private val profile: Profile = Profile(
      "local",
      connectors = Seq(
        ConnectorConfig("wvlet", `type` = "wvlet", properties = Map("lstore" -> s"${bucket}/db"))
      )
    )

    Files.writeString(dir.resolve("models.wv"), models)

    /** Replaces the rows of the file that `held` reads */
    def writeFile(ids: Int*): Unit = Files.writeString(
      dir.resolve("src.json"),
      ids.map(i => s"""{"id":${i}}""").mkString("\n")
    )

    def query(q: String): Seq[Seq[Any]] =
      val e = WvletEmbed.open(dir.toString, profile)
      try e.query(q).rows.map(_.toSeq)
      finally e.close()

    def build(typeStage: StageTyping = StageTyping.none): Unit =
      val plan        = ModelBuildPlan.planOn(profile, dir.toString, workEnv, Nil)
      val (result, _) = FlowRunLauncher.runFlowDef(
        plan.flow,
        plan.unit,
        plan.compileResult,
        profile,
        workEnv,
        FlowRunRegistry(Files.createTempDirectory("runs")),
        oneTransaction = true,
        incremental = plan.incrementalBuild(fullRefresh = false),
        typeStage = typeStage
      )
      result.getAllErrors shouldBe Nil

    /** The rows of `held`, which `after` must have read as they were published */
    def checkRows(rows: Seq[Any]*): Unit =
      query("from held\norder by 1") shouldBe rows
      query("from after\norder by 1") shouldBe rows

  end Project

  /** Where the first attempt of `held` stops: before it starts to save, or before it adds a file */
  private enum HoldAt:
    case Save,
      File

  /** What the first attempt waits for: its retry starting, or a later model starting */
  private enum Until:
    case Retry,
      LaterModel

  /**
    * Builds `p` with the first attempt of `held` held at `at`. It swallows the interrupt that stops
    * it, as if that came after its last check for one. `beforeRelease` runs while it is held, and
    * `afterEnd` once it ended, before the model or attempt that released it goes on
    */
  private def buildHeld(p: Project, at: HoldAt, until: Until)(
      beforeRelease: => Unit = (),
      afterEnd: => Unit = ()
  ): Unit =
    val reached  = CountDownLatch(1)
    val release  = CountDownLatch(1)
    val attempts = AtomicInteger()
    @volatile
    var first: Thread = null
    @volatile
    var retry: Thread = null

    def hold(): Unit =
      reached.countDown()
      var held = true
      while held do
        try
          release.await()
          held = false
        catch
          case _: InterruptedException =>

    // A pool's worker that ended its task waits for the next one
    def hasEnded(t: Thread): Boolean =
      !t.isAlive || t.getStackTrace.exists(_.getMethodName == "getTask")

    def waitUntil(what: String)(cond: => Boolean): Unit =
      val deadline = System.currentTimeMillis() + 60000
      while !cond do
        if System.currentTimeMillis() > deadline then
          fail(s"Timed out: ${what}")
        Thread.sleep(2)

    def finishFirst(): Unit =
      beforeRelease
      release.countDown()
      waitUntil("the first attempt ends")(hasEnded(first))
      afterEnd

    if at == HoldAt.File then
      p.objects.beforeRequest =
        (request, uri) =>
          if request.startsWith("put") && uri.key.contains("/data/") && first != null &&
            retry == null && reached.getCount > 0
          then
            hold()

    val typeStage: StageTyping =
      (_, stage) =>
        stage match
          case "held" if attempts.incrementAndGet() == 1 =>
            first = Thread.currentThread()
            if at == HoldAt.Save then
              hold()
          case "held" =>
            retry = Thread.currentThread()
            if until == Until.Retry && at == HoldAt.Save then
              finishFirst()
          case "last" if until == Until.LaterModel =>
            finishFirst()
          case _ =>
        None

    // In the middle of a write, the retry waits for the first attempt or has ended before it
    val releaser = Thread { () =>
      reached.await()
      waitUntil("the retry starts")(retry != null)
      waitUntil("the retry is blocked or ended")(
        retry.getState == Thread.State.BLOCKED || hasEnded(retry)
      )
      release.countDown()
    }
    releaser.setDaemon(true)
    if at == HoldAt.File then
      releaser.start()
    try p.build(typeStage)
    finally release.countDown()
    reached.getCount shouldBe 0L
    attempts.get shouldBe 2
  end buildHeld

  test(
    "publish the rows once when an attempt is stopped between creating its table and its files"
  ) {
    val p = Project(models(fromFile))
    p.writeFile(1, 2)
    buildHeld(p, HoldAt.File, Until.Retry)()
    p.checkRows(Seq(1), Seq(2))
  }

  test("publish the rows once when an attempt is stopped while it replaces a table") {
    val p = Project(models(fromFile))
    p.writeFile(1, 2)
    p.build()
    p.writeFile(3, 4)
    buildHeld(p, HoldAt.File, Until.Retry)()
    p.checkRows(Seq(3), Seq(4))
  }

  test("keep the retry's rows of a new table when the stopped attempt saves later") {
    val p = Project(models(fromFile))
    p.writeFile(1, 2)
    buildHeld(p, HoldAt.Save, Until.LaterModel)(beforeRelease = p.writeFile(2, 3))
    p.checkRows(Seq(1), Seq(2))
  }

  test("keep the retry's rows of an existing table when the stopped attempt saves later") {
    val p = Project(models(fromFile))
    p.writeFile(1)
    p.build()
    p.writeFile(1, 2)
    buildHeld(p, HoldAt.Save, Until.LaterModel)(beforeRelease = p.writeFile(2, 3))
    p.checkRows(Seq(1), Seq(2))
  }

  test("keep the retry's rows of an incremental model rebuilt from a file") {
    val p = Project(models(fromFile, "incremental"))
    p.writeFile(1, 2)
    buildHeld(p, HoldAt.Save, Until.LaterModel)(beforeRelease = p.writeFile(2, 3))
    p.checkRows(Seq(1), Seq(2))
  }

  test("publish the retry's rows when the stopped attempt goes on before the retry saves") {
    val p = Project(models(fromFile))
    p.writeFile(1, 2)
    buildHeld(p, HoldAt.Save, Until.Retry)(afterEnd = p.writeFile(2, 3))
    p.checkRows(Seq(2), Seq(3))
  }

  for
    at    <- HoldAt.values
    until <- Until.values
    // An attempt held in its write holds the session, so nothing later starts
    if at == HoldAt.Save || until == Until.Retry
  do
    test(s"apply a change of an incremental model once (held at ${at} until ${until})") {
      def check(held: String, before: Seq[Seq[Any]], rows: Seq[Seq[Any]]): Unit =
        val p = Project("model unused = { from [[1]] as t(id) }")
        p.query("from [['a', 1], ['b', 2]] as t(name, id)\nsave to src")
        Files.writeString(p.dir.resolve("models.wv"), models(held, "incremental"))
        p.build()
        p.checkRows(before*)
        p.query("from [['a', 3]] as t(name, id)\nappend to src")
        buildHeld(p, at, until)()
        p.checkRows(rows*)
      check("from src", Seq(Seq("a", 1), Seq("b", 2)), Seq(Seq("a", 1), Seq("a", 3), Seq("b", 2)))
      if at == HoldAt.File then
        check(
          "from src group by name agg id.sum as total",
          Seq(Seq("a", 1), Seq("b", 2)),
          Seq(Seq("a", 4), Seq("b", 2))
        )
    }

end LateAttemptTest
