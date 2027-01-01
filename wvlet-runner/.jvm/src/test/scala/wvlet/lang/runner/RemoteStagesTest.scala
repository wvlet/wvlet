package wvlet.lang.runner

import wvlet.lang.access.AccessControl
import wvlet.lang.access.AccessPolicy
import wvlet.lang.access.Grant
import wvlet.lang.access.Grantee
import wvlet.lang.access.InMemoryAccessControl
import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.model.plan.TableRef
import wvlet.lang.model.expr.DoubleQuotedIdentifier
import wvlet.lang.api.Span
import wvlet.lang.compiler.Context
import wvlet.lang.access.AccessNeeds
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.PinnedModels
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.plan.TableScan
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

import com.sun.net.httpserver.HttpServer

import java.net.InetAddress
import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** A project whose flows send their query stages to `launcher` */
class RemoteStagesProject(
    files: Map[String, String],
    properties: Map[String, Any],
    schema: Option[String] = None,
    otherConnectors: Seq[ConnectorConfig] = Nil,
    principal: Principal = Principal.admin,
    accessControl: AccessControl = AccessControl.allowAll
):
  val dir: Path = Files.createTempDirectory("wvlet-owner").toRealPath()

  files.foreach { (name, text) =>
    val f = dir.resolve(name)
    Files.createDirectories(f.getParent)
    Files.writeString(f, text)
  }

  val workEnv: WorkEnv = WorkEnv(dir.toString)
  val profile: Profile = Profile(
    "test",
    connectors =
      Seq(
        ConnectorConfig("db", "wvlet", default = true, schema = schema, properties = properties)
      ) ++ otherConnectors
  )

  lazy val loaded: FlowLoader.LoadedFlows =
    val l = FlowRunLauncher.loadFlows(
      dir.toString,
      workEnv,
      Some(profile),
      principal,
      accessControl
    )
    l.compileResult.reportAllErrors
    l

  /** Run every stage in this process */
  def runHere(flow: String): FlowExecutionResult = runWith(flow, None)

  def run(
      flow: String,
      launcher: FlowStageLauncher,
      resumeFrom: Option[FlowRunRecord] = None,
      runId: Option[String] = None
  ): FlowExecutionResult = runWith(flow, Some(launcher), resumeFrom, runId)

  private def runWith(
      flow: String,
      launcher: Option[FlowStageLauncher],
      resumeFrom: Option[FlowRunRecord] = None,
      runId: Option[String] = None
  ): FlowExecutionResult =
    val (name, args) = FlowRunLauncher.parseFlowCall(flow)
    Using.resource(store()) { s =>
      FlowRunLauncher.execute(
        loaded,
        name,
        profile,
        workEnv,
        s,
        resumeFrom = resumeFrom,
        args = args,
        run = FlowRunOptions(runId = runId, stageLauncher = launcher)
      )
    }

  def store(): FlowRunStore = FlowRunStore.ofType(FlowRunStore.STORE_TYPE_FILE, workEnv)

  def withSession[A](body: (WvletEngineConnector, Context) => A): A =
    Using.resource(ConnectorProvider(workEnv)) { provider =>
      provider.getConnector(profile.defaultEngine) match
        case w: WvletEngineConnector =>
          body(w, loaded.compileResult.context.newContext(Symbol.NoSymbol))
        case other =>
          throw IllegalStateException(other.toString)
    }

  /** The rows of a stage's table, each as its values in column order */
  def rows(result: FlowExecutionResult, stage: String): Seq[Seq[Any]] = tableRows(
    FlowExecutor.stageTableName(result.runId, stage)
  )

  /** The rows of a table, each as its values in column order. None when it doesn't exist */
  def tableRows(table: String): Seq[Seq[Any]] = withSession { (w, ctx) =>
    if !w.session.hasTable(table) then
      Nil
    else
      w.session
        .execute(TableRef(DoubleQuotedIdentifier(table, Span.NoSpan), Span.NoSpan), 1000)(using ctx)
        .rows
        .map(_.values.toSeq)
        .sortBy(_.toString)
  }

  /** Replace the table of a stage with one row of (`id`), as a late attempt of it could */
  def overwrite(runId: String, stage: String, id: Int): Unit = withSession { (w, ctx) =>
    w.session
      .replaceTableWithRows(
        FlowExecutor.stageTableName(runId, stage),
        Seq("id" -> wvlet.lang.model.DataType.IntType),
        Seq(Seq(id))
      )(using ctx)
  }

end RemoteStagesProject

trait TestStageLauncher extends FlowStageLauncher:
  override def name: String                  = "the test"
  override def allowsOwner: Boolean          = true
  override def parallelism: Int              = 4
  override def cancel(request: String): Unit = ()

object TestStageLauncher:
  def apply(body: FlowStageTask => FlowStageOutcome): FlowStageLauncher =
    new TestStageLauncher:
      override def run(task: FlowStageTask, progress: FlowStageProgress): FlowStageOutcome = body(
        task
      )

/** Which stages of a flow leave its process, and what they read, over an in-memory object store */
class RemoteStagesTest extends UniTest:
  LogDatabases.setStore("s3://remote-stages", MemoryObjectStore())

  private def newDatabase(): Map[String, Any] = Map(
    "lstore" -> s"s3://remote-stages/${System.nanoTime()}"
  )

  /** Runs each task from its JSON in a folder of its own, as another process does */
  private class Launcher(before: FlowStageTask => Unit = _ => ()) extends TestStageLauncher:
    val tasks = ConcurrentLinkedQueue[FlowStageTask]()

    override def run(task: FlowStageTask, progress: FlowStageProgress): FlowStageOutcome =
      tasks.add(task)
      before(task)
      val received = FlowStageTask.fromJson(task.toJson)
      received shouldBe task
      FlowStageTask.run(received, Files.createTempDirectory("wvlet-querier").toString)

    def stages: Set[String] = tasks.asScala.map(_.stage).toSet

  /** Stages that can't leave fail */
  private class OnlyThere extends Launcher:
    override def allowsOwner: Boolean = false

  private def check(r: FlowExecutionResult): Unit =
    r.stageResults.flatMap(_.error).map(_.getMessage) shouldBe Nil
    r.isSuccess shouldBe true

  test("should run the query stages of a flow elsewhere, with its arguments and variables") {
    val p = RemoteStagesProject(
      Map(
        "wvlet.json"        -> """{"name": "p", "vars": {"least": 2}}""",
        "models/numbers.wv" -> "model numbers = {\n  from [[1], [2], [3], [4]] as t(id)\n}",
        "flows/f.wv"        -> """flow F(tag: string) = {
          |  stage big = from numbers | where id >= var.least
          |  stage gate = from big | route {
          |    case _.id > 3 -> high
          |    else -> low
          |  }
          |  stage high = from gate | select id, tag as tag
          |  stage low = from gate | select id, run_date is not null as dated
          |  stage all = from high as h | join low as l on h.id > l.id | select h.id as a, l.id as b
          |}""".stripMargin
      ),
      newDatabase() + ("binaryAsString" -> true),
      schema = Some("sales")
    )
    val launcher = Launcher()
    val r        = p.run("F(tag = 'x')", launcher)
    check(r)
    launcher.stages shouldBe Set("big", "gate", "high", "low", "all")
    p.rows(r, "big") shouldBe Seq(Seq(2), Seq(3), Seq(4))
    p.rows(r, "high") shouldBe Seq(Seq(4, "x"))
    p.rows(r, "low") shouldBe Seq(Seq(2, true), Seq(3, true))
    p.rows(r, "all") shouldBe Seq(Seq(4, 2), Seq(4, 3))
    launcher
      .tasks
      .asScala
      .foreach { t =>
        t.toJson.contains(p.dir.toString) shouldBe false
      }
    // The record has the rows that the other process counted
    Using.resource(p.store()) { s =>
      s.get(r.runId).get.stages.map(st => st.name -> st.rows).toMap.apply("big") shouldBe Some(3L)
    }
  }

  test("should read the tables of other stages at the versions they committed") {
    val p = RemoteStagesProject(
      Map(
        "f.wv" ->
          """flow F = {
          |  stage src = from [[1], [2]] as t(id)
          |  stage remote = from src | select id + 10 as id
          |  stage nested = from [[1], [5]] as t(id) | where id in (from src select id)
          |  stage deep = from [[1], [5]] as t(id) | where id in (from [[1], [2]] as u(id) where id in (from src select id) select id)
          |  stage local = from src | join 'ids.csv' as c on src.id = c.id | select src.id
          |}""".stripMargin,
        "ids.csv" -> "id\n1\n2\n99\n"
      ),
      newDatabase()
    )
    var changed  = false
    val launcher = Launcher(t =>
      if t.stage != "src" then
        p.synchronized {
          if !changed then
            changed = true
            p.overwrite(t.runId, "src", 99)
        }
    )
    val r = p.run("F", launcher)
    check(r)
    changed shouldBe true
    p.rows(r, "src") shouldBe Seq(Seq(99))
    p.rows(r, "remote") shouldBe Seq(Seq(11), Seq(12))
    p.rows(r, "nested") shouldBe Seq(Seq(1))
    p.rows(r, "deep") shouldBe Seq(Seq(1))
    p.rows(r, "local") shouldBe Seq(Seq(1), Seq(2))
    launcher.stages shouldBe Set("src", "remote", "nested", "deep")
  }

  test("should keep the stages here that another process can't run") {
    val p = RemoteStagesProject(
      Map(
        "f.wv" ->
          """model from_file = {
          |  from 'ids.csv'
          |}
          |flow F = {
          |  stage src = from [[1], [2]] as t(id)
          |  stage saved = from src | save to 'kept.parquet'
          |  stage in_model = from from_file | select id
          |  stage in_subquery = from src | where id in (from 'ids.csv' select id)
          |  stage in_deep = from src | where id in (from src where id in (from 'ids.csv' select id) select id)
          |  stage last = from in_model | select id
          |}""".stripMargin,
        "ids.csv" -> "id\n1\n"
      ),
      newDatabase()
    )
    val launcher = Launcher()
    val r        = p.run("F", launcher)
    check(r)
    launcher.stages shouldBe Set("src", "last")
    p.rows(r, "last") shouldBe Seq(Seq(1))
    p.rows(r, "in_subquery") shouldBe Seq(Seq(1))
    p.rows(r, "in_deep") shouldBe Seq(Seq(1))
  }

  private val app = ConnectorConfig(
    "app",
    "oltp",
    properties = Map("ddl" -> "create table accounts (id bigint primary key)")
  )

  /** Why the first stage of flow F must stay here */
  private def whyNot(
      text: String,
      needs: AccessNeeds = AccessNeeds(),
      more: List[CompilationUnit] = Nil
  ): Option[String] =
    val p = RemoteStagesProject(Map("f.wv" -> text), newDatabase(), otherConnectors = Seq(app))
    val (unit, flow) = p.loaded.find("F")
    val result       = p.loaded.compileResult
    result.context.global.addEngineDatabase("sales", InMemoryCatalog("sales", Nil))
    // Kept leaves the scan of a pinned model, which a run refuses before it asks
    given Context = result
      .context
      .withCompilationUnit(unit)
      .newContext(Symbol.NoSymbol)
      .withPinnedModels(PinnedModels.Kept())
    val stage = FlowLowering.lower(flow).stages.head
    RemoteStages(Launcher(), result.copy(units = result.units ++ more), p.profile).whyNot(
      "F",
      stage,
      stage.body.get,
      needs
    )

  test("should name each reason that keeps a stage here") {
    val one                 = "from [[1]] as t(id)"
    def flow(stage: String) = s"flow F = {\n  stage ${stage}\n}"
    UdfPolicy.resetProcessPolicyForTest(UdfPolicy.default.withAllowedDirs(Seq("udf")))
    try Seq(
        flow("a = from sql\"select 1 as id\"") -> "it runs raw SQL",
        flow("a = from duckdb_functions()")    -> "it calls the table function duckdb_functions",
        s"def f(id: int): long = native 'udf/f.py'\n${flow(s"a = ${one} | select f(id) as n")}" ->
          "it calls a user-defined function",
        s"def g(id: int): (n: long) = native 'udf/g.py'\n${flow(s"a = ${one} | apply g(id)")}" ->
          "it calls a user-defined function",
        s"model far in app = { ${one} }\n${flow("a = from far")}" ->
          "it reads model far, which runs on its own connector",
        flow("a = from app.accounts")              -> "it reads connector 'app'",
        flow("a = from app.nope")                  -> "it reads app.nope of another connector",
        flow(s"a = ${one} | save to app.copied")   -> "it writes app.copied of another connector",
        flow("a = from sales.main.t")              -> "it reads sales.main.t of a shared database",
        flow("a = from SALES.main.t")              -> "it reads SALES.main.t of a shared database",
        flow(s"a = ${one} | save to sales.copied") -> "it writes sales.copied of a shared database",
        flow(s"a in app = ${one}")                 -> "it runs on another connector",
        flow(s"a = ${one} | save to kept with partition_by: 'id'") ->
          "it writes something else than rows of a table",
        flow("a = sh\"ls\"") -> "it runs commands or activities"
      ).foreach((text, why) => (text, whyNot(text)) shouldBe (text, Some(why)))
    finally UdfPolicy.resetProcessPolicyForTest()

    whyNot(flow(s"a = ${one}"), AccessNeeds(isAdmin = true)) shouldBe
      Some("it does something that only admins may")
    val outside = Files.createTempFile("outside", ".wv")
    whyNot(flow(s"a = ${one}"), more = List(CompilationUnit.fromFile(outside.toString))) shouldBe
      Some(s"${outside} is outside the project")
    // A database that was known when the flow was compiled
    RemoteStages.whyNotQuery(
      TableScan(TableName(Some("sales"), Some("main"), "t"), EmptyRelationType, Nil, NoSpan),
      Set.empty,
      databases = Set("sales")
    ) shouldBe Some("it reads sales.main.t of a shared database")

    // Controls: the same flows without a reason
    Seq(
      one,
      s"${one} | save to kept",
      s"${one} | append to kept",
      "from range(1, 3)",
      "from generate_series(1, 3)",
      "from sequence(1, 3)",
      "from unnest([1, 2])"
    ).foreach(q => (q, whyNot(flow(s"a = ${q}"))) shouldBe (q, None))
  }

  test("should read reused tables at their recorded versions when a run is resumed") {
    val p = RemoteStagesProject(
      Map("f.wv" -> """flow F = {
          |  stage src = from [[1], [2]] as t(id)
          |  stage reader = from src | select id
          |}""".stripMargin),
      newDatabase()
    )
    var fail     = true
    val launcher = Launcher(t =>
      if t.stage == "reader" && fail then
        throw IllegalStateException("lost")
    )
    val first = p.run("F", launcher)
    first.hasError shouldBe true
    fail = false
    val record  = Using.resource(p.store())(_.get(first.runId).get)
    val version = record.stages.find(_.name == "src").get.version
    version.isDefined shouldBe true
    p.overwrite(first.runId, "src", 99)
    val again = p.run("F", launcher, resumeFrom = Some(record))
    check(again)
    p.rows(again, "reader") shouldBe Seq(Seq(1), Seq(2))
    launcher.tasks.asScala.last.inputs.get("src") shouldBe version
  }

  test("should have no version for a table in memory") {
    val p = RemoteStagesProject(
      Map("f.wv" -> "flow F = {\n  stage a = from [[1]] as t(id)\n}"),
      Map.empty
    )
    p.withSession { (w, ctx) =>
      w.session.replaceTableWithRows("a", Seq("id" -> DataType.IntType), Seq(Seq(1)))(using ctx)
      w.session.hasTable("a") shouldBe true
      RemoteStages.outcomeOf(w.session, "a", None) shouldBe None
    }
  }

  test("should read unchanged rows at the latest version, as the recorded one expires") {
    val p = RemoteStagesProject(
      Map("f.wv" -> "flow F = {\n  stage a = from [[1]] as t(id)\n}"),
      newDatabase()
    )
    val r = p.run("F", Launcher())
    check(r)
    val table   = FlowExecutor.stageTableName(r.runId, "a")
    val version = Using.resource(p.store())(_.get(r.runId).get.stages.head.version.get)
    p.overwrite("other", "x", 1)
    p.withSession { (w, _) =>
      w.session.readableVersion(table, version) > version shouldBe true
    }
    p.overwrite(r.runId, "a", 2)
    p.withSession { (w, _) =>
      w.session.readableVersion(table, version) shouldBe version
    }
  }

  private val saving =
    """flow F = {
      |  stage src = from [[1, 10], [2, 20]] as t(id, v)
      |  stage created = from src | append to added
      |  stage added = from src | append to added depends on created
      |  stage replaced = from src | save to copied
      |  stage keyed = from src | select id + 1 as id, v | append to copied on id depends on replaced
      |}""".stripMargin

  test("should write the rows of each stage once when two attempts run at the same time") {
    (1 to 5).foreach { _ =>
      val p        = RemoteStagesProject(Map("f.wv" -> saving), newDatabase())
      val versions = ConcurrentLinkedQueue[Seq[Long]]()
      val r        = p.run(
        "F",
        TestStageLauncher { task =>
          def attempt() = FlowStageTask.run(
            task,
            Files.createTempDirectory("wvlet-querier").toString
          )
          val other    = java.util.concurrent.CompletableFuture.supplyAsync(() => attempt())
          val outcomes = Seq(attempt(), other.get(), attempt())
          versions.add(outcomes.map(_.version))
          outcomes.head
        }
      )
      check(r)
      versions.size shouldBe 5
      versions.asScala.foreach(_.distinct.size shouldBe 1)
      p.tableRows("added") shouldBe Seq(Seq(1, 10), Seq(1, 10), Seq(2, 20), Seq(2, 20))
      p.tableRows("copied") shouldBe Seq(Seq(1, 10), Seq(2, 10), Seq(3, 20))
    }
  }

  test("should write rows once to a schema whose database the first attempt creates") {
    var sent = Option.empty[FlowStageTask]
    val p    = RemoteStagesProject(
      Map("f.wv" -> "flow F = {\n  stage add = from [[1]] as t(id) | append to marts.kept\n}"),
      newDatabase()
    )
    def run(task: FlowStageTask) = FlowStageTask.run(
      task,
      Files.createTempDirectory("wvlet-querier").toString
    )
    p.run(
      "F",
      TestStageLauncher { task =>
        sent = Some(task)
        FlowStageOutcome(0)
      }
    )
    // The default storage of flows, which stays in this process, but takes the same path
    val folder = Files.createTempDirectory("lstore").toRealPath().toString
    val task   = sent
      .get
      .copy(engine = sent.get.engine.copy(properties = Map("lstoreSchemas" -> folder)))
    val first = run(task)
    first.rows shouldBe None
    run(task) shouldBe first
    val stored = RemoteStagesProject(
      Map("f.wv"          -> "flow F = {\n  stage a = from [[1]] as t(id)\n}"),
      Map("lstoreSchemas" -> folder)
    )
    stored.tableRows("marts.kept") shouldBe Seq(Seq(1))
  }

  test("should not run a stage again whose answer was lost after its commit") {
    def project(retries: Int) = RemoteStagesProject(
      Map("f.wv" -> s"""flow F = {
             |  stage add with { retries: ${retries}, retry_delay: 1ms } = from [[1]] as t(id) | append to kept
             |}""".stripMargin),
      newDatabase()
    )
    // Commits, and then fails as if its process was lost
    class Lost extends TestStageLauncher:
      var requests = Seq.empty[Option[String]]

      override def run(task: FlowStageTask, progress: FlowStageProgress): FlowStageOutcome =
        requests :+= task.request
        FlowStageTask.run(task, Files.createTempDirectory("wvlet-querier").toString)
        throw IllegalStateException("lost")

    val retried  = project(retries = 2)
    val launcher = Lost()
    check(retried.run("F", launcher))
    launcher.requests.size shouldBe 1
    retried.tableRows("kept") shouldBe Seq(Seq(1))

    val resumed = project(retries = 0)
    val first   = resumed.run("F", Lost())
    first.hasError shouldBe true
    val record = Using.resource(resumed.store())(_.get(first.runId).get)
    record.stages.head.request.isDefined shouldBe true
    val again = Lost()
    check(resumed.run("F", again, resumeFrom = Some(record)))
    again.requests shouldBe Nil
    resumed.tableRows("kept") shouldBe Seq(Seq(1))

    // A new run has a request of its own
    val next = resumed.run("F", again)
    again.requests.size shouldBe 1
    (again.requests.head == record.stages.head.request) shouldBe false
    resumed.tableRows("kept") shouldBe Seq(Seq(1), Seq(1))
  }

  test("should write once when a run starts again whose process was lost in its first stage") {
    val p = RemoteStagesProject(
      Map("f.wv" -> "flow F = {\n  stage add = from [[1]] as t(id) | append to kept\n}"),
      newDatabase()
    )
    val first = p.run("F", Launcher())
    check(first)
    Using.resource(p.store()) { s =>
      // The record of the start, which is saved again only when a stage ends
      val r = s.get(first.runId).get
      s.save(
        r.copy(stages =
          r.stages
            .map(st =>
              StageRunRecord(st.name, StageState.Pending.stateName, 0, request = st.request)
            )
        )
      )
    }
    check(p.run("F", Launcher(), runId = Some(first.runId)))
    p.tableRows("kept") shouldBe Seq(Seq(1))
  }

  test("should not skip a run that starts again after its process was lost in its first stage") {
    def project(config: String) = RemoteStagesProject(
      Map("f.wv" -> s"""flow X = { stage x = from [[1]] as t(id) }
             |flow F${config} = {
             |  stage add = from [[1]] as t(id) | append to kept
             |}""".stripMargin),
      newDatabase()
    )
    def check(p: RemoteStagesProject)(block: FlowRunStore => Unit): Unit =
      p.run("X", Launcher())
      val first = p.run("F", Launcher())
      Using.resource(p.store()) { s =>
        val r = s.get(first.runId).get
        // As a process leaves it that dies in the first stage
        s.save(
          r.copy(
            state = FlowRunRecord.STATE_RUNNING,
            finishedAtMillis = None,
            leaseExpiresAtMillis = Some(0L),
            stages = r
              .stages
              .map(st =>
                StageRunRecord(st.name, StageState.Pending.stateName, 0, request = st.request)
              )
          )
        ) shouldBe true
        block(s)
      }
      p.run("F", Launcher(), runId = Some(first.runId)).stageResults.map(_.state.stateName) shouldBe
        List("success")
      p.tableRows("kept") shouldBe Seq(Seq(1))

    // Its upstream failed since then
    check(project(" depends on X")) { s =>
      s.save(s.latestRunOf("X", None).get.copy(state = FlowRunRecord.STATE_FAILED)) shouldBe true
    }
    // Another run has the only slot
    check(project(" with { concurrency: 1 }")) { s =>
      s.save(
        FlowRunRecord(
          "other",
          "F",
          FlowRunRecord.STATE_RUNNING,
          System.currentTimeMillis(),
          leaseExpiresAtMillis = Some(Long.MaxValue)
        )
      ) shouldBe true
    }
  }

  test("should share only the tables in a folder of an object store") {
    val p = RemoteStagesProject(
      Map("f.wv" -> "flow F = {\n  stage a = from [[1]] as t(id)\n}"),
      newDatabase()
    )
    def whyNone(lstore: String): Option[String] =
      val profile = p
        .profile
        .copy(connectors =
          p.profile.connectors.map(_.copy(properties = Map[String, Any]("lstore" -> lstore)))
        )
      RemoteStages(Launcher(), p.loaded.compileResult, profile).whyNone
    whyNone("s3://bucket/path") shouldBe None
    for lstore <- Seq("lake", "/tmp/lake", "file:///tmp/lake", "s3://remote-stages") do
      whyNone(lstore).getOrElse(s"${lstore} is shared") shouldContain "are on this host"
  }

  test("should fail before the first stage when the tables are on this host") {
    val flow = Map("f.wv" -> "flow F = {\n  stage a = from [[1]] as t(id)\n}")
    for properties <- Seq(
        Map.empty[String, Any],
        Map[String, Any]("lstore" -> Files.createTempDirectory("lstore").toString)
      )
    do
      val launcher = OnlyThere()
      val e        = intercept[Exception](RemoteStagesProject(flow, properties).run("F", launcher))
      e.getMessage shouldContain "Stage a can't run on the test"
      e.getMessage shouldContain "set its lstore property"
      launcher.tasks.isEmpty shouldBe true
  }

  test("should fail a stage that another process can't run, unless it may run here") {
    val file = Files.createTempFile("wvlet", ".csv")
    Files.writeString(file, "id\n1\n")
    val p = RemoteStagesProject(
      Map("f.wv" -> s"""flow F = {
             |  stage a = from [[1]] as t(id)
             |  stage b = from '${file}'
             |  stage c = from a | add id + 1 as next
             |}""".stripMargin),
      newDatabase()
    )
    val launcher = OnlyThere()
    val r        = p.run("F", launcher)
    r.stageResults.map(s => s.name -> s.state.stateName) shouldBe
      List("a" -> "success", "b" -> "failed", "c" -> "success")
    r.stageResults(1).error.get.getMessage shouldContain "it reads the local file"
    launcher.stages shouldBe Set("a", "c")
    check(p.run("F", Launcher()))
  }

  test("should give another process only the grants that the stage used") {
    val database = newDatabase()
    val admin    = RemoteStagesProject(
      Map("f.wv" -> """flow Setup = {
            |  stage a = from [[1]] as t(id) | save to visible
            |  stage b = from [[2]] as t(id) | save to other
            |  stage c = from [[3]] as t(id) | save to hidden
            |}""".stripMargin),
      database
    )
    check(admin.run("Setup", Launcher()))
    val catalog             = admin.loaded.compileResult.context.catalog.catalogName
    def table(name: String) = SecurableObject.table(catalog, "main", name)
    def grant(p: Privilege, o: SecurableObject) = Grant(p, o, Grantee.User("alice"))
    val policy                                  = InMemoryAccessControl(
      AccessPolicy(grants =
        Seq(
          grant(Privilege.usage, SecurableObject.catalog(catalog)),
          grant(Privilege.usage, SecurableObject.schema(catalog, "main")),
          grant(Privilege.create, SecurableObject.schema(catalog, "main")),
          grant(Privilege.read, table("visible")),
          grant(Privilege.read, table("other")),
          grant(Privilege.append, table("added")),
          grant(Privilege.run_job, SecurableObject.org("acme"))
        )
      )
    )
    val p = RemoteStagesProject(
      Map("f.wv" -> """flow F = {
            |  stage a = from visible
            |  stage b = from a | add id + 1 as next
            |}
            |flow G = {
            |  stage a = from hidden
            |}
            |model seen = {
            |  from visible
            |}
            |model seen_again = {
            |  from seen
            |}
            |flow M = {
            |  stage a = from seen_again
            |}
            |flow H = {
            |  stage a = from [[1]] as t(id) | append to added
            |  stage b = from [[2]] as t(id) | append to added depends on a
            |}""".stripMargin),
      database,
      principal = alice,
      accessControl = policy
    )
    val launcher = OnlyThere()
    val r        = p.run("F", launcher)
    check(r)
    p.rows(r, "b") shouldBe Seq(Seq(1, 2))
    val tasks                      = launcher.tasks.asScala.toSeq.sortBy(_.stage)
    def grantsOf(t: FlowStageTask) =
      t.access.get.grants.map(g => s"${g.privilege} on ${g.on}").toSet
    val grants = tasks.map(grantsOf)
    grants.head shouldContain s"read on table ${catalog}.main.visible"
    grants.flatten.exists(_.contains("other")) shouldBe false
    grants(1) shouldBe Set("run_job on org acme")

    // The grants on the tables that its models read
    val reading = OnlyThere()
    check(p.run("M", reading))
    grantsOf(reading.tasks.asScala.head) shouldContain s"read on table ${catalog}.main.visible"

    val adding = OnlyThere()
    check(p.run("H", adding))
    admin.tableRows("added") shouldBe Seq(Seq(1), Seq(2))
    // Its grants cover the table that the first one may have created before it looks
    adding
      .tasks
      .asScala
      .toSeq
      .map(t => grantsOf(t))
      .foreach {
        _ shouldContain s"append on table ${catalog}.main.added"
      }

    // Refused here, before anything is launched
    val denied = OnlyThere()
    p.run("G", denied).hasError shouldBe true
    denied.tasks.isEmpty shouldBe true

    // The other process refuses what the check here didn't allow, whatever the task says
    val changed = tasks
      .head
      .copy(
        sources = tasks.head.sources.map((f, text) => f -> text.replace("visible", "other")),
        request = None
      )
    val e = intercept[WvletLangException](
      FlowStageTask.run(changed, Files.createTempDirectory("wvlet-querier").toString)
    )
    e.getMessage shouldContain "other"
    Set(StatusCode.PERMISSION_DENIED, StatusCode.TABLE_NOT_FOUND) shouldContain e.statusCode

    // Nor can it read the tables of other runs, though it runs as another run
    val otherRun = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
    FlowStageTask
      .run(
        tasks.head.copy(runId = otherRun, request = None),
        Files.createTempDirectory("wvlet-querier").toString
      )
      .rows shouldBe Some(1)
    val spied = tasks
      .head
      .copy(
        sources = tasks
          .head
          .sources
          .map((f, text) =>
            f ->
              text.replace("from visible", s"from `${FlowExecutor.stageTableName(r.runId, "b")}`")
          ),
        runId = otherRun,
        request = None
      )
    Set(StatusCode.PERMISSION_DENIED, StatusCode.TABLE_NOT_FOUND) shouldContain
      intercept[WvletLangException](
        FlowStageTask.run(spied, Files.createTempDirectory("wvlet-querier").toString)
      ).statusCode
  }

  private val alice = Principal("alice", org = Some("acme"))

  // What alice may do in schema `main` of the catalog of flows, besides what `more` grants
  private def alicesPolicy(more: (Privilege, String)*): InMemoryAccessControl =
    def grant(p: Privilege, o: SecurableObject) = Grant(p, o, Grantee.User("alice"))
    InMemoryAccessControl(
      AccessPolicy(grants =
        Seq(
          grant(Privilege.usage, SecurableObject.catalog("memory")),
          grant(Privilege.create, SecurableObject.schema("memory", "main")),
          grant(Privilege.run_job, SecurableObject.org("acme"))
        ) ++ more.map((p, t) => grant(p, SecurableObject.table("memory", "main", t)))
      )
    )

  // What alice may do with `usage` on the connection, which raw SQL needs
  private def rawSQLPolicy: InMemoryAccessControl =
    val base = alicesPolicy(Privilege.read -> "visible").currentPolicy
    InMemoryAccessControl(
      base.copy(grants =
        base.grants :+
          Grant(Privilege.usage, SecurableObject.connection("memory"), Grantee.User("alice"))
      )
    )

  test("should run a stage elsewhere whose file has statements that need other grants") {
    val database = newDatabase()
    check(
      RemoteStagesProject(
        Map("f.wv" -> "flow Setup = { stage a = from [[1]] as t(id) | save to visible }"),
        database
      ).runHere("Setup")
    )
    val p = RemoteStagesProject(
      Map(
        "f.wv" -> """flow F = {
            |  stage a = from sql"select 1 as id"
            |  stage b = from a
            |}
            |flow G = {
            |  stage a = from [[1]] as t(id)
            |}
            |from visible select id""".stripMargin,
        "g.wv" -> """select sql"1" as one"""
      ),
      database,
      principal = alice,
      accessControl = rawSQLPolicy
    )
    val launcher = Launcher()
    val r        = p.run("F", launcher)
    check(r)
    launcher.stages shouldBe Set("b")
    p.rows(r, "b") shouldBe Seq(Seq(1))
    check(p.run("G", OnlyThere()))
  }

  test("should need no grant for the SQL in functions of the standard library") {
    val p = RemoteStagesProject(
      Map("f.wv" -> """flow F = {
          |  stage a = from [["x", 1], ["y", 2]] as t(name, v)
          |  stage b = from a | add name.upper as u | where v.to_double > 1
          |  stage c = from a | agg v.sum as s, count(*) as n
          |}""".stripMargin),
      newDatabase(),
      principal = alice,
      accessControl = alicesPolicy()
    )
    val r = p.run("F", OnlyThere())
    check(r)
    p.rows(r, "b") shouldBe Seq(Seq("y", 2, "Y"))
    p.rows(r, "c") shouldBe Seq(Seq(3, 2))
  }

  test("should keep a stage here that has raw SQL in an expression") {
    val p = RemoteStagesProject(
      Map("f.wv" -> """def one: int = sql"1"
          |def plus(x: int): int = sql"${x} + 1"
          |flow F(n: int = sql"1") = {
          |  stage a = from [[1]] as t(id)
          |  stage b = from a | add sql"id + 1" as next
          |  stage c = from a | add one as next
          |  stage d = from a | add plus(id) as next
          |  stage e = from a | add n as next
          |}""".stripMargin),
      newDatabase(),
      principal = alice,
      accessControl = rawSQLPolicy
    )
    val launcher = Launcher()
    check(p.run("F", launcher))
    launcher.stages shouldBe Set("a")
  }

  test("should refuse a task whose text was changed to hold raw SQL") {
    val text =
      """def one: int = 1
        |def other(x: int = 1): int = x
        |flow F(n: int = 1) = {
        |  stage a = from [[1]] as t(id)
        |  stage b = from a | add 1 as x
        |}
        |flow R = {
        |  stage a = from [[1]] as t(id) | route {
        |    case id = 1 -> b
        |    else -> c
        |  }
        |  stage b = from a
        |  stage c = from a
        |}""".stripMargin
    val p = RemoteStagesProject(
      Map("f.wv" -> text),
      newDatabase(),
      principal = alice,
      accessControl = rawSQLPolicy
    )
    val launcher = Launcher()
    check(p.run("F", launcher))
    check(p.run("R", launcher))
    val answers                             = List.newBuilder[String]
    def taskOf(flow: String): FlowStageTask =
      launcher.tasks.asScala.find(t => t.flowName == flow && t.stage == "b").get
    def refused(task: FlowStageTask, changes: (String, String)*): Unit =
      val changed =
        changes.foldLeft(text) { case (s, (from, to)) =>
          s shouldContain from
          s.replace(from, to)
        }
      val answer =
        try
          FlowStageTask
            .run(
              task.copy(sources = Map("f.wv" -> changed), request = None),
              Files.createTempDirectory("wvlet-querier").toString
            )
            .toString
        catch
          case e: WvletLangException =>
            s"${e.statusCode}: ${e.getMessage}"
      answers += s"${changes.mkString(", ")}: ${answer.linesIterator.next}"
    val f          = taskOf("F")
    val use        = "add 1 as x"
    refused(f, use        -> """add sql"1" as x""")
    refused(f, "from a |" -> """from sql"select 1 as id" |""")
    refused(f, "from a |" -> "from json\"\"\"[{\"id\": 1}]\"\"\" |")
    // In a definition
    refused(f, "def one: int = 1" -> """def one: int = sql"1"""", use -> "add one as x")
    // In the default value of a definition, and of the flow. Or in an argument of the run
    refused(f, "other(x: int = 1)" -> """other(x: int = sql"1")""", use -> "add other() as x")
    refused(
      f.copy(args = Map.empty),
      "F(n: int = 1)" -> """F(n: int = sql"1")""",
      use             -> "add n as x"
    )
    refused(f.copy(args = Map("n" -> """sql"1"""")), use -> "add n as x")
    // In the condition of another stage that routes rows to it
    refused(taskOf("R"), "case id = 1" -> """case id = sql"1"""")
    val refusal =
      "PERMISSION_DENIED: [PERMISSION_DENIED] user alice has no usage privilege on connection"
    answers.result().filterNot(_.contains(refusal)) shouldBe Nil
  }

  test("should save a stage to a file whose path has several dots while access is controlled") {
    val file = Files.createTempDirectory("remote-stages").resolve("v1.2.3.4/x.parquet")
    val p    = RemoteStagesProject(
      Map("f.wv" -> s"""flow F = {
            |  stage a = from [[1]] as t(id) | save to '${file}'
            |  stage b = from '${file}' depends on a
            |}""".stripMargin),
      newDatabase(),
      accessControl = alicesPolicy()
    )
    val r = p.run("F", Launcher())
    check(r)
    p.rows(r, "b") shouldBe Seq(Seq(1))
  }

  test("should list a user's tables here, as another process has only the grants of the stage") {
    val database = newDatabase()
    val admin    = RemoteStagesProject(
      Map("f.wv" -> """flow Setup = {
            |  stage a = from [[1]] as t(id) | save to visible
            |}""".stripMargin),
      database
    )
    check(admin.run("Setup", Launcher()))
    val policy = alicesPolicy(Privilege.read -> "visible")
    val user   = Grantee.User("alice")
    policy.grantAll(
      Seq(
        // The engine's own name of the catalog, whose grants filter the rows
        Grant(Privilege.read, SecurableObject.catalog("wvlet"), user),
        Grant(Privilege.read, SecurableObject.schema("memory", "information_schema"), user)
      )
    )
    val p = RemoteStagesProject(
      Map("f.wv" -> """flow F = {
            |  stage a = from information_schema.columns where table_name = 'visible' select table_name
            |  stage b = from visible where exists {
            |    from information_schema.columns where table_name = 'visible'
            |  }
            |  stage c = from visible
            |}""".stripMargin),
      database,
      principal = alice,
      accessControl = policy
    )
    val launcher = Launcher()
    val r        = p.run("F", launcher)
    check(r)
    p.rows(r, "a") shouldBe Seq(Seq("visible"))
    p.rows(r, "b") shouldBe Seq(Seq(1))
    launcher.stages shouldBe Set("c")
  }

  test("should read a location in another process with the stage's own grant") {
    val http = HttpServer.create(InetSocketAddress(InetAddress.getLoopbackAddress, 0), 0)
    http.createContext(
      "/",
      e =>
        val body = s"team\n${e.getRequestURI.getPath.split("/")(1)}\n".getBytes("UTF-8")
        e.sendResponseHeaders(200, body.length)
        if e.getRequestMethod != "HEAD" then
          e.getResponseBody.write(body)
        e.close()
    )
    http.start()
    val url  = s"http://localhost:${http.getAddress.getPort}"
    val prev = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(
      RemoteAccessPolicy.allowPrefixes(
        Seq("s3://remote-stages/"),
        Map("eu" -> s"${url}/eu/", "us" -> s"${url}/us/")
      )
    )
    try
      val policy = alicesPolicy()
      val p      = RemoteStagesProject(
        Map(
          "f.wv" ->
            Seq("eu", "us")
              .map(t => s"flow ${t} = {\n  stage a = from '${url}/${t}/x.csv'\n}")
              .mkString("\n")
        ),
        newDatabase(),
        principal = alice,
        accessControl = policy
      )
      for flow <- Seq("eu", "us") do
        val launcher = OnlyThere()
        deniedStages(p.run(flow, launcher)) shouldBe Seq("a")
        launcher.tasks.isEmpty shouldBe true
      policy.grant(Grant(Privilege.read, SecurableObject.location("eu"), Grantee.User("alice")))
      val launcher = OnlyThere()
      val r        = p.run("eu", launcher)
      check(r)
      p.rows(r, "a") shouldBe Seq(Seq("eu"))
      deniedStages(p.run("us", OnlyThere())) shouldBe Seq("a")

      val task = launcher.tasks.peek()
      task.access.get.grants.map(g => s"${g.privilege} on ${g.on}") shouldContain
        "read on location eu"
      val changed = task.copy(
        sources = task.sources.map((f, text) => f -> text.replace("/eu/", "/us/")),
        request = None
      )
      intercept[WvletLangException](
        FlowStageTask.run(changed, Files.createTempDirectory("wvlet-querier").toString)
      ).statusCode shouldBe StatusCode.PERMISSION_DENIED
    finally
      RemoteAccess.setProcessPolicy(prev)
      http.stop(0)
    end try
  }

  private val writes =
    """flow Setup = {
      |  stage a = from [[1]] as t(id) | save to kept
      |}
      |flow Append = {
      |  stage a = from [[2]] as t(id) | append to kept
      |}
      |flow Replace = {
      |  stage a = from [[3]] as t(id) | save to kept
      |}
      |flow Keyed = {
      |  stage a = from [[1]] as t(id) | append to kept on id
      |}
      |flow Named(name: string) = {
      |  stage a = from [[4]] as t(id) | append to s`${name}`
      |}
      |flow Create = {
      |  stage a = from [[5]] as t(id) | save to made
      |}
      |flow Twice = {
      |  stage a = from [[6]] as t(id) | append to twice
      |  stage b = from [[7]] as t(id) | append to twice depends on a
      |}
      |flow Waits = {
      |  stage a = from [[8]] as t(id) | append to late
      |  stage b = from [[9]] as t(id) | wait(2s) | append to late
      |}""".stripMargin

  private def deniedStages(r: FlowExecutionResult): Seq[String] = r
    .stageResults
    .collect {
      case s
          if s
            .error
            .exists {
              case e: WvletLangException =>
                e.statusCode == StatusCode.PERMISSION_DENIED
              case _ =>
                false
            } =>
        s.name
    }

  // In this process with each kind of storage, and in another one
  for (place, isRemote, newStorage) <- Seq[(String, Boolean, () => Map[String, Any])](
      ("in this process", false, () => newDatabase()),
      (
        "in this process with a database per schema",
        false,
        () => Map("lstoreSchemas" -> Files.createTempDirectory("lstore").toRealPath().toString)
      ),
      ("in another process", true, () => newDatabase())
    )
  do
    test(s"should need write or append on a table that a stage changes ${place}") {
      val storage = newStorage()
      val admin   = RemoteStagesProject(Map("f.wv" -> writes), storage)
      check(admin.runHere("Setup"))
      def run(flow: String, more: (Privilege, String)*): FlowExecutionResult =
        val p = RemoteStagesProject(
          Map("f.wv" -> writes),
          storage,
          principal = alice,
          accessControl = alicesPolicy(more*)
        )
        if isRemote then
          p.run(flow, OnlyThere())
        else
          p.runHere(flow)

      for flow <- Seq("Append", "Replace", "Keyed", "Named(name = 'kept')") do
        flow -> deniedStages(run(flow)) shouldBe flow -> Seq("a")
      admin.tableRows("kept") shouldBe Seq(Seq(1))
      // append isn't enough to replace rows
      deniedStages(run("Replace", Privilege.append -> "kept")) shouldBe Seq("a")
      deniedStages(run("Keyed", Privilege.append -> "kept")) shouldBe Seq("a")

      check(run("Append", Privilege.append -> "kept"))
      check(run("Named(name = 'kept')", Privilege.append -> "kept"))
      admin.tableRows("kept") shouldBe Seq(Seq(1), Seq(2), Seq(4))
      check(run("Replace", Privilege.write -> "kept"))
      admin.tableRows("kept") shouldBe Seq(Seq(3))

      // create on the schema is enough for a new table, once
      check(run("Create"))
      deniedStages(run("Create")) shouldBe Seq("a")
      admin.tableRows("made") shouldBe Seq(Seq(5))
      // Also when an earlier stage of the run made the table
      deniedStages(run("Twice")) shouldBe Seq("b")
      admin.tableRows("twice") shouldBe Seq(Seq(6))
      // The table was new when the stage began to wait
      deniedStages(run("Waits")) shouldBe Seq("b")
      admin.tableRows("late") shouldBe Seq(Seq(8))
    }

  end for

  test("should let only one of the stages that run at the same time create a table") {
    val storage = newDatabase()
    val stages  = (1 to 4).map(i => s"  stage s${i} = from [[${i}]] as t(id) | append to made")
    val p       = RemoteStagesProject(
      Map("f.wv" -> stages.mkString("flow F = {\n", "\n", "\n}")),
      storage,
      principal = alice,
      accessControl = alicesPolicy()
    )
    val r = p.runHere("F")
    deniedStages(r).size shouldBe 3
    RemoteStagesProject(Map("f.wv" -> writes), storage).tableRows("made").size shouldBe 1
  }

  test("should refuse a task whose table was made after the check of its owner") {
    val database = newDatabase()
    val admin    = RemoteStagesProject(Map("f.wv" -> writes), database)
    val p        = RemoteStagesProject(
      Map("f.wv" -> writes),
      database,
      principal = alice,
      accessControl = alicesPolicy()
    )
    val r = p.run("Append", Launcher(_ => check(admin.runHere("Setup"))))
    deniedStages(r) shouldBe Seq("a")
    admin.tableRows("kept") shouldBe Seq(Seq(1))
  }

  test("should not check the write of a stage again that has committed") {
    val database = newDatabase()
    val p        = RemoteStagesProject(
      Map("f.wv" -> """flow F = {
          |  stage add with { retries: 2, retry_delay: 1ms } = from [[1]] as t(id) | append to kept
          |}""".stripMargin),
      database,
      principal = alice,
      accessControl = alicesPolicy()
    )
    // Commits, and then fails as if its answer was lost
    val losing = TestStageLauncher { task =>
      FlowStageTask.run(task, Files.createTempDirectory("wvlet-querier").toString)
      throw IllegalStateException("lost")
    }
    check(p.run("F", losing))
    RemoteStagesProject(Map("f.wv" -> writes), database).tableRows("kept") shouldBe Seq(Seq(1))
  }

  test("should refuse a task of another version of Wvlet") {
    val p = RemoteStagesProject(
      Map("f.wv" -> "flow F = {\n  stage a = from [[1]] as t(id)\n}"),
      newDatabase()
    )
    val launcher = Launcher()
    check(p.run("F", launcher))
    val e = intercept[WvletLangException](
      FlowStageTask.run(
        launcher.tasks.peek().copy(wvletVersion = "0.0.1"),
        Files.createTempDirectory("wvlet-querier").toString
      )
    )
    e.getMessage shouldContain "comes from Wvlet 0.0.1"
  }

  test("should keep every stage here when a setting can't be sent") {
    val p = RemoteStagesProject(
      Map("f.wv" -> "flow F = {\n  stage a = from [[1]] as t(id)\n}"),
      newDatabase() + ("prepareTPCH" -> false)
    )
    val launcher = Launcher()
    check(p.run("F", launcher))
    launcher.tasks.isEmpty shouldBe true
  }

  test("should run a stage elsewhere beside one that reads another connector") {
    val p = RemoteStagesProject(
      Map("f.wv" -> """flow F = {
          |  stage src = from [[1], [2]] as t(id)
          |  stage foreign = from duck.information_schema.schemata | limit 1 | select 1 as id
          |  stage both = from src | join foreign on src.id = foreign.id | select src.id
          |}""".stripMargin),
      newDatabase(),
      otherConnectors = Seq(ConnectorConfig("duck", "duckdb"))
    )
    val launcher = Launcher()
    val r        = p.run("F", launcher)
    check(r)
    launcher.stages shouldBe Set("src", "both")
    p.rows(r, "both") shouldBe Seq(Seq(1))
  }

  test("should keep a flow here whose name another flow has") {
    val p = RemoteStagesProject(
      Map(
        "a.wv" -> "flow F = {\n  stage a = from [[1]] as t(id)\n}",
        "b.wv" -> "flow F = {\n  stage a = from [[2]] as t(id)\n}"
      ),
      newDatabase()
    )
    val launcher = Launcher()
    check(p.run("F", launcher))
    launcher.tasks.isEmpty shouldBe true
  }

  test("should refuse source files outside the work folder") {
    val task = FlowStageTask(
      "r",
      "F",
      "a",
      1,
      runTime = "2026-01-01 00:00:00",
      sources = Map("../f.wv" -> ""),
      engine = FlowStageEngineSpec("db")
    )
    intercept[Exception](
      FlowStageTask.run(task, Files.createTempDirectory("wvlet-querier").toString)
    ).getMessage shouldContain "inside the project"
  }

end RemoteStagesTest
