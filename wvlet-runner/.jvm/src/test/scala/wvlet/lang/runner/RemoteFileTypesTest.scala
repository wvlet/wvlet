package wvlet.lang.runner

import wvlet.lang.access.*
import wvlet.lang.api.Span
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.compiler.Context
import wvlet.lang.model.expr.DoubleQuotedIdentifier
import wvlet.lang.model.plan.TableRef
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.engine.RangeServer
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.control.Control
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*

/** Methods on the columns of remote Parquet files, and which requests compiling sends for them */
class RemoteFileTypesTest extends UniTest:
  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private val server = RangeServer()

  override def afterAll: Unit = server.close()

  private def newFolder(): Path = Files.createTempDirectory("wvlet-remote-types").toRealPath()

  private val profile = Profile(
    "test",
    Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true))
  )

  private def parquet(rows: String): Array[Byte] =
    val dir   = newFolder()
    val embed = WvletEmbed.open(dir.toString)
    try embed.query(s"${rows}\nsave to 'x.parquet'")
    finally embed.close()
    Files.readAllBytes(dir.resolve("x.parquet"))

  private val numbers = parquet("from [[16, 'ab']] as t(n, s)")
  private val texts   = parquet("from [['cd', 'ab']] as t(n, s)")

  private def put(name: String, bytes: Array[Byte], etag: String): String =
    server.put(s"/${name}", bytes, Some(s"\"${etag}\""))
    s"${server.url}/${name}"

  private def requestsOf(name: String): Int = server
    .requests
    .asScala
    .count(_.path.startsWith(s"/${name}"))

  private def withRunners(dir: Path)(body: (String => QueryResult) => Unit): Unit =
    val workEnv  = WorkEnv(dir.toString, logLevel = LogLevel.WARN)
    val provider = ConnectorProvider(workEnv)
    val script   = WvletScriptRunner(
      workEnv,
      WvletScriptRunnerConfig(
        interactive = false,
        profile = profile,
        catalog = None,
        schema = None
      ),
      QueryExecutor(provider, profile, workEnv),
      ThreadManager()
    )
    try
      body(q => script.runStatement(QueryRequest(q)))
    finally
      script.close()
      provider.close()
    val lite = PlanScriptRunner(workEnv, profile, interactive = false)
    try body(q => lite.runStatement(QueryRequest(q)))
    finally lite.close()

  private def succeed(r: QueryResult): Unit = r.getAllErrors.headOption.foreach(e => throw e)

  test("resolve methods on a remote file's columns") {
    val url = put("a.parquet", numbers, "a1")
    val q = s"from '${url}'\nselect n.sqrt as a, s.upper as b\ntest _.rows should be [[4.0, 'AB']]"
    withRunners(newFolder())(run => succeed(run(q)))
    val embed = WvletEmbed.open(newFolder().toString)
    try embed.query(q)
    finally embed.close()
  }

  test("resolve them in a model, also one that another model reads") {
    val url = put("m.parquet", numbers, "m1")
    val dir = newFolder()
    Files.writeString(
      dir.resolve("m.wv"),
      s"model roots = {\n  from '${url}'\n  select n.sqrt as a\n}"
    )
    Files.writeString(
      dir.resolve("k.wv"),
      "model doubled = {\n  from roots\n  select a.floor as b\n}"
    )
    withRunners(dir) { run =>
      succeed(run("from doubled\nselect b.sqrt as c\ntest _.rows should be [[2.0]]"))
      succeed(run("from roots\ntest _.rows should be [[4.0]]"))
    }
  }

  test("send no request for the files of models that a query doesn't use") {
    val url = put("unused.parquet", numbers, "u1")
    val dir = newFolder()
    Files.writeString(
      dir.resolve("m.wv"),
      s"model unused_model = {\n  from '${url}'\n  select n.sqrt as a\n}"
    )
    withRunners(dir) { run =>
      val before = requestsOf("unused")
      succeed(run("from [[1]] as t(x)\nselect x"))
      requestsOf("unused") shouldBe before
      // Left out before, and typed once a query uses it
      succeed(run("from unused_model\ntest _.rows should be [[4.0]]"))
      (requestsOf("unused") > before) shouldBe true
      RemoteFiles.clear()
    }
  }

  test("read the footer once for compiling and running") {
    RemoteFiles.clear()
    val url = put("once.parquet", numbers, "o1")
    val dir = newFolder()
    withRunners(dir) { run =>
      RemoteFiles.clear()
      val start = requestsOf("once")
      succeed(run(s"from '${url}'\nselect n + 1 as a\ntest _.rows should be [[17]]"))
      val typed = requestsOf("once") - start
      RemoteFiles.clear()
      val again = requestsOf("once")
      succeed(run(s"from '${url}'\nselect n::long + 1 as a\ntest _.rows should be [[17]]"))
      requestsOf("once") - again shouldBe typed
      // The probe, the footer, and the data at most
      (typed <= 3) shouldBe true
    }
  }

  test("see the new columns of a replaced file") {
    val dir = newFolder()
    val url = s"${server.url}/r.parquet"
    Files.writeString(dir.resolve("m.wv"), s"model replaced = {\n  from '${url}'\n  select n\n}")
    withRunners(dir) { run =>
      put("r.parquet", numbers, "r1")
      RemoteFiles.clear()
      succeed(run("from replaced\nselect n.sqrt as a\ntest _.rows should be [[4.0]]"))
      put("r.parquet", texts, "r2")
      RemoteFiles.clear()
      succeed(run("from replaced\nselect n.upper as a\ntest _.rows should be [['CD']]"))
    }
  }

  test("see the new columns of a replaced file in a model of an earlier statement") {
    val dir = newFolder()
    val url = s"${server.url}/e.parquet"
    Files.writeString(dir.resolve("m.wv"), s"model in_folder = {\n  from '${url}'\n  select n\n}")
    withRunners(dir) { run =>
      put("e.parquet", numbers, "e1")
      RemoteFiles.clear()
      succeed(run(s"model direct = {\n  from '${url}'\n  select n\n}"))
      succeed(run("model through = {\n  from in_folder\n}"))
      succeed(run("from direct\nselect n.sqrt as a\ntest _.rows should be [[4.0]]"))
      succeed(run("from through\nselect n.sqrt as a\ntest _.rows should be [[4.0]]"))
      put("e.parquet", texts, "e2")
      RemoteFiles.clear()
      succeed(run("from direct\nselect n.upper as a\ntest _.rows should be [['CD']]"))
      succeed(run("from through\nselect n.upper as a\ntest _.rows should be [['CD']]"))
      val before = requestsOf("e.parquet")
      succeed(run("from [[1]] as t(x)"))
      requestsOf("e.parquet") shouldBe before
    }
  }

  test("use a model again after its file was missing") {
    val url = s"${server.url}/gone.parquet"
    withRunners(newFolder()) { run =>
      put("gone.parquet", numbers, "g1")
      RemoteFiles.clear()
      succeed(run(s"model back = {\n  from '${url}'\n  select n.sqrt as a\n}"))
      server.objects.remove("/gone.parquet")
      RemoteFiles.clear()
      run("from back").hasError shouldBe true
      succeed(run("from [[1]] as t(x)"))
      put("gone.parquet", numbers, "g1")
      RemoteFiles.clear()
      succeed(run("from back\ntest _.rows should be [[4.0]]"))
    }
  }

  test("leave remote files untyped when compiling only") {
    val url = put("c.parquet", numbers, "c1")
    val dir = newFolder().toString
    val c   = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(dir), dbType = DBType.Wvlet)
    )
    val session = WvletEngineSession(ConnectorConfig(name = "wvlet", `type` = "wvlet"), dir)
    try
      c.setDefaultCatalog(session.catalog)
      c.compileSingleUnit(CompilationUnit.fromWvletString(s"from '${url}'")).reportAllErrors
      requestsOf("c.parquet") shouldBe 0
    finally
      session.close()
  }

  test("send no request when compiling, also if a project has a folder named as the URL") {
    val url = put("d.csv", "n\n1\n".getBytes, "d1")
    // In the current folder, as when `wvlet compile` runs in the project's folder
    val local   = Path.of(url.replace("//", "/"))
    val parents = Iterator.iterate(local.getParent)(_.getParent).takeWhile(_ != null).toSeq
    parents.exists(Files.exists(_)) shouldBe false
    try
      Files.createDirectories(local.getParent)
      Files.writeString(local, "n\n1\n")
      val c = Compiler(
        CompilerOptions(
          sourceFolders = Nil,
          workEnv = WorkEnv(newFolder().toString),
          dbType = DBType.DuckDB
        )
      )
      c.compileSingleUnit(CompilationUnit.fromWvletString(s"from '${url}'"))
      requestsOf("d.csv") shouldBe 0
    finally
      (local +: parents).foreach(Files.deleteIfExists(_))
  }

  test("inline a definition over a remote file whose columns are unknown") {
    val c = Compiler(
      CompilerOptions(
        sourceFolders = Nil,
        workEnv = WorkEnv(newFolder().toString),
        dbType = DBType.DuckDB
      )
    )
    val unit = CompilationUnit.fromWvletString(
      s"def rate = 0.1\nfrom '${server.url}/e.csv'\nselect price * rate as r"
    )
    val result = c.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context.withCompilationUnit(unit)) shouldContain "0.1"
    requestsOf("e.csv") shouldBe 0
  }

  private def runFlow(loaded: FlowRunLauncher.LoadedFlows, name: String, workEnv: WorkEnv) =
    Control.withResource(FlowRunStore.forWorkEnv(workEnv)) { store =>
      FlowRunLauncher.execute(loaded, name, storedIn(workEnv), workEnv, store)
    }

  private def storedIn(workEnv: WorkEnv): Profile = ModelBuildPlan.withBuildStorage(
    profile,
    workEnv.path
  )

  private def rowsOf(table: String, workEnv: WorkEnv)(using Context): Seq[Seq[Any]] =
    val session = WvletEngineSession(storedIn(workEnv).defaultEngine, workEnv.path)
    try
      session
        .execute(TableRef(DoubleQuotedIdentifier(table, Span.NoSpan), Span.NoSpan), Int.MaxValue)
        .rows
        .map(_.values.toSeq)
        .toSeq
    finally session.close()

  test("type the files of a flow's stages as they are when each stage runs") {
    val url  = put("f.parquet", numbers, "f1")
    val poll = put("poll.parquet", numbers, "p1")
    val dir  = newFolder()
    Files.writeString(
      dir.resolve("f.wv"),
      s"""flow typed_flow(least: int = 3) = {
         |  stage a = from '${url}'
         |    | where n.sqrt > least
         |    | select n.sqrt as r, s.upper as u
         |  stage b = from a
         |    | select r.floor as f, u.lower as l
         |    save to flow_out
         |}
         |flow waiting_flow = {
         |  stage c with { poll_interval: 10ms, timeout: 1m } =
         |    from '${poll}' | select n, s.upper as u | wait until _.u = 'AB'
         |}""".stripMargin
    )
    RemoteFiles.clear()
    val workEnv = WorkEnv(dir.toString, logLevel = LogLevel.WARN)
    val before  = requestsOf("f.parquet") + requestsOf("poll.parquet")
    val loaded  = FlowRunLauncher.loadFlows(dir.toString, workEnv, Some(storedIn(workEnv)))
    requestsOf("f.parquet") + requestsOf("poll.parquet") shouldBe before
    given Context = loaded.compileResult.context

    val first = runFlow(loaded, "typed_flow", workEnv)
    first.stageResults.flatMap(_.error).foreach(e => throw e)
    rowsOf("flow_out", workEnv) shouldBe Seq(Seq(4.0, "ab"))

    // Loaded before the file got other columns, as in a scheduler
    put("f.parquet", parquet("from [['x', 25]] as t(s, n)"), "f2")
    RemoteFiles.clear()
    val second = runFlow(loaded, "typed_flow", workEnv)
    second.stageResults.flatMap(_.error).foreach(e => throw e)
    rowsOf("flow_out", workEnv) shouldBe Seq(Seq(5.0, "x"))

    val waited = runFlow(loaded, "waiting_flow", workEnv)
    waited.stageResults.flatMap(_.error).foreach(e => throw e)
  }

  test("type a stage's remote file along with a table of another connector") {
    val url = put("with_table.parquet", numbers, "w1")
    val dir = newFolder()
    Files.writeString(
      dir.resolve("f.wv"),
      s"""flow both = {
         |  stage a = from duck.main.names as d | join '${url}' as f on d.n = f.n
         |    select f.n.sqrt as r, f.s.upper as u, d.name
         |    save to both_out
         |}""".stripMargin
    )
    val workEnv = WorkEnv(dir.toString, logLevel = LogLevel.WARN)
    val duck    = ConnectorConfig(
      name = "duck",
      `type` = "duckdb",
      properties = Map("path" -> dir.resolve("app.db").toString)
    )
    val both = storedIn(workEnv).copy(connectors = storedIn(workEnv).connectors :+ duck)
    Control.withResource(ConnectorProvider(workEnv)) {
      _.getDBConnector(duck).execute("create table names as select 16 as n, 'x' as name")
    }
    val loaded = FlowRunLauncher.loadFlows(dir.toString, workEnv, Some(both))
    val result =
      Control.withResource(FlowRunStore.forWorkEnv(workEnv)) { store =>
        FlowRunLauncher.execute(loaded, "both", both, workEnv, store)
      }
    result.stageResults.flatMap(_.error).foreach(e => throw e)
    given Context = loaded.compileResult.context
    rowsOf("both_out", workEnv) shouldBe Seq(Seq(4.0, "AB", "x"))
  }

  test("run a flow of remote files as a user who isn't an admin") {
    val url = put("as_user.parquet", numbers, "f1")
    val dir = newFolder()
    Files.writeString(
      dir.resolve("f.wv"),
      s"""flow as_user = {
         |  stage a = from [[16]] as t(n)
         |  stage b = from a | join '${url}' as f on a.n = f.n | select f.s.upper as u
         |  stage c with { poll_interval: 10ms, timeout: 1m } =
         |    from a | join '${url}' as f on a.n = f.n | select f.s as s | wait until _.s = 'ab'
         |}""".stripMargin
    )
    val workEnv = WorkEnv(dir.toString, logLevel = LogLevel.WARN)
    val access  = InMemoryAccessControl(
      AccessPolicy(grants =
        Seq(Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")))
      )
    )
    val alice                     = Principal("alice", org = Some("acme"))
    def states(): Seq[StageState] =
      val loaded = FlowRunLauncher.loadFlows(
        dir.toString,
        workEnv,
        Some(storedIn(workEnv)),
        alice,
        access
      )
      runFlow(loaded, "as_user", workEnv).stageResults.map(_.state)
    val prev = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(
      RemoteAccessPolicy.allowPrefixes(Nil, Map("files" -> s"${server.url}/"))
    )
    try
      states().contains(StageState.Failed) shouldBe true
      access.grant(Grant(Privilege.read, SecurableObject.location("files"), Grantee.User("alice")))
      states().distinct shouldBe List(StageState.Success)
    finally
      RemoteAccess.setProcessPolicy(prev)
  }

  test("run a stage as loaded, or with the types of what it reaches only") {
    val url   = put("reached.parquet", numbers, "r1")
    val other = put("unreached.parquet", numbers, "u1")
    val dir   = newFolder()
    // Read by its file name, with no definition
    Files.writeString(dir.resolve("q.wv"), s"from '${url}'\nselect n")
    Files.writeString(
      dir.resolve("a.wv"),
      s"""flow twice = {
         |  stage load = from [[0]] as t(n) | select n as r
         |    save to twice_out
         |}""".stripMargin
    )
    Files.writeString(
      dir.resolve("f.wv"),
      s"""model roots = {
         |  from '${url}'
         |  select n.sqrt as r
         |}
         |flow twice = {
         |  stage load = from roots | select r
         |    save to twice_out
         |}
         |flow by_query = {
         |  stage a = from 'q.wv' | select n.sqrt as r
         |  stage b = from a save to by_query_out
         |}
         |flow local = {
         |  stage a = from [[1]] as t(n) | select n
         |    save to local_out
         |}""".stripMargin
    )
    Files.writeString(
      dir.resolve("broken.wv"),
      s"""flow broken = {
         |  stage a = from '${other}' | select n.nothing as x
         |  stage b = from '${url}' | select n
         |    save to beside_out
         |}""".stripMargin
    )
    RemoteFiles.clear()
    val workEnv   = WorkEnv(dir.toString, logLevel = LogLevel.WARN)
    val loaded    = FlowRunLauncher.loadFlows(dir.toString, workEnv, Some(storedIn(workEnv)))
    given Context = loaded.compileResult.context
    val before    = requestsOf("reached")
    runFlow(loaded, "local", workEnv).hasError shouldBe false
    requestsOf("reached") shouldBe before
    requestsOf("unreached") shouldBe 0

    def run(name: String, table: String): Seq[Seq[Any]] =
      runFlow(loaded, name, workEnv).stageResults.flatMap(_.error).foreach(e => throw e)
      rowsOf(table, workEnv)
    run("by_query", "by_query_out") shouldBe Seq(Seq(4.0))

    // The flow of the second file that defines the name
    def only(file: String) = loaded.copy(flows =
      loaded.flows.filter(_._1.sourceFile.fileName == file)
    )
    val shadowed = only("f.wv")
    val typed    = loaded.typeStage(shadowed.find("twice")._2, "load")
    typed.map(_._1.span) shouldBe Some(shadowed.find("twice")._2.span)
    loaded.typeStage(only("a.wv").find("twice")._2, "load") shouldBe None

    // The unit doesn't compile with the types: stage b runs without them
    runFlow(loaded, "broken", workEnv).stageResults.map(_.state) shouldBe
      List(StageState.Failed, StageState.Success)
    rowsOf("beside_out", workEnv) shouldBe Seq(Seq(16))
  }

  test("type the files of a model when it is built") {
    val url    = put("b.parquet", numbers, "b1")
    val other  = put("other.parquet", numbers, "o1")
    val dir    = newFolder()
    val config = "with { materialized: 'table' }"
    Files.writeString(
      dir.resolve("m.wv"),
      s"""model roots ${config} = {
         |  from '${url}'
         |  select n.sqrt as r
         |}""".stripMargin
    )
    Files.writeString(
      dir.resolve("k.wv"),
      s"model floors ${config} = {\n  from roots\n  select r.floor as f\n}"
    )
    Files.writeString(
      dir.resolve("o.wv"),
      s"model unselected ${config} = {\n  from '${other}'\n  select n.sqrt as r\n}"
    )
    RemoteFiles.clear()
    val workEnv = WorkEnv(dir.toString, logLevel = LogLevel.WARN)
    val start   = requestsOf("b.parquet")
    val plan    = ModelBuildPlan.plan(dir.toString, workEnv, List("+floors"), DBType.Wvlet)
    plan.dryRunActions(storedIn(workEnv), workEnv, fullRefresh = false)
    requestsOf("b.parquet") shouldBe start
    given Context = plan.context

    def check(result: FlowExecutionResult): Unit =
      result.stageResults.flatMap(_.error).foreach(e => throw e)
      result.stageResults.map(_.name) shouldBe List("roots", "floors")
      rowsOf("floors", workEnv) shouldBe Seq(Seq(4.0))

    check(
      Control.withResource(FlowRunStore.forWorkEnv(workEnv)) { store =>
        ModelBuildLauncher.execute(plan, storedIn(workEnv), workEnv, store)
      }
    )
    check(Control.withResource(ModelBuilder(storedIn(workEnv), workEnv))(_.build(plan)))
    requestsOf("other.parquet") shouldBe 0
  }

  test("type the files of data tests when they run") {
    val url = put("t.parquet", numbers, "t1")
    val dir = newFolder()
    Files.writeString(
      dir.resolve("m.wv"),
      s"""type root_row = {
         |  r: double not null
         |}
         |
         |model stg_roots extends root_row = {
         |  from '${url}'
         |  select n.sqrt as r
         |}
         |
         |model tested_roots with { materialized: 'table' } = {
         |  from stg_roots
         |}""".stripMargin
    )
    Files.writeString(
      dir.resolve("t.wv"),
      """from tested_roots
        |where r.floor > 4
        |test _.size should be 0
        |
        |from stg_roots
        |where r.floor > 3
        |test _.size should be 1
        |""".stripMargin
    )
    val workEnv = WorkEnv(dir.toString, logLevel = LogLevel.WARN)
    val plan    = ModelBuildPlan.plan(dir.toString, workEnv, Nil, DBType.Wvlet)
    def check(result: FlowExecutionResult): Unit =
      result.stageResults.flatMap(_.error).foreach(e => throw e)
      result.stageResults.filter(_.isTest).map(_.name).toSet shouldBe
        Set("stg_roots: r not null", "t.wv:1", "t.wv:5")
    check(
      Control.withResource(FlowRunStore.forWorkEnv(workEnv)) { store =>
        ModelBuildLauncher.execute(plan, storedIn(workEnv), workEnv, store)
      }
    )
    check(Control.withResource(ModelBuilder(storedIn(workEnv), workEnv))(_.build(plan)))
  }

  test("report a missing file when the query scans it") {
    withRunners(newFolder()) { run =>
      val e = run(s"from '${server.url}/missing.parquet'\nselect n").getAllErrors.head
      e.getMessage shouldContain "missing.parquet"
    }
  }

end RemoteFileTypesTest
