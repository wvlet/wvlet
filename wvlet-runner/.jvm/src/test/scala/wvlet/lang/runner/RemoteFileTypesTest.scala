package wvlet.lang.runner

import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.engine.RangeServer
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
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

  test("report a missing file when the query scans it") {
    withRunners(newFolder()) { run =>
      val e = run(s"from '${server.url}/missing.parquet'\nselect n").getAllErrors.head
      e.getMessage shouldContain "missing.parquet"
    }
  }

end RemoteFileTypesTest
