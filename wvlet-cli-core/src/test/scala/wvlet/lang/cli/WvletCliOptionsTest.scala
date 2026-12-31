package wvlet.lang.cli

import wvlet.lang.compiler.Name
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.runner.TableRows

import scala.collection.immutable.ListMap

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Profile
import wvlet.uni.cli.launcher.Launcher
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

/** The option set shared by the npm, Native, and JVM `wvlet` commands */
class WvletCliOptionsTest extends UniTest:

  private def runCli(args: String*): String =
    val out = java.io.ByteArrayOutputStream()
    Console.withOut(out) {
      Launcher.of[WvletCli].execute(args.toArray)
    }
    out.toString

  test("use the default profile without -t or -p") {
    WvletCliCompileOption()
      .resolveProfile(Profile.defaultWvletProfile)
      .defaultEngine
      .`type` shouldBe "wvlet"
  }

  test("use the built-in profile of the -t engine") {
    val engine =
      WvletCliCompileOption(targetDBType = Some("duckdb"))
        .resolveProfile(Profile.defaultWvletProfile)
        .defaultEngine
    engine.`type` shouldBe "duckdb"
    engine.catalog shouldBe Some("memory")
  }

  test("override the default engine's catalog and schema") {
    val engine =
      WvletCliCompileOption(catalog = Some("c1"), schema = Some("s1"))
        .resolveProfile(Profile.defaultDuckDBProfile)
        .defaultEngine
    engine.catalog shouldBe Some("c1")
    engine.schema shouldBe Some("s1")
  }

  test("apply connection flags to the default engine") {
    val engine =
      WvletCliRunOption(host = Some("h"), port = Some(1234), useHttps = true)
        .applyTo(Profile.defaultWvletProfile)
        .defaultEngine
    engine.host shouldBe Some("h")
    engine.port shouldBe Some(1234)
    engine.useHttps shouldBe Some(true)
  }

  test("turn HTTPS off with --no-https") {
    val engine =
      WvletCliRunOption(host = Some("h"), noHttps = true)
        .applyTo(Profile.defaultWvletProfile)
        .defaultEngine
    engine.useHttps shouldBe Some(false)
  }

  test("reject --https with --no-https") {
    intercept[WvletLangException] {
      WvletCliRunOption(host = Some("h"), useHttps = true, noHttps = true).applyTo(
        Profile.defaultWvletProfile
      )
    }
  }

  test("compile with --catalog and --strict") {
    val sql = runCli("compile", "--catalog", "c1", "--strict", "from [[1, 'a']] as t(id, name)")
    sql shouldContain "select"
    val query = "from [[1]] as t(id) select no_such_column"
    runCli("compile", query) shouldContain "no_such_column"
    intercept[WvletLangException](runCli("compile", "--strict", query)).getMessage shouldContain
      "no_such_column"
  }

  test("print the last result as CSV") {
    val csv = runCli("run", "--format", "csv", "from [[1, 'a']] as t(id, name) select name")
    csv.trim shouldBe "name\na"
  }

  test("print lists, maps, and structs as JSON in CSV") {
    val q =
      "from [[1]] as t(id) select [1, 2] as l, map {id: 1} as m, [[1], [2]] as n, ['x', null] as s"
    val csv = runCli("run", "--format", "csv", q).replace('"', '`')
    csv shouldContain "`[1,2]`,`{``1``:1}`,`[[1],[2]]`,`[``x``,null]`"
  }

  test("print both columns of a repeated name in CSV") {
    runCli("run", "--format", "csv", "from [[1, 2]] as t(a, b) select a, b as a") shouldContain
      "1,2"
  }

  test("keep CSV cells under their header without positional rows") {
    // Connectors may key rows by name only, where a repeated name keeps one value
    val schema = DataType.SchemaType(
      None,
      Name.NoTypeName,
      List("a", "a", "b").map(n => NamedType(Name.termName(n), DataType.LongType))
    )
    val t = TableRows(schema, Seq(ListMap("a" -> 2L, "b" -> 3L)), 1)
    WvletCliCommands.toCsv(t) shouldBe "a,a,b\n2,2,3\n"
    val b = TableRows(schema, Seq(ListMap("a" -> Array[Byte](1, 2), "b" -> 3L)), 1)
    WvletCliCommands.toCsv(b) shouldBe "a,a,b\nAQI=,AQI=,3\n"
  }

  test("reject an unknown --format") {
    val e = intercept[WvletLangException] {
      runCli("run", "--format", "json", "from [[1]] as t(id)")
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("reject an unknown --format before the query runs") {
    val file = IOPath.parse(s"target/run-format-${ULID.newULIDString}.csv")
    val run  = Seq("run", s"from [[1]] as t(id) save to '${file.path}'")
    intercept[WvletLangException](runCli(run ++ Seq("--format", "json")*)).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
    FileSystem.exists(file) shouldBe false
    // The same query writes the file with a known format
    runCli(run*)
    FileSystem.exists(file) shouldBe true
    FileSystem.delete(file)
  }

  test("take a relative --file from the work folder, and an absolute one as it is") {
    def path(file: String, folder: String) =
      WvletCliCompileOption(file = Some(file), workFolder = folder).filePath
    path("q.wv", "proj") shouldBe Some("proj/q.wv")
    path("q.wv", ".") shouldBe Some("q.wv")
    path("/tmp/q.wv", "proj") shouldBe Some("/tmp/q.wv")
    path("/tmp/q.wv", ".") shouldBe Some("/tmp/q.wv")
  }

  test("refuse --catalog and --schema for a wvlet server") {
    Seq("--catalog", "--schema").foreach { name =>
      val e = intercept[WvletLangException](
        runCli("run", "-t", "wvlet", "--host", "localhost", name, "s1", "from orders")
      )
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain name
    }
  }

  test("run a query that starts with a comment") {
    def run(args: String*): String =
      val out = java.io.ByteArrayOutputStream()
      Console.withOut(out)(WvletCli.execute(WvletCli.launcher, args.toArray))
      out.toString
    run("run", "-- top customers\nfrom [[1]] as t(id)") shouldContain "id"
    run("compile", "--\nfrom [[1]] as t(id)") shouldContain "id"
    intercept[WvletLangException](run("run", "--formt", "csv", "from [[1]] as t(id)"))
      .getMessage shouldContain "Unknown option"
    // The arguments of a job are a command line of its own
    val job = Array("job", "submit", "--", "psql", "-c", "-- a")
    WvletCli.protectLeadingComment(job).toSeq shouldBe job.toSeq
  }

  test("run REPL commands with -c") {
    val out = runCli("repl", "-c", "select 1 as answer", "-c", "help")
    out shouldContain "wv> select 1 as answer"
    out shouldContain "answer"
    out shouldContain "[commands]"
  }

  test("keep saved tables across REPL commands") {
    val out = runCli(
      "repl",
      "-c",
      "from [[41]] as t(x) save to repl_saved",
      "-c",
      "from repl_saved select x + 1 as y"
    )
    out shouldContain "42"
  }

  test("stop REPL commands at exit") {
    val out = runCli("repl", "-c", "exit", "-c", "select 7 as not_run")
    out.contains("not_run") shouldBe false
  }

  test("treat --version as a successful exit") {
    val e = intercept[WvletLangException] {
      WvletCliGlobalOption(displayVersion = true)
    }
    WvletCliCommands.isSuccessfulExit(e) shouldBe true
  }

  private def serverUri(opt: WvletCliRunOption): String = WvletCliCommands.serverBaseUri(
    opt.applyTo(Profile.defaultWvletProfile).defaultEngine
  )

  test("reach a wvlet server over HTTPS, except on this machine") {
    val remote = WvletCliRunOption(host = Some("wvlet.example.com"))
    serverUri(remote) shouldBe "https://wvlet.example.com:443"
    serverUri(remote.withPort(8443)) shouldBe "https://wvlet.example.com:8443"
    serverUri(remote.withNoHttps(true)) shouldBe "http://wvlet.example.com:9090"
    val local = WvletCliRunOption(host = Some("localhost"))
    serverUri(local) shouldBe "http://localhost:9090"
    serverUri(local.withUseHttps(true)) shouldBe "https://localhost:443"
  }

  test("fail on an unknown profile instead of running on another engine") {
    val e = intercept[WvletLangException] {
      WvletCliCompileOption(profile = Some("no_such_profile_in_tests")).resolveProfile(
        Profile.defaultWvletProfile
      )
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("fail on an unknown target instead of using another dialect") {
    def check(resolve: => Profile): Unit =
      val e = intercept[WvletLangException](resolve)
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain "Unknown target 'trnio'"
      e.getMessage shouldContain "duckdb, trino"

    val target = Some("trnio")
    check(WvletCliCompileOption(targetDBType = target).resolveProfile(Profile.defaultWvletProfile))
    check(WvletREPLOption(targetDBType = target).resolveProfile)
    check(WvletBuildOption(targetDBType = target).resolveProfile)
  }

  test("accept a target in any case") {
    WvletCliCompileOption(targetDBType = Some("Trino"))
      .resolveProfile(Profile.defaultWvletProfile)
      .defaultEngine
      .`type` shouldBe "trino"
  }

end WvletCliOptionsTest
