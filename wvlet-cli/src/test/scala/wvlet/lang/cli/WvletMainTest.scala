package wvlet.lang.cli

import wvlet.lang.compiler.WvletHome
import wvlet.lang.engine.distributed.WorkerLauncher
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.util.concurrent.TimeUnit

class WvletMainTest extends UniTest:
  test("help") {
    WvletMain.main("--help")
    WvletMain.main("")
    WvletMain.main("--version")
  }

  test("print the same help for a group without a command as with -h") {
    def run(args: Seq[String]): String = captureStdout(WvletMain.main(args.toArray))
    val groups                         = CommandTree
      .paths(WvletMain.launcher)
      .filter(CommandSpec.of(WvletMain.launcher, _).commands.nonEmpty)
    groups shouldContain Seq("server", "job")
    (Nil +: groups).foreach { group =>
      val help = run(group)
      help shouldContain s"usage: ${("wvlet" +: group).mkString(" ")} ["
      help shouldBe run(group :+ "-h")
    }
  }

  test("follow the rules of the command tree") {
    CommandHelpTest.problemsOf(WvletMain.launcher) shouldBe Nil
  }

  test("name the closest command, also of the JVM CLI's own ones, for an unknown command") {
    def error(args: String*): String =
      intercept[WvletLangException](WvletMain.main(args.toArray)).getMessage
    error("biuld") shouldContain "Did you mean `wvlet build`?"
    error("servre") shouldContain "Did you mean `wvlet server`?"
    error("token") shouldContain "Did you mean `wvlet server token`?"
    error("flow", "lst") shouldContain "Unknown command: wvlet flow lst."
    // `plugin` is two edits away
    error("login") shouldContain "Did you mean `wvlet server login`?"
    // The help leaves `flow stage` out
    error("flow", "stag") shouldNotContain "Did you mean"
  }

  test("exit successfully with --version") {
    captureStdout(WvletMain.main("--version")) shouldContain "wvlet version:"
  }

  test("run REPL commands with wvlet repl") {
    captureStdout(
      WvletMain.main(Array("repl", "-c", "from [[1, 'a']] as t(id, name) select name"))
    ) shouldContain "│ a "
  }

  test("print the last result as CSV with run --format csv") {
    val csv = captureStdout(
      WvletMain.main(Array("run", "--format", "csv", "from [[1, 'a']] as t(id, name) select name"))
    )
    csv.trim shouldBe "name\na"
  }

  test("print every row with run --format csv") {
    val q   = "from tpch.tiny.nation as a join tpch.tiny.nation as b on true select a.n_name"
    val csv = captureStdout(WvletMain.main(Array("run", "--format", "csv", q)))
    csv.linesIterator.count(_.nonEmpty) shouldBe 626
  }

  test("read every row of only the final query with run --format csv") {
    // The tested query is not printed: its _.rows keep the displayed 40 rows
    val q   = "from tpch.tiny.orders test _.size should be 15000 limit 100 select o_orderkey"
    val csv = captureStdout(WvletMain.main(Array("run", "--format", "csv", q)))
    csv.linesIterator.count(_.nonEmpty) shouldBe 101
    val d = "from tpch.tiny.orders debug { limit 50 test _.size should be 50 } limit 100"
    captureStdout(WvletMain.main(Array("run", "--format", "csv", d)))
      .linesIterator
      .count(_.nonEmpty) shouldBe 101
  }

  test("fail run when a test assertion fails") {
    val e = intercept[WvletLangException] {
      WvletMain.main(Array("run", "from [[1]] as t(x) test _.size should be 2"))
    }
    e.statusCode shouldBe StatusCode.TEST_FAILED
  }

  // Each query runs for minutes without a timeout
  Seq(
    "wvlet" -> (
      "from tpch.sf1.lineitem as a join tpch.sf1.lineitem as b on a.l_orderkey < b.l_partkey " +
        "and a.l_comment < b.l_comment agg _.count as c"
    ),
    "duckdb" ->
      "from sql\"select count(*) as c from range(10000000) a, range(1000000) b where hash(a.range + b.range) = 1\""
  ).foreach { (engine, query) =>
    test(s"stop a run on ${engine} at its --timeout") {
      val start = System.nanoTime()
      val e     = intercept[WvletLangException] {
        WvletMain.main(Array("run", "-t", engine, "--timeout", "1s", query))
      }
      e.statusCode shouldBe StatusCode.OPERATION_TIMED_OUT
      ((System.nanoTime() - start) / 1000000000L < 30) shouldBe true
    }
  }

  test("start server test") {
    // In a process with a home of its own: the user's could hold the settings of a real server
    val home = Files.createTempDirectory("wvlet-main-test")
    val log  = home.resolve("server.log")
    val pb   = ProcessBuilder(
      ProcessHandle.current().info().command().get(),
      s"-Duser.home=${home}",
      "-cp",
      WorkerLauncher.LocalProcess.currentClasspath,
      "wvlet.lang.cli.WvletMain",
      "server",
      "start",
      "--quit-immediately"
    ).directory(home.toFile).redirectErrorStream(true).redirectOutput(log.toFile)
    pb.environment().put(WvletHome.EnvName, home.toString)
    val p = pb.start()
    try
      p.waitFor(60, TimeUnit.SECONDS) shouldBe true
      Files.readString(log) shouldContain "Wvlet server started"
      p.exitValue() shouldBe 0
    finally
      p.destroyForcibly()
  }

end WvletMainTest
