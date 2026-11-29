package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

class WvletMainTest extends UniTest:
  private def capture(body: => Unit): String =
    val out = java.io.ByteArrayOutputStream()
    Console.withOut(out)(body)
    out.toString

  test("help") {
    WvletMain.main("--help")
    WvletMain.main("")
    WvletMain.main("version")
  }

  test("print the version for a bare wvlet without a terminal") {
    // Tests run without a terminal, so a bare `wvlet` must not wait for REPL input
    WvletMain.isInteractiveTerminal shouldBe false
    capture(WvletMain.main(Array.empty[String])) shouldContain "wvlet "
  }

  test("exit successfully with --version") {
    capture(WvletMain.main("--version")) shouldContain "wvlet version:"
  }

  test("run REPL commands with wvlet repl") {
    capture(
      WvletMain.main(Array("repl", "-c", "from [[1, 'a']] as t(id, name) select name"))
    ) shouldContain "name"
  }

  test("print the last result as CSV with run --format csv") {
    val csv = capture(
      WvletMain.main(Array("run", "--format", "csv", "from [[1, 'a']] as t(id, name) select name"))
    )
    csv shouldContain "name"
  }

  test("print every row with run --format csv") {
    val q   = "from tpch.tiny.nation as a join tpch.tiny.nation as b on true select a.n_name"
    val csv = capture(WvletMain.main(Array("run", "--format", "csv", q)))
    csv.linesIterator.count(_.nonEmpty) shouldBe 626
  }

  test("read every row of only the final query with run --format csv") {
    // The tested query is not printed: its _.rows keep the displayed 40 rows
    val q   = "from tpch.tiny.orders test _.size should be 15000 limit 100 select o_orderkey"
    val csv = capture(WvletMain.main(Array("run", "--format", "csv", q)))
    csv.linesIterator.count(_.nonEmpty) shouldBe 101
    val d = "from tpch.tiny.orders debug { limit 50 test _.size should be 50 } limit 100"
    capture(WvletMain.main(Array("run", "--format", "csv", d)))
      .linesIterator
      .count(_.nonEmpty) shouldBe 101
  }

  test("fail run when a test assertion fails") {
    val e = intercept[WvletLangException] {
      WvletMain.main(Array("run", "from [[1]] as t(x) test _.size should be 2"))
    }
    e.statusCode shouldBe StatusCode.TEST_FAILED
  }

  test("start server test") {
    WvletMain.main("server --quit-immediately")
  }

end WvletMainTest
