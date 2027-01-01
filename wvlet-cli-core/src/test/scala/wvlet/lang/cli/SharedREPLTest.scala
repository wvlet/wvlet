package wvlet.lang.cli

import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection.All
import wvlet.lang.catalog.Profile
import wvlet.lang.cli.terminal.HeadlessTerminal
import wvlet.lang.cli.terminal.UniTerminal
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.PlanScriptRunner
import wvlet.uni.cli.DisplayWidth
import wvlet.uni.cli.InMemoryTerminalIO
import wvlet.uni.cli.TerminalIO
import wvlet.uni.io.IO
import wvlet.uni.rx.Rx
import wvlet.uni.test.UniTest

import scala.util.Failure

/**
  * Drives the REPL of the npm and Native `wvlet` (the cross-platform script runner) with replayed
  * keystrokes, on the JVM, Node.js, and Native
  */
class SharedREPLTest extends UniTest:

  private case class ReplRun(io: InMemoryTerminalIO, workFolder: String):
    def screen: String = DisplayWidth.stripAnsi(io.output)

  private def runRepl(inputs: String*): Rx[ReplRun] =
    val workFolder = IO.createTempDirectory(prefix = "shared-repl-test").path
    // A .wv file keeps the history under the work folder, not in the cache other tests share
    IO.writeString(IO.path(workFolder, "empty.wv"), "-- placeholder\n")
    val workEnv = WorkEnv(path = workFolder)
    val io      = TerminalIO.inMemory(inputs.map(_.getBytes("UTF-8")))
    val runner  = PlanScriptRunner(workEnv, Profile.defaultWvletProfile, interactive = true)
    val repl    = WvletREPL(runner, UniTerminal(workEnv, io))
    repl
      .start()
      .map { _ =>
        repl.close()
        runner.close()
        ReplRun(io, workFolder)
      }

  test("read inputs until the end of input") {
    val saved = IO.path(IO.createTempDirectory(prefix = "shared-repl-test").path, "answer.csv")
    val query = s"from [[42]] as t(answer) save to '${saved.path}';"
    runRepl(s"${query}\r").map { r =>
      IO.readString(saved).linesIterator.toList shouldBe List("answer", "42")
      r.io.isRawMode shouldBe false
    }
  }

  test("fail once every given command has run, when one of them failed") {
    val workEnv = WorkEnv(path = IO.createTempDirectory(prefix = "shared-repl-test").path)
    val runner  = PlanScriptRunner(workEnv, Profile.defaultWvletProfile, interactive = false)
    val repl    = WvletREPL(runner, HeadlessTerminal())
    repl
      .start(List("from no_such_table", "from [[1]] as t(n) save to later"))
      .transform { result =>
        try
          result shouldMatch { case Failure(_: WvletCliCommands.ReportedFailure) =>
          }
          run(runner, "from later") shouldContain "│   1 │"
        finally
          repl.close()
          runner.close()
      }
  }

  test("describe the query above the cursor with Ctrl-J Ctrl-D") {
    runRepl("from [[1, 'x']] as t(id, name)\n\u0004", "\u0003").map { r =>
      r.screen shouldContain "describe"
      // The types aren't in the input
      r.screen shouldContain "string"
    }
  }

  test("run a subquery with Ctrl-J Ctrl-T") {
    runRepl("from [[6 * 7, 'subq']] as t(id, name)\n\u0014", "\u0003").map { r =>
      r.screen shouldContain "debug"
      r.screen shouldContain "42"
    }
  }

  test("move between lines of a multi-line query with Ctrl-P and Ctrl-N") {
    // Ctrl-P, Ctrl-A, Ctrl-K: rewrite the first line, then Ctrl-N, Ctrl-E: go back to the end
    runRepl("select 1 as x,\r2 as y;\u0010\u0001\u000bselect 7 as x,\u000e\u0005\r").map { r =>
      r.screen.replace("\r", "") shouldContain "wv> select 7 as x,\n  │ 2 as y;"
    }
  }

  test("complete a column of the query with Tab") {
    runRepl("from [[1, 'x']] as t(customer_id, name)\rwhere custo\t", "\u0003").map { r =>
      r.screen shouldContain "where customer_id"
    }
  }

  test("complete a keyword and add a space") {
    runRepl("from [[1]] as t(id)\rlimi\t3;\r").map { r =>
      r.screen shouldContain "limit 3;"
    }
  }

  test("list the candidates when several match") {
    runRepl("from [[1, 2]] as t(price_a, price_b)\rwhere pri\t\t", "\u0003").map { r =>
      r.screen shouldContain "where price_"
      r.screen shouldContain "price_a  price_b"
    }
  }

  private def withRunner[A](body: PlanScriptRunner => A): A =
    val workEnv = WorkEnv(path = IO.createTempDirectory(prefix = "shared-repl-test").path)
    val runner  = PlanScriptRunner(workEnv, Profile.defaultWvletProfile, interactive = true)
    try body(runner)
    finally runner.close()

  private def run(runner: PlanScriptRunner, statement: String): String =
    given QueryProgressMonitor = QueryProgressMonitor.noOp
    val result = runner.runStatement(QueryRequest(query = statement, querySelection = All))
    result.getError.foreach(throw _)
    result.toPrettyBox()

  test("complete the names and columns of an earlier statement") {
    withRunner { runner =>
      run(runner, "model my_sales = { from [[1]] as t(sales_id) }")
      runner.complete("from my_", 8).map(_.label) shouldContain "my_sales"
      runner.complete("from my_sales\nwhere ", 20).head.label shouldBe "sales_id"
    }
  }

  test("list the tables, files, and catalogs to read after from") {
    val workFolder = IO.createTempDirectory(prefix = "shared-repl-test").path
    IO.writeString(IO.path(workFolder, "sales.csv"), "id\n1\n")
    IO.writeString(IO.path(workFolder, "notes.txt"), "not a table")
    IO.writeString(IO.path(workFolder, "m.wv"), "model big_sales = { from 'sales.csv' }\n")
    val workEnv = WorkEnv(path = workFolder)
    val runner  = PlanScriptRunner(workEnv, Profile.defaultWvletProfile, interactive = true)
    val names   = NameCompleter(runner.complete, Set.empty, LocalFileCompleter(workEnv))
    def valuesAt(text: String): Seq[String] = names
      .complete(text, text.length)
      .candidates
      .map(_.value)
    try
      run(runner, "from [[1]] as t(id) save to saved_t")
      val expected = Seq("big_sales", "saved_t", "'sales.csv'", "tpcds.", "tpch.")
      valuesAt("from ") shouldBe expected
      valuesAt("from saved_t\njoin ") shouldBe expected
      valuesAt("from sa") shouldBe Seq("saved_t", "'sales.csv'")
      valuesAt("from tpch.") shouldContain "tiny."
      valuesAt("from tpch.tiny.li") shouldBe Seq("lineitem")
      // The members of a value aren't tables
      valuesAt("from tpch.tiny.nation as tpch\nwhere tpch.") shouldContain "n_name"
    finally
      runner.close()
  }

  test("leave the definitions of the session as they are when completing") {
    withRunner { runner =>
      run(runner, "model kept = { from [[1]] as t(first_def) }")
      val draft = "model kept = { from [[1]] as t(second_def) }\nfrom kept\nwhere "
      runner.complete(draft, draft.length)
      run(runner, "from kept") shouldContain "first_def"
      runner.complete("from kept\nwhere ", 16).map(_.label) shouldNotContain "second_def"
    }
  }

  test("keep the type classes of a file edited before completing") {
    val workFolder                   = IO.createTempDirectory(prefix = "shared-repl-test").path
    val file                         = IO.path(workFolder, "link.wv")
    def linkTo(column: String): Unit = IO.writeString(
      file,
      s"""extend link as edge[long] = {
         |  def edge_src = a
         |  def edge_dst = ${column}
         |}
         |""".stripMargin
    )
    val nodes =
      "from [[1, 222, 33333]] as e(a, b, second_b) cast as link apply connected_components order by node"
    linkTo("b")
    val runner = PlanScriptRunner(
      WorkEnv(path = workFolder),
      Profile.defaultWvletProfile,
      interactive = true
    )
    try
      run(runner, nodes) shouldContain "222"
      linkTo("second_b")
      runner.complete("from ", 5)
      run(runner, nodes) shouldContain "33333"
    finally
      runner.close()
  }

  test("complete nothing worse than keywords for text that doesn't compile") {
    withRunner { runner =>
      val text = "from no_such_table\nwhere missing + "
      runner.complete(text, text.length).map(_.label) shouldContain "not"
      run(runner, "select 1 as answer") shouldContain "answer"
    }
  }

  test("stop a query at the timeout") {
    // The join runs for minutes without a timeout
    val join =
      "from tpch.tiny.lineitem as a join tpch.tiny.lineitem as b on a.l_orderkey < b.l_partkey " +
        "and a.l_comment < b.l_comment agg _.count as c"
    runRepl("timeout 300ms;\r", s"${join}\n\u0014", "\u0003").map { r =>
      r.screen shouldContain "timeout of 300ms"
    }
  }

  test("run a shell command with !") {
    runRepl("! echo hello-from-shell\r", "!echo no-space | cat\r", "! echo keep-semicolon\\;\r")
      .map { r =>
        r.screen shouldContain "\nhello-from-shell"
        r.screen shouldContain "\nno-space"
        r.screen shouldContain "\nkeep-semicolon;"
      }
  }

  test("save inputs to the history file") {
    runRepl("select 4 as saved;\r").map { r =>
      val history = IO.path(WorkEnv(path = r.workFolder).cacheFolder, UniTerminal.HistoryFileName)
      IO.readString(history) shouldContain "select 4 as saved;"
    }
  }

  test("read many inputs without growing the stack") {
    runRepl(Seq.fill(1000)("\r")*).map { r =>
      r.io.isRawMode shouldBe false
    }
  }

end SharedREPLTest
