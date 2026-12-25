package wvlet.lang.cli

import wvlet.lang.catalog.Profile
import wvlet.lang.cli.terminal.UniTerminal
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.PlanScriptRunner
import wvlet.uni.cli.DisplayWidth
import wvlet.uni.cli.InMemoryTerminalIO
import wvlet.uni.cli.TerminalIO
import wvlet.uni.io.IO
import wvlet.uni.rx.Rx
import wvlet.uni.test.UniTest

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
    runRepl("select 1 as answer;\r").map { r =>
      r.screen shouldContain "wv> select 1 as answer;"
      r.io.isRawMode shouldBe false
    }
  }

  test("describe the query above the cursor with Ctrl-J Ctrl-D") {
    runRepl("from [[1, 'x']] as t(id, name)\n\u0004", "\u0003").map { r =>
      r.screen shouldContain "describe"
      r.screen shouldContain "name"
    }
  }

  test("run a subquery with Ctrl-J Ctrl-T") {
    runRepl("from [[1, 'subq']] as t(id, name)\n\u0014", "\u0003").map { r =>
      r.screen shouldContain "debug"
      r.screen shouldContain "subq"
    }
  }

  test("move between lines of a multi-line query with Ctrl-P and Ctrl-N") {
    // Ctrl-P, Ctrl-A, Ctrl-K: rewrite the first line, then Ctrl-N, Ctrl-E: go back to the end
    runRepl("select 1 as x,\r2 as y;\u0010\u0001\u000bselect 7 as x,\u000e\u0005\r").map { r =>
      r.screen.replace("\r", "") shouldContain "wv> select 7 as x,\n  │ 2 as y;"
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
