package wvlet.lang.cli

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOOperationException
import wvlet.uni.test.UniTest

import java.io.ByteArrayOutputStream

/** `wvlet flow` of the npm and Native CLIs */
class WvletFlowCoreCommandTest extends UniTest:

  private def withFlows[A](flows: String)(body: String => A): A =
    val dir = FileSystem.createTempDirectory("flow-core-command")
    try
      FileSystem.writeString(dir.resolve("flows.wv"), flows)
      body(dir.path)
    finally
      // The runner's log is one for the process, so another test may write to it here meanwhile
      try
        FileSystem.deleteRecursively(dir)
      catch
        case e: IOOperationException =>
          debug(s"Can't delete ${dir}: ${e.getMessage}")

  private def flow(args: String*): String =
    val out = ByteArrayOutputStream()
    Console.withOut(out) {
      WvletCli.execute(WvletCli.launcher, ("flow" +: args).toArray)
    }
    out.toString

  private def errorOf(args: String*): Throwable =
    val e = intercept[Throwable](flow(args*))
    Option(e.getCause).getOrElse(e)

  private val flows =
    """flow Good(min: int = 0) = {
      |  stage src = from [[1], [2]] as t(id)
      |  stage big = from src | where id > min
      |}
      |flow Bad = { stage broken = from no_such_table }""".stripMargin

  test("run a flow, then list and show the run") {
    withFlows(flows) { dir =>
      flow("list", "-w", dir) shouldContain "2 stages(min)"
      flow("show", "Good", "-w", dir) shouldContain "StageDef"

      val output = flow("run", "Good(min = 1)", "-w", dir)
      output shouldContain "stage big: success (attempts: 1)"
      val runId = "run: (\\w+)".r.findFirstMatchIn(output).get.group(1)

      flow("session", "list", "-w", dir) shouldContain runId
      val shown = flow("session", "show", runId, "-w", dir)
      shown shouldContain "flow:     Good(min = 1)"
      shown shouldContain "rows: 1"
    }
  }

  test("print the stages of a failed flow, and fail") {
    withFlows(flows) { dir =>
      errorOf("run", "Bad", "-w", dir) shouldMatch { case _: WvletCliCommands.ReportedFailure =>
      }
      flow("session", "list", "-w", dir) shouldContain "failed"
    }
  }

  test("name what only the JVM CLI has") {
    withFlows(flows) { dir =>
      errorOf("session", "cancel", "x", "-w", dir).getMessage shouldContain
        "wvlet flow session cancel is in the JVM CLI"
      errorOf("run", "Good", "-w", dir, "--run-store", "sqlite").getMessage shouldContain
        "The flow run store sqlite is in the JVM CLI"
      List("scheduler", "backfill").foreach { sub =>
        intercept[Throwable](WvletCli.rejectJvmOnlyCommand(Array("flow", sub)))
          .getMessage shouldContain s"wvlet flow ${sub} is in the JVM CLI"
      }
      WvletCli.rejectJvmOnlyCommand(Array("flow", "run", "Good"))
    }
  }

end WvletFlowCoreCommandTest
