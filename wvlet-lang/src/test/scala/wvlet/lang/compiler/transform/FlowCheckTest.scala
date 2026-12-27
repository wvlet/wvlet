package wvlet.lang.compiler.transform

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.expr.DurationLiteral
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.model.expr.StringLiteral
import wvlet.lang.model.plan.FlowActivate
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.FlowWait
import wvlet.uni.test.UniTest

/** Mistakes in flow definitions are errors at their place in the source */
class FlowCheckTest extends UniTest:

  private def compile(wv: String): (List[FlowDef], Context) =
    val unit   = CompilationUnit.fromWvletString(wv)
    val result = Compiler(CompilerOptions(workEnv = WorkEnv("."))).compileSingleUnit(unit)
    val flows  = List.newBuilder[FlowDef]
    unit
      .resolvedPlan
      .traverse { case f: FlowDef =>
        flows += f
      }
    (flows.result(), result.context.withCompilationUnit(unit))

  /** The error of compiling the source, which must be at `line:column` */
  private def error(wv: String, at: (Int, Int)): WvletLangException =
    val e = intercept[WvletLangException] {
      compile(wv)
    }
    val position = e.sourceLocation.position
    (position.line, position.column) shouldBe at
    e

  private def withStageSetting(setting: String): String =
    s"flow F = {\n  stage a with { ${setting} } = from [[1]] as t(id)\n}"

  private def withFlowSetting(setting: String): String =
    s"flow F with { ${setting} } = {\n  stage a = from [[1]] as t(id)\n}"

  test("accept every setting") {
    compile(
      withStageSetting(
        "retries: 0, retry_delay: 1s, backoff: 'linear', max_retry_delay: 5m, timeout: 1h, " +
          "heartbeat: 30s, poll_interval: 10ms, concurrency: 2, retry_uncertain: true, retry_failed: false"
      )
    )
    compile(
      withFlowSetting(
        "schedule: cron('0 2 * * *'), timezone: 'UTC', concurrency: 1, keep_runs: 24, timeout: 2h, " +
          "on_failure: activate('webhook', url: 'http://localhost'), on_success: activate('file'), " +
          "on_finish: activate('file')"
      )
    )
    compile(withFlowSetting("schedule: '0 2 * * *'"))
  }

  test("accept both spellings of activation parameters and wait durations") {
    def stages(send: String, wait: String): String =
      s"""flow F = {
         |  stage a = from [[1]] as t(id) | ${wait}
         |  stage b = from a | activate('file', ${send})
         |}""".stripMargin
    def paramsOf(wv: String): List[(String, String)] =
      val params = List.newBuilder[(String, String)]
      compile(wv)
        ._1
        .head
        .traverse { case a: FlowActivate =>
          a.params
            .foreach { case p: FunctionArg =>
              params += p.name.get.name -> p.value.asInstanceOf[StringLiteral].unquotedValue
            }
        }
      params.result()
    val expected = List("path" -> "x.csv", "format" -> "csv")
    paramsOf(stages("path = 'x.csv', format = 'csv'", "wait(7d)")) shouldBe expected
    paramsOf(stages("path: 'x.csv', format: 'csv'", "wait('7 days')")) shouldBe expected

    val delays = List.newBuilder[Long]
    List("10ms", "30s", "7d").foreach { d =>
      compile(stages("path = 'x.csv'", s"wait(${d})"))
        ._1
        .head
        .traverse { case w: FlowWait =>
          delays += w.duration.asInstanceOf[DurationLiteral].toMillis
        }
    }
    delays.result() shouldBe List(10L, 30_000L, 7 * 86_400_000L)
  }

  test("read 1d as a duration of a day") {
    val (flows, _) = compile(withStageSetting("timeout: 1d"))
    flows
      .head
      .stages
      .head
      .config
      .map(_.value)
      .collect { case d: DurationLiteral =>
        d.toMillis
      } shouldBe List(86400000L)
    error(withStageSetting("timeout: 1.5d"), at = (2, 18)).getMessage shouldContain
      "timeout must be a duration"
  }

  test("report an unknown setting") {
    val e = error(withStageSetting("retry: 3"), at = (2, 18))
    e.statusCode shouldBe StatusCode.SYNTAX_ERROR
    e.getMessage shouldContain "Unknown setting 'retry' of stage 'a'. Use one of retries,"
    error(withFlowSetting("scedule: cron('0 2 * * *')"), at = (1, 15)).getMessage shouldContain
      "Unknown setting 'scedule' of flow 'F'. Use one of schedule,"
    // A setting of flows is none of stages
    error(withStageSetting("keep_runs: 3"), at = (2, 18)).getMessage shouldContain "keep_runs"
  }

  test("report a value of the wrong type") {
    def stage(setting: String) = error(withStageSetting(setting), at = (2, 18)).getMessage
    def flow(setting: String)  = error(withFlowSetting(setting), at = (1, 15)).getMessage
    stage("timeout: '5m'") shouldContain "timeout must be a duration, such as 5m"
    stage("timeout: 5") shouldContain "timeout must be a duration"
    stage("retries: '3'") shouldContain "retries must be an integer of at least 0"
    stage("retries: 3000000000") shouldContain "retries must be an integer"
    stage("concurrency: 0") shouldContain "concurrency must be an integer of at least 1"
    stage("backoff: 'expo'") shouldContain
      "backoff must be one of 'constant', 'linear', 'exponential'"
    stage("retry_failed: 'yes'") shouldContain "retry_failed must be true or false"
    flow("schedule: 5m") shouldContain "schedule must be a cron schedule"
    flow("schedule: corn('0 2 * * *')") shouldContain "schedule must be a cron schedule"
    flow("concurrency: 'one'") shouldContain "concurrency must be an integer"
    flow("on_failure: 'webhook'") shouldContain "on_failure must be an activation"
  }

  test("check the stage settings of a model as those of a stage") {
    def model(setting: String): String =
      s"model m with {\n  materialized: 'table', ${setting}\n} = {\n  from [[1]] as t(id)\n}"
    compile(
      model("retries: 0, retry_delay: 1s, backoff: 'linear', max_retry_delay: 5m, timeout: 1h")
    )
    List("constant", "linear", "exponential").foreach(b => compile(model(s"backoff: '${b}'")))
    List(
      "timeout: '1s'",
      "timeout: 5",
      "retries: '3'",
      "retries: 1.5",
      "retry_delay: '1s'",
      "max_retry_delay: '1s'",
      "backoff: 'expo'",
      "backoff: 2"
    ).foreach { setting =>
      val e       = error(model(setting), at = (2, 26))
      val ofStage = error(withStageSetting(setting), at = (2, 18))
      e.statusCode shouldBe StatusCode.SYNTAX_ERROR
      def text(e: WvletLangException) = e.getMessage.linesIterator.next().takeWhile(_ != '(')
      text(e) shouldBe text(ofStage)
      text(e) shouldContain s"${setting.takeWhile(_ != ':')} must be "
    }
  }

  test("report wrong settings of commands and of stages in a fork") {
    error("flow F = {\n  stage a with { retries: '3' } = sh\"make\"\n}", at = (2, 18))
      .getMessage shouldContain "retries must be an integer"
    error(
      """flow F = {
        |  stage a = from [[1]] as t(id)
        |  stage p = from a | fork {
        |    stage b with { retry: 1 } = from a
        |  }
        |}""".stripMargin,
      at = (4, 20)
    ).getMessage shouldContain "Unknown setting 'retry' of stage 'b'"
  }

  test("report stages of the same name") {
    val e = error(
      """flow F = {
        |  stage a = from [[1]] as t(id)
        |  stage a = from [[2]] as t(id)
        |}""".stripMargin,
      at = (3, 3)
    )
    e.getMessage shouldContain "Stage 'a' is already defined at line 2"
    error(
      """flow F = {
        |  stage a = from [[1]] as t(id)
        |  stage p = from a | fork {
        |    stage a = from [[2]] as t(id)
        |  }
        |}""".stripMargin,
      at = (4, 5)
    ).getMessage shouldContain "Stage 'a' is already defined at line 2"
  }

  test("report dependencies on undefined flows and stages") {
    val stages = "{\n  stage a = from [[1]] as t(id)\n}"
    val e      = error(s"flow F depends on nothing = ${stages}", at = (1, 19))
    e.statusCode shouldBe StatusCode.FLOW_NOT_FOUND
    e.getMessage shouldContain "Flow 'nothing', which flow 'F' depends on, is not found"
    error(s"flow F if nothing.failed = ${stages}", at = (1, 11)).statusCode shouldBe
      StatusCode.FLOW_NOT_FOUND
    // The flow may come later
    compile(s"flow F depends on G = ${stages}\n\nflow G = ${stages}")

    error("flow F = {\n  stage a = from [[1]] as t(id) depends on nothing\n}", at = (2, 44))
      .statusCode shouldBe StatusCode.STAGE_NOT_FOUND
  }

  test("report jumps to undefined flows") {
    val stages = "{\n  stage a = from [[1]] as t(id)\n  stage b = from a | -> G\n}"
    val e      = error(s"flow F = ${stages}", at = (3, 25))
    e.statusCode shouldBe StatusCode.FLOW_NOT_FOUND
    e.getMessage shouldContain "Flow 'G', to which stage 'b' of flow 'F' jumps, is not found"
    // The flow may come later
    compile(s"flow F = ${stages}\n\nflow G = {\n  stage a = from [[1]] as t(id)\n}")
  }

  test("report schedules that can't be read or never fire") {
    def cronError(cron: String): String =
      val e = error(withFlowSetting(s"schedule: cron('${cron}')"), at = (1, 30))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage
    cronError("nope") shouldContain "expected 5 fields"
    cronError("0 25 * * *") shouldContain "value 25 is out of range [0, 23]"
    cronError("0 0 30 2 *") shouldContain "never fires"
    cronError("0 0 31 4,6 *") shouldContain "never fires"
    // The other form of the setting
    error(withFlowSetting("schedule: 'nope'"), at = (1, 25)).getMessage shouldContain "nope"
    // February 29 exists in leap years, and a weekday matches without the day of the month
    List("0 0 29 2 *", "0 0 30 2 1", "0 0 31 4,5 *").foreach { cron =>
      compile(withFlowSetting(s"schedule: cron('${cron}')"))
    }
  }

  test("report stages that wait for each other") {
    val e = error(
      """flow F = {
        |  stage src = from [[1]] as t(id)
        |  stage a = from c
        |  stage b = from a depends on src
        |  stage c = from src depends on b
        |}""".stripMargin,
      at = (4, 18)
    )
    e.statusCode shouldBe StatusCode.CYCLIC_SYMBOL_REFERENCE
    e.getMessage shouldContain "'a' waits for 'c', 'c' waits for 'b', 'b' waits for 'a'"
    // A trigger waits, too
    error(
      """flow F = {
        |  stage a = from b
        |  stage b if a.failed = from [[1]] as t(id)
        |}""".stripMargin,
      at = (3, 14)
    ).statusCode shouldBe StatusCode.CYCLIC_SYMBOL_REFERENCE
    error("flow F = {\n  stage a = from a\n}", at = (2, 18)).getMessage shouldContain
      "Stage 'a' reads itself"
  }

  test("accept stages that read a later stage or the same stage twice") {
    compile("""flow F = {
        |  stage d = from b | join c on b.id = c.id
        |  stage b = from a
        |  stage c = from a
        |  stage a = from [[1]] as t(id)
        |}""".stripMargin)
  }

  test("report activation targets that the profile doesn't have") {
    val (flows, ctx) = compile("""flow F with { on_failure: activate('slakc') } = {
        |  stage a = from [[1]] as t(id)
        |}
        |
        |flow G = {
        |  stage a = from [[1]] as t(id) | activate('emial', channel: 'x')
        |}
        |
        |flow H with { on_failure: activate('slack') } = {
        |  stage a = from [[1]] as t(id) | activate('file', path: 'x.csv')
        |}""".stripMargin)
    def check(flow: FlowDef): Unit =
      FlowCheck.checkActivationTargets(flow, Set("file", "slack"))(using ctx)
    val hook = intercept[WvletLangException] {
      check(flows(0))
    }
    hook.getMessage shouldContain "No activation target is named 'slakc'. Use one of file, slack"
    hook.sourceLocation.position.line shouldBe 1
    val stage = intercept[WvletLangException] {
      check(flows(1))
    }
    stage.getMessage shouldContain "No activation target is named 'emial'"
    stage.sourceLocation.position.line shouldBe 6
    check(flows(2))
  }

  test("leave an activation target that is a parameter to the run") {
    val (flows, ctx) = compile("""flow F(ch: string) = {
        |  stage a = from [[1]] as t(id) | activate(ch)
        |}""".stripMargin)
    FlowCheck.checkActivationTargets(flows.head, Set("file"))(using ctx)
  }

  test("report a schedule with arguments that the scheduler doesn't read") {
    error(withFlowSetting("schedule: cron('0 2 * * *', 'Asia/Tokyo')"), at = (1, 15))
      .getMessage shouldContain "schedule must be a cron schedule"
  }

  test("keep the inputs of a fork's stages out of the stage with the fork") {
    val (flows, _) = compile("""flow F = {
        |  stage a = from [[1]] as t(id)
        |  stage b = from [[2]] as t(id)
        |  stage p = from a | fork {
        |    stage m = merge a, b
        |    stage x = from p
        |  }
        |}""".stripMargin)
    val p = flows.head.stages.find(_.name.name == "p").get
    p.upstreamRefs.map(_.fullName) shouldBe List("a")
  }

end FlowCheckTest
