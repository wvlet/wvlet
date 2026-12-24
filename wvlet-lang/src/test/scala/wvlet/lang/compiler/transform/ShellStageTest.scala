package wvlet.lang.compiler.transform

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.FlowShell
import wvlet.lang.model.plan.StageDef
import wvlet.uni.test.UniTest

/** Syntax, checks, and format of `sh"..."` stages */
class ShellStageTest extends UniTest:

  private val q = "\"\"\""

  private def compile(wv: String): (List[StageDef], Context) =
    val unit = CompilationUnit.fromWvletString(wv)
    val ctx  = Compiler(CompilerOptions(workEnv = WorkEnv(".")))
      .compileSingleUnit(unit)
      .context
      .withCompilationUnit(unit)
      .newContext(Symbol.NoSymbol)
    val stages = List.newBuilder[StageDef]
    unit
      .resolvedPlan
      .traverse { case f: FlowDef =>
        stages ++= f.stages
      }
    (stages.result(), ctx)

  private def shellOf(s: StageDef): FlowShell =
    s.body match
      case Some(c: FlowShell) =>
        c
      case other =>
        fail(s"not a command: ${other}")

  private def error(wv: String): String =
    intercept[WvletLangException] {
      compile(wv)
    }.getMessage

  private def flow(stage: String): String =
    s"flow F(commit: string) = {\n  stage suites = from [['a'], ['b']] as t(suite)\n  ${stage}\n}"

  test("read a command with its settings") {
    val (stages, ctx) = compile(
      flow(
        "stage full with { machine: 'm1', cpus: 6, memory: '21GB', exclusive: true, folder: '~/w', timeout: 90m, " +
          "retries: 2, retry_uncertain: true } = sh\"run ${commit}\" depends on suites"
      )
    )
    val full = stages.last
    full.dependsOn.map(_.fullName) shouldBe List("suites")
    shellOf(full).forEachKey shouldBe None
    ShellStage.needsOf(full)(using ctx) shouldBe
      ShellNeeds(
        Some("m1"),
        Some(6),
        Some(21L * 1024 * 1024 * 1024),
        true,
        Some("~/w"),
        Some(90L * 60 * 1000)
      )
    ShellStage.commandOf(shellOf(full))(using ctx).render(List("a b")) shouldContain
      "__wv_1='a b'\nrun \"${__wv_1}\""
  }

  test("read a command for each key") {
    val (stages, ctx) = compile(
      flow(
        "stage shard = from suites | for each _.suite sh\"run ${commit} '$HOME' ${_.suite}.log\""
      )
    )
    val shell = shellOf(stages.last)
    shell.forEachKey.isDefined shouldBe true
    ShellStage.holesOf(shell).size shouldBe 2
    shell.relationType.fields.map(_.name.name) shouldContain "exit_code"
  }

  test("let later stages read the columns of the result") {
    val (stages, _) = compile(
      flow(
        "stage a = sh\"run\"\n  stage b = from a | where exit_code != 0 | select item_key, machine"
      )
    )
    stages.last.relationType.fields.map(_.name.name) shouldBe List("item_key", "machine")
  }

  test("keep the text of the shell") {
    def text(command: String): String =
      val (stages, ctx) = compile(flow(s"stage a = ${command}"))
      ShellStage
        .commandOf(shellOf(stages.last))(using ctx)
        .render(Nil)
        .linesIterator
        .drop(1)
        .mkString("\n")
    text("sh\"echo \\${HOME} \\$HOME $HOME $(date) \\\"x\\\"\"") shouldBe
      "echo ${HOME} \\$HOME $HOME $(date) \"x\""
    text(s"sh${q}echo \"a\"\n  echo \\$${HOME}${q}") shouldBe "echo \"a\"\n  echo ${HOME}"
  }

  test("refuse a command outside of a stage") {
    error("select sh\"ls\" as x") shouldContain "only as a stage"
    error("from sh\"ls\"") shouldContain "only as a stage"
    error("from [[1]] as t(a) | for each _.a sh\"ls\"") shouldContain "only as a stage"
    error(flow("stage a = from suites | select sh\"ls\" as x")) shouldContain "only as a stage"
  }

  test("refuse steps after a command") {
    error(flow("stage a = from suites | for each _.suite sh\"ls\" | limit 1")) shouldContain
      "last step"
  }

  test("refuse a value where the shell would run or split it") {
    error(flow("stage a = sh\"echo '${commit}'\"")) shouldContain "single quotes"
    error(flow("stage a = sh\"${commit} x\"")) shouldContain "program"
    error(flow("stage a = sh\"echo $((${commit} + 1))\"")) shouldContain "can't be used here"
    error(flow("stage a = sh\"echo ${commit} 'x\"")) shouldContain "unclosed"
  }

  test("refuse unknown and wrong settings") {
    def withConfig(c: String): String = error(flow(s"stage a with { ${c} } = sh\"ls\""))
    withConfig("cpu: 4") shouldContain "Unknown setting 'cpu'"
    withConfig("cpus: 0") shouldContain "number of CPUs"
    withConfig("cpus: '4'") shouldContain "number of CPUs"
    withConfig("memory: 'much'") shouldContain "a size"
    withConfig("memory: 16") shouldContain "a size"
    withConfig("exclusive: 1") shouldContain "true or false"
    withConfig("timeout: 10") shouldContain "a time"
    withConfig("machine: ''") shouldContain "name of a machine"
  }

  test("refuse names that nothing binds") {
    error(flow("stage a = sh\"run ${comit}\"")) shouldContain "comit is not a parameter"
    error(flow("stage a = sh\"run ${_.suite}\"")) shouldContain "for each"
  }

  test("report names that the input of for each doesn't have") {
    def missing(command: String): List[String] =
      val (_, ctx) = compile(flow(s"stage a = from suites | for each ${command}"))
      ctx.typerState.errorsInOrder.map(_.message)
    missing("_.suite sh\"run ${commit} ${_.suite} ${suite}\"") shouldBe Nil
    missing("_.suite sh\"run ${comit}\"").mkString shouldContain "comit"
  }

  test("format commands so that they parse to the same") {
    List(
      "stage a = sh\"run ${commit} \\${HOME} \\$x \\\"q\\\" $(date)\"",
      s"stage a = sh${q}run \"$${commit}\"\n  echo \\$${HOME} \\$$x${q}",
      "stage a with { cpus: 4 } = from suites | for each _.suite sh\"run ${_.suite}\" depends on suites"
    ).foreach { stage =>
      def print(wv: String): String = WvletGenerator().print(
        ParserPhase.parseOnly(CompilationUnit.fromWvletString(wv))
      )
      def parts(wv: String): List[String] =
        val (stages, ctx) = compile(wv)
        val c             = ShellStage.commandOf(shellOf(stages.last))(using ctx)
        c.texts
      val once = print(flow(stage))
      print(once) shouldBe once
      parts(once) shouldBe parts(flow(stage))
    }
  }

end ShellStageTest
