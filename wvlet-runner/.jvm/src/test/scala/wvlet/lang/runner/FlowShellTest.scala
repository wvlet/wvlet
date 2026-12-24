/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.transform.ShellNeeds
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.runner.activity.*
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

/** `sh"..."` stages with a runner that records the commands instead of running them */
class FlowShellTest extends UniTest:
  private val workEnv  = WorkEnv(".")
  private val provider = ConnectorProvider(workEnv)
  private val duckdb   = provider.getConnector(Profile.defaultDuckDBProfile)
  private val engine   = provider.getConnector(
    ConnectorConfig(name = "local", `type` = "wvlet", default = true)
  )

  override def afterAll: Unit = provider.close()

  /** A machine that ends each command as `outcome` says, given its text */
  private class FakeMachine(outcome: String => ActivityResult = _ => ActivityResult.Completed())
      extends CommandRunner:
    val commands = ConcurrentLinkedQueue[StageCommand]()
    val needs    = ConcurrentLinkedQueue[ShellNeeds]()
    // By attempt id. They stay when a run ends, as jobs on a server do
    val jobs = ConcurrentHashMap[String, ActivityResult]()
    @volatile
    var allows = true

    @volatile
    var afterEach: () => Unit = () => ()

    def texts: List[String] = commands.asScala.map(_.text).toList.sorted

    override def isAllowed(needs: ShellNeeds): Boolean                = allows
    override def outcomeOf(attemptId: String): Option[CommandOutcome] = Option(jobs.get(attemptId))
      .map { r =>
        val at = Instant.parse("2026-12-24T01:02:03.456Z")
        CommandOutcome(
          attemptId,
          Some("m1"),
          Some(
            if r == ActivityResult.Completed() then
              0
            else
              3
          ),
          Some(at),
          Some(at.plusSeconds(60))
        )
      }

    override def executorOf(cs: Map[String, StageCommand], n: ShellNeeds): ActivityExecutor =
      needs.add(n)
      new ActivityExecutor:
        override def name: String                                                             = "sh"
        override def outlivesBatch: Boolean                                                   = true
        override def execute(request: ActivityRequest, heartbeat: () => Unit): ActivityResult =
          if !jobs.containsKey(request.attemptId) then
            val command = cs(request.input("item").toString)
            commands.add(command)
            jobs.put(request.attemptId, ActivityResult.Uncertain("running"))
            jobs.put(request.attemptId, outcome(command.text))
          afterEach()
          jobs.get(request.attemptId)
        override def cancel(attemptId: String): CancelAck  = CancelAck.Unknown
        override def canResume(attemptId: String): Boolean = jobs.containsKey(attemptId)

  end FakeMachine

  private def compile(wv: String): (FlowDef, Context) =
    val unit   = CompilationUnit.fromWvletString(wv)
    val result = Compiler(CompilerOptions(workEnv = workEnv)).compileSingleUnit(unit)
    val flows  = List.newBuilder[FlowDef]
    unit
      .resolvedPlan
      .traverse { case f: FlowDef =>
        flows += f
      }
    (flows.result().head, result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol))

  private def run(
      wv: String,
      machine: FakeMachine,
      connector: wvlet.lang.connector.Connector = duckdb,
      args: List[FunctionArg] = Nil,
      store: Option[FlowRunStore] = None,
      items: ItemStore = InMemoryItemStore(),
      resumeFrom: Option[FlowRunRecord] = None
  ): FlowExecutionResult =
    val (flow, ctx) = compile(wv)
    FlowExecutor(
      connector,
      workEnv,
      registry = store,
      itemStore = Some(items),
      commandRunner = Some(machine)
    ).execute(flow, resumeFrom = resumeFrom, args = args)(using ctx)

  private def rows(runId: String, stage: String): List[Map[String, Any]] = duckdb
    .asInstanceOf[wvlet.lang.connector.DBConnector]
    .queryJsonRows(
      s"""select * replace (epoch_ms(started_at) as started_at) from "${FlowExecutor.stageTableName(
          runId,
          stage
        )}" order by item_key"""
    )
    .map(ActivityJson.decode)

  private def errorOf(r: FlowExecutionResult, stage: String): WvletLangException = r
    .stageResult(stage)
    .flatMap(_.error)
    .get
    .asInstanceOf[WvletLangException]

  private def args(call: String): List[FunctionArg] = FlowRunLauncher.parseFlowCall(call)._2

  test("run a command with the values of parameters, and pass its needs") {
    for c <- List(duckdb, engine) do
      val m = FakeMachine()
      val r = run(
        """flow f(commit: string, n: int) = {
          |  stage a with { machine: 'm1', cpus: 6, timeout: 90s } = sh"run-tests ${commit} $HOME ${n + 1}"
          |  stage b = from a | where state = 'succeeded' | select item_key, exit_code, started_at
          |}""".stripMargin,
        m,
        c,
        args("f('it''s', 2)")
      )
      (r.stageResult("a").flatMap(_.error), r.isSuccess) shouldBe (None, true)
      m.texts shouldBe List("run-tests it's $HOME 3")
      m.commands.peek.script shouldContain "__wv_1='it'\\''s'\n"
      m.needs.peek shouldBe ShellNeeds().withMachine("m1").withCpus(6).withTimeoutMillis(90000)
      r.stageResult("b").map(_.state) shouldBe Some(StageState.Success)
  }

  test("run a command per key, and return its rows") {
    for c <- List(duckdb, engine) do
      val m = FakeMachine()
      val r = run(
        """flow f = {
          |  stage src = from [['b', 2], ['a', 1], ['b', 2]] as t(k, n)
          |  stage a = from src | for each _.k sh"run ${_.k} ${_.n}"
          |  stage none = from src | where n > 5 | for each _.k sh"run ${_.k}"
          |}""".stripMargin,
        m,
        c
      )
      (r.stageResult("a").flatMap(_.error), r.isSuccess) shouldBe (None, true)
      m.texts shouldBe List("run a 1", "run b 2")
      if c eq duckdb then
        val result = rows(r.runId, "a")
        result.map(_("item_key")) shouldBe List("a", "b")
        result.head("job_id") shouldBe
          m.jobs.keySet.asScala.find(_ == result.head("job_id")).getOrElse("no job")
        List("state", "attempts", "output", "error", "exit_code", "machine", "started_at").map(c =>
          String.valueOf(result.head(c))
        ) shouldBe
          List(
            "succeeded",
            "1",
            "null",
            "null",
            "0",
            "m1",
            Instant.parse("2026-12-24T01:02:03.456Z").toEpochMilli.toString
          )
        rows(r.runId, "none") shouldBe Nil
  }

  test("go on with other commands after a failure, and repeat only the failed one") {
    val seen = ConcurrentHashMap[String, Integer]()
    val m    = FakeMachine { text =>
      val n = seen.merge(text, 1, (a, b) => a + b)
      if text == "run b" && n < 3 then
        ActivityResult.Failed("The command ended with exit code 3")
      else
        ActivityResult.Completed()
    }
    val flow =
      """flow f = {
        |  stage a with { concurrency: 1, retries: RETRIES, retry_delay: 1ms } =
        |    from [['a'], ['b'], ['c']] as t(k) | for each _.k sh"run ${_.k}"
        |  stage failures if a.failed = from a | where state != 'succeeded'
        |}""".stripMargin
    val failed = run(flow.replace("RETRIES", "1"), m)
    errorOf(failed, "a").statusCode shouldBe StatusCode.TASK_FAILED
    errorOf(failed, "a").getMessage shouldContain
      "1 of 3 command(s) of stage a did not succeed: 1 failed. b: The command ended with exit code 3 (job "
    seen.asScala.toMap shouldBe Map("run a" -> 1, "run b" -> 2, "run c" -> 1)
    val row = rows(failed.runId, "failures").head
    List("item_key", "state", "attempts", "exit_code").map(row(_).toString) shouldBe
      List("b", "failed", "2", "3")
    seen.clear()
    run(flow.replace("RETRIES", "2"), m).isSuccess shouldBe true
    seen.asScala.toMap shouldBe Map("run a" -> 1, "run b" -> 3, "run c" -> 1)
  }

  test("never repeat a lost command unless the stage says so") {
    def lostOnce() =
      val lost = java.util.concurrent.atomic.AtomicBoolean()
      FakeMachine(_ =>
        if lost.compareAndSet(false, true) then
          ActivityResult.Uncertain("The runner stopped answering")
        else
          ActivityResult.Completed()
      )
    def flow(config: String) =
      s"""flow f = { stage a with { retries: 2, retry_delay: 1ms${config} } = sh"make" }"""
    val m      = lostOnce()
    val failed = run(flow(""), m)
    errorOf(failed, "a").getMessage shouldContain "1 uncertain. The runner stopped answering"
    m.texts shouldBe List("make")
    val again = lostOnce()
    run(flow(", retry_uncertain: true"), again).isSuccess shouldBe true
    again.texts shouldBe List("make", "make")
  }

  test("fail before any command starts when a value can't be passed") {
    def failure(rows: String): (WvletLangException, FlowExecutionResult) =
      val m = FakeMachine()
      val r = run(
        s"""flow f = {
           |  stage a = from ${rows} as t(k, v) | for each _.k sh"run $${_.v}"
           |  stage failures if a.failed = from a | where state != 'succeeded'
           |}""".stripMargin,
        m
      )
      m.texts shouldBe Nil
      r.stageResult("failures").map(_.state) shouldBe Some(StageState.Success)
      (errorOf(r, "a"), r)
    failure("[['a', 'x'], ['b', null]]")._1.getMessage shouldContain "null"
    failure("[['a', 'x'], ['a', 'y']]")._1.getMessage shouldContain
      "two different commands for the key 'a'"
    failure("[['a', 'x'], ['b', '$(id)']]")._1.getMessage shouldContain "'$'"
  }

  test("not repeat a command that the user may not run") {
    val m = FakeMachine(_ => ActivityResult.Failed("alice needs run_task on machine m1"))
    m.allows = false
    val r = run("""flow f = { stage a with { retries: 3, retry_delay: 1ms } = sh"make" }""", m)
    errorOf(r, "a").statusCode shouldBe StatusCode.PERMISSION_DENIED
    m.texts.size shouldBe 1
    rows(r.runId, "a").map(_("state")) shouldBe List("failed")
  }

  private val matrix =
    """flow f = {
      |  stage a with { concurrency: 2, timeout: 1s } =
      |    from [['a'], ['b'], ['c']] as t(k) | for each _.k sh"run ${_.k}"
      |}""".stripMargin

  test("leave commands to the resumed run when the server stops") {
    val started = CountDownLatch(2)
    val go      = CountDownLatch(1)
    val m       = FakeMachine()
    // The machine goes on, but nobody waits for it any more
    m.afterEach =
      () =>
        started.countDown()
        go.await()
    val store  = FlowRunStore.inFolder(java.nio.file.Files.createTempDirectory("wvlet-sh-runs"))
    val items  = InMemoryItemStore()
    val server = Thread(() =>
      try
        run(matrix, m, store = Some(store), items = items)
        ()
      catch
        case _: InterruptedException =>
          ()
    )
    server.start()
    started.await(20, TimeUnit.SECONDS) shouldBe true
    // Longer than the `timeout`, which counts on the machine
    Thread.sleep(1200)
    server.interrupt()
    server.join(20000)
    val stopped = store.list().head
    // Its lease ends
    store.refreshLease(stopped.runId, stopped.owner, System.currentTimeMillis() - 1) shouldBe true
    val record = store.get(stopped.runId).get
    items.listItems(record.runId, "a").map(r => r.itemKey -> r.state).toMap shouldBe
      Map("a" -> "running", "b" -> "running", "c" -> "queued")
    m.texts shouldBe List("run a", "run b")

    go.countDown()
    val resumed = run(matrix, m, store = Some(store), items = items, resumeFrom = Some(record))
    resumed.isSuccess shouldBe true
    m.texts shouldBe List("run a", "run b", "run c")
    rows(resumed.runId, "a").map(_("attempts").toString) shouldBe List("1", "1", "1")
  }

end FlowShellTest
