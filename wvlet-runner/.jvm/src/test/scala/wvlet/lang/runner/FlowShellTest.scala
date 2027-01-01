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
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.duration.*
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
    private val jobs = ConcurrentHashMap[String, (String, CompletableFuture[ActivityResult])]()
    val canceled     = ConcurrentHashMap.newKeySet[String]()

    @volatile
    var allows = true

    // Whether commands run until `end` or a cancellation
    @volatile
    var hangs = false

    @volatile
    var beforeBatch: () => Unit = () => ()

    def texts: List[String] = commands.asScala.map(_.text).toList.sorted

    def end(text: String, result: ActivityResult): Unit = jobs
      .values
      .asScala
      .filter(_._1 == text)
      .foreach(_._2.complete(result))

    override def isAllowed(needs: ShellNeeds): Boolean = allows

    override def resultOf(attemptId: String): Option[ActivityResult] = Option(jobs.get(attemptId))
      .filter(_._2.isDone)
      .map(_._2.get())

    override def cancel(attemptId: String): Unit = Option(jobs.get(attemptId)).foreach {
      (text, result) =>
        // An interruption ends this, as it ends a write to the job store
        Thread.sleep(30)
        canceled.add(text)
        result.complete(ActivityResult.Cancelled)
    }

    override def outcomeOf(attemptId: String): Option[CommandOutcome] = Option(jobs.get(attemptId))
      .map { (_, result) =>
        val at = Instant.parse("2026-12-24T01:02:03.456Z")
        CommandOutcome(
          attemptId,
          Some("m1"),
          Some(
            if result.getNow(ActivityResult.Cancelled) == ActivityResult.Completed() then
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
      beforeBatch()
      new ActivityExecutor:
        override def name: String                                                             = "sh"
        override def outlivesBatch: Boolean                                                   = true
        override def execute(request: ActivityRequest, heartbeat: () => Unit): ActivityResult =
          val id = request.attemptId
          if !jobs.containsKey(id) then
            val command = cs(request.input("item").toString)
            val result  = CompletableFuture[ActivityResult]()
            jobs.put(id, command.text -> result)
            commands.add(command)
            if !hangs then
              result.complete(outcome(command.text))
          jobs.get(id)._2.get()
        override def cancel(attemptId: String): CancelAck =
          FakeMachine.this.cancel(attemptId)
          CancelAck.Unknown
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
      resumeFrom: Option[FlowRunRecord] = None,
      onStart: FlowExecutor => Unit = _ => (),
      maxStatementTime: Option[FiniteDuration] = None
  ): FlowExecutionResult =
    val (flow, ctx) = compile(wv)
    val executor    = FlowExecutor(
      connector,
      workEnv,
      registry = store,
      itemStore = Some(items),
      commandRunner = Some(machine),
      maxStatementTime = maxStatementTime
    )
    onStart(executor)
    executor.execute(flow, resumeFrom = resumeFrom, args = args)(using ctx)

  private def rows(runId: String, stage: String): List[Map[String, Any]] = duckdb
    .asInstanceOf[wvlet.lang.connector.DBConnector]
    .queryJsonRows(
      s"""select * replace (epoch_ms(started_at) as started_at) from "${FlowExecutor.stageTableName(
          runId,
          stage
        )}" order by item_key"""
    )
    .map(ActivityJson.decode)

  /** The values of a stage's table on any engine, as text, in the order of the first column */
  private def valuesOf(
      c: wvlet.lang.connector.Connector,
      runId: String,
      stage: String,
      columns: String*
  ): List[List[String]] =
    given Context = compile("flow none = {\n  stage a = from [[1]] as t(x)\n}")._2
    FederatedStageEngine
      .of(c)
      .rowValues(FlowExecutor.stageTableName(runId, stage), columns.toList)
      .map(_.map(_.getOrElse("null")))
      .sortBy(_.head)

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

  test("refuse a command with the value of a secret argument") {
    val m                     = FakeMachine()
    def result(param: String) = run(
      s"""flow f(${param}: string) = {
         |  stage a = sh"./upload $${${param}}"
         |}""".stripMargin,
      m,
      args = args("f('kept-Value')")
    )
    val message = errorOf(result("token"), "a").getMessage
    message shouldContain "marks a secret"
    message.contains("kept-Value") shouldBe false
    m.texts shouldBe Nil
    result("name").isSuccess shouldBe true
    m.texts shouldBe List("./upload kept-Value")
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
      valuesOf(
        c,
        r.runId,
        "a",
        "item_key",
        "state",
        "attempts",
        "output",
        "error",
        "exit_code",
        "machine"
      ) shouldBe List("a", "b").map(List(_, "succeeded", "1", "null", "null", "0", "m1"))
      val List(List(_, jobId, startedAt), _) =
        valuesOf(c, r.runId, "a", "item_key", "job_id", "started_at"): @unchecked
      m.outcomeOf(jobId).isDefined shouldBe true
      // JDBC shows the time in the zone of this machine
      if c eq duckdb then
        rows(r.runId, "a").head("started_at").toString shouldBe
          Instant.parse("2026-12-24T01:02:03.456Z").toEpochMilli.toString
      else
        startedAt shouldBe "2026-12-24 01:02:03.456+00"
      valuesOf(c, r.runId, "none", "item_key") shouldBe Nil
  }

  test("put texts together in the keys and the values of commands") {
    for c <- List(duckdb, engine) do
      val m = FakeMachine()
      val r = run(
        """flow f = {
          |  stage src = from [['b', 2], ['a', 1]] as t(k, n)
          |  stage a = from src | for each _.k + '_x' sh"run ${s"${_.k}-${_.n}"}"
          |}""".stripMargin,
        m,
        c
      )
      (r.stageResult("a").flatMap(_.error), r.isSuccess) shouldBe (None, true)
      m.texts shouldBe List("run a-1", "run b-2")
      valuesOf(c, r.runId, "a", "item_key") shouldBe List(List("a_x"), List("b_x"))
  }

  // The example in flow.md
  test("read what commands wrote to $WVLET_OUTPUT as JSON lines") {
    for c <- List(duckdb, engine) do
      val m = FakeMachine(text =>
        ActivityResult.Completed(
          if text.startsWith("run-bench c1 q1 ") then
            Map(CommandRunner.OutputKey -> "{\"ms\": 30, \"s\": \"it's\"}\n{\"ms\": 20}\n")
          else
            Map.empty
        )
      )
      val r = run(
        """flow bench(commit: string) = {
          |  stage queries = from [['q1'], ['q2']] as t(query)
          |  stage measure with { exclusive: true, concurrency: 1 } =
          |    from queries | for each _.query sh"run-bench ${commit} ${_.query} > $WVLET_OUTPUT"
          |  stage lines = from measure | select item_key, unnest(output.split(chr(10))) as line | where line != ''
          |  stage times = from lines | select item_key, line.json_extract_string('$.ms').to_int as ms
          |  stage result = from times | group by item_key | agg ms.min as best_ms
          |}""".stripMargin,
        m,
        c,
        args("bench('c1')")
      )
      r.getAllErrors shouldBe Nil
      valuesOf(c, r.runId, "result", "item_key", "best_ms") shouldBe List(List("q1", "20"))
      valuesOf(c, r.runId, "measure", "output").count(_ == List("null")) shouldBe 1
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

  test("start no command when the query of its values runs too long, and leave an empty table") {
    val m = FakeMachine()
    val r = run(
      """flow f = {
        |  stage a = from sql"select max(x.range * y.range) as k from range(1000000) x, range(1000000) y"
        |    | for each _.k sh"run ${_.k}"
        |  stage failures if a.failed = from a | where state != 'succeeded'
        |}""".stripMargin,
      m,
      maxStatementTime = Some(1.second)
    )
    m.texts shouldBe Nil
    errorOf(r, "a").getMessage shouldContain "maxQueryRunTime"
    r.stageResult("failures").map(_.state) shouldBe Some(StageState.Success)
    rows(r.runId, "a") shouldBe Nil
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

  private def await(what: String)(cond: => Boolean): Unit =
    val until = System.nanoTime() + 20000000000L
    while !cond do
      if System.nanoTime() > until then
        fail(s"waited too long for ${what}")
      Thread.sleep(10)

  /** A run of `matrix` whose server stopped while its first two commands ran */
  private class StoppedRun(m: FakeMachine):
    val store = FlowRunStore.inFolder(java.nio.file.Files.createTempDirectory("wvlet-sh-runs"))
    val items = InMemoryItemStore()
    m.hangs = true
    private val server = Thread(() =>
      try
        run(matrix, m, store = Some(store), items = items)
        ()
      catch
        case _: InterruptedException =>
          ()
    )

    server.start()
    await("two commands")(m.commands.size == 2)
    // Longer than the `timeout`, which counts on the machine
    Thread.sleep(1200)
    server.interrupt()
    server.join(20000)
    private val stopped = store.list().head
    // Its lease ends
    store.refreshLease(stopped.runId, stopped.owner, System.currentTimeMillis() - 1) shouldBe true
    private val record = store.get(stopped.runId).get
    m.canceled.size shouldBe 0
    items.listItems(record.runId, "a").map(r => r.itemKey -> r.state).toMap shouldBe
      Map("a" -> "running", "b" -> "running", "c" -> "queued")

    m.texts shouldBe List("run a", "run b")

    def resume(onStart: FlowExecutor => Unit = _ => ()): FlowExecutionResult = run(
      matrix,
      m,
      store = Some(store),
      items = items,
      resumeFrom = Some(record),
      onStart = onStart
    )

  end StoppedRun

  test("leave commands to the resumed run when the server stops") {
    val m   = FakeMachine()
    val run = StoppedRun(m)
    // One ends while nobody waits for it, one later
    m.end("run a", ActivityResult.Completed())
    m.hangs = false
    val later = Thread(() =>
      Thread.sleep(300)
      m.end("run b", ActivityResult.Completed())
    )
    later.start()
    val resumed = run.resume()
    resumed.isSuccess shouldBe true
    m.texts shouldBe List("run a", "run b", "run c")
    rows(resumed.runId, "a").map(_("attempts").toString) shouldBe List("1", "1", "1")
  }

  test("run commands again on resume that failed or were canceled while no run waited") {
    val m   = FakeMachine()
    val run = StoppedRun(m)
    m.end("run a", ActivityResult.Failed("The command ended with exit code 3"))
    m.end("run b", ActivityResult.Cancelled)
    m.hangs = false
    run.resume().isSuccess shouldBe true
    m.texts shouldBe List("run a", "run a", "run b", "run b", "run c")
  }

  // Cancels a run while its stage has no batch yet, as when it still reads the values
  private def cancelBeforeBatch(m: FakeMachine)(executor: FlowExecutor): Unit =
    m.beforeBatch =
      () =>
        executor.cancel()
        val until = System.nanoTime() + 500000000L
        while System.nanoTime() < until do
          Thread.onSpinWait()

  test("start no command after a cancellation") {
    val m = FakeMachine()
    m.hangs = true
    val r = run(matrix, m, onStart = cancelBeforeBatch(m))
    r.stageResult("a").map(_.state) shouldBe Some(StageState.Cancelled)
    // The run doesn't wait for the worker, which goes on to its batch
    Thread.sleep(1500)
    m.texts shouldBe Nil
  }

  test("stop the commands of the execution before when a resumed run is canceled") {
    val m   = FakeMachine()
    val run = StoppedRun(m)
    run.resume(cancelBeforeBatch(m))
    await("the cancellation")(m.canceled.size == 2)
    m.texts shouldBe List("run a", "run b")
  }

  test("wait for the commands to resume when the batch is canceled before it starts") {
    val m       = FakeMachine()
    val stopped = StoppedRun(m)
    val runId   = stopped.store.list().head.runId
    val batch   = BatchExecutor(
      m.executorOf(Map("c" -> StageCommand("run c", "run c")), ShellNeeds()),
      stopped.items
    )
    batch.cancel()
    batch.execute(runId, "a", "sh", List("a", "b", "c")).items.map(_.state).distinct shouldBe
      List("cancelled")
    m.canceled.size shouldBe 2
    m.texts shouldBe List("run a", "run b")
  }

  test("stop all commands at the timeout of the flow") {
    val m = FakeMachine()
    m.hangs = true
    val r = run(
      """flow f with { timeout: 700ms } = {
        |  stage a with { concurrency: 8 } =
        |    from [[1], [2], [3], [4], [5], [6], [7], [8]] as t(k) | for each _.k sh"run ${_.k}"
        |}""".stripMargin,
      m
    )
    r.stageResult("a").map(_.state) shouldBe Some(StageState.Failed)
    m.texts.size shouldBe 8
    await("the cancellation")(m.canceled.size == 8)
  }

end FlowShellTest
