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
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.plan.FlowDef
import wvlet.uni.test.UniTest

class FlowRunStateTest extends UniTest:

  private def flowOf(text: String): FlowDef =
    var found: Option[FlowDef] = None
    ParserPhase
      .parseOnly(CompilationUnit.fromWvletString(text))
      .traverse { case f: FlowDef =>
        found = Some(f)
      }
    found.get

  private def planOf(stages: String): FlowRunPlan = FlowRunPlan(
    "RUN1",
    "F",
    FlowLowering.lower(flowOf(s"flow F = {\n${stages}\n}")).stages,
    startedAtMillis = 100
  )

  private def startOf(stages: String): FlowRunState = FlowRunState.start(planOf(stages))

  private def stage(run: FlowRunState, name: String) = run.plan.stages.find(_.name == name).get

  private def names(decisions: List[StageDecision]): List[String] = decisions.map {
    case StageDecision.Start(s, attempt) =>
      s"start ${s.name} ${attempt}"
    case StageDecision.Skip(s) =>
      s"skip ${s.name}"
  }

  private def succeed(run: FlowRunState, name: String, attempt: Int = 1): FlowRunState =
    run.attemptSucceeded(stage(run, name), attempt, 200)._1

  private def fail(run: FlowRunState, name: String, attempt: Int = 1): FlowRunState =
    run.attemptFailed(stage(run, name), attempt, error)._1

  private def error = StatusCode.QUERY_EXECUTION_FAILURE.newException("boom")

  private val chain =
    """  stage a = from [[1]] as t(x)
    |  stage b = from a
    |  stage c = from b""".stripMargin

  private val recovery =
    """  stage a = from [[1]] as t(x)
    |  stage b = from a
    |  stage onerror if a.failed = from [[2]] as t(x)
    |  stage after if b.done = from [[3]] as t(x)""".stripMargin

  test("should start a stage after the ones it reads succeeded") {
    val (r1, d1) = startOf(chain).schedule(110)
    names(d1) shouldBe List("start a 1")
    r1.stateOf("a") shouldBe StageState.Running
    r1.schedule(120)._2 shouldBe Nil
    val (_, d2) = succeed(r1, "a").schedule(210)
    names(d2) shouldBe List("start b 1")
  }

  test("should start no more stages than the limit, and keep the others pending") {
    val run = startOf("""  stage a = from [[1]] as t(x)
      |  stage b = from [[2]] as t(x)""".stripMargin)
    val (r1, d1) = run.schedule(110, limit = 1)
    names(d1) shouldBe List("start a 1")
    r1.stateOf("b") shouldBe StageState.Pending
    names(succeed(r1, "a").schedule(210, limit = 1)._2) shouldBe List("start b 1")
    names(run.schedule(110)._2) shouldBe List("start a 1", "start b 1")
  }

  test("should skip the readers of a failed stage, and run the stages it triggers") {
    val (r1, _)  = startOf(recovery).schedule(110)
    val (r2, d2) = fail(r1, "a").schedule(210)
    names(d2).sorted shouldBe List("skip b", "start after 1", "start onerror 1")
    r2.finishedRecord(300).state shouldBe FlowRunRecord.STATE_FAILED
  }

  test("should skip a trigger that doesn't hold") {
    val (r1, _) = startOf(recovery).schedule(110)
    names(succeed(r1, "a").schedule(210)._2) shouldBe List("start b 1", "skip onerror")
  }

  test("should retry up to the limit with the delays of the backoff") {
    val run =
      startOf(
        "  stage a with { retries: 2, retry_delay: 10ms, backoff: 'linear' } = from [[1]] as t(x)"
      ).schedule(110)._1
    val a        = stage(run, "a")
    val (r1, o1) = run.attemptFailed(a, 1, error)
    o1 shouldBe AttemptOutcome.Retry(2, 10)
    r1.stateOf("a") shouldBe StageState.Retrying
    r1.hasWork shouldBe true
    r1.schedule(120)._2 shouldBe Nil
    val (r2, o2) = r1.retry("a", 120).get.attemptFailed(a, 2, error)
    o2 shouldBe AttemptOutcome.Retry(3, 20)
    val (r3, o3) = r2.retry("a", 140).get.attemptFailed(a, 3, error)
    o3 shouldMatch { case AttemptOutcome.Failed(_) =>
    }
    r3.isDone shouldBe true
    val s = r3.withEndTimes(150).finishedRecord(160).stages.head
    s.attempts shouldBe 3
    s.startedAtMillis shouldBe Some(110L)
    s.finishedAtMillis shouldBe Some(150L)
    s.error.get shouldContain "boom"
  }

  test("should not retry an error that would come back") {
    val run = startOf("  stage a with { retries: 2 } = from [[1]] as t(x)").schedule(110)._1
    val e   = StatusCode.PERMISSION_DENIED.newException("no")
    run.attemptFailed(stage(run, "a"), 1, e)._2 shouldBe AttemptOutcome.Failed(e)
  }

  test("should hide the secrets of the flow's text and arguments in a stage's error") {
    val source = SourceFile.fromWvletString("""from sql"select password: 'in-the-text-1'::int" """)
    val plan   = planOf("  stage a = from [[1]] as t(x)").copy(
      args = Map("token" -> "'in-an-argument-2'", "segment" -> "'harmless-3'"),
      hideSecrets = source.hideSecrets
    )
    val run                              = FlowRunState.start(plan).schedule(110)._1
    def errorOf(e: Throwable): Throwable =
      run.attemptFailed(stage(run, "a"), 1, e)._2 match
        case AttemptOutcome.Failed(shown) =>
          shown
        case other =>
          fail(s"Unexpected outcome: ${other}")

    val quoting = StatusCode
      .PERMISSION_DENIED
      .newException("near 'in-the-text-1', 'in-an-argument-2', and 'harmless-3'")
    errorOf(quoting) match
      case e: WvletLangException =>
        e.statusCode shouldBe StatusCode.PERMISSION_DENIED
        e.getMessage shouldContain "near '***', '***', and 'harmless-3'"
      case other =>
        fail(s"Unexpected error: ${other}")
    // A stack trace prints the causes too
    val wrapped = errorOf(RuntimeException("failed", RuntimeException("near 'in-the-text-1'")))
    wrapped.getMessage shouldBe "failed"
    wrapped.getCause shouldBe null
    val harmless = RuntimeException("near 'harmless-3'")
    errorOf(harmless) shouldBeTheSameInstanceAs harmless
  }

  test("should ignore the late end of a timed-out attempt") {
    val run = startOf("  stage a with { retries: 1 } = from [[1]] as t(x)").schedule(110)._1
    val r2  = fail(run, "a").retry("a", 120).get
    r2.isOpen("a", 1) shouldBe false
    r2.attemptSucceeded(stage(run, "a"), 1, 130) shouldBe (r2, AttemptOutcome.Ignored)
    val done = succeed(r2, "a", attempt = 2)
    done.stateOf("a") shouldBe StageState.Success
    // The error of the attempt that was retried
    r2.finishedRecord(140).stages.head.error.isDefined shouldBe true
    done.finishedRecord(140).stages.head.error shouldBe None
  }

  test("should end open stages as cancelled, except those that wind down") {
    val run =
      startOf("""  stage a = from [[1]] as t(x)
      |  stage b = from [[2]] as t(x)
      |  stage c = from a""".stripMargin).schedule(110)._1
    val r1 = run.cancel(except = Set("b"))
    r1.stateOf("a") shouldBe StageState.Cancelled
    r1.stateOf("c") shouldBe StageState.Cancelled
    r1.hasWork shouldBe true
    val (r2, outcome) = r1.attemptFailed(stage(run, "b"), 1, error, cancelled = true)
    outcome shouldBe AttemptOutcome.Cancelled
    r2.isDone shouldBe true
    r2.finishedRecord(300).state shouldBe FlowRunRecord.STATE_CANCELLED
    r2.result.getError shouldBe None
  }

  test("should fail open stages at the timeout of the flow, and keep the ended ones") {
    val run = succeed(startOf(chain).schedule(110)._1, "a").schedule(210)._1.failOpenStages(error)
    run.result.stageResults.map(_.state) shouldBe
      List(StageState.Success, StageState.Failed, StageState.Failed)
    // A stage that never started has no times
    run.withEndTimes(300).finishedRecord(300).stages.map(_.finishedAtMillis) shouldBe
      List(Some(200L), Some(300L), None)
  }

  test("should keep the successful stages of a resumed run, and give the others new retries") {
    val r1     = succeed(startOf(chain).schedule(110)._1, "a").rowsCounted("a", Some(5))
    val r2     = fail(r1.schedule(210)._1, "b").schedule(220)._1
    val record = r2.withEndTimes(300).finishedRecord(300)
    record.stages.map(_.state) shouldBe List("success", "failed", "skipped")

    val resumed = FlowRunState.start(planOf(chain), Some(record))
    names(resumed.schedule(400)._2) shouldBe List("start b 1")
    val kept = resumed.runningRecord(500).stages.head
    kept shouldBe record.stages.head
    kept.rows shouldBe Some(5L)
    kept.table shouldBe Some("__wv_flow_run1_a")
  }

  test("should tell in the record that a sensor waits, only while its attempt runs") {
    val run                    = startOf(chain).schedule(110)._1.sensorWaiting("a", 111, 115)
    def waits(r: FlowRunState) =
      val s = r.runningRecord(500).stages.head
      (s.waitingSinceMillis, s.lastPollAtMillis)
    waits(run) shouldBe (Some(111L), Some(115L))
    waits(run.cancel()) shouldBe (None, None)
    waits(run.sensorCleared("a")) shouldBe (None, None)
    waits(fail(run, "a")) shouldBe (None, None)
  }

  test("should ignore the sensor of another flow's stage") {
    val run = startOf(chain).schedule(110)._1
    run.sensorWaiting("other", 111, 115) shouldBe run
    run.sensorCleared("other") shouldBe run
  }

  test("should list the jumps of successful stages") {
    val run =
      startOf("""  stage a = from [[1]] as t(x) -> G
      |  stage b = from [[2]] as t(x) -> H""".stripMargin).schedule(110)._1
    fail(succeed(run, "b"), "a").jumps shouldBe List("H")
  }

  test("should jump after a resume when the last execution couldn't") {
    val stages =
      """  stage a = from [[1]] as t(x) -> G
      |  stage b = from [[2]] as t(x)""".stripMargin
    val run                          = succeed(startOf(stages).schedule(110)._1, "a")
    def jumpsAfter(r: FlowRunRecord) =
      FlowRunState.start(planOf(stages), resumeFrom = Some(r)).jumps
    val timeout = StatusCode.OPERATION_TIMED_OUT.newException(run.plan.flowTimeoutMessage(10))

    // Cancelled, timed out, and left behind by a process that died
    jumpsAfter(run.endOpenStages(StageState.Cancelled).finishedRecord(300)) shouldBe List("G")
    jumpsAfter(run.failOpenStages(timeout).finishedRecord(300)) shouldBe List("G")
    jumpsAfter(run.runningRecord(300)) shouldBe List("G")
    jumpsAfter(run.runningRecord(300).copy(state = FlowRunRecord.STATE_FAILED)) shouldBe List("G")

    // It ended by itself, so it has jumped
    jumpsAfter(fail(run, "b").finishedRecord(300)) shouldBe Nil
    // An earlier execution ran `a`, and may have jumped
    jumpsAfter(
      run.endOpenStages(StageState.Cancelled).finishedRecord(300).copy(startedAtMillis = 250)
    ) shouldBe Nil
  }

end FlowRunStateTest
