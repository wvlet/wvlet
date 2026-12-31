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

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/** The run records of [[ModelBuilder]], which `wvlet flow session` of the JVM CLI shows */
class BuildRunRecordTest extends UniTest:

  private def withFolder[A](models: String)(f: IOPath => A): A =
    val dir = FileSystem.createTempDirectory("build-record")
    try
      FileSystem.writeString(dir.resolve("wvlet.json"), """{"name": "records"}""")
      FileSystem.writeString(dir.resolve("models.wv"), models)
      f(dir)
    finally
      FileSystem.deleteRecursively(dir)

  private def build(dir: IOPath, recordsRun: Boolean = true): FlowExecutionResult =
    val workEnv = WorkEnv(dir.path)
    val profile = ModelBuildPlan.withBuiltTables(Profile.defaultWvletProfile, dir.path, None, None)
    val plan    = ModelBuildPlan.plan(dir.path, workEnv, Nil, DBType.Wvlet)
    val builder = ModelBuilder(profile, workEnv, recordsRun)
    try builder.build(plan)
    finally builder.close()

  private def filesOf(dir: IOPath) = FlowRunFiles(FlowRunFiles.folderOf(WorkEnv(dir.path)))

  test("should record the models of a build with their rows and times") {
    withFolder("""model a with { materialized: 'table' } = { from [[1], [2]] as t(x) }
      |model b with { materialized: 'table' } = { from a where x > 1 }
      |""".stripMargin) { dir =>
      val result = build(dir)
      val record = filesOf(dir).read(result.runId).get
      record.flowName shouldBe "build"
      record.state shouldBe FlowRunRecord.STATE_SUCCESS
      record.isTerminal shouldBe true
      record.leaseExpiresAtMillis shouldBe None
      record.finishedAtMillis.exists(_ >= record.startedAtMillis) shouldBe true
      record.stages.map(s => (s.name, s.state, s.attempts, s.rows)) shouldBe
        List(("a", "success", 1, Some(2L)), ("b", "success", 1, Some(1L)))
      record
        .stages
        .forall(s => s.startedAtMillis.isDefined && s.finishedAtMillis.isDefined) shouldBe true
      record.stages.forall(_.table.isDefined) shouldBe true
    }
  }

  test("should record the error of a failed model and the models that it skips") {
    withFolder(
      """model a with { materialized: 'table' } = { from [['z']] as t(x) select x::int as x }
      |model b with { materialized: 'table' } = { from a }
      |""".stripMargin
    ) { dir =>
      val result = build(dir)
      val record = filesOf(dir).read(result.runId).get
      record.state shouldBe FlowRunRecord.STATE_FAILED
      record.stages.map(s => (s.name, s.state)) shouldBe List(("a", "failed"), ("b", "skipped"))
      record.stages.head.error.getOrElse("") shouldContain "Could not convert"
    }
  }

  test("should write no record unless asked") {
    withFolder("model a with { materialized: 'table' } = { from [[1]] as t(x) }") { dir =>
      val result = build(dir, recordsRun = false)
      result.hasError shouldBe false
      filesOf(dir).read(result.runId) shouldBe None
    }
  }

  test("should show a running build with a lease, and a request to cancel it") {
    withFolder("") { dir =>
      val files    = filesOf(dir)
      val recorder = BuildRunRecorder(
        FileFlowRunStore.forWorkEnv(WorkEnv(dir.path)),
        "build",
        "RUN1",
        List("a")
      )
      recorder.started("a")
      val running = files.read("run1").get
      running.state shouldBe FlowRunRecord.STATE_RUNNING
      running.isStaleAt(System.currentTimeMillis()) shouldBe false
      running.leaseExpiresAtMillis.isDefined shouldBe true
      recorder.isCancelRequested shouldBe false
      FileSystem.writeString(IOPath.parse(files.cancelMarkerOf("RUN1")), "")
      recorder.isCancelRequested shouldBe true
      recorder.finished(StageResult.cancelledInBuild("a", attempts = 1))
      recorder.finish(succeeded = false)
      recorder.isCancelRequested shouldBe false
      val cancelled = files.read("run1").get
      cancelled.state shouldBe FlowRunRecord.STATE_CANCELLED
      cancelled.stages.head.finishedAtMillis.isDefined shouldBe true
    }
  }

  test("should leave a record that another process ended or deleted") {
    withFolder("") { dir =>
      val store = FileFlowRunStore.forWorkEnv(WorkEnv(dir.path))
      List("taken", "deleted").foreach { runId =>
        val recorder = BuildRunRecorder(store, "build", runId, List("a"))
        val running  = store.get(runId).get
        val ended    =
          Option.when(runId == "taken")(
            running.copy(
              state = FlowRunRecord.STATE_FAILED,
              leaseExpiresAtMillis = None,
              owner = Some("another")
            )
          )
        store.delete(runId)
        ended.foreach(r => store.start(r, seen = None) shouldBe true)
        recorder.finished(StageResult.cancelledInBuild("a", attempts = 1))
        recorder.finish(succeeded = true)
        store.get(runId) shouldBe ended
      }
    }
  }

end BuildRunRecordTest
