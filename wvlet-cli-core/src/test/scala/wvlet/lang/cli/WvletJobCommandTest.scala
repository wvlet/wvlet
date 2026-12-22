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
package wvlet.lang.cli

import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobList
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobSpec
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.QueueInfo
import wvlet.uni.cli.launcher.Launcher
import wvlet.uni.test.UniTest

import java.time.Instant

/** The output of `wvlet job` and `wvlet queue`, and the queue options of `wvlet run` */
class WvletJobCommandTest extends UniTest:

  test("should show which flow a flow run job ran") {
    val run = job.copy(
      kind = JobKind.FLOW_RUN,
      spec = JobSpec(
        project = Some("sales"),
        revision = Some(3),
        flow = Some("daily"),
        flowRunId = Some("r1")
      )
    )
    WvletJobCommand.describe(run) shouldContain "sales@3: flow daily"
    WvletJobCommand.details(run) shouldContain "run:       r1"
  }

  private val job = JobInfo(
    jobId = "20261222_000000_00001_abcde",
    kind = JobKind.STATEMENT,
    state = JobState.FAILED,
    queue = "batch/acme",
    target = "local",
    attemptId = "a1",
    ownerUser = "alice",
    spec = JobSpec(statement = Some("from t\nselect a")),
    createdAt = Instant.ofEpochMilli(0),
    statusCode = Some("TABLE_NOT_FOUND"),
    error = Some("Table t not found")
  )

  test("should print a job on one line") {
    WvletJobCommand.describe(job) shouldBe
      "20261222_000000_00001_abcde\tFAILED\tbatch/acme\talice\t1970-01-01 00:00:00 UTC\tfrom t select a"
  }

  test("should read pages until it has enough jobs, past a page without any") {
    val pages = Map(
      None       -> JobList(Seq(job), Some("p2")),
      Some("p2") -> JobList(Nil, Some("p3")),
      Some("p3") -> JobList(Seq(job, job), Some("p4"))
    )
    var asked = List.empty[Int]
    WvletJobCommand
      .firstJobs(3, JobListRequest()) { r =>
        asked = asked :+ r.limit
        pages(r.pageToken)
      }
      .size shouldBe 3
    asked shouldBe List(3, 2, 2)
  }

  test("should show a job's statement as written, and leave out what it lacks") {
    val text = WvletJobCommand.details(job)
    text shouldContain "statement: from t\nselect a"
    text shouldContain "error:     TABLE_NOT_FOUND: Table t not found"
    text.contains("started:") shouldBe false
  }

  test("should print a queue's use against its limits") {
    WvletQueueCommand.describe(
      QueueInfo("batch", maxRunning = Some(4), weight = 2, running = 3, queued = 7)
    ) shouldBe "batch\t3/4 running\t7 queued\tweight 2\tpriority 0"
    WvletQueueCommand.describe(QueueInfo("")) shouldContain "(all)"
    val waiting = "queue 'batch' is at 4/4 running"
    val line    = WvletQueueCommand.describe(
      QueueInfo(
        "batch",
        maxRunning = Some(4),
        running = 4,
        queued = 1,
        runningStages = 2,
        waitingReason = Some(waiting),
        isChanged = true
      )
    )
    line shouldContain "stages 2/4 running, 0 queued\tchanged"
    line shouldContain s"waiting: ${waiting}"
    val queued = job.copy(state = JobState.QUEUED, waitingReason = Some(waiting))
    WvletJobCommand.describe(queued) shouldContain s"waiting: ${waiting}"
    WvletJobCommand.details(queued) shouldContain waiting
  }

  test("should refuse a queue for a query that no server runs") {
    val e = intercept[Exception](
      Launcher.of[WvletCli].execute(Array("run", "-q", "batch", "select 1"))
    )
    Iterator
      .iterate[Throwable](e)(_.getCause)
      .takeWhile(_ != null)
      .map(_.getMessage)
      .mkString(" ") shouldContain "need a wvlet server"
  }

end WvletJobCommandTest
