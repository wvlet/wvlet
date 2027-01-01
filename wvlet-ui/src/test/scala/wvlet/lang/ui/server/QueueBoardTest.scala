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
package wvlet.lang.ui.server

import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobSpec
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.QueueInfo
import wvlet.lang.api.v1.job.QueueLimitsRequest
import wvlet.uni.test.UniTest

import java.time.Instant

class QueueBoardTest extends UniTest:
  private def at(s: Long): Instant = Instant.ofEpochSecond(1_800_000_000L + s)

  private def job(
      id: String,
      queue: String,
      state: JobState,
      created: Long,
      started: Option[Long] = None,
      finished: Option[Long] = None,
      statement: Option[String] = Some("from orders")
  ): JobInfo = JobInfo(
    jobId = id,
    kind = JobKind.QUERY,
    state = state,
    queue = queue,
    target = "local",
    attemptId = id,
    ownerUser = "alice",
    spec = JobSpec(statement = statement),
    createdAt = at(created),
    startedAt = started.map(at),
    finishedAt = finished.map(at)
  )

  private def lanes(rows: Seq[QueueRow]): Seq[QueueLane] = rows.collect { case QueueRow.Lane(l) =>
    l
  }

  test("should show a queue with queues inside as a group before them") {
    val rows = QueueBoard.rows(
      Seq(
        QueueInfo("", maxRunning = Some(8)),
        QueueInfo("batch", maxRunning = Some(4)),
        QueueInfo("batch/${org}", onDemand = true),
        QueueInfo("batch/acme"),
        QueueInfo("batches")
      ),
      Nil
    )
    rows.map {
      case QueueRow.Group(q) =>
        s"group ${q.path}"
      case QueueRow.Template(q) =>
        s"template ${q.path}"
      case QueueRow.Lane(l) =>
        s"lane ${l.queue.path}"
    } shouldBe Seq("group batch", "template batch/${org}", "lane batch/acme", "lane batches")
  }

  test("should line up waiting jobs by age and count those the caller may not see") {
    val q = QueueInfo("etl", maxRunning = Some(2), running = 2, queued = 3)
    val l =
      lanes(
        QueueBoard.rows(
          Seq(q),
          Seq(
            job("new", "etl", JobState.QUEUED, 20),
            job("old", "etl", JobState.QUEUED, 10),
            job("run", "etl", JobState.RUNNING, 0, Some(1))
          )
        )
      ).head
    l.waiting.map(_.jobId) shouldBe Seq("old", "new")
    (l.otherWaiting, l.otherRunning, l.free) shouldBe (1, 1, Some(0))
    l.gate shouldBe Gate.Shut
  }

  test("should keep a job whose queue is no longer listed") {
    val rows = QueueBoard.rows(
      Seq(QueueInfo("etl")),
      Seq(job("j", "adhoc", JobState.RUNNING, 0, Some(0)))
    )
    lanes(rows).map(l => l.queue.path -> l.running.size) shouldBe Seq("etl" -> 0, "adhoc" -> 1)
  }

  test("should show a queue's jobs with its limits while the server counts one flow's runs apart") {
    val rows = QueueBoard.rows(
      Seq(QueueInfo("etl", maxRunning = Some(4), running = 1), QueueInfo("etl/flow:daily")),
      Seq(job("run", "etl", JobState.RUNNING, 0, Some(1)))
    )
    lanes(rows).map(l => (l.queue.path, l.free, l.otherRunning, l.isListed)) shouldBe
      Seq(("etl", Some(3), 0, true))
  }

  test("should not call a queue open while one around it is full") {
    def gate(server: QueueInfo, batch: QueueInfo) =
      lanes(QueueBoard.rows(Seq(server, batch, QueueInfo("batch/acme")), Nil)).head.gate
    val server = QueueInfo("", maxRunning = Some(8), running = 4)
    val batch  = QueueInfo("batch", maxRunning = Some(4), running = 2)
    gate(server, batch) shouldBe Gate.Open
    gate(server, batch.copy(running = 4)) shouldBe Gate.Full
    gate(server.copy(running = 8), batch) shouldBe Gate.Full
    gate(server, batch.copy(maxRunning = Some(0))) shouldBe Gate.Held
  }

  test("should not guess the limits of a queue that the caller sees only by its jobs") {
    def lane(js: JobInfo*) = lanes(QueueBoard.rows(Nil, js)).head
    lane(job("r", "user/bob", JobState.RUNNING, 0, Some(1))).gate shouldBe Gate.Unknown
    val waits = job("w", "user/bob", JobState.QUEUED, 0).copy(waitingReason = Some("full"))
    lane(waits).gate shouldBe Gate.Shut
    lane(waits).queue.waitingReason shouldBe Some("full")
  }

  test("should tell a full queue from an open and a held one") {
    def gate(q: QueueInfo) = QueueLane(q, Nil, Nil).gate
    gate(QueueInfo("a", maxRunning = Some(2), running = 1)) shouldBe Gate.Open
    gate(QueueInfo("a", maxRunning = Some(2), running = 2)) shouldBe Gate.Full
    gate(QueueInfo("a", running = 9)) shouldBe Gate.Open
    gate(QueueInfo("a", maxRunning = Some(0), queued = 1)) shouldBe Gate.Held
  }

  test("should draw a few slots and count the rest") {
    def docks(q: QueueInfo) =
      val (ds, taken, free) = QueueBoard.docks(QueueLane(q, Nil, Nil))
      (ds.count(_ == Dock.Other), ds.count(_ == Dock.Free), taken, free)
    docks(QueueInfo("a", maxRunning = Some(3), running = 1)) shouldBe (1, 2, 0, 0)
    docks(QueueInfo("a", maxRunning = Some(40), running = 10)) shouldBe (8, 0, 2, 30)
    // A lowered limit leaves more running than it allows
    docks(QueueInfo("a", maxRunning = Some(1), running = 3)) shouldBe (3, 0, 0, 0)
  }

  test("should name a job by its flow or its first line that isn't a comment") {
    val q = job(
      "j",
      "a",
      JobState.QUEUED,
      0,
      statement = Some("-- daily\n\n  from orders\nlimit 1")
    )
    QueueBoard.title(q) shouldBe "from orders"
    QueueBoard.title(
      q.copy(spec = JobSpec(statement = Some("from 's3://b/in/a$1.csv' select 'x'")))
    ) shouldBe "from 'a$1.csv' select 'x'"
    QueueBoard.shortTitle(q.copy(spec = JobSpec(statement = Some("from 's3://b/a.csv'")))) shouldBe
      "a.csv"
    QueueBoard.title(q.copy(spec = JobSpec(flow = Some("etl")))) shouldBe "etl"
    QueueBoard.title(q.copy(spec = JobSpec(), kind = JobKind.FLOW_RUN)) shouldBe "flow run"
  }

  test("should split a job's time into waiting and running") {
    val now               = at(100).toEpochMilli
    def times(j: JobInfo) = (QueueBoard.waitedMillis(j, now), QueueBoard.ranMillis(j, now))
    times(job("j", "a", JobState.QUEUED, 40)) shouldBe (60_000L, 0L)
    times(job("j", "a", JobState.RUNNING, 40, Some(70))) shouldBe (30_000L, 30_000L)
    times(job("j", "a", JobState.FINISHED, 0, Some(5), Some(25))) shouldBe (5_000L, 20_000L)
    // Canceled before it started
    times(job("j", "a", JobState.CANCELED, 0, None, Some(9))) shouldBe (9_000L, 0L)
  }

  test("should name the target and the pool of a queue") {
    QueueBoard.limitText(QueueInfo("a", maxRunning = Some(2), target = Some("cluster"))) shouldBe
      "2 at once · cluster"
    QueueBoard.limitText(QueueInfo("a", pool = Some("small"))) shouldBe
      "no limit of its own · flow stages on small"
  }

  test("should send only the limits that were changed") {
    val q     = QueueInfo("etl", maxRunning = Some(2), weight = 3)
    val typed = QueueBoard.LimitFields.of(q)
    QueueBoard.limitChange(q, typed.copy(maxRunning = " 5 ")) shouldBe
      Right(QueueLimitsRequest("etl", maxRunning = Some(5)))
    QueueBoard.limitChange(q, typed.copy(priority = "-1")) shouldBe
      Right(QueueLimitsRequest("etl", priority = Some(-1)))
    QueueBoard.limitChange(q, typed).isLeft shouldBe true
    QueueBoard.limitChange(q, typed.copy(maxRunning = "")).isLeft shouldBe true
    QueueBoard.limitChange(q, typed.copy(weight = "0")).isLeft shouldBe true
    QueueBoard.limitChange(q, typed.copy(maxQueued = "many")).isLeft shouldBe true
  }

end QueueBoardTest
