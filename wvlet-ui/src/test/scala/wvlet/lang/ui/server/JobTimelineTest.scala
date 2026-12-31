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
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.QueueInfo
import wvlet.uni.test.UniTest

import java.time.Instant

class JobTimelineTest extends UniTest:
  // Times are seconds; the window is 0 to 1000 and now is its end
  private val w   = TimeWindow(0, 1_000_000)
  private val now = w.to

  private def job(
      id: String,
      sent: Long,
      began: Option[Long],
      ended: Option[Long],
      queue: String = "q",
      state: JobState = JobState.FINISHED
  ): JobInfo = JobInfo(
    jobId = id,
    kind = JobKind.QUERY,
    state = state,
    queue = queue,
    target = "local",
    attemptId = id,
    ownerUser = "alice",
    createdAt = Instant.ofEpochSecond(sent),
    startedAt = began.map(Instant.ofEpochSecond(_)),
    finishedAt = ended.map(Instant.ofEpochSecond(_))
  )

  private def bands(js: JobInfo*) = JobTimeline.bands(
    Seq(QueueInfo("b"), QueueInfo("q")),
    js,
    w,
    now
  )

  private def bars(js: JobInfo*): Seq[JobBar] =
    bands(js*).head.content match
      case BandContent.Bars(bs, _) =>
        bs
      case c =>
        fail(s"not bars: ${c}")

  private def columns(js: JobInfo*): Seq[LoadColumn] =
    bands(js*).head.content match
      case BandContent.Columns(cs) =>
        cs
      case c =>
        fail(s"not columns: ${c}")

  test("should place a job's wait and run in the window") {
    val b = bars(job("a", 100, Some(300), Some(600))).head
    (b.sent, b.began, b.end) shouldBe (0.1, 0.3, 0.6)
    // Sent before the window
    val c = bars(job("a", -500, Some(-100), Some(250))).head
    (c.sent, c.began, c.end) shouldBe (0.0, 0.0, 0.25)
    // Still waits
    val d = bars(job("a", 700, None, None, state = JobState.QUEUED)).head
    (d.sent, d.began, d.end) shouldBe (0.7, 1.0, 1.0)
    // Canceled before it ran
    val e = bars(job("a", 700, None, Some(800), state = JobState.CANCELED)).head
    (e.sent, e.began, e.end) shouldBe (0.7, 0.8, 0.8)
  }

  test("should put jobs at the same time in rows of their own and use free rows again") {
    bars(
      job("a", 0, Some(0), Some(500)),
      job("b", 100, Some(100), Some(200)),
      job("c", 300, Some(300), Some(900)),
      job("d", 600, Some(600), Some(700))
    ).map(b => b.job.jobId -> b.row) shouldBe Seq("a" -> 0, "b" -> 1, "c" -> 1, "d" -> 0)
  }

  test("should leave out jobs that ended before the window or were sent after it") {
    bands(
      job("old", -50, Some(-40), Some(-10)),
      job("later", 1000, Some(1001), Some(1002))
    ) shouldBe Nil
  }

  test("should order bands as the queues are, then those that no longer exist") {
    val bs = bands(
      job("1", 1, Some(1), Some(2), queue = "gone"),
      job("2", 1, Some(1), Some(2), queue = "q", state = JobState.FAILED),
      job("3", 1, Some(9), Some(10), queue = "b"),
      job("4", 1, None, Some(3), queue = "b", state = JobState.CANCELED)
    )
    bs.map(b => (b.path, b.queue.isDefined, b.jobs, b.failed, b.longestWait)) shouldBe
      Seq(("b", true, 2, 0, 8000L), ("q", true, 1, 1, 0L), ("gone", false, 1, 0, 0L))
  }

  test("should place a queue made for an org by its template while it holds no jobs") {
    val template = QueueInfo("batch/${org}", maxRunning = Some(2), onDemand = true)
    val listed   = Seq(template, QueueInfo("batch/acme", maxRunning = Some(3)), QueueInfo("etl"))
    val js       = Seq("etl", "batch/globex", "batch/acme", "batch", "batch/globex/x").map(q =>
      job(q, 1, Some(1), Some(2), queue = q)
    )
    JobTimeline.bands(listed, js, w, now).map(b => b.path -> b.queue.flatMap(_.maxRunning)) shouldBe
      Seq(
        "batch/acme"     -> Some(3),
        "batch/globex"   -> Some(2),
        "etl"            -> None,
        "batch"          -> None,
        "batch/globex/x" -> None
      )
  }

  test("should count only waits that reach into the window") {
    bands(job("a", -500, Some(-100), Some(100)), job("b", 10, Some(15), Some(20)))
      .head
      .longestWait shouldBe 5000L
    bands(job("a", -500, Some(100), Some(200))).head.longestWait shouldBe 600_000L
  }

  test("should choose a range that shows a job with the time around it") {
    val minute = 60_000L
    Seq(1L, 40L, 41L, 240L, 241L, 6000L).map(m => HistoryRange.around(m * minute)) shouldBe
      Seq(
        HistoryRange.Hour,
        HistoryRange.Hour,
        HistoryRange.SixHours,
        HistoryRange.SixHours,
        HistoryRange.Day,
        HistoryRange.Day
      )
  }

  test("should show a queue with too many jobs at once as columns of its load") {
    // Twenty jobs sent together before the window: five run at a time for 200 s
    val js = (0 until 20).map { i =>
      val began = -100L + i / 5 * 200
      job(s"j${i}", -100, Some(began), Some(began + 200))
    }
    val cs = columns(js*)
    cs.size shouldBe JobTimeline.ColumnCount
    (cs.head.running, cs.head.waiting) shouldBe (5, 15)
    cs.map(c => c.running + c.waiting).sliding(2).forall(p => p(0) >= p(1)) shouldBe true
    // The third group runs at 400 s, with the fourth still waiting
    val mid = cs.find(c => c.from <= 400_000 && 400_000 < c.to).get
    (mid.jobs, mid.running, mid.waiting) shouldBe (10, 5, 5)
    // All ended at 700 s
    cs.filter(_.from > 700_000).forall(c => c.jobs == 0 && c.running == 0) shouldBe true
  }

  test("should show jobs that go on as load up to now, but not after it") {
    val js = (0 until 11).map(i => job(s"j${i}", 100, Some(100), None, state = JobState.RUNNING))
    JobTimeline.bands(Nil, js, w, 500_000).head.content match
      case BandContent.Columns(cs) =>
        cs.filter(c => c.from >= 110_000 && c.to < 500_000).forall(_.running == 11) shouldBe true
        cs.filter(_.from > 500_000).forall(_.running == 0) shouldBe true
      case c =>
        fail(s"not columns: ${c}")
  }

  test("should count failures in the column where they ended") {
    val js = (0 until 11).map(i =>
      job(s"j${i}", 0, Some(0), Some(500 + i), state = JobState.FAILED)
    )
    columns(js*).map(_.failed).sum shouldBe 11
  }

  test("should mark whole hours of local time") {
    val hour = 3_600_000L
    // India is 5:30 ahead of UTC
    JobTimeline.ticks(TimeWindow(0, 4 * hour), hour, 5 * hour + hour / 2) shouldBe
      Seq(hour / 2, hour * 3 / 2, hour * 5 / 2, hour * 7 / 2)
  }

  test("should move the time read forward also when the caller sees no job") {
    val old = job("a", 100, None, None)
    JobTimeline.readUntil(Some(500_000), Nil, Some(1)) shouldBe Some(500_000)
    JobTimeline.readUntil(Some(500_000), Seq(old), Some(1)) shouldBe Some(500_000)
    // While the server's time isn't known
    JobTimeline.readUntil(None, Seq(old), Some(1)) shouldBe Some(100_000)
    JobTimeline.readUntil(None, Nil, Some(1)) shouldBe Some(1)
    JobTimeline.readUntil(Some(400_000), Nil, Some(500_000)) shouldBe Some(500_000)
  }

end JobTimelineTest
