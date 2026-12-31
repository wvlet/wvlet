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

import wvlet.lang.api.v1.frontend.ClusterActivity
import wvlet.lang.api.v1.frontend.ClusterTaskSpan
import wvlet.lang.api.v1.frontend.ClusterWorker
import wvlet.lang.api.v1.frontend.ClusterWorkerStatus
import wvlet.lang.api.v1.frontend.WorkerCluster
import wvlet.lang.api.v1.frontend.WorkerScaling
import wvlet.lang.api.v1.query.ClusterQuery
import wvlet.lang.api.v1.query.ClusterStage
import wvlet.lang.api.v1.query.ClusterTask
import wvlet.lang.api.v1.query.ClusterTaskStatus
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.api.v1.query.QuerySummary
import wvlet.uni.test.UniTest

import java.time.Instant

class ClusterTimelineTest extends UniTest:
  import ClusterTaskStatus.*

  private def worker(id: String, slots: Int = 2, lostAt: Option[Long] = None) = ClusterWorker(
    id,
    lostAt.isEmpty,
    "1",
    slots,
    slots,
    0,
    Instant.ofEpochMilli(0),
    Instant.ofEpochMilli(lostAt.getOrElse(100_000L)),
    0,
    0,
    0,
    0,
    if lostAt.isDefined then
      ClusterWorkerStatus.LOST
    else
      ClusterWorkerStatus.ACTIVE
  )

  private def span(
      worker: String,
      stage: Int,
      task: Int,
      from: Long,
      to: Option[Long],
      query: String = "q",
      attempt: Int = 1,
      lost: Boolean = false
  ) = ClusterTaskSpan(
    worker,
    query,
    stage,
    task,
    attempt,
    if to.isEmpty then
      RUNNING
    else if lost then
      STOPPED
    else
      FINISHED
    ,
    lost,
    from,
    to
  )

  private def stage(
      id: Int,
      inputs: Seq[Int] = Nil,
      status: ClusterTaskStatus = FINISHED,
      tasks: Int = 4,
      queued: Int = 0,
      running: Int = 0,
      finished: Int = 4,
      median: Long = 0,
      medianInput: Long = 0,
      notable: Seq[ClusterTask] = Nil
  ) = ClusterStage(
    id,
    s"s${id}",
    inputs,
    status,
    tasks,
    queued,
    running,
    finished,
    0,
    0,
    0,
    median,
    median,
    medianInput,
    medianInput,
    notable
  )

  private def activity(
      stages: Seq[ClusterStage],
      spans: Seq[ClusterTaskSpan],
      workers: Seq[ClusterWorker] = Seq(worker("a"), worker("b")),
      status: QueryStatus = QueryStatus.RUNNING,
      to: Long = 40_000
  ) = ClusterActivity(
    Some(WorkerCluster("pipelined", 1, 0, 0, workers)),
    Some(QuerySummary("id", status, createdAt = Instant.ofEpochMilli(0))),
    Seq(ClusterQuery("q", 1, status == QueryStatus.RUNNING, to, stages)),
    Nil,
    0,
    to,
    spans
  )

  test("should tell how many workers the server wants and why it has none") {
    def cluster(s: WorkerScaling, workers: ClusterWorker*) = WorkerCluster(
      "auto",
      0,
      0,
      0,
      workers,
      Some(s)
    )
    def story(s: WorkerScaling) =
      ClusterStory.of(ClusterActivity(cluster = Some(cluster(s)))).headline
    val idle = WorkerScaling(0, 4)
    ClusterStory.scaling(cluster(idle.copy(wanted = 3, starting = 2), worker("a"))) shouldBe
      Some("Workers: 3 wanted, 1 live, 2 starting. The server keeps 0 to 4.")
    story(idle) shouldBe "No worker runs now"
    story(idle.copy(wanted = 1)) shouldBe "A worker is starting"
    story(idle.copy(wanted = 1, failure = Some("why"))) shouldBe "No worker is connected"
  }

  test("should put tasks that overlap on different slots, and reuse a free slot") {
    val placed = ClusterTimeline.lanes(
      Seq(
        span("a", 0, 0, 0, Some(10)),
        span("a", 0, 1, 5, Some(20)),
        span("a", 0, 2, 10, Some(30)),
        span("a", 0, 3, 25, None)
      ),
      until = 40
    )
    placed.map(_._2) shouldBe Seq(0, 1, 0, 1)
  }

  test("should show a lost worker until its last heartbeat, and leave out one lost before") {
    val rows = ClusterTimeline.rows(
      activity(
        Seq(stage(0)),
        Seq(
          span("b", 0, 0, 0, Some(13_000), lost = true),
          span("a", 0, 0, 14_000, Some(15_000), attempt = 2)
        ),
        workers = Seq(
          worker("a"),
          worker("b", lostAt = Some(12_000)),
          worker("c", lostAt = Some(-5))
        )
      )
    )
    rows.map(_.id) shouldBe Seq("a", "b")
    rows.map(r => (r.endMillis, r.lost)) shouldBe Seq((None, false), (Some(12_000L), true))
    rows.flatMap(_.bars.map(_.tone)) shouldBe Seq(SlotTone.Again, SlotTone.Lost)
    rows.head.lanes shouldBe 2
    rows.head.note shouldBe "idle 25.0 s"
  }

  test("should mark the tasks of a query that started over") {
    val a = activity(
      Seq(stage(0)),
      Seq(span("a", 0, 0, 0, Some(500), query = "q0"), span("a", 0, 0, 600, Some(900)))
    )
    val again = a.copy(parts = a.parts.map(_.copy(attempt = 2, earlierIds = Seq("q0"))))
    ClusterTimeline.rows(again).head.bars.map(_.tone) shouldBe Seq(SlotTone.Scan, SlotTone.Again)
  }

  test("should not call a worker lost that left after the query") {
    val a = activity(
      Seq(stage(0)),
      Seq(span("b", 0, 0, 0, Some(20_000))),
      workers = Seq(worker("b", lostAt = Some(90_000))),
      status = QueryStatus.FINISHED
    )
    ClusterTimeline.rows(a).map(r => (r.endMillis, r.note)) shouldBe Seq((None, "25% busy"))
  }

  test("should not call a worker lost that drained and left during the query") {
    val left = worker("a", lostAt = Some(5_000)).copy(status = ClusterWorkerStatus.LEFT)
    val a    = activity(
      Seq(stage(0)),
      Seq(span("a", 0, 0, 0, Some(4_000))),
      workers = Seq(left, worker("b").copy(status = ClusterWorkerStatus.DRAINING))
    )
    ClusterTimeline.rows(a).map(r => (r.endMillis, r.lost, r.note)) shouldBe
      Seq((Some(5_000L), false, "left the cluster"), (None, false, "leaving, 0 of 2 busy"))
  }

  test("should show a suspended worker, and not count its slots") {
    val bad = worker("a").copy(status = ClusterWorkerStatus.SUSPENDED)
    val a   = activity(
      Seq(stage(0, status = QUEUED, queued = 4, finished = 0)),
      Seq(span("b", 0, 0, 0, None, query = "other"), span("b", 0, 1, 0, None, query = "other")),
      workers = Seq(bad, worker("b"))
    )
    ClusterTimeline.rows(a).map(_.note) shouldBe Seq("▲ suspended", "2 of 2 busy")
    ClusterStory.of(a).headline shouldBe "This query waits for slots: 4 tasks queued"
  }

  test("should name a skewed task that holds the query") {
    val slow = ClusterTask(3, RUNNING, 1, Some("a"), 31_000, inputBytes = 1200)
    val a    = activity(
      Seq(
        stage(0),
        stage(
          1,
          Seq(0),
          RUNNING,
          running = 1,
          finished = 3,
          median = 3800,
          medianInput = 70,
          notable = Seq(slow)
        )
      ),
      Seq(span("a", 1, 3, 9_000, None), span("b", 1, 0, 9_000, Some(12_800)))
    )
    val story = ClusterStory.of(a)
    story.headline shouldBe "One task holds this query: stage 1, task 3 has run for 31.0 s on a"
    story.detail shouldContain "a few keys hold most of the rows"
    ClusterTimeline.rows(a).flatMap(_.bars.map(_.tone)) shouldBe
      Seq(SlotTone.Holding, SlotTone.Work)
  }

  test("should name a slow worker rather than its tasks") {
    val spans = (0 until 4).map(i => span("a", 0, i, i * 1000, Some(i * 1000 + 900))) ++
      (4 until 7).map(i => span("b", 0, i, (i - 4) * 5000, Some((i - 4) * 5000 + 4500)))
    val a = activity(Seq(stage(0, tasks = 7, finished = 7, median = 900)), spans)
    ClusterFinding.of(a) shouldMatch { case Some(ClusterFinding.SlowWorker(_, "b", _)) =>
    }
    ClusterStory.of(a).headline shouldBe
      "b is slow: its tasks take 5.0× as long as on other workers"
  }

  test("should find a slow worker whose short tasks hide it") {
    // Measured on a cluster with one worker paused most of the time
    val first = Seq("a" -> 6893, "a" -> 7196, "b" -> 7802, "b" -> 7793, "c" -> 14033, "c" -> 14036)
    val then_ = Seq("a" -> 2998, "a" -> 2999, "b" -> 3134, "b" -> 3343, "c" -> 3922, "c" -> 3921)
    val spans =
      first
        .zipWithIndex
        .map { case ((w, ms), i) =>
          span(w, 0, i, 0, Some(ms))
        } ++
        then_
          .zipWithIndex
          .map { case ((w, ms), i) =>
            span(w, 1, i, 14_300, Some(14_300L + ms))
          }
    ClusterFinding.slowWorker(activity(Seq(stage(0), stage(1, Seq(0))), spans)) shouldMatch {
      case Some(ClusterFinding.SlowWorker(_, "c", _)) =>
    }
  }

  test("should not blame a worker for one skewed task") {
    val spans = Seq(
      span("a", 1, 0, 0, Some(1000)),
      span("a", 1, 1, 0, Some(1100)),
      span("b", 1, 2, 0, Some(1000)),
      span("b", 1, 4, 1000, Some(2050)),
      span("b", 1, 3, 0, Some(30_000))
    )
    ClusterFinding.slowWorker(activity(Seq(stage(1, Seq(0))), spans)) shouldBe None
  }

  test("should tell a query that waits for slots other queries hold") {
    val a = activity(
      Seq(stage(0, status = QUEUED, queued = 4, finished = 0)),
      Seq("a", "a", "b", "b").zipWithIndex.map((w, i) => span(w, 0, i, 0, None, query = "other"))
    )
    ClusterStory.of(a).headline shouldBe "This query waits for slots: 4 tasks queued"
    ClusterTimeline.rows(a).flatMap(_.bars.map(_.tone)).distinct shouldBe Seq(SlotTone.Other)
  }

  test("should tell that a finished query waited for slots") {
    val others =
      for
        w <- Seq("a", "b")
        i <- 0 until 2
      yield span(w, 0, i, 0, Some(14_000), query = "other")
    val a = activity(
      Seq(stage(0)),
      others :+ span("a", 0, 0, 14_000, Some(14_600)),
      status = QueryStatus.FINISHED,
      to = 14_700
    )
    ClusterStory.of(a).headline shouldBe "This query waited 14.0 s for slots"
    // Neither do those that had left before it came
    val gone = worker("c", lostAt = Some(-5))
    ClusterFinding.of(
      a.copy(cluster = a.cluster.map(c => c.copy(workers = c.workers :+ gone)))
    ) shouldBe ClusterFinding.of(a)
    // Workers that have left since say nothing about that time
    ClusterFinding.of(
      a.copy(cluster = a.cluster.map(_.copy(workers = Nil)), spans = a.spans.takeRight(1))
    ) shouldBe None
    // An idle cluster means the server was busy with something else
    ClusterFinding.of(a.copy(spans = a.spans.takeRight(1))) shouldBe None
  }

  test("should say when nothing holds a query, and when there is no cluster") {
    val even = activity(
      Seq(stage(0, median = 900)),
      Seq(span("a", 0, 0, 0, Some(1000)), span("b", 0, 1, 0, Some(1000))),
      status = QueryStatus.FINISHED
    )
    ClusterFinding.of(even) shouldBe None
    ClusterStory.of(even).headline shouldContain "ran evenly"
    ClusterStory.of(ClusterActivity()).headline shouldBe "This server runs every query itself"
  }

  test("should not say a finished task holds a running query") {
    val late = ClusterTask(0, FINISHED, 1, Some("a"), 5000)
    val a    = activity(
      Seq(stage(0, median = 300, notable = Seq(late)), stage(1, Seq(0), RUNNING, running = 4)),
      Nil
    )
    ClusterFinding.of(a) shouldBe None
    ClusterFinding.of(a.copy(parts = a.parts.map(_.stopped))).isDefined shouldBe true
  }

  test("should show the error of a failed query") {
    val a = activity(Seq(stage(0)), Nil, status = QueryStatus.FAILED)
    ClusterStory
      .of(a.copy(query = a.query.map(_.copy(errorMessage = Some("Java heap space")))))
      .detail shouldContain "Java heap space"
  }

  test("should name stages without the engine's scan notation") {
    def name(label: String) = StageFlow.name(stage(0).copy(label = label))
    name("Filter <- Scan[orders]") shouldBe "Filter orders"
    name("Sort <- Scan[exchange[0:hash]]") shouldBe "Sort"
    name("Scan[orders]") shouldBe "Scan[orders]"
  }

  test("should choose a few round axis ticks") {
    ClusterTimeline.ticks(38_000) shouldBe Seq(0L, 10_000L, 20_000L, 30_000L)
    for t <- Seq(0L, 1L, 7L, 950L, 61_000L, 3_600_000L, 90_000_000L) do
      (ClusterTimeline.ticks(t).size <= 7) shouldBe true
  }

  test("should lay stages out after the ones they read") {
    val l = StageLayout.of(
      Seq(stage(0), stage(1), stage(2, Seq(0, 1)), stage(3), stage(4, Seq(2, 3)))
    )
    l.cells shouldBe Map(0 -> (0, 0), 1 -> (0, 1), 2 -> (1, 0), 3 -> (0, 2), 4 -> (2, 0))
    (l.columns, l.rows) shouldBe (3, 3)
  }

end ClusterTimelineTest
