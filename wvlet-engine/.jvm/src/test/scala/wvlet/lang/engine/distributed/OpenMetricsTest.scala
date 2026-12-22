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
package wvlet.lang.engine.distributed

import wvlet.lang.api.v1.query.ClusterStage
import wvlet.lang.api.v1.query.ClusterTask
import wvlet.lang.api.v1.query.ClusterTaskStatus
import wvlet.uni.test.UniTest

class OpenMetricsTest extends UniTest:
  test("should write metric families with escaped labels") {
    val q = "\""
    OpenMetrics()
      .gauge("up", "Is it up")(Nil -> 0.5)
      .counter("tasks", "Tasks")(Seq("worker" -> s"a${q}b\\c\nd") -> 3000000000.0)
      .result shouldBe s"""# TYPE up gauge
         |# HELP up Is it up
         |up 0.5
         |# TYPE tasks counter
         |# HELP tasks Tasks
         |tasks_total{worker="a\\${q}b\\\\c\\nd"} 3000000000
         |# EOF
         |""".stripMargin
  }

  test("should summarize a skewed stage and list its notable tasks first") {
    import ClusterTaskStatus.*
    val done = (0 until 40).map(i =>
      ClusterTask(i, FINISHED, 1, Some("w"), runMillis = 10, inputBytes = 100, outputRows = 1)
    )
    val tasks =
      done ++
        IndexedSeq(
          ClusterTask(40, FINISHED, 1, Some("w"), runMillis = 900, inputBytes = 5000),
          ClusterTask(41, FINISHED, 2, Some("w"), runMillis = 5, inputBytes = 100),
          ClusterTask(42, RUNNING, 1, Some("w"), runMillis = 1),
          ClusterTask(43, QUEUED, 0)
        )
    val s = ClusterProgress.stage(1, "agg", Seq(0), queued = true, ended = false, tasks)
    s.status shouldBe RUNNING
    (s.finishedTasks, s.runningTasks, s.queuedTasks, s.retries) shouldBe (42, 1, 1, 1)
    (s.medianTaskMillis, s.maxTaskMillis) shouldBe (10L, 900L)
    (s.medianInputBytes, s.maxInputBytes) shouldBe (100L, 5000L)
    s.notableTasks.size shouldBe ClusterStage.MaxNotableTasks
    s.notableTasks.take(3).map(_.task) shouldBe Seq(41, 42, 40)
    ClusterProgress
      .stage(1, "agg", Nil, queued = false, ended = false, tasks.takeRight(1))
      .status shouldBe PLANNED
    val two = ClusterProgress.stage(
      1,
      "agg",
      Nil,
      queued = true,
      ended = false,
      tasks.slice(39, 41)
    )
    (two.medianTaskMillis, two.maxTaskMillis) shouldBe (10L, 900L)
  }

end OpenMetricsTest
