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
package wvlet.lang.server.job

import wvlet.uni.test.UniTest

/** What [[JobQueueConformanceTest]]'s model leaves out: jobs not ready yet, and wrong queues */
class JobQueuesTest extends UniTest:

  private def queues(limits: QueueLimits): JobQueues = JobQueues(q =>
    if q.isRoot then
      limits
    else
      QueueLimits()
  )

  test("should hold the place of a job that isn't ready without starting it") {
    val q = queues(QueueLimits(maxRunning = Some(1), maxQueued = Some(2)))
    q.submit("a", QueuePath.default, 1) shouldBe None
    q.submit("b", QueuePath.default, 2) shouldBe None
    // Both count against the limit, though neither can start yet
    q.submit("c", QueuePath.default, 3) shouldBe Some(QueueFull(QueuePath.root, 2))
    q.queued shouldBe 0
    q.startNext(hasResources = true) shouldBe None
    q.cancel("a") shouldBe false

    q.ready("b")
    q.queued shouldBe 1
    q.startNext(hasResources = true) shouldBe Some("b")
    q.ready("a")
    q.finish("b")
    q.startNext(hasResources = true) shouldBe Some("a")
  }

  test("should refuse a job for a queue that has queues below it") {
    val q = queues(QueueLimits())
    q.submit("a", QueuePath.parse("batch/x"), 1) shouldBe None
    Seq("batch", "", "batch/x/y").foreach { path =>
      intercept[IllegalArgumentException](q.submit("b", QueuePath.parse(path), 2))
    }
    q.submit("b", QueuePath.parse("batch/y"), 2) shouldBe None
    // The refused jobs left nothing behind
    q.ready("a")
    q.startNext(hasResources = true) shouldBe Some("a")
  }

end JobQueuesTest
