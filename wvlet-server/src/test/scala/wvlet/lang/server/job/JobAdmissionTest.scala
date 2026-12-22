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

import scala.collection.mutable

/** What [[JobAdmission]] adds to the queues: starting jobs, and the runs of limited flows */
class JobAdmissionTest extends UniTest:

  private val batch = QueuePath.parse("batch")

  private class Env(maxRunning: Int = 10):
    val started   = mutable.ListBuffer.empty[String]
    val admission = JobAdmission(
      QueueLimits(Some(maxRunning), Some(100)),
      QueueConfig.parse("""{"queues": {"batch": {"maxRunning": 3}}}""")
    )

    def submit(id: String, flow: Option[(String, Int)] = None, queue: QueuePath = batch): Unit =
      admission.submit(id, queue, id, flow)(() => started += id) shouldBe None
      admission.ready(id)

    def flowUsage(flow: String): Option[(Int, Int)] = admission
      .usage
      .get(batch / JobAdmission.flowQueue(flow))

  test("should run only as many runs of a flow as it allows, beside the queue's other jobs") {
    val e = Env()
    e.submit("daily-1", Some("sales.daily" -> 1))
    e.submit("daily-2", Some("sales.daily" -> 1))
    e.submit("query-1")
    e.submit("hourly-1", Some("sales.hourly" -> 1))
    e.started.toList shouldBe List("daily-1", "query-1", "hourly-1")
    e.flowUsage("sales.daily") shouldBe Some((1, 1))
    e.admission.usage(batch) shouldBe (3, 1)

    // The queue has a free slot now, but the flow has none
    e.admission.finish("query-1")
    e.started.size shouldBe 3
    e.admission.finish("daily-1")
    e.started.last shouldBe "daily-2"
    e.admission.finish("daily-2")
    e.flowUsage("sales.daily") shouldBe None
  }

  test("should apply the limit of a flow's newest revision to the runs that wait") {
    val e = Env()
    e.submit("run-1", Some("daily" -> 1))
    e.submit("run-2", Some("daily" -> 1))
    e.submit("run-3", Some("daily" -> 3))
    e.started.toList shouldBe List("run-1", "run-2", "run-3")
  }

  test("should not start a cancelled job, nor any job once closed") {
    val e = Env(maxRunning = 1)
    e.submit("a")
    e.submit("b")
    e.submit("c")
    e.admission.cancel("b") shouldBe true
    e.admission.cancel("a") shouldBe false
    e.admission.finish("a")
    e.started.toList shouldBe List("a", "c")
    e.submit("d")
    e.admission.close()
    e.admission.finish("c")
    e.started.toList shouldBe List("a", "c")
  }

end JobAdmissionTest
