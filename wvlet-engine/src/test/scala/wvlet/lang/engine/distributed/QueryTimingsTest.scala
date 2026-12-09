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

import wvlet.uni.test.UniTest

class QueryTimingsTest extends UniTest:
  private val ms = 1_000_000L

  test("should report the slowest task, the median, and the slots idle in a stage's tail") {
    // Stage 0: three tasks of 10 ms, one of 40 ms. Stage 1 runs one task after them
    val tasks = IndexedSeq(
      TaskTiming(0, 0, 0, 10 * ms, 100, 50),
      TaskTiming(0, 1, 0, 10 * ms, 200, 50),
      TaskTiming(0, 2, 0, 10 * ms, 300, 50),
      TaskTiming(0, 3, 0, 40 * ms, 4000, 50),
      TaskTiming(1, 0, 40 * ms, 50 * ms, 200, 10)
    )
    val skew = QueryTimings(IndexedSeq("scan", "agg"), tasks, slots = 4).skew
    skew.size shouldBe 2
    val s0 = skew(0)
    s0.label shouldBe "scan"
    s0.tasks shouldBe 4
    s0.maxMillis shouldBe 40.0
    s0.medianMillis shouldBe 10.0
    s0.ratio shouldBe 4.0
    s0.maxInputBytes shouldBe 4000L
    s0.medianInputBytes shouldBe 300L
    // From 10 to 40 ms only the slow task runs: 3 of 4 slots idle
    s0.idleSlots shouldBe 3.0
    // A one-task stage's tail is the task itself
    skew(1).ratio shouldBe 1.0
    skew(1).idleSlots shouldBe 3.0
  }

end QueryTimingsTest
