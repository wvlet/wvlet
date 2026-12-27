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

class ScalingPolicyTest extends UniTest:
  private val policy = ScalingPolicy(maxWorkers = 4, idleMillis = 60_000)

  private def slots(n: Int) = ScalingDemand(slots = n, slotsPerWorker = 2)

  // The workers wanted at each time, for the slots that queries want from then on
  private def simulate(p: ScalingPolicy, work: (Long, Int)*): Seq[Int] = work
    .scanLeft((0, ScalingHistory())) { case ((_, h), (at, n)) =>
      p.decide(h, slots(n), at)
    }
    .drop(1)
    .map(_._1)

  test("should need workers for the wanted slots, the waiting jobs, and the missing memory") {
    policy.needed(slots(0)) shouldBe 0
    policy.needed(slots(1)) shouldBe 1
    policy.needed(slots(5)) shouldBe 3
    policy.needed(slots(5).copy(otherSlots = 3)) shouldBe 1
    policy.needed(slots(5).copy(otherSlots = 9)) shouldBe 0
    policy.needed(ScalingDemand(jobsWithoutWorker = 3)) shouldBe 3
    policy.needed(slots(2).copy(isShortOfMemory = true, live = 2)) shouldBe 3
  }

  test("should grow at once and shrink only after the idle time") {
    simulate(policy, 0L -> 0, 100L -> 2, 200L -> 100, 300L -> 0) shouldBe Seq(0, 1, 4, 4)
    simulate(policy, 0L -> 8, 1_000L -> 2, 60_999L -> 2, 61_000L -> 2, 61_100L -> 0) shouldBe
      Seq(4, 4, 1, 1, 1)
    simulate(policy, 0L -> 8, 59_999L -> 0, 60_000L -> 0) shouldBe Seq(4, 4, 0)
  }

  test("should not flap while queries come and go") {
    val work = (0 until 600).map(s =>
      (s * 1_000L) -> (
        if s % 40 < 5 then
          8
        else
          0
      )
    )
    simulate(policy, work*).toSet shouldBe Set(4)
    // Its history stays short
    val h =
      work.foldLeft(ScalingHistory()) { case (h, (at, n)) =>
        policy.decide(h, slots(n), at)._2
      }
    h.peaks.size <= 3 shouldBe true
  }

  test("should stay between the minimum and the maximum") {
    simulate(policy.withMinWorkers(2), 0L -> 0, 1L -> 100, 100_000L -> 0) shouldBe Seq(2, 4, 2)
    intercept[IllegalArgumentException](ScalingPolicy(maxWorkers = 0))
    intercept[IllegalArgumentException](ScalingPolicy(maxWorkers = 2, minWorkers = 3))
  }

  test("should keep leaving workers before it starts others, and never exceed the maximum") {
    policy.step(wanted = 3, live = 1, starting = 1, leaving = 0) shouldBe ScalingStep(start = 1)
    policy.step(wanted = 3, live = 1, starting = 0, leaving = 1) shouldBe
      ScalingStep(recall = 1, start = 1)
    policy.step(wanted = 4, live = 0, starting = 0, leaving = 4) shouldBe ScalingStep(recall = 4)
    policy.step(wanted = 1, live = 3, starting = 1, leaving = 0) shouldBe ScalingStep(retire = 2)
    policy.step(wanted = 1, live = 1, starting = 1, leaving = 0) shouldBe ScalingStep()
    policy.step(wanted = 0, live = 0, starting = 2, leaving = 0) shouldBe ScalingStep()
    for
      wanted   <- 0 to 4
      live     <- 0 to 4
      starting <- 0 to 4 - live
      leaving  <- 0 to 4 - live - starting
    do
      val s = policy.step(wanted, live, starting, leaving)
      live + starting + leaving + s.start <= 4 shouldBe true
      live - s.retire shouldBe live.min(wanted)
      s.retire <= live && s.recall <= leaving shouldBe true
  }

end ScalingPolicyTest
