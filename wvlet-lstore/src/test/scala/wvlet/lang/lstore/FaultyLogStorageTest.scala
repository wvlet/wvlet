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
package wvlet.lang.lstore

import wvlet.lang.lstore.StorageFault.*
import wvlet.uni.test.UniTest

class FaultyLogStorageTest extends UniTest:
  private def setup(faults: Option[StorageFault]*): (MemoryLogStorage, FaultyLogStorage) =
    val mem = MemoryLogStorage()
    (mem, FaultyLogStorage(mem, FaultPlan.scripted(faults*)))

  private val one = Array[Byte](1)

  test("should fail a write before it lands") {
    val (mem, s) = setup(Some(FailBefore))
    intercept[InjectedStorageFault](s.putIfAbsent("log/1", one)).fault shouldBe FailBefore
    mem.read("log/1") shouldBe None
    s.putIfAbsent("log/1", one) shouldBe true
  }

  test("should land half of a torn write, then crash") {
    val (mem, s) = setup(Some(CrashTorn))
    intercept[SimulatedCrash](s.put("data/a", Array[Byte](1, 2, 3, 4)))
    mem.read("data/a").map(_.toSeq) shouldBe Some(Seq[Byte](1, 2))
    s.crashed shouldBe true
  }

  test("should land a write whose ack is dropped") {
    val (mem, s) = setup(Some(DropAck))
    intercept[InjectedStorageFault](s.putIfAbsent("log/1", one)).fault shouldBe DropAck
    mem.read("log/1").isDefined shouldBe true
    s.putIfAbsent("log/1", one) shouldBe false
  }

  test("should land a delayed write after a later write") {
    val (mem, s) = setup(Some(Delay))
    intercept[InjectedStorageFault](s.putIfAbsent("log/1", one)).fault shouldBe Delay
    mem.read("log/1") shouldBe None
    s.putIfAbsent("log/2", one) shouldBe true
    mem.read("log/1").isDefined shouldBe true
  }

  test("should let a delayed overwrite land after a newer one") {
    val (mem, s) = setup(Some(Delay))
    intercept[InjectedStorageFault](s.put("seg/a", Array[Byte](1)))
    s.put("seg/a", Array[Byte](2))
    mem.read("seg/a").map(_.toSeq) shouldBe Some(Seq[Byte](1))
  }

  test("should land a duplicated write twice") {
    val (mem, s) = setup(Some(Duplicate))
    s.put("seg/a", Array[Byte](1))
    mem.put("seg/a", Array[Byte](2))
    s.releaseHeld()
    mem.read("seg/a").map(_.toSeq) shouldBe Some(Seq[Byte](1))
  }

  test("should stop every call after a crash") {
    val (mem, s) = setup(Some(CrashAfter))
    intercept[SimulatedCrash](s.putIfAbsent("log/1", one))
    s.crashed shouldBe true
    mem.read("log/1").isDefined shouldBe true
    intercept[SimulatedCrash](s.read("log/1"))
    intercept[SimulatedCrash](s.putIfAbsent("log/2", one))
    mem.read("log/2") shouldBe None
  }

  test("should crash before a write lands") {
    val (mem, s) = setup(Some(CrashBefore))
    intercept[SimulatedCrash](s.putIfAbsent("log/1", one))
    mem.read("log/1") shouldBe None
  }

  test("should land held writes of a crashed process on release") {
    val (mem, s) = setup(Some(Delay), Some(CrashBefore))
    intercept[InjectedStorageFault](s.putIfAbsent("log/1", one))
    intercept[SimulatedCrash](s.putIfAbsent("log/2", one))
    mem.read("log/1") shouldBe None
    s.releaseHeld()
    mem.read("log/1").isDefined shouldBe true
  }

  test("should fail reads and lists") {
    val (_, s) = setup(Some(DropAck), Some(FailBefore))
    intercept[InjectedStorageFault](s.read("log/1"))
    intercept[InjectedStorageFault](s.list("log/"))
    s.read("log/1") shouldBe None
  }

  test("should draw the same faults from the same seed") {
    def draws(seed: Long) =
      val plan = FaultPlan.random(seed, writeRate = 0.5, readFailureRate = 0.2, crashRate = 0.05)
      (0 until 200).map(i => plan.next(StorageCall.values(i % 4), "p"))
    draws(7) shouldBe draws(7)
    draws(7) shouldNotBe draws(8)
    // Every fault but CrashTorn, which durable storage never leaves and only scripted plans inject
    draws(7).flatten.toSet shouldBe StorageFault.values.toSet - StorageFault.CrashTorn
  }

end FaultyLogStorageTest
