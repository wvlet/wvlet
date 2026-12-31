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
package wvlet.lang.engine
package bench

import wvlet.uni.test.UniTest

class EngineCellBenchTest extends UniTest:

  test("the contents self-test passes") {
    EngineCellBench.selfTest()
  }

  test("every JVM and round runs all four arms, in another order") {
    (0 until 4).map(EngineCellBench.rotated).distinct.size shouldBe 4
    (0 until 8).foreach { k =>
      EngineCellBench.rotated(k).sorted shouldBe EngineCellBench.arms.sorted
    }
  }

  test("a planted difference keeps the row count and changes one cell") {
    val rows = BenchContents.Rows(
      IndexedSeq("a"),
      IndexedSeq("n1", "f2.0", "\\N").map(IndexedSeq(_))
    )
    val planted = EngineCellBench.plant(rows)
    planted.rows.zip(rows.rows).count(_ != _) shouldBe 1
    BenchContents.compare(rows, planted, ResultOrder(false)).status shouldBe ContentsStatus.Mismatch
    Seq("f-1.0", "f-0.0", "f-2.5", "n-1").foreach { cell =>
      val one = BenchContents.Rows(IndexedSeq("a"), IndexedSeq(IndexedSeq(cell)))
      BenchContents.compare(one, EngineCellBench.plant(one), ResultOrder(false)).status shouldBe
        ContentsStatus.Mismatch
    }
  }

  test("the engine's counters are found by type") {
    EngineCellBench.counters.map(_._1) shouldContain "JoinSpill.partitionsEvicted"
  }

end EngineCellBenchTest
