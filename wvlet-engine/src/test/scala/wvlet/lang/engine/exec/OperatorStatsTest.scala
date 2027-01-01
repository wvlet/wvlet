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
package wvlet.lang.engine.exec

import wvlet.uni.test.UniTest

class OperatorStatsTest extends UniTest:

  test("should count the time of an input for the input only") {
    val profile                 = QueryProfile()
    val reader                  = profile.newStats()
    val input                   = profile.newStats()
    val spin                    = 50_000_000L
    def work(nanos: Long): Unit =
      val end = System.nanoTime() + nanos
      while System.nanoTime() < end do {}

    val start = System.nanoTime()
    reader.charge {
      input.charge(work(spin))
      work(spin / 10)
      input.charge(work(spin))
    }
    val elapsed = System.nanoTime() - start
    (input.busyNanos >= 2 * spin) shouldBe true
    (reader.busyNanos >= spin / 10) shouldBe true
    // Each moment counts once. Were the input's counted for the reader too, this would be higher
    (input.busyNanos + reader.busyNanos <= elapsed) shouldBe true
  }

end OperatorStatsTest
