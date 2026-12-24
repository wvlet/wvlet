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

class NearestOpTest extends UniTest:
  test("should keep the smallest values, the first of equal ones, in input order") {
    val r = scala.util.Random(7)
    for
      n <- Seq(0, 1, 2, 5, 40, 300)
      k <- Seq(1, 2, 3, 7, 40, 299)
    do
      val values =
        Array.fill(n) {
          r.nextInt(12) match
            case 0 =>
              Double.NaN
            case 1 =>
              Double.PositiveInfinity
            case x =>
              x.toDouble
        }
      val rows     = (0 until n).filter(_ => r.nextInt(5) > 0).toArray
      val expected =
        rows
          .sortWith((a, b) =>
            val c = java.lang.Double.compare(values(a), values(b))
            c < 0 || (c == 0 && a < b)
          )
          .take(k)
          .sorted
      NearestOp.smallest(values, rows, k).toSeq shouldBe expected.toSeq
  }

end NearestOpTest
