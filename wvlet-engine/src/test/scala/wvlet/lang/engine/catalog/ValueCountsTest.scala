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
package wvlet.lang.engine.catalog

import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.PType
import wvlet.uni.test.UniTest

class ValueCountsTest extends UniTest:
  test("should keep a limited number of estimates") {
    val counts                           = ValueCounts(Array("a", "b"), Array(300L, 700L), 0, 1000)
    def share(s: String): Option[Double] = counts.selectivity(
      Compare(CmpOp.Eq, ColRef(0, PType.Str, "s"), Const(s, PType.Str))
    )
    (1 to 1000).foreach(i => share(s"x${i}") shouldBe Some(0.001))
    counts.numEstimates shouldBe ValueCounts.MaxEstimates
    share("a") shouldBe Some(0.3)
    share("a") shouldBe Some(0.3)
  }

end ValueCountsTest
