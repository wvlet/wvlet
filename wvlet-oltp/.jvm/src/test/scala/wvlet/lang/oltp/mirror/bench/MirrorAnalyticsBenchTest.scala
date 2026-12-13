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
package wvlet.lang.oltp.mirror.bench

import wvlet.uni.test.UniTest

class MirrorAnalyticsBenchTest extends UniTest:
  test("should give the same answers over the mirror and the OLTP snapshot") {
    val r = MirrorAnalyticsBench.run(
      MirrorAnalyticsBench.Options(
        records = 2000,
        groups = 10,
        clients = 2,
        updateSeconds = 1,
        cutMillis = 200,
        reps = 1
      )
    )
    debug(r.report)
    r.queries.map(_.name) shouldBe MirrorAnalyticsBench.queries.map(_._1)
    r.queries.find(_.name == "group-by").map(_.rows) shouldBe Some(10)
    r.queries.find(_.name == "top-k").map(_.rows) shouldBe Some(10)
  }
