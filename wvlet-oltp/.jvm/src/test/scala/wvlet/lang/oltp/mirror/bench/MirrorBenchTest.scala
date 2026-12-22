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

class MirrorBenchTest extends UniTest:
  test("should report subscriber lag and L-Store commits per cut") {
    val r = MirrorBench.run(
      // A background compaction can commit during a cut and count toward its L-Store commits
      MirrorBench.Options(
        clients = 2,
        seconds = 2,
        records = 500,
        cutMillis = 200,
        inlineCompaction = true
      )
    )
    debug(r.report)
    (r.commits > 0L) shouldBe true
    (r.cuts > 0) shouldBe true
    r.lstoreCommitsPerCut shouldBe 1.0
  }
