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
package wvlet.lang.oltp.bench

import wvlet.uni.test.UniTest

class ReplicaBenchTest extends UniTest:
  test("should measure cold and warm reads, replica lag, and commits through a replica") {
    val r = ReplicaBench.run(
      ReplicaBench.Options(
        records = 20000,
        reads = 50,
        clients = 2,
        seconds = 1,
        memtableBytes = 256L << 10
      )
    )
    debug(r.report)
    r.stats.map(_.kind) shouldBe
      Seq("read-cold", "read-warm", "replica-lag", "commit-via-replica", "commit-direct")
    r.stats.find(_.kind == "commit-via-replica").exists(_.count > 0) shouldBe true
  }
