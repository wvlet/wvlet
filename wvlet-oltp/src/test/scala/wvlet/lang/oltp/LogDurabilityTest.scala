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
package wvlet.lang.oltp

import wvlet.lang.oltp.sim.SimFileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import scala.util.Random

/** What a [[LogNode]] and a [[SegmentCommitLog]] keep through a power loss */
class LogDurabilityTest extends UniTest:
  private def records(vs: Range): IndexedSeq[TxnRecord] = vs.map(v =>
    TxnRecord(v.toLong, IndexedSeq(Write(Bytes(s"k${v}"), Some(Bytes("v")))))
  )

  // A power loss keeps only what was synced
  private def disk(): SimFileSystem = SimFileSystem(Random(0), crashRate = 0.0, keepUnsynced = 0.0)

  test("should keep a log node's first log through a power loss") {
    val fs  = disk()
    val dir = IOPath.parse("/nodes/node-0")
    val n   = LogNode(0, dir, fs = fs)
    n.deliver(0, 0, records(1 to 3)) shouldBe Delivery.Taken(3)
    fs.crash()
    val reopened = LogNode(0, dir, fs = fs)
    reopened.length shouldBe 3L
    reopened.readFrom(1).map(_.version) shouldBe (1L to 3L)
  }

  test("should keep a new segment log through a power loss") {
    val fs  = disk()
    val dir = IOPath.parse("/store/log")
    SegmentCommitLog(dir, fs = fs).append(records(1 to 5))
    fs.crash()
    SegmentCommitLog(dir, fs = fs).lastVersion shouldBe 5L
  }

end LogDurabilityTest
