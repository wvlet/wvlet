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

/** When a writer counts the answers of a disk that is new in its slot */
class EpochWriterTest extends UniTest:
  private def records(vs: Range): IndexedSeq[TxnRecord] = vs.map(v =>
    TxnRecord(v.toLong, IndexedSeq(Write(Bytes(s"k${v}"), Some(Bytes("v")))))
  )

  private def node(slot: Int, disk: String): LogNode = LogNode(
    slot,
    IOPath.parse(s"/${disk}"),
    fs = SimFileSystem(Random(0), crashRate = 0.0, keepUnsynced = 0.0),
    newDisk = () => disk
  )

  /** A writer that recovered versions 1 and 2, after the node in slot 0 lost its disk */
  private def recovered(): EpochWriter =
    val old   = IndexedSeq("a", "b", "c")
    val nodes = old.zipWithIndex.map((d, i) => node(i, d))
    val w1    = EpochWriter(1, nodes, "log", old)
    nodes.indices.foreach(w1.seal)
    w1.recover(Seq(0, 1, 2)).isDefined shouldBe true
    w1.append(records(1 to 2)) shouldBe true
    nodes.indices.foreach(w1.deliver(_, 2) shouldBe true)
    w1.ack(2, Seq(0, 1, 2)) shouldBe true
    val w2 = EpochWriter(2, nodes.updated(0, node(0, "new")), "log", old)
    nodes.indices.foreach(w2.seal)
    w2.sealedNodes.sorted shouldBe Seq(1, 2)
    w2.recover(Seq(1, 2)).isDefined shouldBe true
    w2

  test("should make a new disk a member only once a majority with it has the recovered log") {
    val w = recovered()
    w.deliver(0, 2) shouldBe true
    // Only the new disk has the log in this epoch
    w.admission() shouldBe None
    w.deliver(1, 2) shouldBe true
    w.admission() shouldBe Some(IndexedSeq("new", "b", "c"))
  }

  test("should make a new disk a member although it is always behind the others") {
    val w = recovered()
    w.deliver(0, 2) shouldBe true
    w.append(records(3 to 3))
    w.deliver(1, 3) shouldBe true
    w.deliver(2, 3) shouldBe true
    w.ackIfHeld(3) shouldBe true
    w.admission() shouldBe Some(IndexedSeq("new", "b", "c"))
  }

  test("should need the old and the new members until it knows how its claim ended") {
    val w = recovered()
    w.deliver(0, 2)
    w.deliver(1, 2)
    w.admission().isDefined shouldBe true
    w.append(records(3 to 3))
    // The new disk and c: a majority of the new members only
    w.deliver(0, 3) shouldBe true
    w.deliver(2, 3) shouldBe true
    w.ackIfHeld(3) shouldBe false
    // The old disk, by a late answer, and c: a majority of the old members only
    w.recordDelivery(0, DeliveryReply("a", Delivery.Taken(3)))
    w.ackIfHeld(3) shouldBe false
    // The same claim is made again
    w.admission() shouldBe Some(IndexedSeq("new", "b", "c"))
    w.admitted(true)
    w.ackIfHeld(3) shouldBe false
    w.deliver(1, 3) shouldBe true
    w.ackIfHeld(3) shouldBe true
  }

  test("should keep its members when another writer took the next epoch") {
    val w = recovered()
    w.deliver(0, 2)
    w.deliver(1, 2)
    w.admission().isDefined shouldBe true
    w.admitted(false)
    w.members shouldBe IndexedSeq("a", "b", "c")
    w.append(records(3 to 3))
    w.deliver(0, 3) shouldBe true
    w.deliver(2, 3) shouldBe true
    w.ackIfHeld(3) shouldBe false
    w.deliver(1, 3) shouldBe true
    w.ackIfHeld(3) shouldBe true
  }

end EpochWriterTest
