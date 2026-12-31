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

import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.FileSystem
import wvlet.uni.test.UniTest

class WriterWatchTest extends UniTest:
  private class Cluster extends AutoCloseable:
    private val dir = OltpTestDirs.newDir("watch")
    val nodes       = (0 until 3).map(i => LogNode(i, dir / s"node-${i}"))
    val archive     = LogArchive(MemoryObjectStore(), ObjectUri("test", "log"))

    def openLog(name: String): ReplicatedCommitLog = ReplicatedCommitLog.open(
      nodes,
      archive,
      name,
      checkMillis = 100
    )

    override def close(): Unit =
      nodes.foreach(_.close())
      FileSystem.deleteRecursively(dir)

  /** The nodes as a standby sees them that reaches only those in `reached` */
  private def seen(nodes: IndexedSeq[LogNode], reached: Set[Int]): IndexedSeq[LogNodeClient] = nodes
    .map { n =>
      new LogNodeClient:
        export n.{id, seal, read, deliver, truncateBefore}
        override def info(by: Option[LogEpoch]) =
          if reached(n.id) then
            n.info(by)
          else
            throw java.io.IOException("cut off")
    }

  test("should say that the writer is gone only once it is") {
    val c = Cluster()
    val a = c.openLog("a")
    // An idle writer still tells the nodes that it is alive
    val watch = WriterWatch(c.nodes, takeoverMillis = 1000, askMillis = 20)
    watch.awaitSilence(2500) shouldBe false
    a.close()
    watch.awaitSilence(10000) shouldBe true
    // The next writer counts at once
    val b = c.openLog("b")
    Thread.sleep(200)
    watch.awaitSilence(500) shouldBe false
    b.close()
    watch.close()
    watch.awaitSilence(10000) shouldBe false
    c.close()
  }

  test("should not take over from a minority of the nodes, but with one of them away") {
    val c = Cluster()
    c.openLog("a").close()
    val alone = WriterWatch(seen(c.nodes, Set(0)), takeoverMillis = 200, askMillis = 20)
    alone.awaitSilence(1500) shouldBe false
    alone.close()
    val two = WriterWatch(seen(c.nodes, Set(0, 2)), takeoverMillis = 200, askMillis = 20)
    two.awaitSilence(10000) shouldBe true
    two.close()
    c.close()
  }

  test("should not count a replaced writer as alive") {
    val c     = Cluster()
    val a     = c.openLog("a")
    val b     = c.openLog("b")
    val group = a.writer.group
    b.close()
    a.close()
    val node = c.nodes.head
    node.info(Some(LogEpoch(group, 2))).silentMillis < 1000 shouldBe true
    Thread.sleep(300)
    // The first writer doesn't know that it was replaced
    node.info(Some(LogEpoch(group, 1))).silentMillis >= 300 shouldBe true
    node.info(Some(LogEpoch(group, 2))).silentMillis < 300 shouldBe true
    c.close()
  }

end WriterWatchTest
