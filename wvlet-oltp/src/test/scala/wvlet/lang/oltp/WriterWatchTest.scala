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

    def openLog(
        name: String,
        leaseMillis: Long = 0,
        through: IndexedSeq[LogNodeClient] = nodes
    ): ReplicatedCommitLog = ReplicatedCommitLog.open(
      through,
      archive,
      name,
      checkMillis = 100,
      leaseMillis = leaseMillis
    )

    override def close(): Unit =
      nodes.foreach(_.close())
      FileSystem.deleteRecursively(dir)

  /** The nodes as a standby sees them that reaches only those in `reached` */
  private def seen(nodes: IndexedSeq[LogNode], reached: => Set[Int]): IndexedSeq[LogNodeClient] =
    nodes.map { n =>
      new LogNodeClient:
        private def up: LogNode =
          if reached(n.id) then
            n
          else
            throw java.io.IOException("cut off")
        override def id                                          = n.id
        override def info(by: Option[LogEpoch])                  = up.info(by)
        override def seal(to: LogEpoch)                          = up.seal(to)
        override def deliver(to: LogEpoch, p: LogPart)           = up.deliver(to, p)
        override def truncateBefore(to: LogEpoch, version: Long) = up.truncateBefore(to, version)
        override def read(to: LogEpoch, version: Long, maxBytes: Long) = up.read(
          to,
          version,
          maxBytes
        )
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

  private def await(what: String)(condition: => Boolean): Unit =
    val deadline = System.nanoTime() + 20000000000L
    while !condition do
      if System.nanoTime() > deadline then
        fail(s"Not in time: ${what}")
      Thread.sleep(5)

  test("should not let the next writer open while the one before may answer reads") {
    val c = Cluster()
    @volatile
    var reached = Set(0, 1, 2)
    val a       = c.openLog("a", 2000, seen(c.nodes, reached))
    await("a holds the lease")(a.isHeld)
    // Cut off from two nodes, a goes on for a while
    reached = Set(2)
    // Not after a wait: the nodes have heard from a just now
    val b = c.openLog("b", 2000)
    a.isHeld shouldBe false
    await("b holds the lease")(b.isHeld)
    a.isHeld shouldBe false
    a.close()
    b.close()
    c.close()
  }

  test("should tell an idle writer that it was replaced") {
    val c = Cluster()
    val a = c.openLog("a", 500)
    a.isReplaced shouldBe false
    val b = c.openLog("b", 500)
    await("a knows")(a.isReplaced)
    await("the lease ends")(!a.isHeld)
    b.isReplaced shouldBe false
    a.close()
    b.close()
    c.close()
  }

end WriterWatchTest
