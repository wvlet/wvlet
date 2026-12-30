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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class ReplicatedCommitLogTest extends UniTest:

  /** A node that can be taken down: every request then fails as a lost connection would */
  private class Switchable(dir: IOPath, val id: Int) extends LogNodeClient:
    @volatile
    var node: Option[LogNode] = Some(LogNode(id, dir))

    /** Called with the last version of each delivery before the node takes it */
    @volatile
    var beforeDelivery: Long => Unit = _ => ()

    /** The last version offered to the node, whether it was up or not */
    @volatile
    var offered: Long = 0L

    def kill(): Unit =
      node.foreach(_.close())
      node = None

    def restart(): Unit = node = Some(LogNode(id, dir))

    private def up: LogNode = node.getOrElse(throw java.io.IOException(s"Node ${id} is down"))

    override def seal(e: Long) = up.seal(e)

    override def deliver(e: Long, start: Long, rs: IndexedSeq[TxnRecord]) =
      beforeDelivery(start + rs.size)
      try up.deliver(e, start, rs)
      finally offered = start + rs.size

    override def truncateBefore(v: Long) = up.truncateBefore(v)

  private class Cluster:
    val root    = OltpTestDirs.newDir("replicated")
    val nodes   = (0 until 3).map(i => Switchable(root / s"node-${i}", i))
    val objects = MemoryObjectStore()
    val archive = LogArchive(objects, ObjectUri("test", "oltp"))

    def openLog(writer: String): ReplicatedCommitLog = ReplicatedCommitLog.open(
      nodes,
      archive,
      writer,
      timeoutMillis = 5000
    )

    def openStore(writer: String): OltpStore = OltpStore(
      OltpConfig(),
      openLog(writer),
      LsmStore.inMemory()
    )

    def close(): Unit = nodes.foreach(_.kill())

  private def put(store: OltpStore, k: String, v: String): Long =
    val t = store.begin()
    t.put(Bytes(k), Bytes(v))
    t.commit()

  private def value(store: OltpStore, k: String): Option[String] = store
    .get(Bytes(k), store.currentVersion)
    .map(_.utf8)

  private def statusOf(body: => Unit): StatusCode =
    try
      body
      fail("Expected a failure")
    catch
      case e: WvletLangException =>
        e.statusCode

  test("should keep every acknowledged commit when the writer is replaced") {
    val c = Cluster()
    val a = c.openStore("a")
    (1 to 20).foreach(i => put(a, s"k${i}", s"v${i}"))
    a.close()
    val b = c.openStore("b")
    b.currentVersion shouldBe 20L
    (1 to 20).foreach(i => value(b, s"k${i}") shouldBe Some(s"v${i}"))
    put(b, "k21", "v21") shouldBe 21L
    b.close()
    c.close()
  }

  test("should fence a writer once a later one takes over") {
    val c     = Cluster()
    val a     = c.openStore("a")
    val acked = (1 to 5).map(i => put(a, s"k${i}", "a"))
    // A stays alive, as a writer that lost its lease but doesn't know yet
    val b = c.openStore("b")
    statusOf(put(a, "late", "a")) shouldBe StatusCode.LOG_FENCED
    b.currentVersion shouldBe acked.last
    value(b, "late") shouldBe None
    put(b, "k6", "b") shouldBe 6L
    a.close()
    b.close()
    c.close()
  }

  test("should commit with one node down and catch it up when it returns") {
    val c   = Cluster()
    val log = c.openLog("a")
    val s   = OltpStore(OltpConfig(), log, LsmStore.inMemory())
    c.nodes(2).kill()
    (1 to 10).foreach(i => put(s, s"k${i}", "v"))
    c.nodes(2).restart()
    put(s, "k11", "v") shouldBe 11L
    // The returning node gets the versions it missed with the next delivery, which may finish
    // after the majority answered
    val deadline = System.currentTimeMillis() + 5000
    while log.writer.tookBy(2) < 11L && System.currentTimeMillis() < deadline do
      Thread.sleep(10)
    log.writer.tookBy(2) shouldBe 11L
    c.nodes(2).node.get.length shouldBe 11L
    c.nodes(1).kill()
    c.nodes(2).kill()
    statusOf(put(s, "k12", "v")) shouldBe StatusCode.INTERNAL_ERROR
    s.close()
    c.close()
  }

  test("should recover from the nodes that survive a crash of the writer and a node") {
    val c = Cluster()
    val a = c.openStore("a")
    (1 to 10).foreach(i => put(a, s"k${i}", "v"))
    // The writer dies without closing, and so does a node
    c.nodes(0).kill()
    val b = c.openStore("b")
    b.currentVersion shouldBe 10L
    c.nodes(0).restart()
    put(b, "k11", "v") shouldBe 11L
    // The returning node's delivery may finish after the majority answered
    val deadline = System.currentTimeMillis() + 5000
    while c.nodes(0).node.get.epoch < 2L && System.currentTimeMillis() < deadline do
      Thread.sleep(10)
    c.nodes(0).node.get.epoch shouldBe 2L
    b.close()
    c.close()
  }

  test("should archive truncated versions and replay them in a new writer") {
    val c   = Cluster()
    val log = c.openLog("a")
    val s   = OltpStore(OltpConfig(), log, LsmStore.inMemory())
    (1 to 30).foreach(i => put(s, s"k${i}", s"v${i}"))
    log.truncateBefore(11)
    log.truncateBefore(21)
    log.writer.archived shouldBe 20L
    c.archive.read(1, 20).map(_.version).toSeq shouldBe (1L to 20L)
    log.readFrom(15).map(_.version).toSeq shouldBe (15L to 30L)
    s.close()
    // The nodes keep only the versions after the archive
    c.nodes.foreach(n => n.node.get.readFrom(1).map(_.version) shouldBe (21L to 30L))
    val b = c.openStore("b")
    b.currentVersion shouldBe 30L
    (1 to 30).foreach(i => value(b, s"k${i}") shouldBe Some(s"v${i}"))
    b.close()
    c.close()
  }

  test("should keep a node's records after a truncate and a restart") {
    val c   = Cluster()
    val log = c.openLog("a")
    val s   = OltpStore(OltpConfig(), log, LsmStore.inMemory())
    (1 to 30).foreach(i => put(s, s"k${i}", s"v${i}"))
    log.truncateBefore(21)
    s.close()
    c.nodes
      .foreach { n =>
        n.kill()
        n.restart()
        n.node.get.readFrom(1).map(_.version) shouldBe (21L to 30L)
      }
    val b = c.openStore("b")
    (1 to 30).foreach(i => value(b, s"k${i}") shouldBe Some(s"v${i}"))
    b.close()
    c.close()
  }

  test("should truncate a node that was taking the last truncated version") {
    val c       = Cluster()
    val log     = c.openLog("a")
    val s       = OltpStore(OltpConfig(), log, LsmStore.inMemory())
    val reached = CountDownLatch(1)
    val resume  = CountDownLatch(1)
    c.nodes(2).beforeDelivery =
      v =>
        if v == 20L then
          reached.countDown()
          resume.await(10, TimeUnit.SECONDS)
    (1 to 30).foreach(i => put(s, s"k${i}", s"v${i}"))
    reached.await(10, TimeUnit.SECONDS) shouldBe true
    log.truncateBefore(21)
    resume.countDown()
    s.close()
    c.nodes.foreach(n => n.node.get.readFrom(1).map(_.version) shouldBe (21L to 30L))
    c.close()
  }

  test("should replace a lagging node's log from the archive in a new epoch") {
    val c   = Cluster()
    val log = c.openLog("a")
    val s   = OltpStore(OltpConfig(), log, LsmStore.inMemory())
    c.nodes(2).kill()
    (1 to 10).foreach(i => put(s, s"k${i}", "v"))
    log.truncateBefore(9)
    s.close()
    c.nodes(2).restart()
    // Node 2 holds nothing of epoch 1; epoch 2 sends it the versions after the archive
    // The store opens with the other two nodes, and node 2 gets its records later
    val opened = CountDownLatch(1)
    c.nodes(2).beforeDelivery = _ => opened.await(10, TimeUnit.SECONDS)
    val b = c.openStore("b")
    val n = c.nodes(2).node.get
    n.length shouldBe 0L
    opened.countDown()
    // Waits for the deliveries
    b.close()
    (n.epoch, n.length) shouldBe (2L, 10L)
    n.readFrom(1).map(_.version) shouldBe (9L to 10L)
    c.close()
  }

  test("should cut a node's torn tail on reopen") {
    val c = Cluster()
    val s = c.openStore("a")
    (1 to 3).foreach(i => put(s, s"k${i}", "v"))
    s.close()
    c.nodes(0).kill()
    val seg = FileSystem
      .list(c.root / "node-0", ListOptions().withRecursive(true).withExtensions("log"))
      .maxBy(_.path)
    FileSystem.appendBytes(seg, Array.fill[Byte](7)(1))
    c.nodes(0).restart()
    c.nodes(0).node.get.length shouldBe 3L
    c.close()
  }

  test("should commit and fail over with the nodes behind HTTP servers") {
    val root    = OltpTestDirs.newDir("http")
    val nodes   = (0 until 3).map(i => LogNode(i, root / s"node-${i}"))
    val servers = nodes.map(n => LogNodeServer.start(n))
    val remotes = servers
      .zipWithIndex
      .map((sv, i) => RemoteLogNode(i, s"http://127.0.0.1:${sv.localPort}", timeoutMillis = 2000))
    val archive                    = LogArchive(MemoryObjectStore(), ObjectUri("test", "http"))
    def open(w: String): OltpStore = OltpStore(
      OltpConfig(),
      ReplicatedCommitLog.open(remotes, archive, w, timeoutMillis = 5000),
      LsmStore.inMemory()
    )
    val a = open("a")
    (1 to 10).foreach(i => put(a, s"k${i}", s"v${i}"))
    // A node's server goes away; the other two still make a majority
    servers(2).stop()
    put(a, "k11", "v11") shouldBe 11L
    val b = open("b")
    statusOf(put(a, "late", "a")) shouldBe StatusCode.LOG_FENCED
    (1 to 11).foreach(i => value(b, s"k${i}") shouldBe Some(s"v${i}"))
    a.close()
    b.close()
    remotes.foreach(_.close())
    servers.take(2).foreach(_.stop())
    nodes.foreach(_.close())
  }

  test("should give racing writers different epochs") {
    val archive = LogArchive(MemoryObjectStore(), ObjectUri("test", "race"))
    val pool    = Executors.newFixedThreadPool(8)
    val epochs  = (0 until 16)
      .map(i => pool.submit((() => archive.claimNext(s"w${i}")): Callable[Long]))
      .map(_.get())
    pool.shutdown()
    epochs.sorted shouldBe (1L to 16L)
    archive.claim(18, "gap") shouldBe false
    archive.claim(16, "again") shouldBe false
  }

  test("should not truncate a node that holds another epoch's records below the cut") {
    val c                                                      = Cluster()
    def records(tag: String, vs: Range): IndexedSeq[TxnRecord] = vs.map(v =>
      TxnRecord(v.toLong, IndexedSeq(Write(Bytes(s"${tag}${v}"), Some(Bytes(tag)))))
    )
    val a = c.openLog("a")
    // Only node 2 takes epoch 1's records, which are never acknowledged
    c.nodes(0).kill()
    c.nodes(1).kill()
    statusOf(a.append(records("a", 1 to 5))) shouldBe StatusCode.INTERNAL_ERROR
    a.close()
    c.nodes(2).node.get.length shouldBe 5L
    c.nodes(0).restart()
    c.nodes(1).restart()
    c.nodes(2).kill()
    c.nodes(2).offered = 0L
    val b = c.openLog("b")
    b.append(records("b", 1 to 5))
    // Restart only after the append's delivery to node 2 failed, or node 2 could take it
    val deadline = System.currentTimeMillis() + 5000
    while c.nodes(2).offered < 5L && System.currentTimeMillis() < deadline do
      Thread.sleep(10)
    c.nodes(2).restart()
    b.truncateBefore(4)
    b.close()
    // Epoch 2's archive holds b1 to b3; node 2 keeps its own versions 1 to 5
    c.nodes(2).node.get.readFrom(1).map(_.writes.head.key.utf8) shouldBe (1 to 5).map(i => s"a${i}")
    c.nodes(0).node.get.readFrom(1).map(_.version) shouldBe (4L to 5L)
    c.close()
  }

end ReplicatedCommitLogTest
