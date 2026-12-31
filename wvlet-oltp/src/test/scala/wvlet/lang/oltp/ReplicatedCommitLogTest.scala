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

    /** Whether the node fails every delivery */
    @volatile
    var refusesDeliveries: Boolean = false

    /** The disk is gone, and the node comes back with an empty one */
    def wipe(): Unit =
      kill()
      FileSystem.deleteRecursively(dir)
      restart()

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

    /** Called before each read of the node's log for a recovery */
    @volatile
    var beforeRead: () => Unit = () => ()

    override def info() = up.info()

    override def seal(to: LogEpoch) = up.seal(to)

    override def read(to: LogEpoch, version: Long, maxBytes: Long) =
      beforeRead()
      up.read(to, version, maxBytes)

    override def deliver(to: LogEpoch, part: LogPart) =
      beforeDelivery(part.end)
      try
        if refusesDeliveries then
          throw java.io.IOException(s"Node ${id} refuses")
        up.deliver(to, part)
      finally
        offered = part.end

    override def truncateBefore(to: LogEpoch, v: Long) = up.truncateBefore(to, v)

  end Switchable

  private class Cluster:
    val root    = OltpTestDirs.newDir("replicated")
    val nodes   = (0 until 3).map(i => Switchable(root / s"node-${i}", i))
    val objects = MemoryObjectStore()
    val archive = LogArchive(objects, ObjectUri("test", "oltp"))

    def openLog(writer: String, timeoutMillis: Long = 5000): ReplicatedCommitLog =
      ReplicatedCommitLog.open(nodes, archive, writer, timeoutMillis, checkMillis = 50)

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
    val log = c.openLog("a", timeoutMillis = 1500)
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
    val claims  = (0 until 16)
      .map(i =>
        pool.submit(
          (() => archive.claimNext(s"w${i}")(IndexedSeq(s"disk-${i}"))): Callable[
            (Long, EpochClaim)
          ]
        )
      )
      .map(_.get())
    pool.shutdown()
    claims.map(_._1).sorted shouldBe (1L to 16L)
    // They are all of the log that the first one created
    claims.map((_, c) => (c.group, c.members)).distinct.size shouldBe 1
    val (last, claim) = claims.maxBy(_._1)
    archive.claim(last + 2, claim) shouldBe false
    archive.claim(last, claim.copy(token = "another")) shouldBe false
    // A writer whose answer was lost asks again
    archive.claim(last, claim) shouldBe true
    archive.claimOf(last) shouldBe claim
  }

  test("should not truncate a node that holds another epoch's records below the cut") {
    val c                                                      = Cluster()
    def records(tag: String, vs: Range): IndexedSeq[TxnRecord] = vs.map(v =>
      TxnRecord(v.toLong, IndexedSeq(Write(Bytes(s"${tag}${v}"), Some(Bytes(tag)))))
    )
    val a = c.openLog("a", timeoutMillis = 1500)
    // Only node 2 takes epoch 1's records, which are never acknowledged
    waitUntil(c.nodes.forall(_.node.get.epoch == 1L))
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
    c.nodes(2).refusesDeliveries = true
    c.nodes(2).restart()
    b.truncateBefore(4)
    b.close()
    // Nor does it do so when it is told to
    c.nodes(2).truncateBefore(LogEpoch(b.writer.group, 2), 4)
    // Epoch 2's archive holds b1 to b3; node 2 keeps its own versions 1 to 5
    c.nodes(2).node.get.readFrom(1).map(_.writes.head.key.utf8) shouldBe (1 to 5).map(i => s"a${i}")
    c.nodes(0).node.get.readFrom(1).map(_.version) shouldBe (4L to 5L)
    c.close()
  }

  private def waitUntil(cond: => Boolean): Unit =
    val deadline = System.currentTimeMillis() + 10000
    while !cond && System.currentTimeMillis() < deadline do
      Thread.sleep(5)
    cond shouldBe true

  private def records(vs: Range, bytes: Int = 1): IndexedSeq[TxnRecord] = vs.map(v =>
    TxnRecord(v.toLong, IndexedSeq(Write(Bytes(s"k${v}"), Some(Bytes.wrap(Array.fill(bytes)(1))))))
  )

  test("should keep every acknowledged commit when a node loses its disk before a failover") {
    // Whichever node lost it, and whether the writer noticed or not
    for
      lost      <- 0 until 3
      isNoticed <- Seq(false, true)
    do
      val c   = Cluster()
      val log = c.openLog("a")
      val a   = OltpStore(OltpConfig(), log, LsmStore.inMemory())
      // The two nodes that acknowledge, one of which loses its disk
      val away = (lost + 1) % 3
      waitUntil(c.nodes.forall(_.node.get.epoch == 1L))
      c.nodes(away).refusesDeliveries = true
      (1 to 20).foreach(i => put(a, s"k${i}", s"v${i}"))
      if isNoticed then
        c.nodes(lost).wipe()
        c.nodes(away).refusesDeliveries = false
        put(a, "k21", "v21") shouldBe 21L
        waitUntil(log.writer.members(lost) == c.nodes(lost).node.get.disk)
        a.close()
        // The new disk is needed now
        c.nodes((lost + 2) % 3).kill()
        val b = c.openStore("b")
        (1 to 21).foreach(i => value(b, s"k${i}") shouldBe Some(s"v${i}"))
        put(b, "k22", "v22") shouldBe 22L
        b.close()
      else
        // The writer is gone, and only the last node has the commits
        val third = (lost + 2) % 3
        a.close()
        c.nodes(lost).wipe()
        c.nodes(away).refusesDeliveries = false
        c.nodes(third).kill()
        statusOf(c.openLog("b", timeoutMillis = 300)) shouldBe StatusCode.INTERNAL_ERROR
        c.nodes(third).restart()
        val b = c.openStore("b")
        (1 to 20).foreach(i => value(b, s"k${i}") shouldBe Some(s"v${i}"))
        b.close()
      c.close()
  }

  test("should survive the loss of every disk, one after another") {
    val c = Cluster()
    val l = c.openLog("a")
    val a = OltpStore(OltpConfig(), l, LsmStore.inMemory())
    c.nodes
      .indices
      .foreach { i =>
        put(a, s"k${i}", s"v${i}")
        l.truncateBefore(i)
        c.nodes(i).wipe()
        // An idle writer notices, too
        waitUntil(l.writer.members(i) == c.nodes(i).node.get.disk)
      }
    a.close()
    c.archive.latestEpoch shouldBe 4L
    val b = c.openStore("b")
    (0 until 3).foreach(i => value(b, s"k${i}") shouldBe Some(s"v${i}"))
    b.close()
    c.close()
  }

  test("should not make a disk a member once a later writer took the next epoch") {
    val c = Cluster()
    val a = c.openLog("a")
    a.append(records(1 to 3))
    val claim = c.archive.claimOf(1)
    c.archive.claim(2, claim.copy(token = "later")) shouldBe true
    c.nodes(2).wipe()
    a.append(records(4 to 4))
    waitUntil(a.writer.tookBy(2) == 4L)
    Thread.sleep(100)
    a.writer.members shouldBe claim.members
    c.archive.latestEpoch shouldBe 2L
    a.close()
    c.close()
  }

  test("should make the same claim again when its answer was lost") {
    val c    = Cluster()
    val a    = c.openLog("a\t b")
    val lost = java.util.concurrent.atomic.AtomicInteger()
    a.append(records(1 to 3))
    c.objects.afterWrite =
      (_, _) =>
        lost.incrementAndGet()
        throw java.io.IOException("The answer was lost")
    c.nodes(2).wipe()
    a.append(records(4 to 4))
    waitUntil(lost.get > 0)
    // Commits go on meanwhile
    a.append(records(5 to 5))
    c.objects.afterWrite = (_, _) => ()
    waitUntil(a.writer.members(2) == c.nodes(2).node.get.disk)
    c.archive.latestEpoch shouldBe 2L
    a.close()
    c.close()
  }

  test("should recover from another majority when the best log can't be read") {
    val c = Cluster()
    val a = c.openLog("a")
    c.nodes(2).refusesDeliveries = true
    a.append(records(1 to 5))
    a.close()
    c.nodes(2).refusesDeliveries = false
    // Dies between its seal and the read
    c.nodes(0).beforeRead = () => c.nodes(0).kill()
    val b = c.openLog("b")
    b.lastVersion shouldBe 5L
    b.close()
    c.close()
  }

  test("should send and read a long log in parts, over HTTP too") {
    val root    = OltpTestDirs.newDir("parts")
    val nodes   = (0 until 3).map(i => LogNode(i, root / s"node-${i}"))
    val servers = nodes.map(n => LogNodeServer.start(n))
    val largest = java.util.concurrent.atomic.AtomicLong()
    val clients = servers
      .zipWithIndex
      .map { (s, i) =>
        val remote = RemoteLogNode(i, s"http://127.0.0.1:${s.localPort}")
        new LogNodeClient:
          export remote.{info, seal, truncateBefore}
          override def id: Int                              = i
          private def seen(rs: IndexedSeq[TxnRecord]): Unit = largest.accumulateAndGet(
            rs.map(TxnRecordCodec.encodedSize(_).toLong).sum,
            _ max _
          )
          override def read(to: LogEpoch, version: Long, maxBytes: Long) =
            val rs = remote.read(to, version, maxBytes)
            seen(rs)
            rs
          override def deliver(to: LogEpoch, part: LogPart) =
            seen(part.records)
            remote.deliver(to, part)
      }
    val archive = LogArchive(MemoryObjectStore(), ObjectUri("test", "parts"))
    val a       = ReplicatedCommitLog.open(clients, archive, "a")
    // 60 MB, and a record that is larger than a part
    (1 to 6).foreach(g => a.append(records((g * 10 - 9) to g * 10, bytes = 1 << 20)))
    a.append(records(61 to 61, bytes = 20 << 20))
    a.close()
    largest.set(0)
    val b = ReplicatedCommitLog.open(clients, archive, "b")
    b.lastVersion shouldBe 61L
    b.readFrom(1).map(_.version).toList shouldBe (1L to 61L).toList
    b.close()
    nodes.foreach(n => (n.epoch, n.length) shouldBe (2L, 61L))
    (largest.get < (21L << 20)) shouldBe true
    servers.foreach(_.stop())
    nodes.foreach(_.close())
  }

  test("should refuse nodes of another log, and an archive that isn't theirs") {
    val c = Cluster()
    val a = c.openLog("a")
    a.append(records(1 to 3))
    a.close()
    // An archive without the log's claims, as after a wrong setting
    val empty = LogArchive(MemoryObjectStore(), ObjectUri("test", "oltp"))
    statusOf(ReplicatedCommitLog.open(c.nodes, empty, "b", 300)) shouldBe
      StatusCode.CORRUPTED_LOG_RECORD
    empty.latestEpoch shouldBe 0L
    // The archive of another log
    val d = Cluster()
    d.openLog("d").close()
    statusOf(ReplicatedCommitLog.open(c.nodes, d.archive, "b", 300)) shouldBe
      StatusCode.INTERNAL_ERROR
    // One node twice
    val e = Cluster()
    statusOf(
      ReplicatedCommitLog.open(IndexedSeq(e.nodes(0), e.nodes(0), e.nodes(1)), e.archive, "e", 300)
    ) shouldBe StatusCode.INVALID_ARGUMENT
    val b = c.openLog("b")
    b.lastVersion shouldBe 3L
    b.close()
    Seq(c, d, e).foreach(_.close())
  }

  test("should create a log while a node is away, which becomes a member later") {
    val c = Cluster()
    c.nodes(1).kill()
    val a = c.openLog("a")
    a.append(records(1 to 3))
    c.nodes(1).restart()
    waitUntil(a.writer.members(1) == c.nodes(1).node.get.disk)
    c.nodes(0).kill()
    a.append(records(4 to 4))
    a.close()
    c.close()
  }

  test("should know the nodes by their disks when they come in another order") {
    val c = Cluster()
    val a = c.openLog("a")
    a.append(records(1 to 3))
    a.close()
    def open(nodes: IndexedSeq[LogNodeClient], millis: Long = 5000) = ReplicatedCommitLog.open(
      nodes,
      c.archive,
      "b",
      millis,
      checkMillis = 50
    )
    val b = open(IndexedSeq(c.nodes(2), c.nodes(0), c.nodes(1)))
    b.append(records(4 to 4))
    // A new disk takes the place of the lost one, not of the member at the same position
    c.nodes(0).wipe()
    val disks = c.nodes.map(_.node.get.disk).toSet
    waitUntil(b.writer.members.toSet == disks)
    b.append(records(5 to 5))
    b.close()
    // One node isn't a majority, however often it is named
    statusOf(open(IndexedSeq.fill(3)(c.nodes(1)), 300)) shouldBe StatusCode.INTERNAL_ERROR
    val d = c.openLog("d")
    d.lastVersion shouldBe 5L
    d.close()
    c.close()
  }

  test("should answer an append as soon as a new member completes its majority") {
    val c = Cluster()
    val a = ReplicatedCommitLog.open(c.nodes, c.archive, "a", 20000, checkMillis = 60000)
    a.append(records(1 to 3))
    waitUntil(c.nodes.forall(_.node.get.length == 3L))
    // Node 1 hangs, so that no other answer wakes the append
    val hang = CountDownLatch(1)
    c.nodes(1).beforeDelivery = _ => hang.await()
    c.nodes(2).wipe()
    // The claim takes longer than the deliveries
    c.objects.beforeRequest = (_, _) => Thread.sleep(200)
    val start = System.nanoTime()
    a.append(records(4 to 4))
    val millis = (System.nanoTime() - start) / 1000000
    hang.countDown()
    c.objects.beforeRequest = (_, _) => ()
    (millis < 10000) shouldBe true
    a.writer.members(2) shouldBe c.nodes(2).node.get.disk
    a.close()
    c.close()
  }

  test("should truncate a node that is always behind") {
    val c = Cluster()
    val a = c.openLog("a")
    c.nodes(2).beforeDelivery = _ => Thread.sleep(20)
    var v              = 0
    def isCut: Boolean = c.nodes(2).node.get.readFrom(1).headOption.exists(_.version > 1)
    val deadline       = System.currentTimeMillis() + 10000
    while !isCut && System.currentTimeMillis() < deadline do
      v += 1
      a.append(records(v to v))
      // Far behind what the node has: past that, it would get the log again from the archive's end
      if v % 20 == 0 && v > 100 then
        a.truncateBefore(v - 100)
    isCut shouldBe true
    a.close()
    c.close()
  }

  test("should give up at the timeout when no log can be read") {
    val c = Cluster()
    val a = c.openLog("a")
    a.append(records(1 to 5))
    a.close()
    val reads = java.util.concurrent.atomic.AtomicInteger()
    c.nodes
      .foreach(_.beforeRead =
        () =>
          reads.incrementAndGet()
          throw java.io.IOException("The disk fails")
      )
    intercept[Exception](c.openLog("b", timeoutMillis = 500))
    (reads.get < 20) shouldBe true
    c.close()
  }

end ReplicatedCommitLogTest
