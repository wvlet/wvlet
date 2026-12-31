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
import wvlet.uni.io.FileSystem
import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/** A store that goes on, on another machine, from its log nodes and the shared storage */
class SharedStoreTest extends UniTest:
  private val small      = OltpConfig(memtableBytes = 4 << 10)
  private val everything = KeyRange(Bytes(""), None)

  private class Cluster extends AutoCloseable:
    private val dir     = OltpTestDirs.newDir("shared-store")
    val objects         = MemoryObjectStore()
    private val nodes   = (0 until 3).map(i => LogNode(i, dir / s"node-${i}"))
    private val archive = LogArchive(objects, ObjectUri("test", "log"))

    /** Opens the store on the machine `name`, whose folder is empty at first */
    def open(name: String, config: OltpConfig = small): OltpStore = OltpStore.openShared(
      dir / name,
      ReplicatedCommitLog.open(nodes, archive, name, timeoutMillis = 5000),
      objects,
      ObjectUri("test", "store"),
      config
    )

    /** The rows of every kept checkpoint, as a replica that starts from it reads them */
    def replicaRows: IndexedSeq[Vector[(Bytes, Bytes)]] =
      val e  = archive.latestEpoch
      val cs = ClaimedCheckpoints(
        objects,
        ObjectUri("test", "store"),
        OwnClaims(archive, e, archive.claimOf(e))
      )
      cs.versions.map(v => ClientReplica(cs, cs.read(v)).scan(everything, v).toVector)

    /** The version of the checkpoint that the next writer opens from */
    def checkpoint: Long =
      archive.claimOf(archive.latestEpoch).checkpoints.lastOption.fold(0L)(_.split('-')(1).toLong)

    override def close(): Unit =
      nodes.foreach(_.close())
      FileSystem.deleteRecursively(dir)

  end Cluster

  private def withCluster(body: Cluster => Unit): Unit =
    val c = Cluster()
    try body(c)
    finally c.close()

  /** Writes 10 rows, most of them over older ones, so that merges drop versions */
  private def commit(s: OltpStore, i: Int): Long =
    val t = s.begin()
    (0 until 10).foreach { j =>
      t.put(Bytes(f"key-${(i * 10 + j) % 150}%05d"), Bytes(s"${i}-" + "x" * 50))
    }
    t.commit()

  private def rows(s: OltpStore): Vector[(Bytes, Bytes)] =
    s.scan(everything, s.currentVersion).toVector

  private def eventually(what: String)(isDone: => Boolean): Unit =
    val until = System.nanoTime() + 20_000_000_000L
    while !isDone do
      if System.nanoTime() > until then
        fail(s"Not in 20 s: ${what}")
      Thread.sleep(10)

  test("should go on from an empty folder with every acknowledged commit") {
    withCluster { c =>
      val a = c.open("a")
      (0 until 100).foreach(commit(a, _))
      eventually("a checkpoint")(c.checkpoint > 0)
      val expected = rows(a)
      val version  = a.currentVersion

      // The first machine doesn't know that it is replaced
      val b = c.open("b")
      b.currentVersion shouldBe version
      rows(b) shouldBe expected
      intercept[WvletLangException](commit(a, 1)).statusCode shouldBe
        StatusCode.COMMIT_RESULT_UNKNOWN

      (100 until 200).foreach(commit(b, _))
      eventually("the files")(b.stats.lsm.runs.forall(_.files.forall(_.isInFolder)))
      val more = rows(b)
      a.close()
      b.close()

      // Back on the first machine, whose folder is behind now
      val again = c.open("a")
      rows(again) shouldBe more
      commit(again, 3) shouldBe 201L
      again.close()
    }
  }

  test("should open with the same requests after a history that is ten times as long") {
    def requestsToOpen(commits: Int): Map[String, Long] =
      var requests = Map.empty[String, Long]
      withCluster { c =>
        val a = c.open("a")
        (0 until commits).foreach(commit(a, _))
        eventually("the last flush")(c.checkpoint == a.stats.lsm.flushedVersion)
        a.close()
        val checkpoint = c.checkpoint
        var read       = Vector.empty[Long]
        c.objects.beforeRequest =
          (name, uri) =>
            if name == "get" && uri.key.contains("segments/") then
              read :+= uri.key.split('/').last.toLong
        c.objects.resetRequests()
        val b = c.open("b")
        requests = c.objects.requests
        c.objects.beforeRequest = (_, _) => ()
        debug(s"${commits} commits, checkpoint ${checkpoint}: ${requests}")
        read.filter(_ <= checkpoint) shouldBe Vector.empty
        b.close()
      }
      requests
    val short = requestsToOpen(100)
    val long  = requestsToOpen(1000)
    // Runs are merged, so their number depends on the rows and not on the commits
    long.values.sum < short.values.sum + 40 shouldBe true
  }

  test("should read each kept checkpoint at most once while it publishes") {
    withCluster { c =>
      // Keeps every checkpoint
      val a    = c.open("a")
      val read = java.util.concurrent.ConcurrentLinkedQueue[String]()
      c.objects.beforeRequest =
        (name, uri) =>
          if name == "get" && uri.key.contains("checkpoints/") then
            read.add(uri.key)
      (0 until 300).foreach(commit(a, _))
      eventually("the last checkpoint")(c.checkpoint == a.stats.lsm.flushedVersion)
      a.close()
      c.objects.beforeRequest = (_, _) => ()
      val keys = read.toArray.toSeq
      keys.size > 3 shouldBe true
      keys.distinct.size shouldBe keys.size
    }
  }

  private def archived(c: Cluster): Seq[Long] = c
    .objects
    .list(ObjectUri("test", "log/segments/"))
    .map(_.uri.key.split('/').last.toLong)

  test("should delete the archived log before the oldest checkpoint, but not what a pin keeps") {
    withCluster { c =>
      val eager = small.withCheckpointRetention(
        CheckpointRetention(keepCheckpoints = 1, leaseMillis = 1, graceMillis = 0)
      )
      val a = c.open("a", eager)
      (0 until 20).foreach(commit(a, _))
      a.pin("mirror", 20)
      (20 until 200).foreach(commit(a, _))
      eventually("a checkpoint")(c.checkpoint > 100)
      a.close()

      // The next writer has an empty folder, and gets the pin
      val b = c.open("b", eager)
      b.pinned shouldBe Map("mirror" -> 20L)
      (200 until 300).foreach(commit(b, _))
      eventually("the last checkpoint")(c.checkpoint == b.stats.lsm.flushedVersion)
      b.changesWithin(20, 300, Long.MaxValue).map(_.map(_.version)) shouldBe
        Some((21L to 300L).toVector)

      b.dropPin("mirror")
      var n = 300
      eventually("the archive is cut") {
        commit(b, n)
        n += 1
        archived(c).min > 200
      }
      intercept[WvletLangException](b.changesWithin(20, 300, Long.MaxValue)).statusCode shouldBe
        StatusCode.VERSION_EXPIRED
      // The replaced writer can't move the pins of the new one
      val expected = rows(b)
      b.close()
      val next = c.open("c", eager)
      rows(next) shouldBe expected
      next.close()
    }
  }

  /**
    * Holds the publishing thread of the first writer before its next request that `isHeld` picks,
    * until another writer took over and published
    */
  private def checkHeld(isHeld: (String, ObjectUri) => Boolean): Unit = withCluster { c =>
    // Collects all but the newest checkpoint at once
    val eager = small.withCheckpointRetention(
      CheckpointRetention(keepCheckpoints = 1, leaseMillis = 1, graceMillis = 0)
    )
    val a = c.open("a", eager)
    (0 until 50).foreach(commit(a, _))
    eventually("a checkpoint")(c.checkpoint > 0)
    val held    = CountDownLatch(1)
    val release = CountDownLatch(1)
    c.objects.beforeRequest =
      (name, uri) =>
        if held.getCount > 0 && Thread.currentThread().getName == "oltp-publish" &&
          isHeld(name, uri)
        then
          held.countDown()
          release.await()
    var n = 50
    while held.getCount > 0 && n < 1000 do
      commit(a, n)
      n += 1
    held.await(20, TimeUnit.SECONDS) shouldBe true

    val before = c.checkpoint
    val b      = c.open("b", eager)
    (n until n + 50).foreach(commit(b, _))
    eventually("a checkpoint of the new writer")(c.checkpoint > before.max(n))
    val expected = rows(b)
    release.countDown()
    // Ends once the held publish or collection did
    a.close()
    (n + 50 until n + 100).foreach(commit(b, _))
    eventually("the last checkpoint")(c.checkpoint == b.stats.lsm.flushedVersion)
    val more = rows(b)
    expected.map(_._1) shouldBe more.map(_._1)
    b.close()
    c.replicaRows.foreach(_.map(_._1) shouldBe more.map(_._1))
    val next = c.open("c")
    rows(next) shouldBe more
    next.close()
  }

  test("should lose nothing to a replaced writer that was held in the middle of a publish") {
    checkHeld((name, uri) => name == "putIfAbsent" && uri.key.contains("epochs/"))
  }

  test("should lose nothing to a replaced writer that was held in the middle of a collection") {
    checkHeld((name, uri) => name == "delete" && uri.key.contains("runs/"))
  }

  test("should lose nothing to a replaced writer that lists what it deletes after the takeover") {
    checkHeld((name, uri) => name == "list" && uri.key.contains("checkpoints/"))
  }

end SharedStoreTest
