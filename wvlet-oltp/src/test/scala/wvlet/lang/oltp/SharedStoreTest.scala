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
    private var stores  = List.empty[OltpStore]

    /** Opens the store on the machine `name`, whose folder is empty at first */
    def open(name: String, config: OltpConfig = small): OltpStore =
      val s = OltpStore.openShared(
        dir / name,
        ReplicatedCommitLog.open(nodes, archive, name, timeoutMillis = 5000),
        objects,
        ObjectUri("test", "store"),
        config
      )
      stores ::= s
      // About 20 rows
      s.memory.spillBytes = 4000
      s

    /** The files of large transactions on the shared storage */
    def txnFiles: Seq[String] = objects
      .list(ObjectUri("test", "store/runs/"))
      .map(_.uri.key.split('/').last)
      .filter(_.endsWith(RunFile.txnSuffix))

    /** The checkpoints that the last claim names */
    def checkpoints: ClaimedCheckpoints =
      val e = archive.latestEpoch
      ClaimedCheckpoints(
        objects,
        ObjectUri("test", "store"),
        OwnClaims(archive, e, archive.claimOf(e))
      )

    /** The rows of every kept checkpoint, as a replica that starts from it reads them */
    def replicaRows: IndexedSeq[Vector[(Bytes, Bytes)]] =
      val cs = checkpoints
      cs.versions.map(v => ClientReplica(cs, cs.read(v)).scan(everything, v).toVector)

    /** The version of the checkpoint that the next writer opens from */
    def checkpoint: Long =
      archive.claimOf(archive.latestEpoch).checkpoints.lastOption.fold(0L)(_.split('-')(1).toLong)

    override def close(): Unit =
      // Those of a test that failed still write to their folders
      objects.beforeRequest = (_, _) => ()
      stores.foreach(_.close())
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

  /** Writes `n` rows in one transaction, enough to go to files */
  private def commitLarge(s: OltpStore, name: String, n: Int = 300): Long =
    val t = s.begin(Isolation.SI)
    try
      (0 until n).foreach(i => t.put(Bytes(f"key-${i}%05d"), Bytes(s"${name}-${i}")))
      t.commit()
    finally
      t.close()

  /**
    * Wait until the rows up to `version` are merged with the store's own first row. Until then, the
    * next flush can be merged with them too, however few rows it has
    */
  private def awaitFirstMerge(s: OltpStore, version: Long): Unit =
    eventually("the first merge")(s.stats.lsm.runs.map(_.maxVersion) == Vector(version))

  // Keeps every flush in memory, so that no checkpoint has the commits
  private def holdFlushes(c: Cluster): Unit =
    c.objects.beforeRequest =
      (name, uri) =>
        if uri.key.contains("checkpoints/") && name == "putIfAbsent" then
          throw java.io.IOException("no checkpoint now")

  test("should find the files of a large transaction on another machine, without a checkpoint") {
    withCluster { c =>
      val a = c.open("a")
      holdFlushes(c)
      commit(a, 1)
      commitLarge(a, "large") shouldBe 2L
      commit(a, 2)
      c.txnFiles.nonEmpty shouldBe true
      val expected = rows(a)
      expected.size shouldBe 300
      c.checkpoint shouldBe 0L

      val b = c.open("b")
      rows(b) shouldBe expected
      c.objects.beforeRequest = (_, _) => ()
      eventually("the files")(b.stats.lsm.runs.forall(_.files.forall(_.isInFolder)))
      commitLarge(b, "second", 100)
      val more = rows(b)
      eventually("the last checkpoint")(c.checkpoint == b.currentVersion)
      a.close()
      b.close()

      // From the checkpoint, whose runs are files of transactions, and on the first machine
      Seq("c", "a").foreach { name =>
        val next = c.open(name)
        rows(next) shouldBe more
        next.close()
      }
      c.replicaRows.last shouldBe more
    }
  }

  test("should put the file of the writer before into a checkpoint without another upload") {
    withCluster { c =>
      val a = c.open("a")
      awaitFirstMerge(a, commitLarge(a, "first", 1000))
      // Its checkpoint has the merged rows, so the next writer doesn't merge them again
      val base = commitLarge(a, "base", 100)
      eventually("a checkpoint")(c.checkpoint == base)
      val before = c.txnFiles
      holdFlushes(c)
      commitLarge(a, "large")
      val file = c.txnFiles.diff(before)
      file.size shouldBe 1

      val uploads = java.util.concurrent.atomic.AtomicInteger()
      c.objects.beforeRequest =
        (name, uri) =>
          if name == "putIfAbsent" && uri.key.endsWith(RunFile.txnSuffix) then
            uploads.incrementAndGet()
      // It flushes what it replayed. More commits could merge the file into another run
      val b = c.open("b")
      eventually("a checkpoint of the new writer")(c.checkpoint > base)
      c.checkpoints.latest.get.runs.map(_.name).filter(file.contains) shouldBe file
      uploads.get shouldBe 0
      b.close()
    }
  }

  test("should read the versions around a large transaction from a checkpoint") {
    withCluster { c =>
      val a     = c.open("a")
      val first = commitLarge(a, "first")
      awaitFirstMerge(a, first)
      // Keeps the first version in the checkpoint
      val open = a.begin(Isolation.SI)
      // Too few rows to be merged with the first ones, which would give them their version
      val second = commitLarge(a, "second", 100)
      eventually("the checkpoint")(c.checkpoint == second)
      val cs = c.checkpoints
      cs.latest.get.runs.head.isTxn shouldBe true
      val r   = ClientReplica(cs, cs.latest.get)
      val key = Bytes("key-00007")
      r.get(key, first).map(_.utf8) shouldBe Some("first-7")
      r.get(key, second).map(_.utf8) shouldBe Some("second-7")
      r.scan(everything, first).map(_._2.utf8).toVector.last shouldBe "first-299"
      open.close()

      val b = c.open("b")
      rows(b).map(_._2.utf8).take(101).takeRight(2) shouldBe Vector("second-99", "first-100")
      b.close()
    }
  }

  test("should keep the files that the log names, and delete those of commits that failed") {
    withCluster { c =>
      val eager = small.withCheckpointRetention(
        CheckpointRetention(keepCheckpoints = 1, leaseMillis = 1, graceMillis = 0)
      )
      val a = c.open("a", eager)
      commitLarge(a, "large")
      // A conflict found before the upload, and one after it
      val early = a.begin(Isolation.SI)
      (0 until 300).foreach(i => early.put(Bytes(f"key-${i}%05d"), Bytes("early")))
      commit(a, 1)
      intercept[WvletLangException](early.commit()).statusCode shouldBe StatusCode.COMMIT_CONFLICT
      early.close()
      val late = a.begin(Isolation.SI)
      (0 until 300).foreach(i => late.put(Bytes(f"key-${i}%05d"), Bytes("late")))
      var uploads = 0
      c.objects.beforeRequest =
        (name, uri) =>
          if name == "putIfAbsent" && uri.key.endsWith(RunFile.txnSuffix) && uploads == 0 then
            uploads += 1
            commit(a, 2)
      intercept[WvletLangException](late.commit()).statusCode shouldBe StatusCode.COMMIT_CONFLICT
      late.close()
      uploads shouldBe 1
      c.objects.beforeRequest = (_, _) => ()
      c.txnFiles.nonEmpty shouldBe true

      // Merges and collections replace all files of transactions
      var n = 3
      eventually("the files are gone") {
        commit(a, n)
        n += 1
        c.txnFiles.isEmpty
      }
      val expected = rows(a)
      a.close()
      val b = c.open("b", eager)
      rows(b) shouldBe expected
      b.close()
    }
  }

  test("should lose no large transaction to a writer that was replaced before it got the answer") {
    withCluster { c =>
      val eager = small.withCheckpointRetention(
        CheckpointRetention(keepCheckpoints = 1, leaseMillis = 1, graceMillis = 0)
      )
      val a = c.open("a", eager)
      (0 until 50).foreach(commit(a, _))
      eventually("a checkpoint")(c.checkpoint > 0)
      holdFlushes(c)
      val version  = commitLarge(a, "large")
      val expected = rows(a)
      val b        = c.open("b", eager)
      b.currentVersion shouldBe version
      // The old writer's commit fails, and it deletes only what no one needs
      intercept[WvletLangException](commitLarge(a, "lost"))
      a.close()
      rows(b) shouldBe expected
      b.close()
      c.objects.beforeRequest = (_, _) => ()
      val next = c.open("c", eager)
      rows(next) shouldBe expected
      next.close()
    }
  }

  test("should read a run from the folder when its object is deleted before the request arrives") {
    withCluster { c =>
      val eager = small.withCheckpointRetention(
        CheckpointRetention(keepCheckpoints = 1, leaseMillis = 1, graceMillis = 0)
      )
      val a = c.open("a", eager)
      (0 until 50).foreach(commit(a, _))
      eventually("the last checkpoint")(c.checkpoint == a.stats.lsm.flushedVersion)
      val expected = rows(a)
      a.close()

      val held    = java.util.concurrent.atomic.AtomicReference[ObjectUri]()
      val reading = CountDownLatch(1)
      val deleted = CountDownLatch(1)
      c.objects.beforeRequest =
        (name, uri) =>
          if name == "getRange" && uri.key.contains("runs/") then
            Thread.currentThread.getName match
              case "oltp-compact" =>
                // Copies nothing before the scan's request
                reading.await(20, TimeUnit.SECONDS)
              case "reader" | "oltp-scan-open" if held.compareAndSet(null, uri) =>
                reading.countDown()
                deleted.await(20, TimeUnit.SECONDS)
              case _ =>
                ()
      val b              = c.open("b", eager)
      val version        = b.currentVersion
      val result         = java.util.concurrent.CompletableFuture[Vector[(Bytes, Bytes)]]()
      val read: Runnable =
        () =>
          try
            result.complete(b.scan(everything, version).toVector)
            ()
          catch
            case e: Throwable =>
              result.completeExceptionally(e)
              ()
      val reader = Thread(read, "reader")
      reader.start()
      reading.await(20, TimeUnit.SECONDS) shouldBe true
      var n = 50
      eventually("the object is deleted") {
        commit(b, n)
        n += 1
        c.objects.head(held.get).isEmpty
      }
      deleted.countDown()
      result.get(20, TimeUnit.SECONDS) shouldBe expected
      b.close()
    }
  }

  test("should have all or nothing of a large transaction when the machine dies at any request") {
    val eager = small.withCheckpointRetention(
      CheckpointRetention(keepCheckpoints = 1, leaseMillis = 1, graceMillis = 0)
    )
    var cutAt   = 1
    var isWhole = false
    var kept    = 0
    while !isWhole do
      withCluster { c =>
        val a = c.open("a", eager)
        commit(a, 0)
        val before = rows(a)
        val n      = java.util.concurrent.atomic.AtomicInteger()
        c.objects.beforeRequest =
          (_, _) =>
            if n.incrementAndGet() >= cutAt then
              throw java.io.IOException("the machine died")
        var acknowledged = false
        try
          commitLarge(a, "large")
          acknowledged = true
          (1 until 6).foreach(commit(a, _))
        catch
          case e: java.io.IOException =>
            acknowledged shouldBe false
        val written = rows(a)
        a.close()
        isWhole = n.get < cutAt
        c.objects.beforeRequest = (_, _) => ()

        val b = c.open("b", eager)
        rows(b) shouldBe (
          if acknowledged then
            written
          else
            before
        )
        if acknowledged then
          kept += 1
        b.close()
      }
      // The requests after the commit are those of any checkpoint
      cutAt += (
        if kept > 3 then
          4
        else
          1
      )
    end while
    kept > 3 shouldBe true
  }

  test("should keep the log for an open transaction that may become large") {
    withCluster { c =>
      val eager = small.withCheckpointRetention(
        CheckpointRetention(keepCheckpoints = 1, leaseMillis = 1, graceMillis = 0)
      )
      val a = c.open("a", eager)
      commit(a, 0)
      val t = a.begin(Isolation.SI)
      (1000 until 1300).foreach(i => t.put(Bytes(f"key-${i}%05d"), Bytes("long")))
      (1 until 200).foreach(commit(a, _))
      eventually("a checkpoint")(c.checkpoint > 100)
      commit(a, 200)
      // In the archive, and not only on the heap of the writer
      eventually("the archived log")(archived(c).exists(_ > 100))
      archived(c).min <= 2 shouldBe true
      t.commit()
      t.close()
      rows(a).count(_._2.utf8 == "long") shouldBe 300
      // The archive is cut once the transaction ended
      var n = 201
      eventually("the archive is cut") {
        commit(a, n)
        n += 1
        archived(c).min > 100
      }
      a.close()
    }
  }

  test("should give a client replica a large transaction with the next checkpoint") {
    withCluster { c =>
      val a = c.open("a")
      (0 until 50).foreach(commit(a, _))
      eventually("a checkpoint")(c.checkpoint > 0)
      val e  = a.currentVersion
      val cs = c.checkpoints
      val r  = ClientReplica(cs, cs.latest.get)
      val v  = commitLarge(a, "large")
      commit(a, 51)
      val batch = a.tailFrom(r.appliedVersion + 1, 1000).get
      r.offer(batch) shouldBe false
      r.appliedVersion shouldBe e
      eventually("its checkpoint")(c.checkpoint >= v)
      r.switchTo(c.checkpoints.latest.get) shouldBe true
      r.offer(a.tailFrom(r.appliedVersion + 1, 1000).get) shouldBe true
      r.scan(everything, a.currentVersion).toVector shouldBe rows(a)
      a.close()
    }
  }

end SharedStoreTest
