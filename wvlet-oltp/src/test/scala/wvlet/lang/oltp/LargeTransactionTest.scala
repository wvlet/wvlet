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
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch

import scala.collection.mutable
import scala.util.Random

/** Transactions whose writes go to files, with a low threshold so that few rows are enough */
class LargeTransactionTest extends UniTest:
  private def k(i: Int): Bytes                   = Bytes(f"key-${i}%05d")
  private def v(s: String): Bytes                = Bytes(s)
  private def txnFiles(dir: IOPath): Seq[String] = FileSystem
    .list(dir.resolve("runs"))
    .map(_.fileName)
    .filter(_.endsWith(RunFile.txnSuffix))

  private def open(dir: IOPath, config: OltpConfig = OltpConfig()): OltpStore =
    val s = OltpStore.open(dir, config)
    // About 20 rows
    s.memory.spillBytes = 4000
    s

  private def rows(s: OltpStore): Seq[(String, String)] =
    val t = s.begin(Isolation.SI)
    try t.scan(Bytes.empty).map((a, b) => a.utf8 -> b.utf8)
    finally t.close()

  private def commit(s: OltpStore, iso: Isolation = Isolation.SI)(f: Transaction => Unit): Long =
    val t = s.begin(iso)
    try
      f(t)
      t.commit()
    finally
      t.close()

  private def failure(body: => Unit): StatusCode = intercept[WvletLangException](body).statusCode

  test("should commit, read, reopen, and merge a transaction that writes files") {
    val dir   = OltpTestDirs.newDir("large-txn")
    val store = open(dir)
    commit(store)(t => (0 until 10).foreach(i => t.put(k(i * 100), v("old"))))
    val expected = mutable.TreeMap.from((0 until 10).map(i => k(i * 100).utf8 -> "old"))
    val t        = store.begin(Isolation.SSI)
    // Enough to merge spills, in an order that isn't the keys'
    Random(1)
      .shuffle((0 until 1000).toList)
      .foreach { i =>
        t.put(k(i), v(s"new${i}"))
        expected(k(i).utf8) = s"new${i}"
      }
    (0 until 1000 by 7).foreach { i =>
      t.delete(k(i))
      expected -= k(i).utf8
    }
    txnFiles(dir).nonEmpty shouldBe true
    // It reads its own writes, in memory and in files
    t.get(k(7)) shouldBe None
    t.get(k(8)) shouldBe Some(v("new8"))
    t.get(k(5000)) shouldBe None
    t.scan(Bytes.empty).map((a, b) => a.utf8 -> b.utf8) shouldBe expected.toSeq
    t.scan(k(100), Some(k(200)), limit = 5).map(_._1.utf8) shouldBe
      expected.keys.filter(_ >= k(100).utf8).take(5).toSeq
    // No one else does
    rows(store).size shouldBe 10
    val before  = store.begin(Isolation.SI)
    val version = t.commit()
    version shouldBe 2L
    rows(store) shouldBe expected.toSeq
    before.scan(Bytes.empty).size shouldBe 10
    before.get(k(1)) shouldBe None
    before.close()

    // Small commits go on top of it
    commit(store)(_.put(k(8), v("newer"))) shouldBe 3L
    expected(k(8).utf8) = "newer"
    rows(store) shouldBe expected.toSeq
    store.close()

    val reopened = open(dir)
    reopened.currentVersion shouldBe 3L
    rows(reopened) shouldBe expected.toSeq
    reopened.close()
  }

  test("should list the files of a large transaction as a run, and merge them into others") {
    val dir  = OltpTestDirs.newDir("large-txn-run")
    val runs = dir.resolve("runs")
    val lsm  = LsmStore.open(runs)
    lsm.apply(Seq(TxnRecord(1, IndexedSeq(Write(k(1), Some(v("a"))), Write(k(2), Some(v("a")))))))
    val files = lsm.writeTxnRun(
      Iterator(Versioned(k(2), 0, None), Versioned(k(3), 0, Some(v("b"))))
    )
    files.commitAt(2)
    lsm.apply(Seq(TxnRecord(2, IndexedSeq.empty, files.asTxnFiles)), _ => Some(files))
    files.release()
    lsm.apply(Seq(TxnRecord(3, IndexedSeq(Write(k(3), Some(v("c")))))))
    lsm.freezeIfAbove(0)
    while lsm.flushOldest().nonEmpty do
      (
    )
    lsm.flushedVersion shouldBe 3L
    txnFiles(dir).size shouldBe 1
    lsm.close()

    def check(l: LsmStore): Unit =
      l.get(k(2), 1) shouldBe Some(v("a"))
      l.get(k(2), 2) shouldBe None
      l.get(k(3), 1) shouldBe None
      l.get(k(3), 2) shouldBe Some(v("b"))
      l.scan(Bytes.empty, None, 3).toList shouldBe List(k(1) -> v("a"), k(3) -> v("c"))
    val reopened = LsmStore.open(runs)
    reopened.deleteUnusedTxnFiles()
    check(reopened)
    // Keeps what a reader at version 1 sees
    reopened.compact(1)
    reopened.current.runs.size shouldBe 1
    check(reopened)
    txnFiles(dir) shouldBe Nil
    reopened.close()
  }

  test("should keep a mark of the history when the first commit is a large one") {
    val dir   = OltpTestDirs.newDir("large-txn-mark")
    val store = open(dir)
    // The mark comes first, in a version of its own
    commit(store)(t => (0 until 200).foreach(i => t.put(k(i), v("a")))) shouldBe 2L
    val mark = store.markAt(2)
    mark.exists(_ != HistoryMarks.none) shouldBe true
    store.close()
    val reopened = open(dir)
    reopened.markAt(2) shouldBe mark
    rows(reopened).size shouldBe 200
    reopened.close()
  }

  test("should leave no file of a transaction that rolls back, conflicts, or was cut off") {
    val dir   = OltpTestDirs.newDir("large-txn-rollback")
    val store = open(dir)
    val t     = store.begin()
    (0 until 500).foreach(i => t.put(k(i), v("a")))
    txnFiles(dir).nonEmpty shouldBe true
    t.rollback()
    txnFiles(dir) shouldBe Nil

    val c = store.begin(Isolation.SI)
    (0 until 500).foreach(i => c.put(k(i), v("a")))
    commit(store)(_.put(k(3), v("b")))
    failure(c.commit()) shouldBe StatusCode.COMMIT_CONFLICT
    txnFiles(dir) shouldBe Nil
    rows(store) shouldBe Seq(k(3).utf8 -> "b")
    store.close()

    FileSystem.writeString(dir.resolve("runs") / s"txn-of-a-dead-process${RunFile.txnSuffix}", "x")
    val reopened = open(dir)
    txnFiles(dir) shouldBe Nil
    rows(reopened).size shouldBe 1
    reopened.close()
  }

  test("should find the conflicts of large transactions in both directions") {
    val dir   = OltpTestDirs.newDir("large-txn-conflicts")
    val store = open(dir)
    commit(store)(t => (0 until 10).foreach(i => t.put(k(i), v("0"))))
    def fill(t: Transaction, from: Int): Unit = (from until from + 200).foreach(i =>
      t.put(k(i), v("large"))
    )

    // Begun before a large commit
    val writes     = store.begin(Isolation.SI)
    val otherKey   = store.begin(Isolation.SI)
    val reads      = store.begin(Isolation.SSI)
    val scans      = store.begin(Isolation.SSI)
    val readsOther = store.begin(Isolation.SSI)
    val sameKeys   = store.begin(Isolation.SI)
    val otherKeys  = store.begin(Isolation.SI)
    writes.put(k(1100), v("x"))
    otherKey.put(k(2), v("x"))
    reads.get(k(1100)) shouldBe None
    reads.put(k(3), v("x"))
    scans.scan(k(1150), Some(k(1160))) shouldBe IndexedSeq.empty
    scans.put(k(4), v("x"))
    readsOther.get(k(5))
    readsOther.scan(k(3000), Some(k(3010)))
    readsOther.put(k(5), v("x"))
    fill(sameKeys, 1100)
    fill(otherKeys, 2000)
    commit(store)(fill(_, 1000))
    failure(writes.commit()) shouldBe StatusCode.COMMIT_CONFLICT
    failure(reads.commit()) shouldBe StatusCode.COMMIT_CONFLICT
    failure(scans.commit()) shouldBe StatusCode.COMMIT_CONFLICT
    failure(sameKeys.commit()) shouldBe StatusCode.COMMIT_CONFLICT
    Seq(otherKey, readsOther, otherKeys).foreach(_.commit())

    // A large one that read what a small one wrote, before it had spilled and after it
    val point = store.begin(Isolation.SSI)
    val range = store.begin(Isolation.SSI)
    val own   = store.begin(Isolation.SSI)
    val free  = store.begin(Isolation.SSI)
    point.get(k(1))
    fill(point, 4000)
    fill(range, 5000)
    range.scan(k(0), Some(k(3)))
    own.get(k(6001)) shouldBe None
    fill(own, 6000)
    free.get(k(9))
    fill(free, 7000)
    commit(store)(_.put(k(1), v("y")))
    commit(store)(_.put(k(6001), v("y")))
    Seq(point, range, own).foreach(t => failure(t.commit()) shouldBe StatusCode.COMMIT_CONFLICT)
    free.commit()
    rows(store).count(_._2 == "large") shouldBe 600
    store.close()
  }

  test("should commit a large transaction although flushes cut the log while it was open") {
    val dir   = OltpTestDirs.newDir("large-txn-long")
    val store = OltpStore(
      OltpConfig().withMemtableBytes(2000),
      SegmentCommitLog(dir.resolve("log"), segmentBytes = 1000),
      LsmStore.open(dir.resolve("runs"))
    )
    store.memory.spillBytes = 4000
    val loads = Seq.fill(2)(store.begin(Isolation.SI))
    (0 until 200).foreach(i => loads.foreach(_.put(k(i), v("large"))))
    (0 until 300).foreach(i => commit(store)(_.put(k(1000 + i % 50), v("small" * 10))))
    commit(store)(_.put(k(7), v("small")))
    HeldLog.eventually(s"flushed only to ${store.stats.lsm.flushedVersion}")(
      store.stats.lsm.flushedVersion >= 200
    )
    // Found although the resolvers alone compare only the last versions
    failure(loads.head.commit()) shouldBe StatusCode.COMMIT_CONFLICT
    loads(1).rollback()
    val load = store.begin(Isolation.SI)
    (0 until 200).foreach(i => load.put(k(i), v("large")))
    (0 until 300).foreach(i => commit(store)(_.put(k(1000 + i % 50), v("small" * 10))))
    HeldLog.eventually(s"flushed only to ${store.stats.lsm.flushedVersion}")(
      store.stats.lsm.flushedVersion >= 500
    )
    load.commit()
    rows(store).count(_._2 == "large") shouldBe 200
    store.close()
  }

  test("should finish a large commit whose client stopped waiting") {
    Seq(true, false).foreach { accepts =>
      val dir   = OltpTestDirs.newDir("large-txn-canceled")
      val gate  = CountDownLatch(1)
      val check =
        new CommitCheck:
          override def check(req: CommitRequest, version: Long): Option[String] =
            if req.files.isEmpty then
              None
            else
              gate.await()
              Option.when(!accepts)("rejected")
      val store = OltpStore.open(dir, check = Some(check))
      store.memory.spillBytes = 4000
      commit(store)(_.put(k(0), v("a")))
      val client = Thread(() =>
        try
          commit(store)(t => (0 until 200).foreach(i => t.put(k(i), v("large"))))
          ()
        catch
          case _: InterruptedException =>
            ()
      )
      client.start()
      HeldLog.eventually(s"the client is ${client.getState}")(
        client.getState == Thread.State.WAITING || !client.isAlive
      )
      client.isAlive shouldBe true
      client.interrupt()
      client.join()
      gate.countDown()
      // Answered after the large one
      commit(store)(_.put(k(500), v("b")))
      rows(store).count(_._2 == "large") shouldBe (
        if accepts then
          200
        else
          0
      )
      store.close()
      // A merge may have replaced those of an accepted one
      if !accepts then
        txnFiles(dir) shouldBe Nil
      val reopened = open(dir)
      rows(reopened).size shouldBe (
        if accepts then
          201
        else
          2
      )
      reopened.close()
    }
  }

  test("should delete the files of a commit that fails before the store takes it") {
    val dir   = OltpTestDirs.newDir("large-txn-refused")
    val store = open(dir)
    val t     = store.begin()
    (0 until 200).foreach(i => t.put(k(i), v("a")))
    t.put(HistoryMarks.keys.from, v("x"))
    failure(t.commit()) shouldBe StatusCode.INVALID_ARGUMENT
    txnFiles(dir) shouldBe Nil
    store.close()
  }

  test("should not take the store's own mark for a conflict") {
    val store = open(OltpTestDirs.newDir("large-txn-own-mark"))
    commit(store, Isolation.SSI) { t =>
      t.scan(Bytes.empty) shouldBe IndexedSeq.empty
      (0 until 200).foreach(i => t.put(k(i), v("a")))
    } shouldBe 2L
    store.close()
  }

  test("should decide and read as a store that never uses files") {
    (0 until 30).foreach { seed =>
      val rng     = Random(seed)
      val dir     = OltpTestDirs.newDir(s"large-txn-random-${seed}")
      val config  = OltpConfig().withMemtableBytes(20000)
      var files   = open(dir, config)
      val memory  = OltpStore.inMemory(config)
      var pairs   = Vector.empty[(Transaction, Transaction)]
      var larges  = 0
      def begin() =
        val iso =
          if rng.nextBoolean() then
            Isolation.SI
          else
            Isolation.SSI
        pairs :+= (files.begin(iso), memory.begin(iso))
      (0 until 60).foreach { step =>
        while pairs.size < 3 do
          begin()
        val at     = rng.nextInt(pairs.size)
        val (a, b) = pairs(at)
        val base   = rng.nextInt(4) * 500
        (0 until 1 + rng.nextInt(3)).foreach { _ =>
          val key = k(base + rng.nextInt(300))
          a.get(key) shouldBe b.get(key)
        }
        val n =
          if rng.nextInt(3) == 0 then
            100
          else
            3
        (0 until n).foreach { i =>
          val key = k(base + rng.nextInt(300))
          if rng.nextInt(5) == 0 then
            a.delete(key)
            b.delete(key)
          else
            Seq(a, b).foreach(_.put(key, v(s"${step}-${i}")))
        }
        a.scan(k(base), Some(k(base + 40))) shouldBe b.scan(k(base), Some(k(base + 40)))
        if rng.nextInt(3) == 0 then
          pairs = pairs.patch(at, Nil, 1)
          def tried(t: Transaction): Boolean =
            try
              t.commit()
              true
            catch
              case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
                false
          if tried(a) then
            // The files may reject more, but never accept more
            tried(b) shouldBe true
            larges += 1
          else
            b.rollback()
          rows(files) shouldBe rows(memory)
        if rng.nextInt(20) == 0 then
          pairs.foreach((x, y) => Seq(x, y).foreach(_.rollback()))
          pairs = Vector.empty
          files.close()
          files = open(dir, config)
          rows(files) shouldBe rows(memory)
      }
      pairs.foreach((x, y) => Seq(x, y).foreach(_.rollback()))
      (larges > 0) shouldBe true
      files.close()
      memory.close()
    }
  }

  test("should tell readers of the log to read the rows instead of a large transaction") {
    val dir   = OltpTestDirs.newDir("large-txn-changes")
    val store = open(dir)
    store.pin("reader", 0)
    commit(store)(_.put(k(0), v("a")))
    commit(store)(t => (0 until 200).foreach(i => t.put(k(i), v("b"))))
    commit(store)(_.put(k(1), v("c")))
    store.changes(0, 1).size shouldBe 1
    failure(store.changes(1, 3)) shouldBe StatusCode.VERSION_EXPIRED
    store.changesWithin(1, 3, Long.MaxValue) shouldBe None
    store.changes(2, 3).flatMap(_.writes).map(_.key) shouldBe IndexedSeq(k(1))
    store.close()
  }

  test("should keep older builds away from a log with large transactions") {
    val dir   = OltpTestDirs.newDir("large-txn-marker")
    val store = open(dir)
    val logs  = dir.resolve("log")
    def names = FileSystem.list(logs).map(_.fileName).filter(_.toLongOption.isEmpty).toSet
    commit(store)(_.put(k(0), v("a")))
    names.contains(SegmentCommitLog.filesMarker) shouldBe false
    commit(store)(t => (0 until 200).foreach(i => t.put(k(i), v("b"))))
    names.contains(SegmentCommitLog.filesMarker) shouldBe true
    store.close()
    // They take it for a segment, which must be named by a version
    SegmentCommitLog.filesMarker.endsWith(".log") shouldBe true
  }

end LargeTransactionTest
